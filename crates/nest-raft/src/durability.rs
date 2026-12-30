//! Non-voting learner durability coordinator (#1460).
//!
//! Voters keep strict ADR-026 durability (`raft.sqlite` WAL, `synchronous=NORMAL`,
//! `save_vote` `synchronous=FULL`, periodic checkpoints with active-WAL size
//! backstop, and `sync_wal`).
//!
//! Confirmed non-voting learners cannot cast votes, never count toward quorum,
//! and never seed a re-found (ADR-047). Keeping their Raft log in an in-memory
//! overlay (`MemLog`) and switching `meta.sqlite` from periodic checkpoints
//! to active-WAL threshold checkpoints (`LEARNER_WAL_THRESHOLD`, while keeping
//! `PRAGMA synchronous = NORMAL` and `journal_size_limit = WAL_LIMIT` strictly
//! below the threshold) prevents busy local disks (e.g. btrfs D-state under
//! heavy writes) from stalling `RaftCore` heartbeats or read-lease confirmation
//! while preserving:
//! - standard SQLite `synchronous=NORMAL` crash safety on `meta.sqlite`,
//! - ADR-015 linearizable read-lease semantics (`barrier()` still waits for
//!   `last_applied >= ReadIndex`),
//! - clean crash / power-loss recovery when `raft.sqlite` lags `meta.sqlite`,
//! - fail-closed synchronous flush + fsync (`meta.sqlite` before `raft.sqlite`)
//!   on learner -> voter promotion (or any incoming non-committed vote) BEFORE
//!   acknowledging the Raft RPC.

use crate::checkpoint::{Checkpointer, INTERVAL, LEARNER_WAL_THRESHOLD, sync_wal};
#[cfg(any(test, feature = "test-hooks"))]
use crate::storage_hook::{self, FsyncKind};
use crate::{Entry, LogId, Vote};
use openraft::entry::RaftEntry;
use openraft::{BasicNode, EntryPayload, Membership};
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// Durability policy currently active on this node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Voter or undecided: strict ADR-026 disk durability.
    Strict,
    /// Confirmed non-voting learner: in-memory Raft log overlay and
    /// threshold-triggered `meta.sqlite` checkpointing under `synchronous=NORMAL`.
    Learner,
}

pub(crate) fn is_voter_in(m: &Membership<u64, BasicNode>, node: nest_types::NodeId) -> bool {
    m.voter_ids().any(|v| v == node.0)
}

pub(crate) fn is_non_voting_learner_in(
    m: &Membership<u64, BasicNode>,
    node: nest_types::NodeId,
) -> bool {
    m.get_node(&node.0).is_some() && !is_voter_in(m, node)
}

/// In-memory Raft log overlay active only while `Mode::Learner` holds.
///
/// Entries with index `< disk_valid_end` (and `> last_purged`) remain valid in
/// `raft.sqlite`. Entries `>= disk_valid_end` live in `entries` until purged
/// by snapshots or flushed on promotion, explicit `sync()`, or clean shutdown.
#[derive(Default)]
pub(crate) struct MemLog {
    pub(crate) active: bool,
    pub(crate) vote: Option<Vote>,
    pub(crate) committed: Option<LogId>,
    pub(crate) last_purged: Option<LogId>,
    pub(crate) disk_valid_end: u64,
    pub(crate) entries: BTreeMap<u64, Entry>,
}

impl MemLog {
    pub(crate) fn last_purged_next(&self) -> u64 {
        self.last_purged.map_or(0, |l| l.index.saturating_add(1))
    }
}

#[derive(Clone)]
pub(crate) struct LogDb {
    pub(crate) db: Arc<Mutex<Connection>>,
    /// Long-lived descriptor on `path` kept open for the connection's lifetime
    /// (dropped AFTER `db`). POSIX drops all `fcntl` locks of a process on an
    /// inode whenever ANY descriptor to that inode is closed, so `sync_db_and_wal`
    /// must sync this persistent handle rather than opening and closing `path`.
    pub(crate) sync_fd: Arc<std::fs::File>,
    pub(crate) path: PathBuf,
    pub(crate) ckpt: Checkpointer,
    pub(crate) mem: Arc<Mutex<MemLog>>,
    pub(crate) durable_log: Arc<AtomicBool>,
    pub(crate) durable_requested: Arc<AtomicBool>,
}

#[derive(Clone)]
pub(crate) struct MetaDb {
    pub(crate) db: Arc<Mutex<Connection>>,
    /// Long-lived descriptor on `path` kept open for the connection's lifetime
    /// (dropped AFTER `db`) so syncing never closes an fd on `meta.sqlite` and
    /// drops SQLite's POSIX `fcntl` locks.
    pub(crate) sync_fd: Arc<std::fs::File>,
    pub(crate) path: PathBuf,
    pub(crate) ckpt: Checkpointer,
}

struct RoleTrack {
    mode: Mode,
    highest_voter_idx: Option<u64>,
}

/// Shared coordinator enforcing strict lock ordering across `LogStore` and
/// `StateMachine`:
/// `transition -> track -> log.mem -> log.db -> meta.db`.
pub(crate) struct RoleState {
    node: nest_types::NodeId,
    /// Shared by normal `LogStore` operations; exclusive during mode
    /// transitions and full flushes.
    pub(crate) transition: tokio::sync::RwLock<()>,
    track: Mutex<RoleTrack>,
    /// Base periodic voter checkpoint interval used when the cluster setting
    /// `wal-checkpoint-secs` is unset (production default: [`INTERVAL`] = 30 s;
    /// tests may override via `MetaNodeConfig::checkpoint_interval`).
    default_voter_interval: Duration,
    /// Active voter periodic checkpoint interval (nanoseconds) propagated live
    /// to both `raft.sqlite` and `meta.sqlite` checkpointers.
    voter_interval_ns: AtomicU64,
    /// Highest Raft log index committed to local `meta.sqlite` (WAL or main DB).
    meta_applied: Arc<AtomicU64>,
    /// Highest Raft log index durably persisted to local `meta.sqlite` (via
    /// full WAL checkpoint, `sync_db_and_wal`, snapshot restore, or startup).
    local_durable_meta: Arc<AtomicU64>,
    local_durable_tx: tokio::sync::watch::Sender<u64>,
    /// Highest Raft log index proven durably persisted in `meta.sqlite` on a
    /// majority of voters (via `sync_barrier` or voter durability queries).
    cluster_durable_meta: AtomicU64,
    cluster_durable_tx: tokio::sync::watch::Sender<u64>,
    log: OnceLock<LogDb>,
    meta: OnceLock<MetaDb>,
    fatal_tx: tokio::sync::watch::Sender<Option<String>>,
}

fn clamp_voter_checkpoint_secs(secs: u64) -> Duration {
    let (min, max) = nest_types::Setting::WalCheckpointSecs.range();
    Duration::from_secs(secs.clamp(min, max))
}

fn interval_ns(d: Duration) -> u64 {
    d.max(Duration::from_millis(1))
        .as_nanos()
        .min(u64::MAX as u128) as u64
}

fn sync_parent_dir(path: &std::path::Path) -> io::Result<()> {
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

pub(crate) fn sync_db_and_wal(db: &std::path::Path, db_fd: &std::fs::File) -> io::Result<()> {
    sync_wal(db)?;
    db_fd.sync_data()?;
    sync_parent_dir(db)
}

/// Sync `raft.sqlite` + its WAL + parent directory during adaptive durable-log
/// mode certification or dirty-repair completion (`#1433`), reporting
/// `FsyncKind::DurableLog` to test hooks separately from `Sync` barrier /
/// shutdown `FsyncKind::SyncWal` events.
pub(crate) fn sync_durable_log(db: &std::path::Path, db_fd: &std::fs::File) -> io::Result<()> {
    #[cfg(any(test, feature = "test-hooks"))]
    storage_hook::on_fsync(db, FsyncKind::DurableLog);
    crate::checkpoint::sync_wal_io(db)?;
    db_fd.sync_data()?;
    sync_parent_dir(db)
}

fn is_sqlite_busy(e: &rusqlite::Error) -> bool {
    matches!(
        e.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
    )
}

/// Bounded WAL checkpoint (`TRUNCATE`) run during orderly shutdown so neither
/// learners (`LEARNER_WAL_THRESHOLD = 64 MiB`) nor voters under long
/// checkpoint intervals leave a large uncheckpointed WAL tail behind on disk.
///
/// Only busy/locked outcomes (`busy != 0` or `SQLITE_BUSY`/`SQLITE_LOCKED`)
/// are treated as non-fatal (`sync_db_and_wal` runs immediately afterwards so
/// durability holds even when a lingering reader blocks truncation). Any other
/// error (such as `SQLITE_IOERR`, `SQLITE_FULL`, or `SQLITE_CORRUPT`) is
/// returned so a failed checkpoint fsync can never be masked by a subsequent
/// `sync_db_and_wal` recording a clean stop.
fn best_effort_checkpoint_truncate(c: &Connection, path: &std::path::Path) -> io::Result<()> {
    let prev_ms: u64 = c
        .pragma_query_value(None, "busy_timeout", |r| r.get::<_, i64>(0))
        .ok()
        .and_then(|ms| u64::try_from(ms).ok())
        .unwrap_or(5_000);
    let _ = c.busy_timeout(Duration::from_millis(500));
    let res = c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, i64>(2)?,
        ))
    });
    let _ = c.busy_timeout(Duration::from_millis(prev_ms));
    match res {
        Ok((0, log, checkpointed)) if log >= 0 && checkpointed >= 0 => Ok(()),
        Ok((0, log, checkpointed)) => {
            let msg = format!(
                "shutdown WAL checkpoint(TRUNCATE) on {} returned unavailable WAL frame count (log={log}, checkpointed={checkpointed})",
                path.display()
            );
            tracing::warn!(db = %path.display(), log, checkpointed, "{msg}");
            Err(io::Error::other(msg))
        }
        Ok((busy, log, checkpointed)) => {
            tracing::debug!(
                db = %path.display(),
                busy,
                log,
                checkpointed,
                "shutdown WAL checkpoint(TRUNCATE) incomplete; syncing WAL as-is"
            );
            Ok(())
        }
        Err(e) if is_sqlite_busy(&e) => {
            tracing::debug!(
                db = %path.display(),
                error = %e,
                "shutdown WAL checkpoint(TRUNCATE) deferred because database is busy; syncing WAL as-is"
            );
            Ok(())
        }
        Err(e) => {
            tracing::warn!(
                db = %path.display(),
                error = %e,
                "shutdown WAL checkpoint(TRUNCATE) failed"
            );
            Err(sql(e))
        }
    }
}

fn sql(e: rusqlite::Error) -> io::Error {
    io::Error::other(e)
}

fn dec<T: serde::de::DeserializeOwned>(b: &[u8]) -> rusqlite::Result<T> {
    postcard::from_bytes(b).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, Box::new(e))
    })
}

fn enc<T: serde::Serialize>(v: &T) -> Vec<u8> {
    postcard::to_stdvec(v).expect("raft types always encode")
}

fn get_state<T: serde::de::DeserializeOwned>(
    c: &Connection,
    k: &str,
) -> rusqlite::Result<Option<T>> {
    let v: Option<Vec<u8>> = c
        .prepare_cached("SELECT v FROM state WHERE k = ?1")?
        .query_row(params![k], |r| r.get(0))
        .optional()?;
    v.map(|b| dec(&b)).transpose()
}

fn put_state<T: serde::Serialize>(c: &Connection, k: &str, v: &T) -> rusqlite::Result<()> {
    c.prepare_cached("INSERT OR REPLACE INTO state (k, v) VALUES (?1, ?2)")?
        .execute(params![k, enc(v)])?;
    Ok(())
}

enum EnterScan {
    UncommittedVote,
    VoterInLog(u64),
    Ready {
        vote: Option<Vote>,
        committed: Option<LogId>,
        last_purged: Option<LogId>,
        disk_valid_end: u64,
    },
}

struct MemSnapshot {
    active: bool,
    vote: Option<Vote>,
    committed: Option<LogId>,
    last_purged: Option<LogId>,
    disk_valid_end: u64,
    entries: Vec<(i64, Vec<u8>)>,
}

impl RoleState {
    pub(crate) fn new(node: nest_types::NodeId) -> Arc<Self> {
        Self::new_with_interval(node, INTERVAL)
    }

    pub(crate) fn new_with_interval(
        node: nest_types::NodeId,
        default_voter_interval: Duration,
    ) -> Arc<Self> {
        let (fatal_tx, _) = tokio::sync::watch::channel(None);
        let (local_durable_tx, _) = tokio::sync::watch::channel(0);
        let (cluster_durable_tx, _) = tokio::sync::watch::channel(0);
        Arc::new(RoleState {
            node,
            transition: tokio::sync::RwLock::new(()),
            track: Mutex::new(RoleTrack {
                mode: Mode::Strict,
                highest_voter_idx: None,
            }),
            default_voter_interval,
            voter_interval_ns: AtomicU64::new(interval_ns(default_voter_interval)),
            meta_applied: Arc::new(AtomicU64::new(0)),
            local_durable_meta: Arc::new(AtomicU64::new(0)),
            local_durable_tx,
            cluster_durable_meta: AtomicU64::new(0),
            cluster_durable_tx,
            log: OnceLock::new(),
            meta: OnceLock::new(),
            fatal_tx,
        })
    }

    /// Initialize applied and local-durable metadata indices from the
    /// persisted `meta.sqlite` opened at startup.
    pub(crate) fn init_meta_indices(&self, startup_applied: u64) {
        self.record_meta_applied(startup_applied);
        self.advance_local_durable_meta(startup_applied);
    }

    /// Record that `index` has been committed into local `meta.sqlite`.
    pub(crate) fn record_meta_applied(&self, index: u64) {
        self.meta_applied.fetch_max(index, Ordering::Release);
    }

    pub(crate) fn meta_applied(&self) -> u64 {
        self.meta_applied.load(Ordering::Acquire)
    }

    /// Advance the highest Raft log index known to be durably persisted in
    /// this node's `meta.sqlite`.
    pub(crate) fn advance_local_durable_meta(&self, index: u64) {
        let prev = self.local_durable_meta.fetch_max(index, Ordering::AcqRel);
        if index > prev {
            self.local_durable_tx.send_if_modified(|cur| {
                if index > *cur {
                    *cur = index;
                    true
                } else {
                    false
                }
            });
        }
    }

    pub(crate) fn local_durable_meta_index(&self) -> u64 {
        self.local_durable_meta.load(Ordering::Acquire)
    }

    pub(crate) fn subscribe_local_durable_meta(&self) -> tokio::sync::watch::Receiver<u64> {
        self.local_durable_tx.subscribe()
    }

    /// Advance the highest Raft log index proven durably persisted in
    /// `meta.sqlite` on a majority of voters.
    pub(crate) fn advance_cluster_durable_meta(&self, index: u64) {
        let prev = self.cluster_durable_meta.fetch_max(index, Ordering::AcqRel);
        if index > prev {
            self.cluster_durable_tx.send_if_modified(|cur| {
                if index > *cur {
                    *cur = index;
                    true
                } else {
                    false
                }
            });
        }
    }

    pub(crate) fn cluster_durable_meta_index(&self) -> u64 {
        self.cluster_durable_meta.load(Ordering::Acquire)
    }

    pub(crate) fn subscribe_cluster_durable_meta(&self) -> tokio::sync::watch::Receiver<u64> {
        self.cluster_durable_tx.subscribe()
    }

    /// Build the durable-index tracker handed to `meta.sqlite`'s checkpointer.
    pub(crate) fn meta_durable_tracker(self: &Arc<Self>) -> crate::checkpoint::DurableTracker {
        let weak = Arc::downgrade(self);
        crate::checkpoint::DurableTracker::new(
            self.meta_applied.clone(),
            self.local_durable_meta.clone(),
            Arc::new(move |idx| {
                if let Some(role) = weak.upgrade() {
                    role.advance_local_durable_meta(idx);
                }
            }),
        )
    }

    /// Propagate the cluster's `wal-checkpoint-secs` setting live into both
    /// `raft.sqlite` and `meta.sqlite` checkpointers without altering learner
    /// mode. When unset (`None`), restores `default_voter_interval` (30 s in
    /// production, or the configured test override).
    pub(crate) fn apply_wal_checkpoint_setting(&self, secs: Option<u64>) {
        let effective = secs
            .map(clamp_voter_checkpoint_secs)
            .unwrap_or(self.default_voter_interval);
        let ns = interval_ns(effective);
        let prev = self.voter_interval_ns.swap(ns, Ordering::AcqRel);
        if let Some(log) = self.log.get() {
            log.ckpt.set_periodic_interval(effective);
        }
        if let Some(meta) = self.meta.get() {
            meta.ckpt.set_periodic_interval(effective);
        }
        if prev != ns {
            tracing::info!(
                node = self.node.0,
                interval_secs = effective.as_secs_f64(),
                explicit = secs.is_some(),
                "updated voter SQLite WAL checkpoint interval"
            );
        }
    }

    pub(crate) fn voter_checkpoint_interval(&self) -> Duration {
        Duration::from_nanos(self.voter_interval_ns.load(Ordering::Acquire))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn set_voter_wal_backstop(&self, bytes: u64) {
        if let Some(log) = self.log.get() {
            log.ckpt.set_voter_wal_backstop(bytes);
        }
        if let Some(meta) = self.meta.get() {
            meta.ckpt.set_voter_wal_backstop(bytes);
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn checkpointer_intervals(&self) -> (Option<Duration>, Option<Duration>) {
        (
            self.log.get().map(|l| l.ckpt.periodic_interval()),
            self.meta.get().map(|m| m.ckpt.periodic_interval()),
        )
    }

    pub(crate) fn fatal_callback(&self) -> crate::checkpoint::FatalCallback {
        let tx = self.fatal_tx.clone();
        Arc::new(move |reason| {
            tx.send_if_modified(|slot| {
                if slot.is_none() {
                    *slot = Some(reason);
                    true
                } else {
                    false
                }
            });
        })
    }

    pub(crate) fn fatal_error(&self) -> Option<String> {
        self.fatal_tx.borrow().clone()
    }

    pub(crate) fn fatal_rx(&self) -> tokio::sync::watch::Receiver<Option<String>> {
        self.fatal_tx.subscribe()
    }

    pub(crate) fn stop_checkpointers(&self) {
        if let Some(log) = self.log.get() {
            log.ckpt.stop();
        }
        if let Some(meta) = self.meta.get() {
            meta.ckpt.stop();
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn set_learner_checkpoint_threshold(&self, bytes: u64) {
        if let Some(meta) = self.meta.get() {
            meta.ckpt.set_threshold(bytes);
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn set_checkpoint_min_fatal_duration(&self, duration: std::time::Duration) {
        if let Some(log) = self.log.get() {
            log.ckpt.set_min_fatal_duration(duration);
        }
        if let Some(meta) = self.meta.get() {
            meta.ckpt.set_min_fatal_duration(duration);
        }
    }

    pub(crate) fn attach_log(&self, db: LogDb) {
        db.ckpt
            .set_periodic_interval(self.voter_checkpoint_interval());
        let _ = self.log.set(db);
    }

    pub(crate) fn attach_meta(&self, db: MetaDb) {
        db.ckpt
            .set_periodic_interval(self.voter_checkpoint_interval());
        let _ = self.meta.set(db);
    }

    pub(crate) fn mode(&self) -> Mode {
        self.track.lock().mode
    }

    pub(crate) fn is_learner(&self) -> bool {
        self.mode() == Mode::Learner
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn meta_pragmas(&self) -> Option<(i64, i64)> {
        let meta = self.meta.get()?;
        let c = meta.db.lock();
        let sync: i64 = c
            .pragma_query_value(None, "synchronous", |r| r.get(0))
            .ok()?;
        let limit: i64 = c
            .pragma_query_value(None, "journal_size_limit", |r| r.get(0))
            .ok()?;
        Some((sync, limit))
    }

    pub(crate) fn record_voter_membership(&self, idx: u64) {
        let mut t = self.track.lock();
        t.highest_voter_idx = Some(t.highest_voter_idx.map_or(idx, |old| old.max(idx)));
    }

    /// Enter learner durability mode if this node is a confirmed non-voting
    /// learner at committed `membership_idx`, has no uncommitted voter
    /// promotion in its Raft log, and holds no uncommitted candidate vote.
    pub(crate) async fn maybe_enter_learner(&self, membership_idx: u64) -> io::Result<()> {
        let (Some(log), Some(meta)) = (self.log.get().cloned(), self.meta.get().cloned()) else {
            return Ok(());
        };
        let _guard = self.transition.write().await;
        {
            let t = self.track.lock();
            if t.mode == Mode::Learner {
                return Ok(());
            }
            if t.highest_voter_idx.is_some_and(|v| v >= membership_idx) {
                return Ok(());
            }
        }
        let node = self.node;
        let log2 = log.clone();
        let scan = tokio::task::spawn_blocking(move || -> rusqlite::Result<EnterScan> {
            let c = log2.db.lock();
            let vote: Option<Vote> = get_state(&c, "vote")?;
            if vote.is_some_and(|v| !v.is_committed()) {
                return Ok(EnterScan::UncommittedVote);
            }
            let mut st =
                c.prepare_cached("SELECT idx, entry FROM log WHERE idx > ?1 ORDER BY idx")?;
            let mut rows = st.query(params![membership_idx as i64])?;
            while let Some(row) = rows.next()? {
                let idx = row.get::<_, i64>(0)? as u64;
                let bytes: Vec<u8> = row.get(1)?;
                let entry: Entry = dec(&bytes)?;
                if let EntryPayload::Membership(m) = &entry.payload
                    && is_voter_in(m, node)
                {
                    return Ok(EnterScan::VoterInLog(idx));
                }
            }
            let committed: Option<LogId> = get_state::<Option<LogId>>(&c, "committed")?.flatten();
            let last_purged: Option<LogId> = get_state(&c, "last_purged")?;
            let max_idx: Option<u64> = c
                .query_row("SELECT max(idx) FROM log", [], |r| {
                    r.get::<_, Option<i64>>(0)
                })?
                .map(|i| i as u64);
            let disk_valid_end = max_idx.map_or_else(
                || last_purged.map_or(0, |l| l.index.saturating_add(1)),
                |m| m.saturating_add(1),
            );
            Ok(EnterScan::Ready {
                vote,
                committed,
                last_purged,
                disk_valid_end,
            })
        })
        .await
        .map_err(io::Error::other)?
        .map_err(sql)?;

        let (vote, committed, last_purged, disk_valid_end) = match scan {
            EnterScan::UncommittedVote => return Ok(()),
            EnterScan::VoterInLog(v_idx) => {
                self.record_voter_membership(v_idx);
                return Ok(());
            }
            EnterScan::Ready {
                vote,
                committed,
                last_purged,
                disk_valid_end,
            } => (vote, committed, last_purged, disk_valid_end),
        };

        // Clear any voter-only `durable_log` flag before entering learner
        // MemLog mode so a demoted former voter cannot carry a stale durable
        // log marker on disk (#1433).
        if log.durable_log.load(Ordering::Acquire) || log.durable_requested.load(Ordering::Acquire)
        {
            let log2 = log.clone();
            tokio::task::spawn_blocking(move || -> io::Result<()> {
                let c = log2.db.lock();
                c.pragma_update(None, "synchronous", "FULL").map_err(sql)?;
                let r = put_state(&c, "durable_log", &false);
                let _ = c.pragma_update(None, "synchronous", "NORMAL");
                r.map_err(sql)
            })
            .await
            .map_err(io::Error::other)??;
            log.durable_log.store(false, Ordering::Release);
            log.durable_requested.store(false, Ordering::Release);
        }

        // `meta.sqlite` stays at `PRAGMA synchronous = NORMAL` and
        // `journal_size_limit = WAL_LIMIT` (< LEARNER_WAL_THRESHOLD); only its
        // background checkpointer switches to active-WAL threshold mode.
        meta.ckpt.set_threshold(LEARNER_WAL_THRESHOLD);
        log.ckpt.set_paused();
        {
            let mut m = log.mem.lock();
            m.active = true;
            m.vote = vote;
            m.committed = committed;
            m.last_purged = last_purged;
            m.disk_valid_end = disk_valid_end;
            m.entries.clear();
        }
        {
            let mut t = self.track.lock();
            t.mode = Mode::Learner;
        }
        tracing::info!(
            node = self.node.0,
            membership_idx,
            "entered non-voting learner durability mode"
        );
        Ok(())
    }

    /// Fail-closed transition back to strict voter durability.
    ///
    /// Syncs `meta.sqlite` FIRST (so `meta.sqlite` is never behind a persisted
    /// `raft.sqlite` on a power cut mid-promotion), then flushes all buffered
    /// `MemLog` state plus any `incoming_entries` and `incoming_vote` to
    /// `raft.sqlite` with `synchronous=FULL` + `sync_db_and_wal`, and resumes
    /// both periodic voter checkpointers (at the current cluster setting
    /// interval) BEFORE returning.
    pub(crate) async fn promote_to_voter(
        &self,
        incoming_entries: Option<Vec<Entry>>,
        incoming_vote: Option<Vote>,
        voter_idx: Option<u64>,
    ) -> io::Result<()> {
        let _guard = self.transition.write().await;
        if let Some(idx) = voter_idx {
            let mut t = self.track.lock();
            t.highest_voter_idx = Some(t.highest_voter_idx.map_or(idx, |old| old.max(idx)));
        }
        let log = self.log.get().cloned();
        let meta = self.meta.get().cloned();
        let incoming_rows: Vec<(i64, Vec<u8>)> = incoming_entries
            .unwrap_or_default()
            .into_iter()
            .map(|e| (e.index() as i64, enc(&e)))
            .collect();

        // 1. Sync meta.sqlite BEFORE raft.sqlite so a power cut during
        //    promotion never leaves raft.sqlite ahead of durable meta.sqlite.
        if let Some(meta2) = meta.clone() {
            let applied_before = self.meta_applied();
            tokio::task::spawn_blocking(move || -> io::Result<()> {
                let _c = meta2.db.lock();
                sync_db_and_wal(&meta2.path, &meta2.sync_fd)
            })
            .await
            .map_err(io::Error::other)??;
            self.advance_local_durable_meta(applied_before);
        }

        // 2. Flush buffered MemLog + incoming entries/vote to raft.sqlite
        //    under synchronous=FULL and fsync both DB and WAL.
        if let Some(log) = log {
            let snap = {
                let m = log.mem.lock();
                MemSnapshot {
                    active: m.active,
                    vote: m.vote,
                    committed: m.committed,
                    last_purged: m.last_purged,
                    disk_valid_end: m.disk_valid_end,
                    entries: if m.active {
                        m.entries
                            .iter()
                            .map(|(&idx, e)| (idx as i64, enc(e)))
                            .collect()
                    } else {
                        Vec::new()
                    },
                }
            };
            let need_log_flush =
                snap.active || incoming_vote.is_some() || !incoming_rows.is_empty();
            if need_log_flush {
                let log2 = log.clone();
                tokio::task::spawn_blocking(move || -> io::Result<()> {
                    {
                        let mut c = log2.db.lock();
                        #[cfg(any(test, feature = "test-hooks"))]
                        {
                            log2.ckpt
                                .wal_restart_pending()
                                .store(false, Ordering::Release);
                            storage_hook::on_disk_write(&log2.path);
                            let kind = if incoming_vote.is_some() {
                                FsyncKind::SaveVote
                            } else {
                                FsyncKind::PromotionFlush
                            };
                            storage_hook::on_fsync(&log2.path, kind);
                        }
                        c.pragma_update(None, "synchronous", "FULL").map_err(sql)?;
                        let tx_res: rusqlite::Result<()> = (|| {
                            let tx = c.transaction()?;
                            if snap.active {
                                if let Some(lp) = snap.last_purged {
                                    put_state(&tx, "last_purged", &lp)?;
                                    tx.execute(
                                        "DELETE FROM log WHERE idx <= ?1",
                                        params![lp.index as i64],
                                    )?;
                                }
                                let delete_from = incoming_rows
                                    .iter()
                                    .map(|(i, _)| *i as u64)
                                    .min()
                                    .map_or(snap.disk_valid_end, |m| m.min(snap.disk_valid_end));
                                tx.execute(
                                    "DELETE FROM log WHERE idx >= ?1",
                                    params![delete_from as i64],
                                )?;
                                {
                                    let mut st = tx.prepare_cached(
                                        "INSERT OR REPLACE INTO log (idx, entry) VALUES (?1, ?2)",
                                    )?;
                                    for (i, b) in &snap.entries {
                                        st.execute(params![i, b])?;
                                    }
                                }
                                put_state(&tx, "committed", &snap.committed)?;
                                if let Some(v) = incoming_vote.or(snap.vote) {
                                    put_state(&tx, "vote", &v)?;
                                }
                            } else if let Some(v) = incoming_vote {
                                put_state(&tx, "vote", &v)?;
                            }
                            if !incoming_rows.is_empty() {
                                let mut st = tx.prepare_cached(
                                    "INSERT OR REPLACE INTO log (idx, entry) VALUES (?1, ?2)",
                                )?;
                                for (i, b) in &incoming_rows {
                                    st.execute(params![i, b])?;
                                }
                            }
                            tx.commit()
                        })();
                        let sync_mode = if log2.durable_log.load(Ordering::Acquire)
                            || log2.durable_requested.load(Ordering::Acquire)
                        {
                            "FULL"
                        } else {
                            "NORMAL"
                        };
                        let _ = c.pragma_update(None, "synchronous", sync_mode);
                        tx_res.map_err(sql)?;
                    }
                    sync_db_and_wal(&log2.path, &log2.sync_fd)?;
                    Ok(())
                })
                .await
                .map_err(io::Error::other)??;
            }
            log.ckpt.set_periodic();
            {
                let mut m = log.mem.lock();
                m.entries.clear();
                m.active = false;
            }
        }

        if let Some(meta) = meta {
            meta.ckpt.set_periodic();
        }

        let was_learner = {
            let mut t = self.track.lock();
            let was = t.mode == Mode::Learner;
            t.mode = Mode::Strict;
            was
        };
        if was_learner {
            tracing::info!(
                node = self.node.0,
                ?voter_idx,
                "promoted to strict voter durability mode; flushed and fsynced metadata and Raft log"
            );
        }
        Ok(())
    }

    /// Flush any buffered learner log entries to `raft.sqlite` and fsync both
    /// `meta.sqlite` (first) and `raft.sqlite` (second) WALs + DB files
    /// (called by `LogStore::sync()` / `sync_barrier`). Does not alter the
    /// active durability mode.
    pub(crate) async fn flush_for_sync(&self) -> io::Result<()> {
        let log = self.log.get().cloned();
        let meta = self.meta.get().cloned();
        // Fast path for strict voters: hold shared transition lock so
        // concurrent Raft appends/reads are not blocked during fsync while
        // still fencing out mode transitions.
        {
            let _guard = self.transition.read().await;
            let mem_active = log.as_ref().is_some_and(|l| l.mem.lock().active);
            if !mem_active {
                let meta_sync = meta.as_ref().map(|m| (m.path.clone(), m.sync_fd.clone()));
                let log_sync = log.as_ref().map(|l| (l.path.clone(), l.sync_fd.clone()));
                let applied_before = self.meta_applied();
                tokio::task::spawn_blocking(move || -> io::Result<()> {
                    if let Some((p, fd)) = meta_sync {
                        sync_db_and_wal(&p, &fd)?;
                    }
                    if let Some((p, fd)) = log_sync {
                        sync_db_and_wal(&p, &fd)?;
                    }
                    Ok(())
                })
                .await
                .map_err(io::Error::other)??;
                if meta.is_some() {
                    self.advance_local_durable_meta(applied_before);
                }
                return Ok(());
            }
        }
        let _guard = self.transition.write().await;
        if let Some(meta) = meta {
            let path = meta.path.clone();
            let sync_fd = meta.sync_fd.clone();
            let applied_before = self.meta_applied();
            tokio::task::spawn_blocking(move || sync_db_and_wal(&path, &sync_fd))
                .await
                .map_err(io::Error::other)??;
            self.advance_local_durable_meta(applied_before);
        }
        let Some(log) = log else {
            return Ok(());
        };
        self.flush_log_locked(&log, false, false).await
    }

    async fn flush_log_locked(
        &self,
        log: &LogDb,
        checkpoint_truncate: bool,
        #[cfg_attr(not(any(test, feature = "test-hooks")), allow(unused_variables))]
        is_shutdown: bool,
    ) -> io::Result<()> {
        let snap = {
            let m = log.mem.lock();
            if !m.active {
                None
            } else {
                Some(MemSnapshot {
                    active: true,
                    vote: m.vote,
                    committed: m.committed,
                    last_purged: m.last_purged,
                    disk_valid_end: m.disk_valid_end,
                    entries: m
                        .entries
                        .iter()
                        .map(|(&idx, e)| (idx as i64, enc(e)))
                        .collect(),
                })
            }
        };
        let Some(snap) = snap else {
            let log2 = log.clone();
            return tokio::task::spawn_blocking(move || -> io::Result<()> {
                #[cfg(any(test, feature = "test-hooks"))]
                if is_shutdown && storage_hook::should_fail_shutdown_sync(&log2.path) {
                    return Err(io::Error::other("injected shutdown sync EIO"));
                }
                let c = log2.db.lock();
                let ckpt_res = if checkpoint_truncate {
                    best_effort_checkpoint_truncate(&c, &log2.path)
                } else {
                    Ok(())
                };
                let sync_res = sync_db_and_wal(&log2.path, &log2.sync_fd);
                ckpt_res.and(sync_res)
            })
            .await
            .map_err(io::Error::other)?;
        };
        let new_disk_end = snap
            .entries
            .last()
            .map(|(idx, _)| (*idx as u64).saturating_add(1))
            .unwrap_or(snap.disk_valid_end)
            .max(snap.last_purged.map_or(0, |l| l.index.saturating_add(1)));
        let log2 = log.clone();
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            #[cfg(any(test, feature = "test-hooks"))]
            if is_shutdown && storage_hook::should_fail_shutdown_sync(&log2.path) {
                return Err(io::Error::other("injected shutdown sync EIO"));
            }
            let ckpt_res = {
                let mut c = log2.db.lock();
                #[cfg(any(test, feature = "test-hooks"))]
                storage_hook::on_disk_write(&log2.path);
                let tx = c.transaction().map_err(sql)?;
                if let Some(lp) = snap.last_purged {
                    put_state(&tx, "last_purged", &lp).map_err(sql)?;
                    tx.execute("DELETE FROM log WHERE idx <= ?1", params![lp.index as i64])
                        .map_err(sql)?;
                }
                tx.execute(
                    "DELETE FROM log WHERE idx >= ?1",
                    params![snap.disk_valid_end as i64],
                )
                .map_err(sql)?;
                {
                    let mut st = tx
                        .prepare_cached("INSERT OR REPLACE INTO log (idx, entry) VALUES (?1, ?2)")
                        .map_err(sql)?;
                    for (i, b) in &snap.entries {
                        st.execute(params![i, b]).map_err(sql)?;
                    }
                }
                put_state(&tx, "committed", &snap.committed).map_err(sql)?;
                if let Some(v) = snap.vote {
                    put_state(&tx, "vote", &v).map_err(sql)?;
                }
                tx.commit().map_err(sql)?;
                if checkpoint_truncate {
                    best_effort_checkpoint_truncate(&c, &log2.path)
                } else {
                    Ok(())
                }
            };
            let sync_res = sync_db_and_wal(&log2.path, &log2.sync_fd);
            ckpt_res.and(sync_res)
        })
        .await
        .map_err(io::Error::other)??;
        {
            let mut m = log.mem.lock();
            m.entries.clear();
            m.disk_valid_end = new_disk_end;
        }
        Ok(())
    }

    /// Persist all committed metadata and Raft log state on orderly shutdown
    /// (for both voters and learners) before writing the clean-shutdown marker.
    ///
    /// Syncs `meta.sqlite` BEFORE `raft.sqlite` so a power cut mid-shutdown
    /// never leaves `raft.sqlite` ahead of durable `meta.sqlite`, cleanly
    /// stopped voters have zero un-fsynced Raft WAL rollback (#1433), and a
    /// power cut immediately after orderly stop never loses uncheckpointed WAL
    /// frames while `run.json` records a clean shutdown. When shutdown was not
    /// caused by a fatal storage error, also runs a bounded best-effort
    /// `PRAGMA wal_checkpoint(TRUNCATE)` on each database before syncing so
    /// clean restarts do not inherit multi-region uncheckpointed WAL files.
    ///
    /// If `meta.sqlite`'s shutdown checkpoint fails, `sync_db_and_wal` still
    /// runs on `meta.sqlite` and (provided that sync succeeds, preserving the
    /// `meta`-before-`raft` invariant) `raft.sqlite` is still flushed and
    /// synced before returning the first error.
    pub(crate) async fn flush_on_shutdown(&self) -> io::Result<()> {
        let _guard = self.transition.write().await;
        let checkpoint_truncate = self.fatal_error().is_none();
        let mut first_err: Option<io::Error> = None;
        if let Some(meta) = self.meta.get().cloned() {
            let applied_before = self.meta_applied();
            let (ckpt_res, sync_res) =
                tokio::task::spawn_blocking(move || -> (io::Result<()>, io::Result<()>) {
                    #[cfg(any(test, feature = "test-hooks"))]
                    if storage_hook::should_fail_shutdown_sync(&meta.path) {
                        return (Ok(()), Err(io::Error::other("injected shutdown sync EIO")));
                    }
                    let c = meta.db.lock();
                    let ckpt_res = if checkpoint_truncate {
                        best_effort_checkpoint_truncate(&c, &meta.path)
                    } else {
                        Ok(())
                    };
                    let sync_res = sync_db_and_wal(&meta.path, &meta.sync_fd);
                    (ckpt_res, sync_res)
                })
                .await
                .map_err(io::Error::other)?;
            if let Err(e) = ckpt_res {
                first_err = Some(e);
            }
            if let Err(e) = sync_res {
                return Err(first_err.unwrap_or(e));
            }
            if first_err.is_none() {
                self.advance_local_durable_meta(applied_before);
            }
        }
        if let Some(log) = self.log.get().cloned()
            && let Err(e) = self.flush_log_locked(&log, checkpoint_truncate, true).await
            && first_err.is_none()
        {
            first_err = Some(e);
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage_hook::{DbKind, EventKind, HookGuard};
    use openraft::entry::RaftEntry;

    fn busy_timeout_ms(c: &Connection) -> i64 {
        c.pragma_query_value(None, "busy_timeout", |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn shutdown_checkpoint_truncate_skips_busy_propagates_non_busy_and_restores_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft.sqlite");
        let wal = dir.path().join("raft.sqlite-wal");

        let writer = Connection::open(&path).unwrap();
        writer.pragma_update(None, "journal_mode", "WAL").unwrap();
        writer.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        writer
            .execute_batch("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
        assert_eq!(
            busy_timeout_ms(&writer),
            5_000,
            "rusqlite default busy_timeout is 5000 ms"
        );

        // 1. Busy reader blocking TRUNCATE: returns Ok(()) and restores busy_timeout to 5000 ms.
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN;").unwrap();
        let _: i64 = reader
            .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
            .unwrap();
        writer
            .execute("INSERT INTO t (k, v) VALUES (1, 'busy-case')", [])
            .unwrap();
        assert!(std::fs::metadata(&wal).unwrap().len() > 0);
        best_effort_checkpoint_truncate(&writer, &path).unwrap();
        assert_eq!(
            busy_timeout_ms(&writer),
            5_000,
            "busy_timeout must be restored to 5000 ms after busy checkpoint"
        );
        reader.execute_batch("COMMIT;").unwrap();
        drop(reader);

        // 2. Clean TRUNCATE once reader releases snapshot: WAL shrinks to 0 bytes and timeout stays 5000 ms.
        best_effort_checkpoint_truncate(&writer, &path).unwrap();
        assert_eq!(std::fs::metadata(&wal).map_or(0, |m| m.len()), 0);
        assert_eq!(busy_timeout_ms(&writer), 5_000);

        // 3. Non-busy error (e.g. non-WAL rollback mode returns (-1,-1) or read-only connection
        //    returns SQLITE_READONLY): MUST propagate Err instead of swallowing, and still restore
        //    busy_timeout to 5000 ms.
        writer
            .execute("INSERT INTO t (k, v) VALUES (2, 'ro-err')", [])
            .unwrap();
        let ro =
            Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        assert_eq!(busy_timeout_ms(&ro), 5_000);
        let err = best_effort_checkpoint_truncate(&ro, &path).unwrap_err();
        assert!(
            !err.to_string().is_empty(),
            "non-busy checkpoint error must propagate"
        );
        assert_eq!(
            busy_timeout_ms(&ro),
            5_000,
            "busy_timeout must be restored even when checkpoint returns a non-busy error"
        );
        drop(ro);
        drop(writer);
    }

    #[tokio::test]
    async fn flush_on_shutdown_syncs_meta_and_flushes_raft_when_meta_checkpoint_fails() {
        let dir = tempfile::tempdir().unwrap();
        let meta_path = dir.path().join("meta.sqlite");
        let raft_path = dir.path().join("raft.sqlite");
        let raft_wal = dir.path().join("raft.sqlite-wal");

        // Create a real WAL-mode meta.sqlite with an uncheckpointed WAL, then
        // attach a read-only handle so meta's shutdown checkpoint fails with
        // SQLITE_READONLY while sync_db_and_wal on meta still succeeds.
        let meta_writer = Connection::open(&meta_path).unwrap();
        meta_writer
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        meta_writer
            .pragma_update(None, "wal_autocheckpoint", 0)
            .unwrap();
        meta_writer
            .execute_batch("CREATE TABLE t (k INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
            .unwrap();
        let meta_ro =
            Connection::open_with_flags(&meta_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        let meta_sync_fd = Arc::new(std::fs::File::open(&meta_path).unwrap());

        // Create a real WAL-mode raft.sqlite with a learner MemLog entry
        // waiting to be flushed during shutdown.
        let raft_conn = Connection::open(&raft_path).unwrap();
        raft_conn
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        raft_conn
            .pragma_update(None, "wal_autocheckpoint", 0)
            .unwrap();
        raft_conn
            .execute_batch(
                "CREATE TABLE log (idx INTEGER PRIMARY KEY, entry BLOB NOT NULL);
                 CREATE TABLE state (k TEXT PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;",
            )
            .unwrap();
        let raft_sync_fd = Arc::new(std::fs::File::open(&raft_path).unwrap());

        let role = RoleState::new_with_interval(nest_types::NodeId(4), Duration::from_secs(3600));
        let meta_ckpt =
            crate::checkpoint::start_with_fatal(&meta_path, Duration::from_secs(3600), None);
        let raft_ckpt =
            crate::checkpoint::start_with_fatal(&raft_path, Duration::from_secs(3600), None);
        meta_ckpt.set_paused();
        raft_ckpt.set_paused();
        role.attach_meta(MetaDb {
            db: Arc::new(Mutex::new(meta_ro)),
            sync_fd: meta_sync_fd,
            path: meta_path.clone(),
            ckpt: meta_ckpt.clone(),
        });
        let vote = Vote::new_committed(1, 1);
        let log_id = LogId::new(*vote.leader_id(), 1);
        let mem = Arc::new(Mutex::new(MemLog {
            active: true,
            vote: Some(vote),
            committed: Some(log_id),
            last_purged: None,
            disk_valid_end: 1,
            entries: BTreeMap::from([(1, Entry::new_blank(log_id))]),
        }));
        role.attach_log(LogDb {
            db: Arc::new(Mutex::new(raft_conn)),
            sync_fd: raft_sync_fd,
            path: raft_path.clone(),
            ckpt: raft_ckpt.clone(),
            mem: mem.clone(),
            durable_log: Arc::new(AtomicBool::new(false)),
            durable_requested: Arc::new(AtomicBool::new(false)),
        });
        role.record_meta_applied(7);

        let hook = HookGuard::register(dir.path());
        let err = role
            .flush_on_shutdown()
            .await
            .expect_err("meta checkpoint error must still be returned");
        assert!(
            !err.to_string().is_empty(),
            "expected non-empty error from meta checkpoint failure"
        );
        assert_eq!(
            role.local_durable_meta_index(),
            0,
            "failed meta checkpoint must not advance local_durable_meta"
        );

        let events = hook.events();
        let first_meta_sync = events
            .iter()
            .position(|e| e.db == DbKind::Meta && e.kind == EventKind::Fsync(FsyncKind::SyncWal))
            .unwrap_or_else(|| panic!("expected meta sync_db_and_wal event in {events:?}"));
        let first_raft_op = events
            .iter()
            .position(|e| e.db == DbKind::Raft)
            .unwrap_or_else(|| panic!("expected raft flush event in {events:?}"));
        let has_raft_sync = events
            .iter()
            .any(|e| e.db == DbKind::Raft && e.kind == EventKind::Fsync(FsyncKind::SyncWal));
        assert!(
            first_meta_sync < first_raft_op && has_raft_sync,
            "meta sync must run before raft flush/sync even on meta checkpoint error: {events:?}"
        );

        // Verify the learner's buffered Raft entry actually flushed to disk and
        // its WAL was truncated to 0 bytes.
        let verify_raft = Connection::open(&raft_path).unwrap();
        let count: i64 = verify_raft
            .query_row("SELECT count(*) FROM log WHERE idx = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 1, "buffered learner Raft entry must be persisted");
        assert_eq!(std::fs::metadata(&raft_wal).map_or(0, |m| m.len()), 0);

        role.stop_checkpointers();
        drop(verify_raft);
        drop(meta_writer);
    }

    #[tokio::test]
    async fn flush_on_shutdown_returns_first_error_when_both_checkpoints_fail() {
        let dir = tempfile::tempdir().unwrap();
        let meta_path = dir.path().join("meta.sqlite");
        let raft_path = dir.path().join("raft.sqlite");

        // Rollback-mode meta.sqlite causes best_effort_checkpoint_truncate to
        // return (-1, -1) with an error message naming `meta.sqlite`.
        let meta_conn = Connection::open(&meta_path).unwrap();
        meta_conn
            .execute_batch("CREATE TABLE t (k INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
            .unwrap();
        let meta_sync_fd = Arc::new(std::fs::File::open(&meta_path).unwrap());

        // WAL-mode raft.sqlite opened read-only causes raft's checkpoint to
        // fail with SQLITE_READONLY (a distinct second error).
        let raft_writer = Connection::open(&raft_path).unwrap();
        raft_writer
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        raft_writer
            .pragma_update(None, "wal_autocheckpoint", 0)
            .unwrap();
        raft_writer
            .execute_batch(
                "CREATE TABLE log (idx INTEGER PRIMARY KEY); INSERT INTO log VALUES (1);",
            )
            .unwrap();
        let raft_ro =
            Connection::open_with_flags(&raft_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        let raft_sync_fd = Arc::new(std::fs::File::open(&raft_path).unwrap());

        let role = RoleState::new_with_interval(nest_types::NodeId(1), Duration::from_secs(3600));
        let meta_ckpt =
            crate::checkpoint::start_with_fatal(&meta_path, Duration::from_secs(3600), None);
        let raft_ckpt =
            crate::checkpoint::start_with_fatal(&raft_path, Duration::from_secs(3600), None);
        meta_ckpt.set_paused();
        raft_ckpt.set_paused();
        role.attach_meta(MetaDb {
            db: Arc::new(Mutex::new(meta_conn)),
            sync_fd: meta_sync_fd,
            path: meta_path.clone(),
            ckpt: meta_ckpt,
        });
        role.attach_log(LogDb {
            db: Arc::new(Mutex::new(raft_ro)),
            sync_fd: raft_sync_fd,
            path: raft_path.clone(),
            ckpt: raft_ckpt,
            mem: Arc::new(Mutex::new(MemLog::default())),
            durable_log: Arc::new(AtomicBool::new(false)),
            durable_requested: Arc::new(AtomicBool::new(false)),
        });

        let hook = HookGuard::register(dir.path());
        let err = role
            .flush_on_shutdown()
            .await
            .expect_err("expected first (meta) checkpoint error");
        assert!(
            err.to_string().contains("meta.sqlite"),
            "flush_on_shutdown must return the first error (meta), got: {err}"
        );

        let events = hook.events();
        let meta_sync = events
            .iter()
            .position(|e| e.db == DbKind::Meta && e.kind == EventKind::Fsync(FsyncKind::SyncWal))
            .unwrap_or_else(|| panic!("expected meta sync in {events:?}"));
        let raft_sync = events
            .iter()
            .position(|e| e.db == DbKind::Raft && e.kind == EventKind::Fsync(FsyncKind::SyncWal))
            .unwrap_or_else(|| panic!("expected raft sync in {events:?}"));
        assert!(
            meta_sync < raft_sync,
            "meta sync must precede raft sync when both checkpoints fail: {events:?}"
        );

        role.stop_checkpointers();
        drop(raft_writer);
    }

    /// Verify `#1433` + `#1680` shutdown interaction on a voter in durable-log
    /// (`synchronous=FULL`) mode:
    /// 1. Injected shutdown sync failure on `meta.sqlite` fails closed before
    ///    touching `raft.sqlite` (preserving `meta`-before-`raft` and leaving
    ///    `local_durable_meta_index` unadvanced).
    /// 2. Injected shutdown sync failure on `raft.sqlite` alone still finishes
    ///    `meta.sqlite` truncate+sync, then returns `Err` on `raft.sqlite`.
    /// 3. Clean `flush_on_shutdown()` truncates BOTH `meta.sqlite-wal` and
    ///    `raft.sqlite-wal` to 0 bytes (`#1680`), syncs `meta` before `raft`,
    ///    advances `local_durable_meta_index`, and preserves `durable_log = true`
    ///    on disk (`#1433`).
    #[tokio::test]
    async fn flush_on_shutdown_truncates_durable_log_voter_and_honors_shutdown_sync_fail_hook() {
        let dir = tempfile::tempdir().unwrap();
        let meta_dir = dir.path().join("meta");
        let raft_dir = dir.path().join("raft");
        std::fs::create_dir_all(&meta_dir).unwrap();
        std::fs::create_dir_all(&raft_dir).unwrap();
        let meta_path = meta_dir.join("meta.sqlite");
        let meta_wal = meta_dir.join("meta.sqlite-wal");
        let raft_path = raft_dir.join("raft.sqlite");
        let raft_wal = raft_dir.join("raft.sqlite-wal");

        let meta_conn = Connection::open(&meta_path).unwrap();
        meta_conn
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        meta_conn
            .pragma_update(None, "wal_autocheckpoint", 0)
            .unwrap();
        meta_conn
            .execute_batch("CREATE TABLE t (k INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
            .unwrap();
        let meta_sync_fd = Arc::new(std::fs::File::open(&meta_path).unwrap());

        let raft_conn = Connection::open(&raft_path).unwrap();
        raft_conn
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        raft_conn
            .pragma_update(None, "synchronous", "FULL")
            .unwrap();
        raft_conn
            .pragma_update(None, "wal_autocheckpoint", 0)
            .unwrap();
        raft_conn
            .execute_batch(
                "CREATE TABLE log (idx INTEGER PRIMARY KEY, entry BLOB NOT NULL);
                 CREATE TABLE state (k TEXT PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;",
            )
            .unwrap();
        put_state(&raft_conn, "durable_log", &true).unwrap();
        let raft_sync_fd = Arc::new(std::fs::File::open(&raft_path).unwrap());

        assert!(std::fs::metadata(&meta_wal).unwrap().len() > 0);
        assert!(std::fs::metadata(&raft_wal).unwrap().len() > 0);

        let role = RoleState::new_with_interval(nest_types::NodeId(1), Duration::from_secs(3600));
        let meta_ckpt =
            crate::checkpoint::start_with_fatal(&meta_path, Duration::from_secs(3600), None);
        let raft_ckpt =
            crate::checkpoint::start_with_fatal(&raft_path, Duration::from_secs(3600), None);
        meta_ckpt.set_paused();
        raft_ckpt.set_paused();
        role.attach_meta(MetaDb {
            db: Arc::new(Mutex::new(meta_conn)),
            sync_fd: meta_sync_fd,
            path: meta_path.clone(),
            ckpt: meta_ckpt,
        });
        role.attach_log(LogDb {
            db: Arc::new(Mutex::new(raft_conn)),
            sync_fd: raft_sync_fd,
            path: raft_path.clone(),
            ckpt: raft_ckpt,
            mem: Arc::new(Mutex::new(MemLog::default())),
            durable_log: Arc::new(AtomicBool::new(true)),
            durable_requested: Arc::new(AtomicBool::new(true)),
        });
        role.record_meta_applied(11);

        // 1. Fail shutdown sync on meta.sqlite: must fail before touching raft.sqlite.
        let meta_hook = HookGuard::register(&meta_dir);
        let raft_hook = HookGuard::register(&raft_dir);
        meta_hook.set_shutdown_sync_fail(true);
        let err = role
            .flush_on_shutdown()
            .await
            .expect_err("injected meta shutdown sync failure must propagate");
        assert!(err.to_string().contains("injected shutdown sync EIO"));
        assert_eq!(role.local_durable_meta_index(), 0);
        assert!(
            raft_hook.events().is_empty(),
            "meta shutdown sync failure must short-circuit before raft.sqlite: {:?}",
            raft_hook.events()
        );
        assert!(std::fs::metadata(&meta_wal).unwrap().len() > 0);
        assert!(std::fs::metadata(&raft_wal).unwrap().len() > 0);

        // 2. Fail shutdown sync on raft.sqlite only: meta flushes, raft fails.
        meta_hook.set_shutdown_sync_fail(false);
        raft_hook.set_shutdown_sync_fail(true);
        let err = role
            .flush_on_shutdown()
            .await
            .expect_err("injected raft shutdown sync failure must propagate");
        assert!(err.to_string().contains("injected shutdown sync EIO"));
        assert_eq!(role.local_durable_meta_index(), 11);
        assert_eq!(std::fs::metadata(&meta_wal).map_or(0, |m| m.len()), 0);
        assert!(std::fs::metadata(&raft_wal).unwrap().len() > 0);

        // 3. Clean shutdown flush truncates BOTH WALs and preserves durable_log = true.
        raft_hook.set_shutdown_sync_fail(false);
        let all_hook = HookGuard::register(dir.path());
        role.flush_on_shutdown()
            .await
            .expect("clean durable-log voter shutdown flush must succeed");
        assert_eq!(std::fs::metadata(&meta_wal).map_or(0, |m| m.len()), 0);
        assert_eq!(std::fs::metadata(&raft_wal).map_or(0, |m| m.len()), 0);
        let events = all_hook.events();
        let meta_sync = events
            .iter()
            .position(|e| e.db == DbKind::Meta && e.kind == EventKind::Fsync(FsyncKind::SyncWal))
            .unwrap_or_else(|| panic!("expected meta sync in {events:?}"));
        let raft_sync = events
            .iter()
            .position(|e| e.db == DbKind::Raft && e.kind == EventKind::Fsync(FsyncKind::SyncWal))
            .unwrap_or_else(|| panic!("expected raft sync in {events:?}"));
        assert!(
            meta_sync < raft_sync,
            "meta must sync before raft: {events:?}"
        );
        assert!(
            crate::log_store::LogStore::is_durable_log_on_disk(&raft_path).unwrap(),
            "durable_log = true must survive clean shutdown WAL truncation"
        );

        role.stop_checkpointers();
    }
}
