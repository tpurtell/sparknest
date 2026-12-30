//! Raft log in `raft.sqlite` (openraft 0.10, ADR-026).
//!
//! Voters run WAL mode with `synchronous=NORMAL`: an append is readable and
//! reported complete as soon as its transaction commits, without an fsync.
//! Durability comes from our checkpoint thread (30 s by default, configurable
//! live via `wal-checkpoint-secs`, with an active-WAL size backstop), from
//! [`LogStore::sync`] (the barrier behind an application's fsync), and from
//! votes, which are always fsynced: a host that forgot a vote could vote
//! twice in one term. The commit index is stored with the same relaxed
//! durability; openraft allows it to lag.
//!
//! Confirmed non-voting learners (#1460) keep their Raft log in an in-memory
//! overlay (`MemLog`) so local disk stalls cannot freeze `RaftCore` heartbeats
//! or replication. Any promotion to voter (or incoming non-committed vote)
//! synchronously flushes and fsyncs all buffered state to `raft.sqlite` before
//! acknowledging the RPC.

use crate::durability::{LogDb, MemLog, RoleState, is_voter_in};
use crate::{Entry, LogId, RAFT_FORMAT, TypeConfig, Vote};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::{EntryPayload, OptionalSend};
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

#[derive(Clone)]
pub struct LogStore {
    node: nest_types::NodeId,
    pub purged_next: Arc<AtomicU64>,
    pub(crate) log_tail: Arc<Mutex<Option<LogId>>>,
    durable_log: Arc<AtomicBool>,
    durable_requested: Arc<AtomicBool>,
    repair_pending: Arc<AtomicBool>,
    repair_floor: Arc<Mutex<Option<LogId>>>,
    db: Arc<Mutex<Connection>>,
    sync_fd: Arc<std::fs::File>,
    path: PathBuf,
    #[allow(dead_code)]
    ckpt: crate::checkpoint::Checkpointer,
    mem: Arc<Mutex<MemLog>>,
    role: Arc<RoleState>,
}

fn sql(e: rusqlite::Error) -> io::Error {
    io::Error::other(e)
}

/// A decoding failure surfaces as a storage error (never a panic): the
/// node stops with a clear message instead of crashing mid-apply.
fn dec<T: serde::de::DeserializeOwned>(b: &[u8]) -> rusqlite::Result<T> {
    postcard::from_bytes(b).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, Box::new(e))
    })
}

fn enc<T: serde::Serialize>(v: &T) -> Vec<u8> {
    postcard::to_stdvec(v).expect("raft types always encode")
}

/// What `raft.sqlite` holds, as seen before opening it for Raft.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Found {
    /// No Raft state yet.
    Empty,
    /// This build's format.
    Current,
    /// Another format (an older or newer build wrote it).
    Other(u32),
}

impl LogStore {
    /// Inspect `raft.sqlite` without changing it.
    pub fn probe(path: &Path, node: nest_types::NodeId) -> rusqlite::Result<Found> {
        let Some(c) = nest_meta::schema::open_existing(path)? else {
            return Ok(Found::Empty);
        };
        let has_tables: bool = c.query_row(
            "SELECT count(*) = 2 FROM sqlite_master WHERE type = 'table' AND name IN ('log', 'state')",
            [],
            |r| r.get(0),
        )?;
        if !has_tables {
            return Ok(Found::Empty);
        }
        // Format 1 (openraft 0.9) stored it under "format".
        let v2: Option<u32> = Self::get_state(&c, "raft_format")?;
        let v1: Option<u32> = Self::get_state(&c, "format")?;
        let has_state: bool = c.query_row(
            "SELECT EXISTS (SELECT 1 FROM log) OR EXISTS (SELECT 1 FROM state)",
            [],
            |r| r.get(0),
        )?;
        Ok(match (v2, v1) {
            (Some(v), _) if v == RAFT_FORMAT => {
                // Before recovery can select this host as a seed, check even
                // entries older than last_applied. Purged history is unavailable.
                let mut expected = Self::get_state::<LogId>(&c, "last_purged")?
                    .map_or(0, |id| id.index.saturating_add(1));
                let mut stmt = c.prepare("SELECT idx FROM log ORDER BY idx")?;
                let mut rows = stmt.query([])?;
                while let Some(row) = rows.next()? {
                    let index = row.get::<_, i64>(0)? as u64;
                    if index != expected {
                        return Err(crate::local_gap(
                            node,
                            format!("Raft log gap: expected {expected}, got {index}"),
                        ));
                    }
                    expected += 1;
                }
                Found::Current
            }
            (Some(v), _) => Found::Other(v),
            (None, Some(v)) => Found::Other(v),
            (None, None) if !has_state => Found::Empty,
            (None, None) => Found::Other(0),
        })
    }

    fn last_log_id_conn(c: &Connection) -> rusqlite::Result<Option<LogId>> {
        let last: Option<Vec<u8>> = c
            .query_row("SELECT entry FROM log ORDER BY idx DESC LIMIT 1", [], |r| {
                r.get(0)
            })
            .optional()?;
        match last {
            Some(b) => Ok(Some(dec::<Entry>(&b)?.log_id)),
            None => Self::get_state::<LogId>(c, "last_purged"),
        }
    }

    /// The full OpenRaft [`LogId`] (`(term, node_id, index)`) of the last log
    /// entry (or `last_purged` if the log is empty) in an existing
    /// `raft.sqlite` of [`RAFT_FORMAT`]. Returns `None` if no Raft log entry
    /// or purge record has been stored yet (e.g. a wiped or freshly opened
    /// database before any cluster state arrived).
    pub fn last_log_id(path: &Path) -> rusqlite::Result<Option<LogId>> {
        let Some(c) = nest_meta::schema::open_existing(path)? else {
            return Ok(None);
        };
        let has_tables: bool = c.query_row(
            "SELECT count(*) = 2 FROM sqlite_master WHERE type = 'table' AND name IN ('log', 'state')",
            [],
            |r| r.get(0),
        )?;
        if !has_tables {
            return Ok(None);
        }
        Self::last_log_id_conn(&c)
    }

    /// Whether `raft.sqlite` on disk records that every acknowledged Raft log
    /// append before shutdown/power loss was fsynced (`synchronous=FULL`) AND
    /// no dirty-rejoin repair is pending, proving zero un-fsynced WAL rollback
    /// (#1433 / Review #5394).
    pub fn is_durable_log_on_disk(path: &Path) -> rusqlite::Result<bool> {
        let Some(c) = nest_meta::schema::open_existing(path)? else {
            return Ok(false);
        };
        let has_state: bool = c.query_row(
            "SELECT count(*) = 1 FROM sqlite_master WHERE type = 'table' AND name = 'state'",
            [],
            |r| r.get(0),
        )?;
        if !has_state {
            return Ok(false);
        }
        let durable = Self::get_state::<bool>(&c, "durable_log")?.unwrap_or(false);
        let repair_pending = Self::get_state::<bool>(&c, "repair_pending")?.unwrap_or(false);
        let repair_floor: Option<LogId> =
            Self::get_state::<Option<LogId>>(&c, "repair_floor")?.flatten();
        Ok(durable && !repair_pending && repair_floor.is_none())
    }

    /// Durable dirty-rejoin repair state `(repair_pending, repair_floor)`
    /// persisted in `raft.sqlite` under `PRAGMA synchronous = FULL` (#1433 /
    /// Review #5394).
    pub fn repair_state_on_disk(path: &Path) -> rusqlite::Result<(bool, Option<LogId>)> {
        let Some(c) = nest_meta::schema::open_existing(path)? else {
            return Ok((false, None));
        };
        let has_state: bool = c.query_row(
            "SELECT count(*) = 1 FROM sqlite_master WHERE type = 'table' AND name = 'state'",
            [],
            |r| r.get(0),
        )?;
        if !has_state {
            return Ok((false, None));
        }
        let repair_pending = Self::get_state::<bool>(&c, "repair_pending")?.unwrap_or(false);
        let repair_floor = Self::get_state::<Option<LogId>>(&c, "repair_floor")?.flatten();
        Ok((repair_pending || repair_floor.is_some(), repair_floor))
    }

    /// The fsynced Raft [`Vote`] (`save_vote`, always written under
    /// `PRAGMA synchronous = FULL`, ADR-026) persisted in `raft.sqlite`, if any.
    pub fn saved_vote(path: &Path) -> rusqlite::Result<Option<Vote>> {
        let Some(c) = nest_meta::schema::open_existing(path)? else {
            return Ok(None);
        };
        let has_state: bool = c.query_row(
            "SELECT count(*) = 1 FROM sqlite_master WHERE type = 'table' AND name = 'state'",
            [],
            |r| r.get(0),
        )?;
        if !has_state {
            return Ok(None);
        }
        Self::get_state::<Vote>(&c, "vote")
    }

    pub fn open(path: &Path, node: nest_types::NodeId) -> rusqlite::Result<Self> {
        Self::open_with_role(
            path,
            node,
            crate::checkpoint::INTERVAL,
            RoleState::new(node),
        )
    }

    pub(crate) fn open_with_role(
        path: &Path,
        node: nest_types::NodeId,
        interval: std::time::Duration,
        role: Arc<RoleState>,
    ) -> rusqlite::Result<Self> {
        match Self::probe(path, node)? {
            Found::Empty | Found::Current => {}
            Found::Other(v) => {
                return Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_MISMATCH),
                    Some(format!(
                        "{} holds Raft format {v} but this build uses {RAFT_FORMAT}",
                        path.display()
                    )),
                ));
            }
        }
        // Declare `sync_fd` before `c` so even on an early `?` error return,
        // `c` drops first and closes its SQLite connection before `sync_fd`.
        let sync_fd;
        let c = Connection::open(path)?;
        sync_fd = Arc::new(std::fs::File::open(path).map_err(|e| {
            rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!("opening sync fd for {}: {e}", path.display())),
            )
        })?);
        c.pragma_update(None, "journal_mode", "WAL")?;
        c.pragma_update(None, "synchronous", "NORMAL")?;
        c.pragma_update(None, "wal_autocheckpoint", 0)?;
        c.pragma_update(None, "journal_size_limit", crate::checkpoint::WAL_LIMIT)?;
        c.execute_batch(
            "CREATE TABLE IF NOT EXISTS log (idx INTEGER PRIMARY KEY, entry BLOB NOT NULL);
             CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;",
        )?;
        if Self::get_state::<u32>(&c, "raft_format")?.is_none() {
            Self::put_state(&c, "raft_format", &RAFT_FORMAT)?;
        }
        let initial_repair_floor = Self::get_state::<Option<LogId>>(&c, "repair_floor")?.flatten();
        let initial_repair_pending = Self::get_state::<bool>(&c, "repair_pending")?
            .unwrap_or(false)
            || initial_repair_floor.is_some();
        let initial_durable =
            !initial_repair_pending && Self::get_state::<bool>(&c, "durable_log")?.unwrap_or(false);
        if initial_durable {
            c.pragma_update(None, "synchronous", "FULL")?;
        }
        let next =
            Self::get_state::<LogId>(&c, "last_purged")?.map_or(0, |id| id.index.saturating_add(1));
        let initial_tail = Self::last_log_id_conn(&c)?;
        let ckpt = crate::checkpoint::start_with_fatal(path, interval, Some(role.fatal_callback()));
        let db = Arc::new(Mutex::new(c));
        let mem = Arc::new(Mutex::new(MemLog::default()));
        let durable_log = Arc::new(AtomicBool::new(initial_durable));
        let durable_requested = Arc::new(AtomicBool::new(initial_durable));
        let repair_pending = Arc::new(AtomicBool::new(initial_repair_pending));
        let repair_floor = Arc::new(Mutex::new(initial_repair_floor));
        role.attach_log(LogDb {
            db: db.clone(),
            sync_fd: sync_fd.clone(),
            path: path.to_path_buf(),
            ckpt: ckpt.clone(),
            mem: mem.clone(),
            durable_log: durable_log.clone(),
            durable_requested: durable_requested.clone(),
        });
        Ok(LogStore {
            node,
            purged_next: Arc::new(AtomicU64::new(next)),
            log_tail: Arc::new(Mutex::new(initial_tail)),
            durable_log,
            durable_requested,
            repair_pending,
            repair_floor,
            db,
            sync_fd,
            path: path.to_path_buf(),
            ckpt,
            mem,
            role,
        })
    }

    /// Whether voter Raft log appends on this store are currently fsynced
    /// (`synchronous=FULL`) with durable on-disk proof (`durable_log = true`).
    pub fn is_durable_log(&self) -> bool {
        self.durable_log.load(Ordering::Acquire) && !self.repair_pending.load(Ordering::Acquire)
    }

    /// Whether this voter entered dirty rejoin and has not yet completed
    /// catch-up + WAL fsync through its repair frontier (#1433 / Review #5394).
    pub fn is_repair_pending(&self) -> bool {
        self.repair_pending.load(Ordering::Acquire)
    }

    /// The persisted dirty-rejoin repair floor, if any (#1433 / Review #5394).
    pub fn persisted_repair_floor(&self) -> Option<LogId> {
        *self.repair_floor.lock()
    }

    /// Durably record that this dirty voter is repairing its Raft log (and
    /// merge any required `floor` monotonically) under `PRAGMA synchronous =
    /// FULL` BEFORE `Raft::new` starts, clearing any `durable_log` flag so a
    /// subsequent crash before catch-up completes can never falsely certify an
    /// incomplete WAL (#1433 / Review #5394).
    pub async fn begin_dirty_repair(&self, floor: Option<LogId>) -> io::Result<Option<LogId>> {
        let _guard = self.role.transition.read().await;
        if self.role.is_learner() {
            return Ok(None);
        }
        let durable_log = self.durable_log.clone();
        let durable_requested = self.durable_requested.clone();
        let repair_pending = self.repair_pending.clone();
        let repair_floor = self.repair_floor.clone();
        self.blocking(move |c| {
            let effective = match (*repair_floor.lock(), floor) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
            c.pragma_update(None, "synchronous", "FULL")?;
            let tx = c.transaction()?;
            Self::put_state(&tx, "durable_log", &false)?;
            Self::put_state(&tx, "repair_pending", &true)?;
            Self::put_state(&tx, "repair_floor", &effective)?;
            tx.commit()?;
            durable_log.store(false, Ordering::Release);
            repair_pending.store(true, Ordering::Release);
            *repair_floor.lock() = effective;
            if !durable_requested.load(Ordering::Acquire) {
                c.pragma_update(None, "synchronous", "NORMAL")?;
            }
            Ok(effective)
        })
        .await
    }

    /// Fsync the Raft WAL up through `floor` under `synchronous = FULL` and
    /// clear the persisted `repair_floor` once local state has caught up to
    /// `floor` (leaving `repair_pending = true` until full recovery catch-up
    /// finishes, #1433 / Review #5394).
    pub async fn clear_repair_floor(&self, floor: LogId) -> io::Result<()> {
        let _guard = self.role.transition.read().await;
        if self.role.is_learner() {
            return Ok(());
        }
        let path = self.path.clone();
        let sync_fd = self.sync_fd.clone();
        let durable_log = self.durable_log.clone();
        let durable_requested = self.durable_requested.clone();
        let repair_floor = self.repair_floor.clone();
        self.blocking(move |c| {
            let cur = *repair_floor.lock();
            if cur.is_some_and(|f| f > floor) {
                return Ok(());
            }
            c.pragma_update(None, "synchronous", "FULL")?;
            crate::durability::sync_durable_log(&path, &sync_fd).map_err(|e| {
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_FSYNC),
                    Some(e.to_string()),
                )
            })?;
            Self::put_state(c, "repair_floor", &None::<LogId>)?;
            *repair_floor.lock() = None;
            if !durable_log.load(Ordering::Acquire) && !durable_requested.load(Ordering::Acquire) {
                c.pragma_update(None, "synchronous", "NORMAL")?;
            }
            Ok(())
        })
        .await
    }

    /// Complete dirty-rejoin Raft repair after leader read-barrier catch-up:
    /// fsync the entire repaired WAL under `PRAGMA synchronous = FULL`, clear
    /// `repair_pending` and `repair_floor`, and (if the leader has requested
    /// `durable_log`) certify `durable_log = true` atomically (#1433 / Review
    /// #5394).
    pub async fn complete_repair(&self) -> io::Result<()> {
        let _guard = self.role.transition.read().await;
        if self.role.is_learner() {
            return Ok(());
        }
        if !self.repair_pending.load(Ordering::Acquire) && self.repair_floor.lock().is_none() {
            return Ok(());
        }
        let path = self.path.clone();
        let sync_fd = self.sync_fd.clone();
        let durable_log = self.durable_log.clone();
        let durable_requested = self.durable_requested.clone();
        let repair_pending = self.repair_pending.clone();
        let repair_floor = self.repair_floor.clone();
        self.blocking(move |c| {
            c.pragma_update(None, "synchronous", "FULL")?;
            crate::durability::sync_durable_log(&path, &sync_fd).map_err(|e| {
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_FSYNC),
                    Some(e.to_string()),
                )
            })?;
            let certify = durable_requested.load(Ordering::Acquire);
            let tx = c.transaction()?;
            Self::put_state(&tx, "repair_floor", &None::<LogId>)?;
            Self::put_state(&tx, "repair_pending", &false)?;
            Self::put_state(&tx, "durable_log", &certify)?;
            tx.commit()?;
            *repair_floor.lock() = None;
            repair_pending.store(false, Ordering::Release);
            durable_log.store(certify, Ordering::Release);
            if !certify {
                c.pragma_update(None, "synchronous", "NORMAL")?;
            }
            Ok(())
        })
        .await
    }

    /// Switch voter `raft.sqlite` between relaxed ADR-026 durability
    /// (`synchronous=NORMAL`, `durable_log = false`) and crash-safe durable
    /// Raft log appends (`synchronous=FULL`, `durable_log = true`, #1433).
    ///
    /// Ordering invariants (all under `db.lock()`):
    /// - While `repair_pending` is true (a dirty relaxed-mode returnee has not
    ///   yet completed catch-up), `enabled == true` records the request and
    ///   enables `synchronous=FULL` for incoming catch-up appends, but REFUSES
    ///   to persist `durable_log = true` (returning an error so the leader
    ///   retries) until [`Self::complete_repair`] proves the full WAL is caught
    ///   up and fsynced (Review #5394 [BLOCKER] #2).
    /// - Entering `enabled == true` (when not repairing): fsync the existing
    ///   WAL (`sync_wal`) and persist `durable_log = true` under
    ///   `synchronous=FULL`, then keep `synchronous=FULL` for all subsequent
    ///   voter appends. Thus a disk with `durable_log == true` after power loss
    ///   has suffered zero Raft log rollback (both before and after the
    ///   transition).
    /// - Leaving `enabled == false`: persist `durable_log = false` under
    ///   `synchronous=FULL` BEFORE lowering SQLite back to `synchronous=NORMAL`
    ///   so any subsequent relaxed append can never appear beside
    ///   `durable_log == true`.
    /// - Non-voting learners (`Mode::Learner`, #1460) never touch disk here.
    pub async fn set_durable_log(&self, enabled: bool) -> io::Result<()> {
        let _guard = self.role.transition.read().await;
        if self.role.is_learner() {
            return Ok(());
        }
        let path = self.path.clone();
        let sync_fd = self.sync_fd.clone();
        let durable_log = self.durable_log.clone();
        let durable_requested = self.durable_requested.clone();
        let repair_pending = self.repair_pending.clone();
        self.blocking(move |c| {
            durable_requested.store(enabled, Ordering::Release);
            if enabled {
                c.pragma_update(None, "synchronous", "FULL")?;
                if repair_pending.load(Ordering::Acquire) {
                    return Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                        Some("recovery repair pending; deferring durable_log certification".into()),
                    ));
                }
                if durable_log.load(Ordering::Acquire) {
                    return Ok(());
                }
                crate::durability::sync_durable_log(&path, &sync_fd).map_err(|e| {
                    rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_FSYNC),
                        Some(e.to_string()),
                    )
                })?;
                Self::put_state(c, "durable_log", &true)?;
                durable_log.store(true, Ordering::Release);
            } else {
                if durable_log.load(Ordering::Acquire) {
                    c.pragma_update(None, "synchronous", "FULL")?;
                    Self::put_state(c, "durable_log", &false)?;
                    durable_log.store(false, Ordering::Release);
                }
                c.pragma_update(None, "synchronous", "NORMAL")?;
            }
            Ok(())
        })
        .await
    }

    /// Scan `raft.sqlite` entries strictly after `after_idx` for any
    /// membership entry that makes this node a voter. Called at startup before
    /// `Raft::new` so an uncommitted promotion survives a crash safely.
    pub(crate) fn max_voter_membership_after(
        &self,
        after_idx: u64,
    ) -> rusqlite::Result<Option<u64>> {
        let c = self.db.lock();
        let mut st = c.prepare_cached("SELECT idx, entry FROM log WHERE idx > ?1 ORDER BY idx")?;
        let mut rows = st.query(params![after_idx as i64])?;
        let mut max_voter = None;
        while let Some(row) = rows.next()? {
            let idx = row.get::<_, i64>(0)? as u64;
            let bytes: Vec<u8> = row.get(1)?;
            let entry: Entry = dec(&bytes)?;
            if let EntryPayload::Membership(m) = &entry.payload
                && is_voter_in(m, self.node)
            {
                max_voter = Some(idx);
            }
        }
        Ok(max_voter)
    }

    /// Whether `raft.sqlite` currently holds a persisted uncommitted vote
    /// (i.e. this node granted a candidate's vote request before stopping).
    pub(crate) fn has_uncommitted_vote(&self) -> rusqlite::Result<bool> {
        let c = self.db.lock();
        let vote: Option<Vote> = Self::get_state(&c, "vote")?;
        Ok(vote.is_some_and(|v| !v.is_committed()))
    }

    /// Reconcile a confirmed non-voting learner's stale on-disk `raft.sqlite`
    /// with `meta.sqlite`'s `last_applied` after an ungraceful stop (where the
    /// learner's in-memory `MemLog` tail was not flushed).
    ///
    /// Returns `true` if `raft.sqlite` was reset to `last_purged = committed = applied`.
    pub(crate) fn reconcile_learner_with_applied(&self, applied: LogId) -> rusqlite::Result<bool> {
        let mut c = self.db.lock();
        let last_purged: Option<LogId> = Self::get_state(&c, "last_purged")?;
        let committed: Option<LogId> = Self::get_state::<Option<LogId>>(&c, "committed")?.flatten();
        let vote: Option<Vote> = Self::get_state(&c, "vote")?;
        let last: Option<Vec<u8>> = c
            .prepare_cached("SELECT entry FROM log ORDER BY idx DESC LIMIT 1")?
            .query_row([], |r| r.get(0))
            .optional()?;
        let last_log_id = match last {
            Some(b) => Some(dec::<Entry>(&b)?.log_id),
            None => last_purged,
        };
        let leader_id = applied.committed_leader_id();
        let min_vote = Vote::new_committed(leader_id.term, leader_id.node_id);
        let log_mismatch = if last_purged < Some(applied) {
            Self::log_id_at_conn(&c, applied.index)? != Some(applied)
        } else {
            false
        };
        let needs_reconcile = last_log_id < Some(applied)
            || last_purged > Some(applied)
            || committed < Some(applied)
            || vote.is_none_or(|v| v < min_vote)
            || log_mismatch;
        if !needs_reconcile {
            return Ok(false);
        }
        let tx = c.transaction()?;
        tx.execute("DELETE FROM log", [])?;
        Self::put_state(&tx, "last_purged", &applied)?;
        Self::put_state(&tx, "committed", &Some(applied))?;
        if vote.is_none_or(|v| v < min_vote) {
            Self::put_state(&tx, "vote", &min_vote)?;
        }
        tx.commit()?;
        self.purged_next
            .store(applied.index.saturating_add(1), Ordering::Release);
        *self.log_tail.lock() = Some(applied);
        Ok(true)
    }

    /// The commit index recorded by the previous run, if any. Entries up
    /// to it are re-applied at startup. After a power loss it may lag.
    pub fn persisted_committed(&self) -> rusqlite::Result<Option<u64>> {
        let c = self.db.lock();
        Ok(Self::get_state::<Option<LogId>>(&c, "committed")?
            .flatten()
            .map(|l| l.index()))
    }

    /// The last entry in the log, if any.
    pub fn last_index(&self) -> rusqlite::Result<Option<u64>> {
        {
            let m = self.mem.lock();
            if m.active {
                if let Some((&max_mem, _)) = m.entries.last_key_value() {
                    return Ok(Some(max_mem));
                }
                if m.disk_valid_end > m.last_purged_next() {
                    return Ok(Some(m.disk_valid_end - 1));
                }
                return Ok(None);
            }
        }
        let c = self.db.lock();
        c.query_row("SELECT max(idx) FROM log", [], |r| {
            r.get::<_, Option<i64>>(0)
        })
        .map(|v| v.map(|i| i as u64))
    }

    /// The id of the entry at `index`, if the log holds it.
    pub fn log_id_at(&self, index: u64) -> rusqlite::Result<Option<LogId>> {
        {
            let m = self.mem.lock();
            if m.active {
                if index < m.last_purged_next() {
                    return Ok(None);
                }
                if let Some(e) = m.entries.get(&index) {
                    return Ok(Some(e.log_id));
                }
                if index >= m.disk_valid_end {
                    return Ok(None);
                }
            }
        }
        let c = self.db.lock();
        Self::log_id_at_conn(&c, index)
    }

    fn log_id_at_conn(c: &Connection, index: u64) -> rusqlite::Result<Option<LogId>> {
        let b: Option<Vec<u8>> = c
            .prepare_cached("SELECT entry FROM log WHERE idx = ?1")?
            .query_row(params![index as i64], |r| r.get(0))
            .optional()?;
        Ok(b.map(|b| dec::<Entry>(&b)).transpose()?.map(|e| e.log_id))
    }

    /// Make every entry appended and applied so far durable (fsync
    /// `meta.sqlite` first, then `raft.sqlite`).
    pub async fn sync(&self) -> io::Result<()> {
        self.role.flush_for_sync().await
    }

    async fn blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || f(&mut db.lock()))
            .await
            .map_err(io::Error::other)?
            .map_err(sql)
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

    async fn strict_save_vote(&self, v: Vote) -> io::Result<()> {
        let durable = self.durable_log.clone();
        let durable_requested = self.durable_requested.clone();
        #[cfg(any(test, feature = "test-hooks"))]
        let path = self.path.clone();
        #[cfg(any(test, feature = "test-hooks"))]
        let pending = self.ckpt.wal_restart_pending();
        self.blocking(move |c| {
            // The one durable write: fsync this commit (and everything
            // before it in the WAL).
            #[cfg(any(test, feature = "test-hooks"))]
            {
                pending.store(false, Ordering::Release);
                crate::storage_hook::on_disk_write(&path);
                crate::storage_hook::on_fsync(&path, crate::storage_hook::FsyncKind::SaveVote);
            }
            c.pragma_update(None, "synchronous", "FULL")?;
            let r = Self::put_state(c, "vote", &v);
            if !durable.load(Ordering::Acquire) && !durable_requested.load(Ordering::Acquire) {
                c.pragma_update(None, "synchronous", "NORMAL")?;
            }
            r
        })
        .await
    }

    async fn strict_append(&self, entries: Vec<Entry>) -> io::Result<()> {
        let rows: Vec<(i64, Vec<u8>)> = entries
            .into_iter()
            .map(|e| (e.index() as i64, enc(&e)))
            .collect();
        #[cfg(any(test, feature = "test-hooks"))]
        let path = self.path.clone();
        #[cfg(any(test, feature = "test-hooks"))]
        let pending = self.ckpt.wal_restart_pending();
        self.blocking(move |c| {
            #[cfg(any(test, feature = "test-hooks"))]
            {
                crate::storage_hook::on_disk_write(&path);
                crate::storage_hook::maybe_wal_restart_fsync(c, &path, &pending);
            }
            let tx = c.transaction()?;
            {
                let mut st =
                    tx.prepare_cached("INSERT OR REPLACE INTO log (idx, entry) VALUES (?1, ?2)")?;
                for (i, b) in &rows {
                    st.execute(params![i, b])?;
                }
            }
            tx.commit()
        })
        .await
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<Entry>> {
        let _guard = self.role.transition.read().await;
        let start_u64 = match range.start_bound() {
            Bound::Included(s) => *s,
            Bound::Excluded(s) => s.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end_u64 = match range.end_bound() {
            Bound::Included(e) => e.saturating_add(1),
            Bound::Excluded(e) => *e,
            Bound::Unbounded => u64::MAX,
        };
        let mem_plan = {
            let m = self.mem.lock();
            if m.active {
                let lo = start_u64.max(m.last_purged_next());
                if lo >= end_u64 {
                    Some((None, Vec::new()))
                } else {
                    let disk_hi = end_u64.min(m.disk_valid_end);
                    let disk_range = (lo < disk_hi).then_some((lo, disk_hi));
                    let mem_lo = lo.max(disk_hi);
                    let mem_entries: Vec<Entry> = if mem_lo < end_u64 {
                        m.entries
                            .range(mem_lo..end_u64)
                            .map(|(_, e)| e.clone())
                            .collect()
                    } else {
                        Vec::new()
                    };
                    Some((disk_range, mem_entries))
                }
            } else {
                None
            }
        };
        if let Some((disk_range, mem_entries)) = mem_plan {
            let Some((lo, hi)) = disk_range else {
                return Ok(mem_entries);
            };
            let mut out = self
                .blocking(move |c| {
                    let mut st = c.prepare_cached(
                        "SELECT entry FROM log WHERE idx >= ?1 AND idx < ?2 ORDER BY idx",
                    )?;
                    let rows =
                        st.query_map(params![lo as i64, hi as i64], |r| r.get::<_, Vec<u8>>(0))?;
                    rows.map(|b| dec(&b?)).collect::<rusqlite::Result<Vec<_>>>()
                })
                .await?;
            out.extend(mem_entries);
            return Ok(out);
        }

        let start = start_u64.min(i64::MAX as u64) as i64;
        let end = end_u64.min(i64::MAX as u64) as i64;
        self.blocking(move |c| {
            let mut st = c.prepare_cached(
                "SELECT entry FROM log WHERE idx >= ?1 AND idx < ?2 ORDER BY idx",
            )?;
            let rows = st.query_map(params![start, end], |r| r.get::<_, Vec<u8>>(0))?;
            rows.map(|b| dec(&b?)).collect()
        })
        .await
    }

    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<Entry>> {
        let entries = self.try_get_log_entries(start..end).await?;
        // Check AFTER the read: a purge may win the database lock. Alpha.35
        // treats an empty read as a heartbeat; Network ends a stalled stream.
        if start < self.purged_next.load(Ordering::Acquire) {
            return Ok(Vec::new());
        }
        crate::check_sequence(start, &entries).map_err(io::Error::other)?;
        Ok(entries)
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        let _guard = self.role.transition.read().await;
        {
            let m = self.mem.lock();
            if m.active {
                return Ok(m.vote);
            }
        }
        self.blocking(|c| Self::get_state(c, "vote")).await
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let _guard = self.role.transition.read().await;
        let mem_state = {
            let m = self.mem.lock();
            if m.active {
                let last_purged = m.last_purged;
                if let Some((_, e)) = m.entries.last_key_value() {
                    Some((last_purged, Some(e.log_id), None))
                } else if m.disk_valid_end > m.last_purged_next() {
                    Some((last_purged, None, Some(m.disk_valid_end - 1)))
                } else {
                    Some((last_purged, last_purged, None))
                }
            } else {
                None
            }
        };
        if let Some((last_purged, ready_last, disk_idx)) = mem_state {
            let last_log_id = match disk_idx {
                Some(idx) => self
                    .blocking(move |c| Self::log_id_at_conn(c, idx))
                    .await?
                    .or(last_purged),
                None => ready_last,
            };
            return Ok(LogState {
                last_purged_log_id: last_purged,
                last_log_id,
            });
        }
        self.blocking(|c| {
            let last_purged: Option<LogId> = Self::get_state(c, "last_purged")?;
            let last: Option<Vec<u8>> = c
                .prepare_cached("SELECT entry FROM log ORDER BY idx DESC LIMIT 1")?
                .query_row([], |r| r.get(0))
                .optional()?;
            let last_log_id = match last {
                Some(b) => Some(dec::<Entry>(&b)?.log_id),
                None => last_purged,
            };
            Ok(LogState {
                last_purged_log_id: last_purged,
                last_log_id,
            })
        })
        .await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let v = *vote;
        if !v.is_committed() {
            // Candidate vote request: always enforce strict voter durability
            // and flush/fsync any buffered learner state before granting.
            let guard = self.role.transition.read().await;
            if !self.mem.lock().active {
                let r = self.strict_save_vote(v).await;
                drop(guard);
                return r;
            }
            drop(guard);
            return self.role.promote_to_voter(None, Some(v), None).await;
        }
        let _guard = self.role.transition.read().await;
        {
            let mut m = self.mem.lock();
            if m.active {
                m.vote = Some(v);
                return Ok(());
            }
        }
        self.strict_save_vote(v).await
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        let _guard = self.role.transition.read().await;
        {
            let mut m = self.mem.lock();
            if m.active {
                m.committed = committed;
                return Ok(());
            }
        }
        let durable = self.durable_log.clone();
        let durable_requested = self.durable_requested.clone();
        #[cfg(any(test, feature = "test-hooks"))]
        let path = self.path.clone();
        #[cfg(any(test, feature = "test-hooks"))]
        let pending = self.ckpt.wal_restart_pending();
        self.blocking(move |c| {
            #[cfg(any(test, feature = "test-hooks"))]
            {
                crate::storage_hook::on_disk_write(&path);
                crate::storage_hook::maybe_wal_restart_fsync(c, &path, &pending);
            }
            // OpenRaft allows `committed` to lag across crashes; keeping it at
            // `synchronous=NORMAL` even while `durable_log` fsyncs every
            // `append`/`save_vote`/`truncate`/`purge` avoids a redundant second
            // fsync on every leader commit between broadcasting `leader_commit`
            // and returning `client_write` (#1433).
            let restore_full =
                durable.load(Ordering::Acquire) || durable_requested.load(Ordering::Acquire);
            if restore_full {
                c.pragma_update(None, "synchronous", "NORMAL")?;
            }
            let r = Self::put_state(c, "committed", &committed);
            if restore_full {
                let restore = c.pragma_update(None, "synchronous", "FULL");
                r?;
                restore?;
                return Ok(());
            }
            r
        })
        .await
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        let _guard = self.role.transition.read().await;
        {
            let m = self.mem.lock();
            if m.active {
                return Ok(m.committed);
            }
        }
        self.blocking(|c| Ok(Self::get_state::<Option<LogId>>(c, "committed")?.flatten()))
            .await
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<Entry> = entries.into_iter().collect();
        let last_entry_id = entries.last().map(|e| e.log_id);
        let promote_idx = entries
            .iter()
            .filter_map(|e| match &e.payload {
                EntryPayload::Membership(m) if is_voter_in(m, self.node) => Some(e.index()),
                _ => None,
            })
            .max();
        if let Some(v_idx) = promote_idx {
            // Immediately fence against concurrent `maybe_enter_learner`.
            self.role.record_voter_membership(v_idx);
            let guard = self.role.transition.read().await;
            let res = if self.mem.lock().active {
                drop(guard);
                self.role
                    .promote_to_voter(Some(entries), None, Some(v_idx))
                    .await
            } else {
                let r = self.strict_append(entries).await;
                drop(guard);
                r
            };
            match &res {
                Ok(()) => {
                    if let Some(last) = last_entry_id {
                        let mut tail = self.log_tail.lock();
                        if tail.is_none_or(|cur| last > cur) {
                            *tail = Some(last);
                        }
                    }
                    callback.io_completed(Ok(()));
                }
                Err(e) => callback.io_completed(Err(io::Error::other(e.to_string()))),
            }
            return res;
        }

        let _guard = self.role.transition.read().await;
        {
            let mut m = self.mem.lock();
            if m.active {
                for e in entries {
                    let idx = e.index();
                    if idx < m.disk_valid_end {
                        m.disk_valid_end = idx;
                    }
                    m.entries.insert(idx, e);
                }
                drop(m);
                if let Some(last) = last_entry_id {
                    let mut tail = self.log_tail.lock();
                    if tail.is_none_or(|cur| last > cur) {
                        *tail = Some(last);
                    }
                }
                callback.io_completed(Ok(()));
                return Ok(());
            }
        }
        let res = self.strict_append(entries).await;
        // Committed to the WAL: readable now, and durable by our policy
        // (the checkpoint thread or a barrier fsyncs it; ADR-026).
        match &res {
            Ok(()) => {
                if let Some(last) = last_entry_id {
                    let mut tail = self.log_tail.lock();
                    if tail.is_none_or(|cur| last > cur) {
                        *tail = Some(last);
                    }
                }
                callback.io_completed(Ok(()));
            }
            Err(e) => callback.io_completed(Err(io::Error::other(e.to_string()))),
        }
        res
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> io::Result<()> {
        let _guard = self.role.transition.read().await;
        let from_u64 = last_log_id
            .map(|l| l.index().saturating_add(1))
            .unwrap_or(0);
        {
            let mut m = self.mem.lock();
            if m.active {
                m.disk_valid_end = m.disk_valid_end.min(from_u64);
                let _ = m.entries.split_off(&from_u64);
                drop(m);
                *self.log_tail.lock() = last_log_id;
                return Ok(());
            }
        }
        let from = from_u64 as i64;
        #[cfg(any(test, feature = "test-hooks"))]
        let path = self.path.clone();
        #[cfg(any(test, feature = "test-hooks"))]
        let pending = self.ckpt.wal_restart_pending();
        self.blocking(move |c| {
            #[cfg(any(test, feature = "test-hooks"))]
            {
                crate::storage_hook::on_disk_write(&path);
                crate::storage_hook::maybe_wal_restart_fsync(c, &path, &pending);
            }
            c.execute("DELETE FROM log WHERE idx >= ?1", params![from])
                .map(|_| ())
        })
        .await?;
        *self.log_tail.lock() = last_log_id;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> io::Result<()> {
        let _guard = self.role.transition.read().await;
        {
            let mut m = self.mem.lock();
            if m.active {
                let keep_from = log_id.index.saturating_add(1);
                if m.last_purged < Some(log_id) {
                    m.last_purged = Some(log_id);
                }
                m.entries = m.entries.split_off(&keep_from);
                self.purged_next.fetch_max(keep_from, Ordering::Release);
                drop(m);
                let mut tail = self.log_tail.lock();
                if tail.is_none_or(|cur| log_id > cur) {
                    *tail = Some(log_id);
                }
                return Ok(());
            }
        }
        let next = self.purged_next.clone();
        let log_tail = self.log_tail.clone();
        #[cfg(any(test, feature = "test-hooks"))]
        let path = self.path.clone();
        #[cfg(any(test, feature = "test-hooks"))]
        let pending = self.ckpt.wal_restart_pending();
        self.blocking(move |c| {
            #[cfg(any(test, feature = "test-hooks"))]
            {
                crate::storage_hook::on_disk_write(&path);
                crate::storage_hook::maybe_wal_restart_fsync(c, &path, &pending);
            }
            let tx = c.transaction()?;
            Self::put_state(&tx, "last_purged", &log_id)?;
            tx.execute(
                "DELETE FROM log WHERE idx <= ?1",
                params![log_id.index as i64],
            )?;
            tx.commit()?;
            // Publish before releasing the database lock to readers.
            next.fetch_max(log_id.index.saturating_add(1), Ordering::Release);
            let mut tail = log_tail.lock();
            if tail.is_none_or(|cur| log_id > cur) {
                *tail = Some(log_id);
            }
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::durability::MetaDb;
    use crate::storage_hook::HookGuard;

    fn blank_entry(term: u64, index: u64) -> Entry {
        Entry {
            log_id: LogId::new(*Vote::new_committed(term, 1).leader_id(), index),
            payload: EntryPayload::Blank,
        }
    }

    /// Verifies that `MemLog::purge` actually frees old entries so learner
    /// memory stays strictly bounded across repeated `append` + `purge` cycles
    /// (e.g. days of `RenewSession` traffic) with zero `raft.sqlite` disk writes.
    #[tokio::test]
    async fn learner_memlog_purge_keeps_memory_strictly_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let node = nest_types::NodeId(4);
        let role = RoleState::new(node);
        let raft_path = dir.path().join("raft.sqlite");
        let meta_path = dir.path().join("meta.sqlite");
        let meta_conn = nest_meta::open_write(&meta_path).unwrap();
        let meta_sync_fd = Arc::new(std::fs::File::open(&meta_path).unwrap());
        let meta_ckpt = crate::checkpoint::start(&meta_path, crate::checkpoint::INTERVAL);
        role.attach_meta(MetaDb {
            db: Arc::new(Mutex::new(meta_conn)),
            sync_fd: meta_sync_fd,
            path: meta_path,
            ckpt: meta_ckpt,
        });
        let mut store =
            LogStore::open_with_role(&raft_path, node, crate::checkpoint::INTERVAL, role.clone())
                .unwrap();

        role.maybe_enter_learner(0).await.unwrap();
        assert!(role.is_learner());

        let hook = HookGuard::register(dir.path());
        const BATCH: u64 = 100;
        const KEEP: u64 = 50;
        const TOTAL: u64 = 5_000;

        let mut next_idx = 1u64;
        while next_idx <= TOTAL {
            let batch: Vec<Entry> = (next_idx..(next_idx + BATCH).min(TOTAL + 1))
                .map(|i| blank_entry(1, i))
                .collect();
            let last_in_batch = batch.last().unwrap().log_id;
            store.append(batch, IOFlushed::noop()).await.unwrap();

            next_idx = last_in_batch.index + 1;
            if last_in_batch.index > KEEP {
                let purge_to = blank_entry(1, last_in_batch.index - KEEP).log_id;
                store.purge(purge_to).await.unwrap();
                let in_mem = store.mem.lock().entries.len();
                assert_eq!(
                    in_mem, KEEP as usize,
                    "MemLog entry count must stay strictly bounded at {KEEP} after purge (got {in_mem})"
                );
            }
        }

        // Verify zero disk writes / fsyncs on raft.sqlite and zero rows persisted.
        assert_eq!(hook.stats().raft_disk_writes, 0);
        assert_eq!(hook.stats().raft_fsyncs, 0);
        let disk_rows: i64 = store
            .db
            .lock()
            .query_row("SELECT count(*) FROM log", [], |r| r.get(0))
            .unwrap();
        assert_eq!(disk_rows, 0);

        // Verify log state and retained vs purged reads.
        let st = store.get_log_state().await.unwrap();
        assert_eq!(st.last_purged_log_id.unwrap().index, TOTAL - KEEP);
        assert_eq!(st.last_log_id.unwrap().index, TOTAL);
        assert!(store.log_id_at(TOTAL - KEEP).unwrap().is_none());
        assert_eq!(store.log_id_at(TOTAL).unwrap().unwrap().index, TOTAL);

        let kept = store.try_get_log_entries(1..=TOTAL).await.unwrap();
        assert_eq!(kept.len(), KEEP as usize);
        assert_eq!(kept.first().unwrap().log_id.index, TOTAL - KEEP + 1);
        assert_eq!(kept.last().unwrap().log_id.index, TOTAL);
    }

    #[tokio::test]
    async fn last_log_id_durable_log_and_log_tail_track_state() {
        let dir = tempfile::tempdir().unwrap();
        let raft_path = dir.path().join("raft.sqlite");
        assert_eq!(LogStore::last_log_id(&raft_path).unwrap(), None);
        assert!(!LogStore::is_durable_log_on_disk(&raft_path).unwrap());

        let mut store = LogStore::open(&raft_path, nest_types::NodeId(1)).unwrap();
        assert_eq!(*store.log_tail.lock(), None);
        assert!(!store.is_durable_log());
        assert_eq!(
            LogStore::last_log_id(&raft_path).unwrap(),
            None,
            "freshly opened raft.sqlite with only raft_format has no Raft log"
        );

        let e0 = blank_entry(1, 0);
        let e1 = blank_entry(2, 1);
        let e2 = Entry {
            log_id: LogId::new(*Vote::new_committed(2, 7).leader_id(), 2),
            payload: EntryPayload::Blank,
        };
        store
            .append([e0.clone(), e1.clone(), e2.clone()], IOFlushed::noop())
            .await
            .unwrap();
        assert_eq!(*store.log_tail.lock(), Some(e2.log_id));
        assert_eq!(LogStore::last_log_id(&raft_path).unwrap(), Some(e2.log_id));

        // Enabling durable_log persists on disk, sets synchronous=FULL, and
        // stays FULL across both save_vote and save_committed.
        store.set_durable_log(true).await.unwrap();
        assert!(store.is_durable_log());
        assert!(LogStore::is_durable_log_on_disk(&raft_path).unwrap());
        store.save_vote(&Vote::new(3, 1)).await.unwrap();
        store.save_committed(Some(e2.log_id)).await.unwrap();
        let sync_level: i64 = store
            .db
            .lock()
            .pragma_query_value(None, "synchronous", |r| r.get(0))
            .unwrap();
        assert_eq!(
            sync_level, 2,
            "durable_log must keep synchronous=FULL across save_vote and save_committed"
        );

        // Reopening preserves durable_log = true and synchronous=FULL.
        drop(store);
        let mut store = LogStore::open(&raft_path, nest_types::NodeId(1)).unwrap();
        assert!(store.is_durable_log());
        let sync_level: i64 = store
            .db
            .lock()
            .pragma_query_value(None, "synchronous", |r| r.get(0))
            .unwrap();
        assert_eq!(sync_level, 2);

        // Disabling durable_log persists false and returns to synchronous=NORMAL.
        store.set_durable_log(false).await.unwrap();
        assert!(!store.is_durable_log());
        assert!(!LogStore::is_durable_log_on_disk(&raft_path).unwrap());
        let sync_level: i64 = store
            .db
            .lock()
            .pragma_query_value(None, "synchronous", |r| r.get(0))
            .unwrap();
        assert_eq!(sync_level, 1);

        store.truncate_after(Some(e1.log_id)).await.unwrap();
        assert_eq!(*store.log_tail.lock(), Some(e1.log_id));
        assert_eq!(LogStore::last_log_id(&raft_path).unwrap(), Some(e1.log_id));

        store.purge(e1.log_id).await.unwrap();
        assert_eq!(*store.log_tail.lock(), Some(e1.log_id));
        assert_eq!(
            LogStore::last_log_id(&raft_path).unwrap(),
            Some(e1.log_id),
            "purged log falls back to last_purged"
        );
    }

    /// Review #5394 [BLOCKER] #2: pending dirty-rejoin repair floor persists
    /// durably across restarts, blocks `DurableLog(true)` from certifying an
    /// incomplete WAL, and certifies `durable_log = true` only after
    /// `complete_repair()` fsyncs the repaired WAL.
    #[tokio::test]
    async fn dirty_repair_blocks_durable_log_certification_and_persists_floor_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let raft_path = dir.path().join("raft.sqlite");
        let floor = LogId::new(*Vote::new_committed(5, 7).leader_id(), 101);
        let lower_floor = LogId::new(*Vote::new_committed(5, 1).leader_id(), 102);

        let store = LogStore::open(&raft_path, nest_types::NodeId(2)).unwrap();
        assert_eq!(
            store.begin_dirty_repair(Some(floor)).await.unwrap(),
            Some(floor)
        );
        assert!(store.is_repair_pending());
        assert!(!store.is_durable_log());
        assert!(!LogStore::is_durable_log_on_disk(&raft_path).unwrap());
        assert_eq!(
            LogStore::repair_state_on_disk(&raft_path).unwrap(),
            (true, Some(floor))
        );

        // `DurableLog(true)` while repairing enables synchronous=FULL for
        // incoming appends, refuses to certify durable_log = true, and returns
        // an error so the leader retries.
        assert!(store.set_durable_log(true).await.is_err());
        assert!(!store.is_durable_log());
        assert!(!LogStore::is_durable_log_on_disk(&raft_path).unwrap());
        let sync_level: i64 = store
            .db
            .lock()
            .pragma_query_value(None, "synchronous", |r| r.get(0))
            .unwrap();
        assert_eq!(sync_level, 2);

        // Crash / reopen: persisted repair_pending + repair_floor survive and
        // cannot be downgraded by a lower floor.
        drop(store);
        assert!(!LogStore::is_durable_log_on_disk(&raft_path).unwrap());
        assert_eq!(
            LogStore::repair_state_on_disk(&raft_path).unwrap(),
            (true, Some(floor))
        );
        let store = LogStore::open(&raft_path, nest_types::NodeId(2)).unwrap();
        assert!(store.is_repair_pending());
        assert!(!store.is_durable_log());
        assert_eq!(store.persisted_repair_floor(), Some(floor));
        assert_eq!(
            store.begin_dirty_repair(Some(lower_floor)).await.unwrap(),
            Some(floor),
            "repair floor must remain monotonic across restarts"
        );
        assert!(store.set_durable_log(true).await.is_err());

        // Completing repair fsyncs WAL, clears repair_pending + repair_floor,
        // and atomically certifies durable_log = true because it was requested.
        store.complete_repair().await.unwrap();
        assert!(!store.is_repair_pending());
        assert_eq!(store.persisted_repair_floor(), None);
        assert!(store.is_durable_log());
        assert!(LogStore::is_durable_log_on_disk(&raft_path).unwrap());
        assert_eq!(
            LogStore::repair_state_on_disk(&raft_path).unwrap(),
            (false, None)
        );
    }
}
