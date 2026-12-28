//! Non-voting learner durability coordinator (#1460).
//!
//! Voters keep strict ADR-026 durability (`raft.sqlite` WAL + `synchronous=NORMAL`
//! + `save_vote` `synchronous=FULL` + 1 s checkpoints + `sync_wal`).
//!
//! Confirmed non-voting learners cannot cast votes, never count toward quorum,
//! and never seed a re-found (ADR-047). Keeping their Raft log in an in-memory
//! overlay (`MemLog`) and disabling per-second `wal_checkpoint` + writer fsyncs
//! on `meta.sqlite` prevents busy local disks (e.g. btrfs D-state under heavy
//! writes) from stalling `RaftCore` heartbeats or read-lease confirmation while
//! preserving:
//! - ADR-015 linearizable read-lease semantics (`barrier()` still waits for
//!   `last_applied >= ReadIndex`),
//! - clean crash / power-loss recovery, and
//! - fail-closed synchronous flush + fsync on learner -> voter promotion (or
//!   any incoming non-committed vote) BEFORE acknowledging the Raft RPC.

use crate::checkpoint::{Checkpointer, LEARNER_WAL_LIMIT, WAL_LIMIT, sync_wal};
use crate::storage_hook::{self, FsyncKind};
use crate::{Entry, LogId, Vote};
use openraft::entry::RaftEntry;
use openraft::{BasicNode, EntryPayload, Membership};
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

/// Durability policy currently active on this node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Voter or undecided: strict ADR-026 disk durability.
    Strict,
    /// Confirmed non-voting learner: in-memory Raft log overlay and
    /// fsync-free state-machine applies.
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
/// `raft.sqlite`. Entries `>= disk_valid_end` live in `entries` until flushed
/// on promotion, explicit `sync()`, or clean shutdown.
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
    pub(crate) path: PathBuf,
    pub(crate) ckpt: Checkpointer,
    pub(crate) mem: Arc<Mutex<MemLog>>,
}

#[derive(Clone)]
pub(crate) struct MetaDb {
    pub(crate) db: Arc<Mutex<Connection>>,
    pub(crate) path: PathBuf,
    pub(crate) ckpt: Checkpointer,
}

struct RoleTrack {
    mode: Mode,
    highest_voter_idx: Option<u64>,
    pending_uncommitted_vote: bool,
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
    log: OnceLock<LogDb>,
    meta: OnceLock<MetaDb>,
}

fn sync_db_and_wal(db: &std::path::Path) -> io::Result<()> {
    sync_wal(db)?;
    match std::fs::File::open(db) {
        Ok(f) => f.sync_data(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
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
        Arc::new(RoleState {
            node,
            transition: tokio::sync::RwLock::new(()),
            track: Mutex::new(RoleTrack {
                mode: Mode::Strict,
                highest_voter_idx: None,
                pending_uncommitted_vote: false,
            }),
            log: OnceLock::new(),
            meta: OnceLock::new(),
        })
    }

    pub(crate) fn attach_log(&self, db: LogDb) {
        let _ = self.log.set(db);
    }

    pub(crate) fn attach_meta(&self, db: MetaDb) {
        let _ = self.meta.set(db);
    }

    pub(crate) fn mode(&self) -> Mode {
        self.track.lock().mode
    }

    pub(crate) fn is_learner(&self) -> bool {
        self.mode() == Mode::Learner
    }

    pub(crate) fn record_voter_membership(&self, idx: u64) {
        let mut t = self.track.lock();
        t.highest_voter_idx = Some(t.highest_voter_idx.map_or(idx, |old| old.max(idx)));
    }

    pub(crate) fn record_uncommitted_vote(&self) {
        self.track.lock().pending_uncommitted_vote = true;
    }

    /// Re-apply `meta.sqlite` pragmas matching the active mode (e.g. after
    /// SQLite `restore()` during `install_snapshot`).
    pub(crate) fn apply_meta_pragmas_for_current_mode(
        &self,
        c: &Connection,
    ) -> rusqlite::Result<()> {
        match self.mode() {
            Mode::Learner => {
                c.pragma_update(None, "synchronous", "OFF")?;
                c.pragma_update(None, "journal_size_limit", LEARNER_WAL_LIMIT)?;
            }
            Mode::Strict => {
                c.pragma_update(None, "synchronous", "NORMAL")?;
                c.pragma_update(None, "journal_size_limit", WAL_LIMIT)?;
            }
        }
        Ok(())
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

        // Switch meta.sqlite first so any error leaves us safely in Strict mode.
        let meta2 = meta.clone();
        tokio::task::spawn_blocking(move || -> rusqlite::Result<()> {
            let c = meta2.db.lock();
            c.pragma_update(None, "synchronous", "OFF")?;
            c.pragma_update(None, "journal_size_limit", LEARNER_WAL_LIMIT)?;
            Ok(())
        })
        .await
        .map_err(io::Error::other)?
        .map_err(sql)?;

        meta.ckpt.set_threshold(LEARNER_WAL_LIMIT as u64);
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
            t.pending_uncommitted_vote = false;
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
    /// Flushes all buffered `MemLog` state plus any `incoming_entries` and
    /// `incoming_vote` to `raft.sqlite` with `synchronous=FULL` + `sync_wal`,
    /// switches `meta.sqlite` back to `synchronous=NORMAL` + `sync_wal`, and
    /// resumes both 1 s checkpointers BEFORE returning.
    pub(crate) async fn promote_to_voter(
        &self,
        incoming_entries: Option<Vec<Entry>>,
        incoming_vote: Option<Vote>,
        voter_idx: Option<u64>,
    ) -> io::Result<()> {
        let _guard = self.transition.write().await;
        {
            let mut t = self.track.lock();
            if let Some(idx) = voter_idx {
                t.highest_voter_idx = Some(t.highest_voter_idx.map_or(idx, |old| old.max(idx)));
            }
            if incoming_vote.is_some_and(|v| !v.is_committed()) {
                t.pending_uncommitted_vote = true;
            }
        }
        let log = self.log.get().cloned();
        let meta = self.meta.get().cloned();
        let incoming_rows: Vec<(i64, Vec<u8>)> = incoming_entries
            .unwrap_or_default()
            .into_iter()
            .map(|e| (e.index() as i64, enc(&e)))
            .collect();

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
                                tx.execute(
                                    "DELETE FROM log WHERE idx >= ?1",
                                    params![snap.disk_valid_end as i64],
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
                        let _ = c.pragma_update(None, "synchronous", "NORMAL");
                        tx_res.map_err(sql)?;
                    }
                    sync_db_and_wal(&log2.path)?;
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
            let meta2 = meta.clone();
            tokio::task::spawn_blocking(move || -> io::Result<()> {
                {
                    let c = meta2.db.lock();
                    c.pragma_update(None, "synchronous", "NORMAL")
                        .map_err(sql)?;
                    c.pragma_update(None, "journal_size_limit", WAL_LIMIT)
                        .map_err(sql)?;
                }
                sync_db_and_wal(&meta2.path)?;
                Ok(())
            })
            .await
            .map_err(io::Error::other)??;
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
                "promoted to strict voter durability mode; flushed and fsynced Raft log and metadata"
            );
        }
        Ok(())
    }

    /// Flush any buffered learner log entries to `raft.sqlite` and fsync its
    /// WAL (called by `LogStore::sync()` / `sync_barrier`). Does not alter the
    /// active durability mode.
    pub(crate) async fn flush_for_sync(&self) -> io::Result<()> {
        let Some(log) = self.log.get().cloned() else {
            return Ok(());
        };
        let _guard = self.transition.write().await;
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
            let path = log.path.clone();
            return tokio::task::spawn_blocking(move || sync_wal(&path))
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
            {
                let mut c = log2.db.lock();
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
            }
            sync_wal(&log2.path)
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

    /// Persist buffered learner state on orderly shutdown so restart avoids
    /// unnecessary replay or snapshot transfer.
    pub(crate) async fn flush_on_shutdown(&self) -> io::Result<()> {
        if !self.is_learner() {
            return Ok(());
        }
        self.flush_for_sync().await?;
        if let Some(meta) = self.meta.get().cloned() {
            tokio::task::spawn_blocking(move || -> io::Result<()> {
                {
                    let c = meta.db.lock();
                    c.pragma_update(None, "synchronous", "NORMAL")
                        .map_err(sql)?;
                    c.pragma_update(None, "journal_size_limit", WAL_LIMIT)
                        .map_err(sql)?;
                }
                sync_db_and_wal(&meta.path)
            })
            .await
            .map_err(io::Error::other)??;
        }
        Ok(())
    }
}
