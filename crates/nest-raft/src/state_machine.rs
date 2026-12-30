//! Raft state machine over `meta.sqlite`.

use crate::durability::{MetaDb, RoleState, is_non_voting_learner_in, is_voter_in};
use crate::{Entry, LogId, RAFT_FORMAT, Request, Response, TypeConfig};
use futures::{Stream, TryStreamExt};
use nest_meta::{Effect, Reply};
use openraft::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::storage::{EntryResponder, RaftStateMachine};
use openraft::{EntryPayload, OptionalSend, RaftSnapshotBuilder};
use parking_lot::Mutex;
use rusqlite::{Connection, MAIN_DB, OptionalExtension, params};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A snapshot is a complete `meta.sqlite` copy on disk. The network moves
/// the file itself in chunks (`network::full_snapshot`).
#[derive(Clone, Debug)]
pub struct SnapshotFile(pub PathBuf);

type Meta = SnapshotMetaOf<TypeConfig>;
type Snapshot = SnapshotOf<TypeConfig, SnapshotFile>;
type Membership = StoredMembershipOf<TypeConfig>;

/// What local services learn from the state machine.
#[derive(Clone, Debug)]
pub enum SmEvent {
    /// Entries up to `index` were applied; `effects` in order.
    Applied { index: u64, effects: Vec<Effect> },
    /// A snapshot replaced the state wholesale. Per-command effects between
    /// the old and new state were skipped: reconcile everything.
    Resync { index: u64 },
}

/// Receives state-machine events synchronously, after the transaction
/// commits and before the entries count as applied. Implementations must
/// not block: record state, enqueue work, return.
pub trait EffectHandler: Send + Sync + 'static {
    fn on_event(&self, ev: &SmEvent);
}

impl<F: Fn(&SmEvent) + Send + Sync + 'static> EffectHandler for F {
    fn on_event(&self, ev: &SmEvent) {
        self(ev)
    }
}

/// Requests remembered per client for deduplication are pruned once this
/// many log entries old. A retry older than this is a bug in the proposer.
const DEDUP_WINDOW: i64 = 200_000;

const SM_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sm_state (k TEXT PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS sm_dedup (
    client INTEGER NOT NULL, seq INTEGER NOT NULL, idx INTEGER NOT NULL, response BLOB NOT NULL,
    PRIMARY KEY (client, seq)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS sm_dedup_idx ON sm_dedup(idx);
";

fn enc<T: serde::Serialize>(v: &T) -> Vec<u8> {
    postcard::to_stdvec(v).expect("state machine types always encode")
}

fn sm_err(e: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::other(e)
}

#[derive(Clone)]
struct CurrentSnapshot {
    meta: Meta,
    path: PathBuf,
}

#[cfg(test)]
type SnapshotPause = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

pub struct StateMachine {
    node: nest_types::NodeId,
    #[cfg(test)]
    pause: Option<SnapshotPause>,
    db: Arc<Mutex<Connection>>,
    sync_fd: Arc<std::fs::File>,
    meta_path: PathBuf,
    snap_dir: PathBuf,
    handler: Arc<dyn EffectHandler>,
    current: Arc<Mutex<Option<CurrentSnapshot>>>,
    #[allow(dead_code)]
    ckpt: crate::checkpoint::Checkpointer,
    role: Arc<RoleState>,
}

type Applied = (Option<LogId>, Membership);

fn read_state<T: serde::de::DeserializeOwned>(
    c: &Connection,
    key: &str,
) -> rusqlite::Result<Option<T>> {
    let bytes: Option<Vec<u8>> = c
        .prepare_cached("SELECT v FROM sm_state WHERE k = ?1")?
        .query_row(params![key], |r| r.get(0))
        .optional()?;
    bytes
        .map(|b| {
            postcard::from_bytes(&b).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Blob,
                    Box::new(e),
                )
            })
        })
        .transpose()
}

pub(crate) fn last_applied(c: &Connection) -> rusqlite::Result<Option<LogId>> {
    Ok(read_state(c, "last_applied")?.flatten())
}

/// Highest Raft log index recorded as applied inside the given `meta.sqlite`
/// connection or transaction snapshot.
pub fn last_applied_index(c: &Connection) -> rusqlite::Result<u64> {
    Ok(last_applied(c)?.map_or(0, |l| l.index()))
}

fn read_applied(c: &Connection) -> rusqlite::Result<Applied> {
    Ok((
        last_applied(c)?,
        read_state(c, "membership")?.unwrap_or_default(),
    ))
}

/// The Raft format of the openraft values in `sm_state`, if recorded.
/// A database with applied state but no record was written by format 1.
pub fn sm_format(c: &Connection) -> rusqlite::Result<Option<u32>> {
    let v: Option<Vec<u8>> = c
        .query_row("SELECT v FROM sm_state WHERE k = 'raft_format'", [], |r| {
            r.get(0)
        })
        .optional()?;
    if let Some(b) = v {
        return Ok(postcard::from_bytes(&b).ok());
    }
    let applied: bool = c.query_row(
        "SELECT EXISTS (SELECT 1 FROM sm_state WHERE k = 'last_applied')",
        [],
        |r| r.get(0),
    )?;
    Ok(if applied { Some(1) } else { None })
}

impl StateMachine {
    pub fn open(
        dir: &Path,
        node: nest_types::NodeId,
        handler: Arc<dyn EffectHandler>,
    ) -> rusqlite::Result<Self> {
        Self::open_with_role(
            dir,
            node,
            handler,
            crate::checkpoint::INTERVAL,
            RoleState::new(node),
        )
    }

    pub(crate) fn open_with_role(
        dir: &Path,
        node: nest_types::NodeId,
        handler: Arc<dyn EffectHandler>,
        interval: std::time::Duration,
        role: Arc<RoleState>,
    ) -> rusqlite::Result<Self> {
        let meta_path = dir.join("meta.sqlite");
        let snap_dir = dir.join("snapshots");
        std::fs::create_dir_all(&snap_dir).map_err(|e| {
            rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(e.to_string()),
            )
        })?;
        // Declare `sync_fd` before `c` so even on an early `?` error return,
        // `c` drops first and closes its SQLite connection before `sync_fd`.
        let sync_fd;
        let c = nest_meta::open_write(&meta_path)?;
        sync_fd = Arc::new(std::fs::File::open(&meta_path).map_err(|e| {
            rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!("opening sync fd for {}: {e}", meta_path.display())),
            )
        })?);
        c.pragma_update(None, "wal_autocheckpoint", 0)?;
        c.pragma_update(None, "journal_size_limit", crate::checkpoint::WAL_LIMIT)?;
        c.execute_batch(SM_SCHEMA)?;
        match sm_format(&c)? {
            None => {
                c.execute(
                    "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('raft_format', ?1)",
                    params![enc(&RAFT_FORMAT)],
                )?;
            }
            Some(v) if v == RAFT_FORMAT => {}
            Some(v) => {
                return Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_MISMATCH),
                    Some(format!(
                        "{} holds Raft format {v} state but this build uses {RAFT_FORMAT}",
                        meta_path.display()
                    )),
                ));
            }
        }
        let persisted_wal_ckpt =
            nest_meta::query::setting(&c, nest_types::Setting::WalCheckpointSecs)?;
        role.apply_wal_checkpoint_setting(persisted_wal_ckpt);
        let (startup_applied_id, startup_membership) = read_applied(&c)?;
        let startup_applied = startup_applied_id.map_or(0, |l| l.index());
        let is_confirmed_learner = startup_membership.log_id().is_some()
            && is_non_voting_learner_in(startup_membership.membership(), node);
        if is_confirmed_learner {
            // A non-voting learner never counts toward voter durability quorum;
            // record its applied index without fsyncing or claiming durability.
            role.record_meta_applied(startup_applied);
        } else {
            // Before advertising `startup_applied` as locally durable after a
            // daemon kill/restart, fsync `meta.sqlite` + `-wal` + parent dir so
            // an un-fsynced WAL living only in page cache can never be reported
            // as durable (#1603 R2).
            if startup_applied > 0 {
                crate::durability::sync_db_and_wal(&meta_path, &sync_fd).map_err(|e| {
                    rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_FSYNC),
                        Some(format!("syncing {} on startup: {e}", meta_path.display())),
                    )
                })?;
            }
            role.init_meta_indices(startup_applied);
        }
        // Pick up the newest local snapshot so it can be served to lagging peers.
        let mut current = None;
        if let Ok(rd) = std::fs::read_dir(&snap_dir) {
            let mut snaps: Vec<PathBuf> = rd
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| {
                    p.file_name()
                        .is_some_and(|n| n.to_string_lossy().starts_with("snapshot-"))
                })
                .collect();
            snaps.sort();
            for p in &snaps {
                if let Ok(Some((meta, _))) = snapshot_meta_of(p) {
                    current = Some(CurrentSnapshot {
                        meta,
                        path: p.clone(),
                    });
                }
            }
            for p in rd_leftovers(&snap_dir) {
                let _ = std::fs::remove_file(p);
            }
        }
        let ckpt = crate::checkpoint::start_with_durable(
            &meta_path,
            interval,
            Some(role.fatal_callback()),
            role.meta_durable_tracker(),
        );
        let db = Arc::new(Mutex::new(c));
        role.attach_meta(MetaDb {
            db: db.clone(),
            sync_fd: sync_fd.clone(),
            path: meta_path.clone(),
            ckpt: ckpt.clone(),
        });
        Ok(StateMachine {
            node,
            #[cfg(test)]
            pause: None,
            db,
            sync_fd,
            meta_path,
            snap_dir,
            handler,
            current: Arc::new(Mutex::new(current)),
            ckpt,
            role,
        })
    }

    pub(crate) fn applied_state_sync(&self) -> rusqlite::Result<Applied> {
        read_applied(&self.db.lock())
    }

    /// Clear any cached local snapshot older than `applied` after a learner
    /// crash reconciliation advanced `last_purged` to `applied` so openraft's
    /// `purged <= snapshot` startup invariant holds (openraft will rebuild a
    /// fresh snapshot at `applied` from `meta.sqlite`).
    pub(crate) fn clear_stale_snapshot_below(&self, applied: LogId) {
        let mut cur = self.current.lock();
        if cur
            .as_ref()
            .is_some_and(|s| s.meta.last_log_id < Some(applied))
            && let Some(stale) = cur.take()
        {
            let _ = std::fs::remove_file(stale.path);
        }
    }

    pub fn meta_path(&self) -> &Path {
        &self.meta_path
    }

    /// Where incoming snapshots are written before installation.
    pub fn snap_dir(&self) -> &Path {
        &self.snap_dir
    }
}

/// Incomplete incoming snapshots from a previous run.
fn rd_leftovers(dir: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| {
                    p.file_name()
                        .is_some_and(|n| n.to_string_lossy().starts_with("incoming-"))
                })
                .collect()
        })
        .unwrap_or_default()
}

// Old code checks for snapshot_id before touching the live database.
// Use a distinct key for schema 4 so it refuses the snapshot immediately.
fn snapshot_key(c: &Connection) -> rusqlite::Result<&'static str> {
    match c.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))? {
        1..=3 => Ok("snapshot_id"),
        4 => Ok("snapshot_id_v4"),
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}

/// Read the snapshot meta and id embedded in a snapshot database file.
fn snapshot_meta_of(path: &Path) -> rusqlite::Result<Option<(Meta, String)>> {
    let c = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let id: Option<String> = c
        .query_row(
            "SELECT v FROM sm_state WHERE k = ?1",
            [snapshot_key(&c)?],
            |r| r.get::<_, Vec<u8>>(0),
        )
        .optional()?
        .map(|b| String::from_utf8_lossy(&b).into_owned());
    let Some(snapshot_id) = id else {
        return Ok(None);
    };
    let (last_log_id, last_membership) = read_applied(&c)?;
    Ok(Some((
        Meta {
            last_log_id,
            last_membership,
        },
        snapshot_id,
    )))
}

fn cmd_updates_wal_checkpoint_setting(cmd: &nest_meta::Command) -> bool {
    match cmd {
        nest_meta::Command::SetSetting { name, .. } => {
            name == nest_types::Setting::WalCheckpointSecs.name()
        }
        nest_meta::Command::Batch(cmds) => cmds.iter().any(cmd_updates_wal_checkpoint_setting),
        _ => false,
    }
}

fn batch_updates_wal_checkpoint_setting(entries: &[Entry]) -> bool {
    entries.iter().any(|e| match &e.payload {
        EntryPayload::Normal(Request { cmd, .. }) => cmd_updates_wal_checkpoint_setting(cmd),
        _ => false,
    })
}

fn apply_entries(
    node: nest_types::NodeId,
    c: &mut Connection,
    entries: Vec<Entry>,
) -> rusqlite::Result<(Vec<Response>, Vec<Effect>, u64)> {
    // IMMEDIATE: take the write lock up front. A deferred transaction that
    // reads first cannot upgrade if the WAL moved underneath it (SQLite then
    // fails at once instead of waiting).
    let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let mut responses = Vec::with_capacity(entries.len());
    let mut effects = Vec::new();
    // Validate against durable state under the same lock as the write,
    // including on restart when replaying an older node's log.
    let mut last = last_applied(&tx)?;
    crate::check_sequence(last.map_or(0, |id| id.index.saturating_add(1)), &entries)
        .map_err(|msg| crate::local_gap(node, msg))?;
    for e in entries {
        let idx = e.log_id.index as i64;
        last = Some(e.log_id);
        match e.payload {
            EntryPayload::Blank => responses.push(Response(Ok(Reply::Done))),
            EntryPayload::Membership(m) => {
                let sm = Membership::new(Some(e.log_id), m);
                tx.prepare_cached(
                    "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('membership', ?1)",
                )?
                .execute(params![enc(&sm)])?;
                responses.push(Response(Ok(Reply::Done)));
            }
            EntryPayload::Normal(Request { client, seq, cmd }) => {
                let seen: Option<Vec<u8>> = tx
                    .prepare_cached("SELECT response FROM sm_dedup WHERE client = ?1 AND seq = ?2")?
                    .query_row(params![client as i64, seq as i64], |r| r.get(0))
                    .optional()?;
                if let Some(b) = seen {
                    let r = postcard::from_bytes(&b).map_err(|e| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Blob,
                            Box::new(e),
                        )
                    })?;
                    responses.push(r);
                    continue;
                }
                let (result, fx) = nest_meta::apply(&tx, &cmd)?;
                let resp = Response(result);
                tx.prepare_cached(
                    "INSERT INTO sm_dedup (client, seq, idx, response) VALUES (?1, ?2, ?3, ?4)",
                )?
                .execute(params![client as i64, seq as i64, idx, enc(&resp)])?;
                effects.extend(fx);
                responses.push(resp);
            }
        }
        if idx % 1024 == 0 {
            tx.prepare_cached("DELETE FROM sm_dedup WHERE idx < ?1")?
                .execute(params![idx - DEDUP_WINDOW])?;
        }
    }
    tx.prepare_cached("INSERT OR REPLACE INTO sm_state (k, v) VALUES ('last_applied', ?1)")?
        .execute(params![enc(&last)])?;
    tx.commit()?;
    Ok((responses, effects, last.map(|l| l.index()).unwrap_or(0)))
}

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotData = SnapshotFile;
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(&mut self) -> io::Result<Applied> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || read_applied(&db.lock()))
            .await
            .map_err(io::Error::other)?
            .map_err(sm_err)
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        let mut batch = Vec::new();
        let mut responders = Vec::new();
        while let Some((entry, responder)) = entries.try_next().await? {
            batch.push(entry);
            responders.push(responder);
        }
        if batch.is_empty() {
            return Ok(());
        }
        let last_membership = batch.iter().rev().find_map(|e| match &e.payload {
            EntryPayload::Membership(m) => Some((e.log_id.index, m.clone())),
            _ => None,
        });
        let check_wal_setting = batch_updates_wal_checkpoint_setting(&batch);
        let db = self.db.clone();
        let node = self.node;
        #[cfg(any(test, feature = "test-hooks"))]
        let meta_path = self.meta_path.clone();
        #[cfg(any(test, feature = "test-hooks"))]
        let pending = self.ckpt.wal_restart_pending();
        let (responses, effects, index, updated_wal_setting) =
            tokio::task::spawn_blocking(move || {
                // A busy database is transient (a reader or checkpoint in the
                // way); the transaction rolled back, so retrying is safe. Anything
                // else is fatal for this node, as openraft requires.
                let mut attempt = 0;
                loop {
                    let mut guard = db.lock();
                    #[cfg(any(test, feature = "test-hooks"))]
                    if attempt == 0 {
                        crate::storage_hook::on_disk_write(&meta_path);
                        crate::storage_hook::maybe_wal_restart_fsync(&guard, &meta_path, &pending);
                    }
                    match apply_entries(node, &mut guard, batch.clone()) {
                        Err(rusqlite::Error::SqliteFailure(e, _))
                            if e.code == rusqlite::ErrorCode::DatabaseBusy && attempt < 20 =>
                        {
                            attempt += 1;
                            std::thread::sleep(std::time::Duration::from_millis(5 * attempt));
                        }
                        Ok((responses, effects, index)) => {
                            let wal_setting = if check_wal_setting {
                                Some(nest_meta::query::setting(
                                    &guard,
                                    nest_types::Setting::WalCheckpointSecs,
                                )?)
                            } else {
                                None
                            };
                            break Ok((responses, effects, index, wal_setting));
                        }
                        Err(e) => break Err(e),
                    }
                }
            })
            .await
            .map_err(io::Error::other)?
            .map_err(sm_err)?;
        if let Some(wal_setting) = updated_wal_setting {
            self.role.apply_wal_checkpoint_setting(wal_setting);
        }
        self.role.record_meta_applied(index);
        self.handler.on_event(&SmEvent::Applied { index, effects });
        if let Some((m_idx, m)) = last_membership {
            if is_non_voting_learner_in(&m, self.node) {
                self.role.maybe_enter_learner(m_idx).await?;
            } else if is_voter_in(&m, self.node) {
                self.role.record_voter_membership(m_idx);
                if self.role.is_learner() {
                    self.role.promote_to_voter(None, None, Some(m_idx)).await?;
                }
            }
        }
        for (responder, resp) in responders.into_iter().zip(responses) {
            if let Some(r) = responder {
                r.send(resp);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        SnapshotBuilder {
            #[cfg(test)]
            pause: self.pause.take(),
            meta_path: self.meta_path.clone(),
            snap_dir: self.snap_dir.clone(),
            current: self.current.clone(),
        }
    }

    async fn install_snapshot(&mut self, meta: &Meta, snapshot: SnapshotFile) -> io::Result<()> {
        let mem = meta.last_membership.membership();
        let is_voter = is_voter_in(mem, self.node);
        let is_learner = is_non_voting_learner_in(mem, self.node);
        if is_voter {
            let voter_idx = meta
                .last_membership
                .log_id()
                .or(meta.last_log_id)
                .map(|l| l.index());
            if let Some(v_idx) = voter_idx {
                self.role.record_voter_membership(v_idx);
            }
            if self.role.is_learner() {
                self.role.promote_to_voter(None, None, voter_idx).await?;
            }
        } else if !is_learner && self.role.is_learner() {
            self.role.promote_to_voter(None, None, None).await?;
        }
        let incoming = snapshot.0;
        let db = self.db.clone();
        let snap_dir = self.snap_dir.clone();
        let want = meta.last_log_id;
        let (final_path, persisted_wal_ckpt) =
            tokio::task::spawn_blocking(move || -> rusqlite::Result<(PathBuf, Option<u64>)> {
                let Some((embedded, id)) = snapshot_meta_of(&incoming)? else {
                    return Err(rusqlite::Error::InvalidQuery);
                };
                if embedded.last_log_id != want {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                let mut c = db.lock();
                c.restore(MAIN_DB, &incoming, None::<fn(rusqlite::backup::Progress)>)?;
                nest_meta::schema::init(&c)?;
                c.execute_batch(SM_SCHEMA)?;
                let wal_setting =
                    nest_meta::query::setting(&c, nest_types::Setting::WalCheckpointSecs)?;
                let fp = snap_dir.join(format!("snapshot-{id}.sqlite"));
                std::fs::rename(&incoming, &fp).map_err(|e| {
                    rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                        Some(e.to_string()),
                    )
                })?;
                Ok((fp, wal_setting))
            })
            .await
            .map_err(io::Error::other)?
            .map_err(sm_err)?;
        self.role.apply_wal_checkpoint_setting(persisted_wal_ckpt);
        let old = self.current.lock().replace(CurrentSnapshot {
            meta: meta.clone(),
            path: final_path.clone(),
        });
        if let Some(old) = old
            && old.path != final_path
        {
            let _ = std::fs::remove_file(old.path);
        }
        let index = meta.last_log_id.map(|l| l.index()).unwrap_or(0);
        self.role.record_meta_applied(index);
        if is_voter {
            let path = self.meta_path.clone();
            let sync_fd = self.sync_fd.clone();
            tokio::task::spawn_blocking(move || {
                crate::durability::sync_db_and_wal(&path, &sync_fd)
            })
            .await
            .map_err(io::Error::other)??;
            self.role.advance_local_durable_meta(index);
        }
        self.handler.on_event(&SmEvent::Resync { index });
        if is_learner {
            let m_idx = meta
                .last_membership
                .log_id()
                .map(|l| l.index())
                .unwrap_or(0);
            self.role.maybe_enter_learner(m_idx).await?;
        }
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        let cur = self.current.lock().clone();
        Ok(cur.map(|c| Snapshot {
            meta: c.meta,
            snapshot: SnapshotFile(c.path),
        }))
    }
}

pub struct SnapshotBuilder {
    #[cfg(test)]
    pause: Option<SnapshotPause>,
    meta_path: PathBuf,
    snap_dir: PathBuf,
    current: Arc<Mutex<Option<CurrentSnapshot>>>,
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    type SnapshotData = SnapshotFile;

    async fn build_snapshot(&mut self) -> io::Result<Snapshot> {
        let meta_path = self.meta_path.clone();
        let snap_dir = self.snap_dir.clone();
        let (meta, path) = tokio::task::spawn_blocking(move || -> rusqlite::Result<_> {
            let tmp = snap_dir.join(format!(
                "incoming-build-{:016x}.sqlite",
                rand::random::<u64>()
            ));
            // VACUUM INTO takes its own consistent read snapshot, so the
            // copy and the last_applied recorded inside it agree.
            let src = nest_meta::open_read(&meta_path)?;
            src.execute("VACUUM INTO ?1", params![tmp.to_string_lossy()])?;
            drop(src);
            let c = Connection::open(&tmp)?;
            let (last, _) = read_applied(&c)?;
            let id = format!(
                "{}-{}-{:08x}",
                last.map(|l| l.committed_leader_id().term).unwrap_or(0),
                last.map(|l| l.index()).unwrap_or(0),
                rand::random::<u32>()
            );
            // A restored snapshot may still carry the previous format's id.
            c.execute(
                "DELETE FROM sm_state WHERE k IN ('snapshot_id','snapshot_id_v4')",
                [],
            )?;
            c.execute(
                "INSERT INTO sm_state (k, v) VALUES (?1, ?2)",
                params![snapshot_key(&c)?, id.as_bytes()],
            )?;
            // Persist WAL mode in the header so a restore keeps the live
            // database in WAL mode.
            c.pragma_update(None, "journal_mode", "WAL")?;
            drop(c);
            let final_path = snap_dir.join(format!("snapshot-{id}.sqlite"));
            std::fs::rename(&tmp, &final_path).map_err(|e| {
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                    Some(e.to_string()),
                )
            })?;
            let (meta, _) = snapshot_meta_of(&final_path)?.expect("snapshot id was just written");
            Ok((meta, final_path))
        })
        .await
        .map_err(io::Error::other)?
        .map_err(sm_err)?;
        #[cfg(test)]
        if let Some((ready, resume)) = self.pause.take() {
            ready.send(()).unwrap();
            resume.await.unwrap();
        }
        let old = self.current.lock().replace(CurrentSnapshot {
            meta: meta.clone(),
            path: path.clone(),
        });
        if let Some(old) = old {
            let _ = std::fs::remove_file(old.path);
        }
        Ok(Snapshot {
            meta,
            snapshot: SnapshotFile(path),
        })
    }
}

#[tokio::test]
async fn compact_now_retries_after_an_older_build_finishes() {
    use crate::{MetaNode, MetaNodeConfig};
    use nest_rpc::{Rpc, RpcConfig};
    use nest_types::NodeId;
    use std::time::Duration;
    use tokio::sync::oneshot;
    let dir = tempfile::tempdir().unwrap();
    let rpc = Rpc::bind(RpcConfig {
        node: NodeId(1),
        cluster: "test".into(),
        secret: b"s".to_vec(),
        listen: "127.0.0.1:0".parse().unwrap(),
        connect_timeout: Duration::from_secs(1),
    })
    .await
    .unwrap();
    let cfg = MetaNodeConfig::new(rpc.node(), dir.path().into(), "test");
    let n = MetaNode::start(cfg, rpc.clone(), Arc::new(|_: &SmEvent| {}))
        .await
        .unwrap();
    n.bootstrap(
        [(
            1,
            openraft::BasicNode {
                addr: rpc.local_addr().to_string(),
            },
        )]
        .into(),
    )
    .await
    .unwrap();
    let write = || {
        n.propose(nest_meta::Command::SetSetting {
            name: "test".into(),
            value: None,
        })
    };
    write().await.unwrap();
    let (ready, copied) = oneshot::channel();
    let (resume, paused) = oneshot::channel();
    n.raft()
        .with_state_machine(move |sm| {
            sm.pause = Some((ready, paused));
            Box::pin(async {})
        })
        .await
        .unwrap();
    n.raft().trigger().snapshot().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), copied)
        .await
        .unwrap()
        .unwrap();
    write().await.unwrap();
    let target = n.applied_index();
    // Queue compaction behind the ongoing build. Fence the trigger through
    // the same Raft core before letting the stale snapshot finish.
    let mut compact = Box::pin(n.compact_now());
    assert!(futures::poll!(&mut compact).is_pending());
    n.raft().with_raft_state(|_| ()).await.unwrap();
    resume.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), compact)
        .await
        .unwrap()
        .unwrap();
    assert!(n.metrics().purged.unwrap().index() >= target);
    n.shutdown().await;
    rpc.shutdown();
}

#[tokio::test]
async fn delayed_retirement_cannot_remove_a_restored_listing() {
    use crate::Vote;
    use nest_meta::{Command, query};
    use nest_types::{FileId, Generation, NestError, NodeId, StoreId, Timestamp};
    let node = NodeId(1);
    let file = FileId(2);
    let generation = Generation(1);
    let store = StoreId(1);
    let listing = |c: &Connection| query::listing(c, file, generation, store).unwrap().unwrap();
    let entry = |index, seq, cmd| Entry {
        log_id: LogId::new(*Vote::new_committed(1, 1).leader_id(), index),
        payload: EntryPayload::Normal(Request {
            client: 1,
            seq,
            cmd,
        }),
    };
    let dir = tempfile::tempdir().unwrap();
    let open = || StateMachine::open(dir.path(), node, Arc::new(|_: &SmEvent| {})).unwrap();
    let mut sm = open();
    let backup = Command::PublishReplica {
        file,
        generation,
        store: StoreId(2),
    };
    apply_entries(
        node,
        &mut sm.db.lock(),
        vec![
            entry(0, 0, Command::ReserveFileIds { count: 1 }),
            entry(
                1,
                1,
                Command::Import {
                    parent: FileId::ROOT,
                    name: b"f".to_vec(),
                    file,
                    perm: 0o600,
                    size: 1,
                    mtime: Timestamp(1),
                    node,
                    sealed: false,
                    now: Timestamp(1),
                },
            ),
            entry(2, 2, backup),
        ],
    )
    .unwrap();

    // A mixed cluster still sends snapshots a 0.10.2 host can open.
    let snap = sm
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let incoming = dir.path().join("incoming");
    std::fs::copy(&snap.snapshot.0, &incoming).unwrap();
    assert_eq!(
        Connection::open(&incoming)
            .unwrap()
            .query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        3
    );
    sm.install_snapshot(&snap.meta, SnapshotFile(incoming))
        .await
        .unwrap();

    let old = Command::RetireListing {
        file,
        generation,
        store,
        allow_last: true,
        listing: 0,
    };
    let (responses, _, _) = apply_entries(
        node,
        &mut sm.db.lock(),
        vec![
            entry(3, 3, Command::EnableListingIds),
            entry(4, 4, old.clone()),
            entry(
                5,
                5,
                Command::PublishReplica {
                    file,
                    generation,
                    store,
                },
            ),
            entry(
                6,
                6,
                Command::RetireListing {
                    file,
                    generation,
                    store: StoreId(2),
                    allow_last: false,
                    listing: 0,
                },
            ),
        ],
    )
    .unwrap();
    assert!(responses.iter().all(|r| r.0.is_ok()));
    let restored = listing(&sm.db.lock());
    assert_ne!(restored, 0);
    drop(sm);
    let sm = open();
    let mut c = sm.db.lock();
    // First arrival of a different request held before append across restart.
    let (r, fx, _) = apply_entries(node, &mut c, vec![entry(7, 7, old.clone())]).unwrap();
    assert_eq!(r[0].0, Err(NestError::Stale));
    assert!(fx.is_empty());
    let end = (DEDUP_WINDOW as u64 / 1024 + 1) * 1024;
    for start in (8..=end).step_by(4096) {
        let blanks = (start..=(start + 4095).min(end))
            .map(|i| Entry {
                log_id: LogId::new(*Vote::new_committed(1, 1).leader_id(), i),
                payload: EntryPayload::Blank,
            })
            .collect();
        apply_entries(node, &mut c, blanks).unwrap();
    }
    assert_eq!(
        c.query_row("SELECT count(*) FROM sm_dedup", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    let (r, fx, _) = apply_entries(node, &mut c, vec![entry(end + 1, 4, old)]).unwrap();
    assert_eq!(r[0].0, Err(NestError::Stale));
    assert!(fx.is_empty());
    assert_eq!(listing(&c), restored);
}
