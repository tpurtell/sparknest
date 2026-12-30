//! Test-only storage observability and fault injection for `nest-raft`.
//!
//! Compiled only under `#[cfg(any(test, feature = "test-hooks"))]` so release
//! builds of `sparknestd` contain zero hook state or call sites.
//!
//! Scoped by state directory so parallel tests never interfere with each
//! other. When no guard is registered, every entry point returns after one
//! atomic load.

use parking_lot::{Mutex, RwLock};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

static ACTIVE: AtomicBool = AtomicBool::new(false);
static HOOKS: RwLock<Vec<Arc<HookState>>> = RwLock::new(Vec::new());

/// Which database file an event belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DbKind {
    Raft,
    Meta,
}

/// Which real fsync operation fired.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FsyncKind {
    SaveVote,
    WalRestart,
    Checkpoint,
    SyncWal,
    PromotionFlush,
    DurableLog,
}

/// Ordered storage event recorded by a [`HookGuard`] (used to verify exact
/// durability ordering, e.g. `meta.sqlite` synced before `raft.sqlite`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
    DiskWrite,
    Fsync(FsyncKind),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HookEvent {
    pub db: DbKind,
    pub kind: EventKind,
}

#[derive(Default)]
struct Counters {
    raft_fsyncs: AtomicU64,
    meta_fsyncs: AtomicU64,
    save_vote_fsyncs: AtomicU64,
    wal_restart_fsyncs: AtomicU64,
    checkpoint_fsyncs: AtomicU64,
    sync_wal_fsyncs: AtomicU64,
    promotion_fsyncs: AtomicU64,
    durable_log_fsyncs: AtomicU64,
    raft_disk_writes: AtomicU64,
    meta_disk_writes: AtomicU64,
}

/// Snapshot of counters collected by a [`HookGuard`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub raft_fsyncs: u64,
    pub meta_fsyncs: u64,
    pub save_vote_fsyncs: u64,
    pub wal_restart_fsyncs: u64,
    pub checkpoint_fsyncs: u64,
    pub sync_wal_fsyncs: u64,
    pub promotion_fsyncs: u64,
    pub durable_log_fsyncs: u64,
    pub raft_disk_writes: u64,
    pub meta_disk_writes: u64,
}

impl Stats {
    pub fn total_fsyncs(&self) -> u64 {
        self.raft_fsyncs + self.meta_fsyncs
    }
}

type EventObserver = Arc<dyn Fn(HookEvent) + Send + Sync>;

struct HookState {
    id: u64,
    dir: PathBuf,
    fsync_delay_us: AtomicU64,
    raft_write_delay_us: AtomicU64,
    meta_write_delay_us: AtomicU64,
    fail_checkpoint: AtomicBool,
    fail_shutdown_sync: AtomicBool,
    counters: Counters,
    events: Mutex<Vec<HookEvent>>,
    observer: Mutex<Option<EventObserver>>,
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// RAII handle for a directory-scoped storage hook. Dropping it unregisters
/// the hook immediately.
pub struct HookGuard {
    state: Arc<HookState>,
}

impl HookGuard {
    /// Register a hook matching all database paths inside `dir`.
    pub fn register(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        let dir = std::fs::canonicalize(&dir).unwrap_or(dir);
        let state = Arc::new(HookState {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            dir,
            fsync_delay_us: AtomicU64::new(0),
            raft_write_delay_us: AtomicU64::new(0),
            meta_write_delay_us: AtomicU64::new(0),
            fail_checkpoint: AtomicBool::new(false),
            fail_shutdown_sync: AtomicBool::new(false),
            counters: Counters::default(),
            events: Mutex::new(Vec::new()),
            observer: Mutex::new(None),
        });
        let mut hooks = HOOKS.write();
        hooks.push(state.clone());
        ACTIVE.store(true, Ordering::Release);
        HookGuard { state }
    }

    /// Delay injected on every real fsync (`SaveVote`, `WalRestart` when
    /// `synchronous != OFF`, `Checkpoint`, `SyncWal`, `PromotionFlush`).
    pub fn set_fsync_delay(&self, d: Duration) {
        self.state.fsync_delay_us.store(
            d.as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }

    /// Delay injected on every SQLite disk write to `raft.sqlite`.
    pub fn set_raft_write_delay(&self, d: Duration) {
        self.state.raft_write_delay_us.store(
            d.as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }

    /// Delay injected on every SQLite disk write to `meta.sqlite`.
    pub fn set_meta_write_delay(&self, d: Duration) {
        self.state.meta_write_delay_us.store(
            d.as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }

    /// Force background WAL checkpoints on matching databases to fail with a
    /// synthetic non-busy I/O error (used to test fatal checkpoint handling
    /// even when SQLite's in-process `pUnused` pool holds an `O_RDWR` fd).
    pub fn set_checkpoint_fail(&self, fail: bool) {
        self.state.fail_checkpoint.store(fail, Ordering::Release);
    }

    /// Force orderly-shutdown Raft/meta flush & fsync on matching databases to
    /// fail with a synthetic I/O error (#1433 / Review #5394).
    pub fn set_shutdown_sync_fail(&self, fail: bool) {
        self.state.fail_shutdown_sync.store(fail, Ordering::Release);
    }

    pub fn stats(&self) -> Stats {
        let c = &self.state.counters;
        Stats {
            raft_fsyncs: c.raft_fsyncs.load(Ordering::Relaxed),
            meta_fsyncs: c.meta_fsyncs.load(Ordering::Relaxed),
            save_vote_fsyncs: c.save_vote_fsyncs.load(Ordering::Relaxed),
            wal_restart_fsyncs: c.wal_restart_fsyncs.load(Ordering::Relaxed),
            checkpoint_fsyncs: c.checkpoint_fsyncs.load(Ordering::Relaxed),
            sync_wal_fsyncs: c.sync_wal_fsyncs.load(Ordering::Relaxed),
            promotion_fsyncs: c.promotion_fsyncs.load(Ordering::Relaxed),
            durable_log_fsyncs: c.durable_log_fsyncs.load(Ordering::Relaxed),
            raft_disk_writes: c.raft_disk_writes.load(Ordering::Relaxed),
            meta_disk_writes: c.meta_disk_writes.load(Ordering::Relaxed),
        }
    }

    pub fn events(&self) -> Vec<HookEvent> {
        self.state.events.lock().clone()
    }

    /// Install an optional synchronous observer called in event order whenever
    /// a matching Raft/meta storage event is recorded.
    pub fn set_observer(&self, cb: Option<EventObserver>) {
        *self.state.observer.lock() = cb;
    }

    pub fn reset_stats(&self) {
        let c = &self.state.counters;
        c.raft_fsyncs.store(0, Ordering::Relaxed);
        c.meta_fsyncs.store(0, Ordering::Relaxed);
        c.save_vote_fsyncs.store(0, Ordering::Relaxed);
        c.wal_restart_fsyncs.store(0, Ordering::Relaxed);
        c.checkpoint_fsyncs.store(0, Ordering::Relaxed);
        c.sync_wal_fsyncs.store(0, Ordering::Relaxed);
        c.promotion_fsyncs.store(0, Ordering::Relaxed);
        c.durable_log_fsyncs.store(0, Ordering::Relaxed);
        c.raft_disk_writes.store(0, Ordering::Relaxed);
        c.meta_disk_writes.store(0, Ordering::Relaxed);
        self.state.events.lock().clear();
    }
}

impl Drop for HookGuard {
    fn drop(&mut self) {
        let mut hooks = HOOKS.write();
        hooks.retain(|h| h.id != self.state.id);
        if hooks.is_empty() {
            ACTIVE.store(false, Ordering::Release);
        }
    }
}

fn db_kind(path: &Path) -> DbKind {
    if path
        .file_name()
        .is_some_and(|n| n.to_string_lossy().starts_with("meta"))
    {
        DbKind::Meta
    } else {
        DbKind::Raft
    }
}

fn find_matching(path: &Path) -> Vec<Arc<HookState>> {
    if !ACTIVE.load(Ordering::Acquire) {
        return Vec::new();
    }
    let parent = path.parent().unwrap_or(path);
    let canon = std::fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
    HOOKS
        .read()
        .iter()
        .filter(|h| canon.starts_with(&h.dir))
        .cloned()
        .collect()
}

pub(crate) fn on_fsync(path: &Path, kind: FsyncKind) {
    let matched = find_matching(path);
    if matched.is_empty() {
        return;
    }
    let db = db_kind(path);
    let mut max_delay = 0u64;
    for h in &matched {
        match db {
            DbKind::Raft => {
                h.counters.raft_fsyncs.fetch_add(1, Ordering::Relaxed);
            }
            DbKind::Meta => {
                h.counters.meta_fsyncs.fetch_add(1, Ordering::Relaxed);
            }
        }
        match kind {
            FsyncKind::SaveVote => {
                h.counters.save_vote_fsyncs.fetch_add(1, Ordering::Relaxed);
            }
            FsyncKind::WalRestart => {
                h.counters
                    .wal_restart_fsyncs
                    .fetch_add(1, Ordering::Relaxed);
            }
            FsyncKind::Checkpoint => {
                h.counters.checkpoint_fsyncs.fetch_add(1, Ordering::Relaxed);
            }
            FsyncKind::SyncWal => {
                h.counters.sync_wal_fsyncs.fetch_add(1, Ordering::Relaxed);
            }
            FsyncKind::PromotionFlush => {
                h.counters.promotion_fsyncs.fetch_add(1, Ordering::Relaxed);
            }
            FsyncKind::DurableLog => {
                h.counters
                    .durable_log_fsyncs
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        let ev = HookEvent {
            db,
            kind: EventKind::Fsync(kind),
        };
        h.events.lock().push(ev);
        if let Some(cb) = h.observer.lock().clone() {
            cb(ev);
        }
        max_delay = max_delay.max(h.fsync_delay_us.load(Ordering::Relaxed));
    }
    if max_delay > 0 {
        std::thread::sleep(Duration::from_micros(max_delay));
    }
}

pub(crate) fn on_disk_write(path: &Path) {
    let matched = find_matching(path);
    if matched.is_empty() {
        return;
    }
    let db = db_kind(path);
    let mut max_delay = 0u64;
    for h in &matched {
        match db {
            DbKind::Raft => {
                h.counters.raft_disk_writes.fetch_add(1, Ordering::Relaxed);
                max_delay = max_delay.max(h.raft_write_delay_us.load(Ordering::Relaxed));
            }
            DbKind::Meta => {
                h.counters.meta_disk_writes.fetch_add(1, Ordering::Relaxed);
                max_delay = max_delay.max(h.meta_write_delay_us.load(Ordering::Relaxed));
            }
        }
        let ev = HookEvent {
            db,
            kind: EventKind::DiskWrite,
        };
        h.events.lock().push(ev);
        if let Some(cb) = h.observer.lock().clone() {
            cb(ev);
        }
    }
    if max_delay > 0 {
        std::thread::sleep(Duration::from_micros(max_delay));
    }
}

/// If a prior checkpoint backfilled the entire WAL (`nBackfill == mxFrame`),
/// SQLite's next writer transaction runs `walRestartLog` and calls
/// `sqlite3OsSync(pWalFd, CKPT_SYNC_FLAGS)` whenever `PRAGMA synchronous != OFF`.
pub(crate) fn maybe_wal_restart_fsync(
    c: &rusqlite::Connection,
    path: &Path,
    wal_restart_pending: &AtomicBool,
) {
    if !wal_restart_pending.swap(false, Ordering::AcqRel) {
        return;
    }
    if !ACTIVE.load(Ordering::Acquire) {
        return;
    }
    let sync_mode: i64 = c
        .pragma_query_value(None, "synchronous", |r| r.get(0))
        .unwrap_or(1);
    if sync_mode != 0 {
        on_fsync(path, FsyncKind::WalRestart);
    }
}

pub(crate) fn should_fail_checkpoint(path: &Path) -> bool {
    find_matching(path)
        .iter()
        .any(|h| h.fail_checkpoint.load(Ordering::Acquire))
}

pub(crate) fn should_fail_shutdown_sync(path: &Path) -> bool {
    find_matching(path)
        .iter()
        .any(|h| h.fail_shutdown_sync.load(Ordering::Acquire))
}
