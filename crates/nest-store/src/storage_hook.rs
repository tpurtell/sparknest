//! Test-only storage observability for `nest-store`.
//!
//! Compiled only under `#[cfg(any(test, feature = "test-hooks"))]` so release
//! builds of `sparknestd` contain zero hook state or call sites.
//!
//! Scoped by store root directory so parallel tests never interfere with each
//! other. When no guard is registered, every entry point returns after one
//! atomic load.

use crate::ObjectKey;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

static ACTIVE: AtomicBool = AtomicBool::new(false);
static HOOKS: RwLock<Vec<Arc<HookState>>> = RwLock::new(Vec::new());
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Ordered object-store persistence event recorded by a [`StoreHookGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreEventKind {
    HardLink { key: ObjectKey },
    Reflink { key: ObjectKey },
    CommitStaging { key: ObjectKey },
    IsolateReflink { key: ObjectKey },
    IsolateCopy { key: ObjectKey, bytes: u64 },
    SyncObjectData { key: ObjectKey },
    SyncObject { key: ObjectKey },
    SyncDir { shard: u8 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreHookEvent {
    pub kind: StoreEventKind,
}

type Observer = Arc<dyn Fn(StoreEventKind) + Send + Sync>;

struct HookState {
    id: u64,
    root: PathBuf,
    events: Mutex<Vec<StoreHookEvent>>,
    observer: Mutex<Option<Observer>>,
}

/// RAII handle for a directory-scoped object-store hook. Dropping it
/// unregisters the hook immediately.
pub struct StoreHookGuard {
    state: Arc<HookState>,
}

impl StoreHookGuard {
    /// Register a hook matching an [`crate::ObjectStore`] rooted at (or inside)
    /// `root`.
    pub fn register(root: impl Into<PathBuf>) -> Self {
        let root = root.into();
        let root = std::fs::canonicalize(&root).unwrap_or(root);
        let state = Arc::new(HookState {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            root,
            events: Mutex::new(Vec::new()),
            observer: Mutex::new(None),
        });
        let mut hooks = HOOKS.write().unwrap_or_else(|e| e.into_inner());
        hooks.push(state.clone());
        ACTIVE.store(true, Ordering::Release);
        StoreHookGuard { state }
    }

    /// Install an optional synchronous observer called in event order whenever
    /// a matching object-store event is recorded (used to assert cross-crate
    /// ordering against `nest-raft::storage_hook::HookGuard`).
    pub fn set_observer(&self, cb: Option<Observer>) {
        *self
            .state
            .observer
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = cb;
    }

    pub fn events(&self) -> Vec<StoreHookEvent> {
        self.state
            .events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn reset(&self) {
        self.state
            .events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// Exact set of objects proven durable by the recorded event stream:
    /// an object is durable iff BOTH its file data/inode (`SyncObject`) AND its
    /// parent shard directory (`SyncDir` strictly after link/rename) were
    /// fsynced.
    pub fn durable_objects(&self) -> HashSet<ObjectKey> {
        let events = self.events();
        durable_objects_from_events(&events)
    }
}

/// Compute the set of durable [`ObjectKey`]s from an ordered event log.
pub fn durable_objects_from_events(events: &[StoreHookEvent]) -> HashSet<ObjectKey> {
    let mut pre_synced: HashSet<ObjectKey> = HashSet::new();
    let mut state: HashMap<ObjectKey, (bool, bool)> = HashMap::new();
    for ev in events {
        match ev.kind {
            StoreEventKind::HardLink { key }
            | StoreEventKind::Reflink { key }
            | StoreEventKind::IsolateReflink { key }
            | StoreEventKind::IsolateCopy { key, .. } => {
                pre_synced.remove(&key);
                state.insert(key, (false, false));
            }
            StoreEventKind::CommitStaging { key } => {
                let file_synced = pre_synced.remove(&key);
                state.insert(key, (file_synced, false));
            }
            StoreEventKind::SyncObjectData { .. } => {}
            StoreEventKind::SyncObject { key } => {
                if let Some(entry) = state.get_mut(&key) {
                    entry.0 = true;
                } else {
                    pre_synced.insert(key);
                    state.insert(key, (true, false));
                }
            }
            StoreEventKind::SyncDir { shard } => {
                for (&key, entry) in &mut state {
                    if (key.file.0 & 0xff) as u8 == shard {
                        entry.1 = true;
                    }
                }
            }
        }
    }
    state
        .into_iter()
        .filter_map(|(k, (file_synced, dir_synced))| (file_synced && dir_synced).then_some(k))
        .collect()
}

/// Parse an on-disk object filename (`<file:016x>.<gen:x>`) into its [`ObjectKey`].
pub fn parse_object_name(name: &str) -> Option<ObjectKey> {
    crate::parse_name(name)
}

impl Drop for StoreHookGuard {
    fn drop(&mut self) {
        let mut hooks = HOOKS.write().unwrap_or_else(|e| e.into_inner());
        hooks.retain(|h| h.id != self.state.id);
        if hooks.is_empty() {
            ACTIVE.store(false, Ordering::Release);
        }
    }
}

fn find_matching(root: &Path) -> Vec<Arc<HookState>> {
    if !ACTIVE.load(Ordering::Acquire) {
        return Vec::new();
    }
    let canon = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    HOOKS
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .filter(|h| canon == h.root || canon.starts_with(&h.root))
        .cloned()
        .collect()
}

fn record(root: &Path, kind: StoreEventKind) {
    let matched = find_matching(root);
    if matched.is_empty() {
        return;
    }
    for h in &matched {
        h.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(StoreHookEvent { kind });
        let cb = h.observer.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(cb) = cb {
            cb(kind);
        }
    }
}

pub(crate) fn on_hard_link(root: &Path, key: ObjectKey) {
    record(root, StoreEventKind::HardLink { key });
}

pub(crate) fn on_reflink(root: &Path, key: ObjectKey) {
    record(root, StoreEventKind::Reflink { key });
}

pub(crate) fn on_commit_staging(root: &Path, key: ObjectKey) {
    record(root, StoreEventKind::CommitStaging { key });
}

pub(crate) fn on_isolate_reflink(root: &Path, key: ObjectKey) {
    record(root, StoreEventKind::IsolateReflink { key });
}

pub(crate) fn on_isolate_copy(root: &Path, key: ObjectKey, bytes: u64) {
    record(root, StoreEventKind::IsolateCopy { key, bytes });
}

pub(crate) fn on_sync_object_data(root: &Path, key: ObjectKey) {
    record(root, StoreEventKind::SyncObjectData { key });
}

pub(crate) fn on_sync_object(root: &Path, key: ObjectKey) {
    record(root, StoreEventKind::SyncObject { key });
}

pub(crate) fn on_sync_dir(root: &Path, shard: u8) {
    record(root, StoreEventKind::SyncDir { shard });
}
