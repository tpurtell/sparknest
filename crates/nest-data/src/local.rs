use crate::claim::{Claim, Claims, Removal};
use nest_meta::{Effect, query};
use nest_raft::{EffectHandler, MetaNode, SmEvent};
use nest_store::{ObjectKey, ObjectStore};
use nest_types::{FileId, Generation, NestError, NestResult, NodeId, SessionId, StoreId};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use tokio::sync::{Notify, OwnedRwLockWriteGuard, RwLock, mpsc, watch};

/// Object operations are sharded by file id so that operations on one file
/// run in apply order while different files proceed in parallel.
const SHARDS: usize = 8;

/// Pre-delete replacement `fsync` workers are sharded separately by file id so
/// slow disk syncs never stall hot object writes (`ObjOp::Prepare`) or plain
/// deletes on the 8 object-op shards, while preserving per-file rewrite-chain
/// ordering (`gen 1 -> gen 2 -> gen 3`) and bounding concurrency (#1626).
const SYNC_SHARDS: usize = 4;

/// How long until a deletion that found its object claimed looks again.
const CLAIMED_RETRY: std::time::Duration = std::time::Duration::from_millis(200);

/// Minimum interval between repeated log lines for a persistently failing
/// `sync_replacement_before_delete` retry (#1603 R4).
const SYNC_RETRY_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// Maximum object size copied on a non-reflink filesystem (ext4/tmpfs) to keep
/// the previous generation intact during a non-truncating rewrite without a
/// synchronous metadata barrier. Larger single-link objects sync metadata
/// durably first and rekey in place.
const REWRITE_COPY_THRESHOLD: u64 = 4 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SyncFaultKind {
    Missing,
    Io,
}

#[derive(Clone, Copy, Debug)]
struct FaultLogEntry {
    kind: SyncFaultKind,
    last_logged: std::time::Instant,
    suppressed: u64,
}

/// Per-object log rate limiter for persistent `sync_replacement_before_delete`
/// retries: logs the first failure immediately, suppresses repeats within
/// `interval` while counting them, logs again once `interval` elapses (or when
/// the failure kind changes), and clears state on recovery.
#[derive(Default)]
struct FaultLogLimiter {
    entries: HashMap<(StoreId, ObjectKey), FaultLogEntry>,
}

impl FaultLogLimiter {
    /// Record a retryable failure at `now`. Returns `Some(suppressed)` when the
    /// caller should emit a log line now, or `None` when suppressed.
    fn record_at(
        &mut self,
        store: StoreId,
        key: ObjectKey,
        kind: SyncFaultKind,
        now: std::time::Instant,
        interval: std::time::Duration,
    ) -> Option<u64> {
        match self.entries.get_mut(&(store, key)) {
            None => {
                self.entries.insert(
                    (store, key),
                    FaultLogEntry {
                        kind,
                        last_logged: now,
                        suppressed: 0,
                    },
                );
                Some(0)
            }
            Some(entry) => {
                if entry.kind != kind
                    || now.saturating_duration_since(entry.last_logged) >= interval
                {
                    let suppressed = std::mem::take(&mut entry.suppressed);
                    entry.kind = kind;
                    entry.last_logged = now;
                    Some(suppressed)
                } else {
                    entry.suppressed = entry.suppressed.saturating_add(1);
                    None
                }
            }
        }
    }

    fn record(&mut self, store: StoreId, key: ObjectKey, kind: SyncFaultKind) -> Option<u64> {
        self.record_at(
            store,
            key,
            kind,
            std::time::Instant::now(),
            SYNC_RETRY_LOG_INTERVAL,
        )
    }

    /// Clear throttle state once the object recovers or leaves the retry loop.
    /// Returns the number of suppressed repeats since the last emitted log if
    /// an entry existed.
    fn clear(&mut self, store: StoreId, key: ObjectKey) -> Option<u64> {
        self.entries.remove(&(store, key)).map(|e| e.suppressed)
    }
}

/// A local or archive object delete held until a majority of voters has
/// durably persisted `meta.sqlite` through `index` (#1603).
#[derive(Clone, Copy, Debug)]
struct HeldDelete {
    index: u64,
    archive: bool,
    /// Optional replacement object (e.g. a rewrite's new generation created
    /// without inline fsync on the first-write path) that must be synced along
    /// with its shard dir BEFORE this old generation is unlinked.
    sync_before: Option<ObjectKey>,
}

/// A local delete whose invalidating metadata is already durable on a voter
/// majority, currently waiting for its replacement object (+ shard dir) to be
/// durably synced off the 8 hot object-op shard queues (#1626).
#[derive(Clone, Copy, Debug)]
struct PendingSyncDelete {
    index: u64,
    target: ObjectKey,
    seq: u64,
}

/// Why an object delete is currently gated from unlinking on disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeleteHold {
    /// Waiting for voter majority metadata durability (#1603).
    Meta,
    /// Waiting for off-shard replacement object fsync (#1626).
    ReplacementSync,
}

/// Per-node gate tracking invalidated deletes waiting either for durable voter
/// metadata (`held`) or for an off-shard replacement object fsync
/// (`pending_sync`) before their `ObjOp::Delete` is dispatched to `shards`.
///
/// Keeping both maps under one mutex prevents lock-order inversions and makes
/// transitions (`held` -> `pending_sync` + sync channel, `pending_sync` ->
/// shard delete channel) atomic with respect to `drain_ops()`,
/// `drain_in_flight()`, `is_delete_held()`, `reconcile()`, and `fsck()`.
#[derive(Default)]
struct DeleteGate {
    held: HashMap<(StoreId, ObjectKey), HeldDelete>,
    pending_sync: HashMap<(StoreId, ObjectKey), PendingSyncDelete>,
    next_sync_seq: u64,
    /// Set once shutdown closes producer admission into `shards`, `sync_shards`,
    /// and delete releases. While true, only already-accepted in-flight
    /// `pending_sync` completions may submit their follow-up `ObjOp::Delete`.
    shutdown_closed: bool,
}

impl DeleteGate {
    fn hold_state(&self, store: StoreId, key: ObjectKey) -> Option<DeleteHold> {
        if self.held.contains_key(&(store, key)) {
            Some(DeleteHold::Meta)
        } else if self.pending_sync.contains_key(&(store, key)) {
            Some(DeleteHold::ReplacementSync)
        } else {
            None
        }
    }

    fn is_empty(&self) -> bool {
        self.held.is_empty() && self.pending_sync.is_empty()
    }

    fn distinct_len(&self) -> usize {
        self.held.len()
            + self
                .pending_sync
                .keys()
                .filter(|k| !self.held.contains_key(*k))
                .count()
    }

    fn insert_held(
        &mut self,
        store: StoreId,
        key: ObjectKey,
        index: u64,
        archive: bool,
        sync_before: Option<ObjectKey>,
    ) {
        self.held
            .entry((store, key))
            .and_modify(|h| {
                h.index = h.index.max(index);
                h.archive = archive;
                if let Some(target) = sync_before {
                    h.sync_before = match h.sync_before {
                        Some(prev) if prev.generation > target.generation => Some(prev),
                        _ => Some(target),
                    };
                }
            })
            .or_insert(HeldDelete {
                index,
                archive,
                sync_before,
            });
    }

    fn begin_sync(
        &mut self,
        store: StoreId,
        key: ObjectKey,
        index: u64,
        target: ObjectKey,
    ) -> (ObjectKey, u64) {
        let seq = self.next_sync_seq;
        self.next_sync_seq = self.next_sync_seq.wrapping_add(1);
        let (merged_index, merged_target) = match self.pending_sync.get(&(store, key)) {
            Some(prev) => (
                prev.index.max(index),
                if target.generation >= prev.target.generation {
                    target
                } else {
                    prev.target
                },
            ),
            None => (index, target),
        };
        self.pending_sync.insert(
            (store, key),
            PendingSyncDelete {
                index: merged_index,
                target: merged_target,
                seq,
            },
        );
        (merged_target, seq)
    }

    /// Cancel any superseded held or pending-sync delete covered by a newer
    /// `Effect::ReplicaPublished` at `index`. Returns `true` if a pending
    /// replacement sync was cancelled.
    fn cancel_on_publish(&mut self, store: StoreId, key: ObjectKey, index: u64) -> bool {
        if self
            .held
            .get(&(store, key))
            .is_some_and(|h| h.index <= index)
        {
            self.held.remove(&(store, key));
        }
        if self
            .pending_sync
            .get(&(store, key))
            .is_some_and(|p| p.index <= index)
        {
            self.pending_sync.remove(&(store, key));
            true
        } else {
            false
        }
    }
}

#[derive(Debug)]
enum ObjOp {
    /// Remove a fenced object (invalidated replica or dead working object)
    /// from one of this host's stores. Any required replacement object fsync
    /// has already completed on `sync_shards` (#1626).
    Delete { store: StoreId, key: ObjectKey },
    /// Make the owner's working object exist: clone/convert `from` or start
    /// empty. `index` is the Raft log index that granted ownership.
    Prepare {
        key: ObjectKey,
        from: Option<ObjectKey>,
        index: u64,
    },
    /// Barrier acknowledged once every earlier operation on this shard has
    /// finished executing.
    Flush(tokio::sync::oneshot::Sender<()>),
}

#[derive(Debug)]
enum SyncOp {
    /// Ensure `target` (and its shard directory) is durable on `store` before
    /// submitting `ObjOp::Delete { store, key }` to `shards` (#1626). `seq`
    /// identifies the active [`PendingSyncDelete`] entry in `delete_gate`.
    SyncAndDelete {
        store: StoreId,
        key: ObjectKey,
        target: ObjectKey,
        seq: u64,
    },
    /// Barrier acknowledged once every earlier sync operation on this sync
    /// shard has finished executing (and submitted any resulting
    /// `ObjOp::Delete`).
    Flush(tokio::sync::oneshot::Sender<()>),
}

enum RunOutcome {
    Done,
    /// Non-reflink large single-link rewrite: sync metadata through `index`
    /// durably before rekeying `from` to `key` in place.
    NeedDurableBeforeRekey {
        key: ObjectKey,
        from: ObjectKey,
        index: u64,
    },
}

/// First store id used for archive stores; lower ids are node live stores.
pub const ARCHIVE_STORE_BASE: u64 = StoreId::ARCHIVE_BASE;

/// Whether `store` is an archive store (as opposed to a host's live store
/// or one of its disks).
pub fn is_archive(store: StoreId) -> bool {
    store.is_archive()
}

/// Configuration of an archive store (the `config` JSON of its row).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ArchiveConfig {
    pub path: String,
    pub gateways: Vec<NodeId>,
}

/// Configuration of one of a host's extra disks (ADR-073).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct DiskConfig {
    pub path: String,
}

/// An archive store this node is a gateway for, or one of its own disks
/// (ADR-073: the same marker rule, so an unmounted disk's empty mountpoint
/// is never read or written).
pub struct Archive {
    pub id: StoreId,
    pub name: String,
    pub config: ArchiveConfig,
    pub identity: String,
    pub store: Arc<ObjectStore>,
    /// Last marker check: (when, result).
    checked: parking_lot::Mutex<Option<(std::time::Instant, bool)>>,
}

impl Archive {
    /// Healthy means the marker is present: never read from or write into an
    /// unmounted share's empty mountpoint. Checked at most every few
    /// seconds: this runs on the metadata apply path, and reading the marker
    /// on a saturated disk once stalled raptor's applies for minutes.
    pub fn healthy(&self) -> bool {
        if let Some((at, ok)) = *self.checked.lock()
            && at.elapsed() < std::time::Duration::from_secs(5)
        {
            return ok;
        }
        self.healthy_now()
    }

    /// The marker read now (explicit health checks: `nest store ls`).
    pub fn healthy_now(&self) -> bool {
        let ok = nest_store::marker_ok(std::path::Path::new(&self.config.path), &self.identity);
        *self.checked.lock() = Some((std::time::Instant::now(), ok));
        ok
    }
}

/// An observer of applied effects, with the log index of the batch that
/// produced them.
pub type EffectTap = Arc<dyn Fn(u64, &Effect) + Send + Sync>;

#[derive(Default)]
pub(crate) struct State {
    pub(crate) session: Option<SessionId>,
    /// Local open handles per file (maintained by the FUSE frontend).
    pub(crate) open: HashMap<FileId, u32>,
    /// Orphans this node must release once its handles close.
    pub(crate) orphans_held: HashSet<FileId>,
    /// Orphans ready to be released in the next batch.
    pub(crate) release: Vec<FileId>,
    /// Copies that must not be served, by store: deletion is in flight.
    pub(crate) fenced: HashSet<(StoreId, ObjectKey)>,
    /// Working objects ready for writes.
    pub(crate) ready: HashSet<ObjectKey>,
    /// Working objects kept on one of this host's disks instead of its
    /// primary (ADR-077); metadata knows only the owner, not the disk.
    pub(crate) working_on: HashMap<ObjectKey, StoreId>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReconcileReport {
    pub kept: usize,
    pub deleted: Vec<ObjectKey>,
    /// Working objects recovered from the previous generation.
    pub rekeyed: Vec<ObjectKey>,
    /// Working objects that had to be recreated (content lost).
    pub recreated: Vec<ObjectKey>,
    /// Replicas metadata says we hold but the disk does not.
    pub missing: Vec<ObjectKey>,
    /// Objects nothing lists here, kept because the host is held (ADR-090).
    pub held: usize,
}

/// What releasing a held host did (ADR-090).
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ReleaseReport {
    /// It was held (false: nothing to release).
    pub was_held: bool,
    /// Objects removed by the sweep that followed.
    pub removed: u64,
    /// Objects nothing listed here when asked.
    pub unlisted: u64,
}

pub struct DataNode {
    pub(crate) id: NodeId,
    pub(crate) store: Arc<ObjectStore>,
    pub(crate) meta: OnceLock<Arc<MetaNode>>,
    shards: Vec<mpsc::UnboundedSender<ObjOp>>,
    /// Dedicated pre-delete replacement sync queues off the 8 hot object-op
    /// shards (#1626).
    sync_shards: Vec<mpsc::UnboundedSender<SyncOp>>,
    /// Object operations share it. A scan of the store has it alone, so one
    /// scan at a time, and none next to an operation.
    work: Arc<RwLock<()>>,
    /// `work`, held from the start until the first check is done.
    starting: Mutex<Option<OwnedRwLockWriteGuard<()>>>,
    /// Tests: run before a lost copy is retired.
    #[cfg(debug_assertions)]
    pub before_retire: nest_store::Hook,
    /// Tests: run at the start of a primary-store reconciliation pass (while
    /// holding the exclusive `work` write lock).
    #[cfg(debug_assertions)]
    pub before_reconcile: nest_store::Hook,
    /// Tests: run by the next `walk` whose closure has this text in its type
    /// name, on its blocking thread, before it reads anything.
    #[cfg(debug_assertions)]
    pub before_walk: Mutex<Option<(&'static str, nest_store::Hook)>>,
    /// Tests: run on a pre-delete sync worker's blocking thread right before
    /// `sync_replacement_before_delete` executes (#1626).
    #[cfg(debug_assertions)]
    pub before_pre_delete_sync: nest_store::Hook,
    /// Tests: run in `spawn_delete_releaser` right after passing its stop check
    /// with ready held deletes and right before calling
    /// `release_ready_held_deletes` (#1626).
    #[cfg(debug_assertions)]
    pub before_releaser_release: nest_store::Hook,
    /// Tests: run in `submit_sync_later` right after waking and passing its
    /// stop check, right before acquiring `delete_gate` to re-enqueue (#1626).
    #[cfg(debug_assertions)]
    pub before_sync_retry_enqueue: nest_store::Hook,
    /// Tests: run in `submit_later` right after waking and passing its stop
    /// check, right before acquiring `delete_gate` to re-enqueue (#1626).
    #[cfg(debug_assertions)]
    pub before_op_retry_enqueue: nest_store::Hook,
    /// Tests: run in `reconcile` right after passing its initial shutdown
    /// check, right before acquiring the exclusive `work` write lock (#1626).
    #[cfg(debug_assertions)]
    pub before_reconcile_lock: nest_store::Hook,
    /// Tests: how many of the next `try_writing` fail.
    #[cfg(debug_assertions)]
    pub failing_reads: AtomicU64,
    /// Tests: `lists` fails for this object, once.
    #[cfg(debug_assertions)]
    pub failing_list: Mutex<Option<ObjectKey>>,
    pub(crate) st: Mutex<State>,
    /// Who is at which unlisted object.
    pub(crate) claims: Arc<Claims>,
    /// Invalidated local/archive objects gated on voter metadata durability
    /// (#1603) or off-shard pre-delete replacement sync (#1626).
    delete_gate: Mutex<DeleteGate>,
    /// Per-object log rate limiter for persistent `sync_replacement_before_delete`
    /// retries (#1603 R4).
    sync_fault_log: Mutex<FaultLogLimiter>,
    held_notify: Arc<Notify>,
    ready_notify: Notify,
    pub(crate) release_notify: Notify,
    /// Woken whenever locks are released anywhere in the cluster.
    pub(crate) lock_notify: Notify,
    /// Observers of applied effects (the FUSE frontend's cache
    /// invalidation). Called on the apply path: must not block.
    taps: Mutex<Vec<EffectTap>>,
    pub(crate) stopping: watch::Sender<bool>,
    deletions: AtomicU64,
    /// Set once this node has passed a leader read barrier after start:
    /// before that its view may predate invalidations and it serves nothing.
    caught_up: std::sync::atomic::AtomicBool,
    /// Set once `spawn_first_check` is past its wait, or a crashed host is
    /// admitted: from then on a snapshot is reconciled when it arrives.
    checked: std::sync::atomic::AtomicBool,
    /// False while a host that crashed is being checked (fsck): it serves
    /// nothing until admitted.
    admitted: std::sync::atomic::AtomicBool,
    /// Read lease: local copies may be served until this instant. Renewed
    /// by periodic leader read barriers, so a node cut off from the leader
    /// stops serving within one lease period (owners rely on this when a
    /// node cannot acknowledge a fence).
    lease_until: Mutex<Option<std::time::Instant>>,
    lease: std::time::Duration,
    /// When the lease last lapsed while caught up (for the log line when it
    /// comes back).
    lapsed_at: Mutex<Option<std::time::Instant>>,
    /// Number of times this node's lease lapsed while caught up.
    lease_lapses: AtomicU64,
    /// Pooled read-only metadata connections for hot paths (opening one
    /// costs far more than a query).
    readers: Mutex<Vec<rusqlite::Connection>>,
    /// Archive stores this node is a gateway for, opened on first use.
    archives: Mutex<HashMap<StoreId, Arc<Archive>>>,
    /// This host's extra disks (ADR-073), opened on first use.
    disks: Mutex<HashMap<StoreId, Arc<Archive>>>,
    /// Held (ADR-090): nothing the metadata does not list here is removed
    /// from this host's stores until it is released.
    held: std::sync::atomic::AtomicBool,
    /// Objects the last sweep kept only because the host is held.
    held_objects: AtomicU64,
    /// Where this host keeps everything but its copies (ADR-094): HOLD,
    /// usage, metadata backups, scratch, the disk read rate. The store's
    /// root unless `node.data_dir` set the objects apart.
    state_dir: std::path::PathBuf,
    /// Copies written into each of this host's disks at once.
    disk_transfers: usize,
    weak: Weak<DataNode>,
}

/// Copies written into one of a host's own disks at once unless
/// `node.disk_transfers` says otherwise (ADR-073): enough to keep an NVMe
/// busy, so a job spread over a host's disks fills them together.
pub const DISK_TRANSFERS: usize = 8;

/// The marker naming the host whose objects a folder holds (ADR-094).
pub const HOST_MARKER: &str = ".sparknest-host";

/// How a host lays out its state and how hard it drives its disks.
#[derive(Clone, Debug, Default)]
pub struct DataOptions {
    /// State other than copies (default: the store's root).
    pub state_dir: Option<std::path::PathBuf>,
    /// Copies written into each own disk at once (default
    /// [`DISK_TRANSFERS`]).
    pub disk_transfers: Option<usize>,
}

/// The file in a host's state dir that holds it (ADR-090).
pub const HOLD_FILE: &str = "HOLD";

struct Handler(Weak<DataNode>);

impl EffectHandler for Handler {
    fn on_event(&self, ev: &SmEvent) {
        if let Some(d) = self.0.upgrade() {
            d.on_event(ev);
        }
    }
}

impl DataNode {
    /// Create the data service and the effect handler to pass to
    /// [`MetaNode::start`]. Call [`DataNode::attach`] once the meta node
    /// is running.
    pub fn new(
        id: NodeId,
        store: Arc<ObjectStore>,
        lease: std::time::Duration,
    ) -> (Arc<DataNode>, Arc<dyn EffectHandler>) {
        Self::with_options(id, store, lease, DataOptions::default())
    }

    /// [`DataNode::new`] with the host's layout and limits (ADR-094).
    pub fn with_options(
        id: NodeId,
        store: Arc<ObjectStore>,
        lease: std::time::Duration,
        opts: DataOptions,
    ) -> (Arc<DataNode>, Arc<dyn EffectHandler>) {
        let state_dir = opts.state_dir.unwrap_or_else(|| store.root().to_path_buf());
        let work = Arc::new(RwLock::new(()));
        let starting = work.clone().try_write_owned().expect("a new lock");
        let (stopping, _) = watch::channel(false);
        let mut senders = Vec::with_capacity(SHARDS);
        let mut receivers = Vec::with_capacity(SHARDS);
        for _ in 0..SHARDS {
            let (tx, rx) = mpsc::unbounded_channel();
            senders.push(tx);
            receivers.push(rx);
        }
        let mut sync_senders = Vec::with_capacity(SYNC_SHARDS);
        let mut sync_receivers = Vec::with_capacity(SYNC_SHARDS);
        for _ in 0..SYNC_SHARDS {
            let (tx, rx) = mpsc::unbounded_channel();
            sync_senders.push(tx);
            sync_receivers.push(rx);
        }
        let d = Arc::new_cyclic(|weak| DataNode {
            weak: weak.clone(),
            id,
            store,
            meta: OnceLock::new(),
            shards: senders,
            sync_shards: sync_senders,
            work: work.clone(),
            starting: Mutex::new(Some(starting)),
            #[cfg(debug_assertions)]
            before_retire: Default::default(),
            #[cfg(debug_assertions)]
            before_reconcile: Default::default(),
            #[cfg(debug_assertions)]
            before_walk: Default::default(),
            #[cfg(debug_assertions)]
            before_pre_delete_sync: Default::default(),
            #[cfg(debug_assertions)]
            before_releaser_release: Default::default(),
            #[cfg(debug_assertions)]
            before_sync_retry_enqueue: Default::default(),
            #[cfg(debug_assertions)]
            before_op_retry_enqueue: Default::default(),
            #[cfg(debug_assertions)]
            before_reconcile_lock: Default::default(),
            #[cfg(debug_assertions)]
            failing_reads: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            failing_list: Mutex::new(None),
            st: Mutex::new(State::default()),
            claims: Arc::default(),
            delete_gate: Mutex::new(DeleteGate::default()),
            sync_fault_log: Mutex::new(FaultLogLimiter::default()),
            held_notify: Arc::new(Notify::new()),
            ready_notify: Notify::new(),
            release_notify: Notify::new(),
            lock_notify: Notify::new(),
            taps: Mutex::new(Vec::new()),
            stopping,
            deletions: AtomicU64::new(0),
            caught_up: std::sync::atomic::AtomicBool::new(false),
            checked: std::sync::atomic::AtomicBool::new(false),
            admitted: std::sync::atomic::AtomicBool::new(true),
            lease_until: Mutex::new(None),
            lease,
            lapsed_at: Mutex::new(None),
            lease_lapses: AtomicU64::new(0),
            readers: Mutex::new(Vec::new()),
            archives: Mutex::new(HashMap::new()),
            disks: Mutex::new(HashMap::new()),
            held: std::sync::atomic::AtomicBool::new(false),
            held_objects: AtomicU64::new(0),
            state_dir,
            disk_transfers: opts.disk_transfers.unwrap_or(DISK_TRANSFERS).max(1),
        });
        for rx in receivers {
            tokio::spawn(worker(Arc::downgrade(&d), rx, work.clone()));
        }
        for rx in sync_receivers {
            tokio::spawn(sync_worker(Arc::downgrade(&d), rx));
        }
        let h: Arc<dyn EffectHandler> = Arc::new(Handler(Arc::downgrade(&d)));
        (d, h)
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn store(&self) -> &Arc<ObjectStore> {
        &self.store
    }

    /// Where this host keeps its state other than copies (ADR-094).
    pub fn state_dir(&self) -> &std::path::Path {
        &self.state_dir
    }

    /// Copies written into each of this host's disks at once.
    pub fn disk_transfers(&self) -> usize {
        self.disk_transfers
    }

    pub fn meta(&self) -> &Arc<MetaNode> {
        self.meta.get().expect("DataNode::attach not called")
    }

    /// True once [`DataNode::attach`] has attached metadata.
    pub fn has_meta(&self) -> bool {
        self.meta.get().is_some()
    }

    /// Number of object deletions completed (for tests and metrics).
    pub fn deletions(&self) -> u64 {
        self.deletions.load(Ordering::Relaxed)
    }

    pub fn session(&self) -> Option<SessionId> {
        self.st.lock().session
    }

    /// The identity string written into a store's marker.
    pub fn store_identity(&self, id: StoreId, name: &str) -> String {
        format!(
            "cluster={} store={} name={name}",
            self.meta().cluster(),
            id.0
        )
    }

    /// Configuration and gateways of an archive store, from metadata.
    pub fn archive_row(&self, id: StoreId) -> Option<(String, ArchiveConfig)> {
        let rows = self.with_reader(query::stores).ok()?;
        let row = rows.into_iter().find(|r| r.id == id)?;
        let cfg: ArchiveConfig = serde_json::from_str(&row.config).ok()?;
        Some((row.name, cfg))
    }

    /// An archive store this node serves as gateway, if healthy.
    pub fn archive(&self, id: StoreId) -> Option<Arc<Archive>> {
        if !is_archive(id) {
            return None;
        }
        if let Some(a) = self.archives.lock().get(&id).cloned() {
            return a.healthy().then_some(a);
        }
        let (name, config) = self.archive_row(id)?;
        if !config.gateways.contains(&self.id) {
            return None;
        }
        let identity = self.store_identity(id, &name);
        if !nest_store::marker_ok(std::path::Path::new(&config.path), &identity) {
            return None;
        }
        // Archives sit behind slow links (an SMB share, a hard disk): a
        // transfer keeps few direct writes in flight (ObjectStore::window).
        let store = ObjectStore::open_with_staging(
            std::path::Path::new(&config.path),
            &format!("staging-{}", self.id),
        )
        .ok()?
        .window(4);
        let a = Arc::new(Archive {
            id,
            name,
            config,
            identity,
            store: Arc::new(store),
            checked: parking_lot::Mutex::new(None),
        });
        self.archives.lock().insert(id, a.clone());
        Some(a)
    }

    /// The disks metadata records for this host: (id, name, path).
    pub fn disk_rows(&self) -> Vec<(StoreId, String, String)> {
        if !self.has_meta() {
            return Vec::new();
        }
        self.with_reader(query::stores)
            .unwrap_or_default()
            .into_iter()
            .filter(|r| r.id.is_disk() && r.node == Some(self.id))
            .filter_map(|r| {
                let cfg: DiskConfig = serde_json::from_str(&r.config).ok()?;
                Some((r.id, r.name, cfg.path))
            })
            .collect()
    }

    /// Archive stores metadata records with this host as a gateway: (id, name, path).
    pub fn gateway_archive_rows(&self) -> Vec<(StoreId, String, String)> {
        if !self.has_meta() {
            return Vec::new();
        }
        self.with_reader(query::stores)
            .unwrap_or_default()
            .into_iter()
            .filter(|r| is_archive(r.id))
            .filter_map(|r| {
                let cfg: ArchiveConfig = serde_json::from_str(&r.config).ok()?;
                cfg.gateways
                    .contains(&self.id)
                    .then_some((r.id, r.name, cfg.path))
            })
            .collect()
    }

    /// One of this host's disks, if its marker is in place.
    pub fn disk(&self, id: StoreId) -> Option<Arc<Archive>> {
        if !id.is_disk() || id.host() != Some(self.id) {
            return None;
        }
        if let Some(a) = self.disks.lock().get(&id).cloned() {
            return a.healthy().then_some(a);
        }
        let (_, name, path) = self.disk_rows().into_iter().find(|(d, _, _)| *d == id)?;
        let identity = self.store_identity(id, &name);
        if !nest_store::marker_ok(std::path::Path::new(&path), &identity) {
            return None;
        }
        // A local NVMe, written like the host's own store.
        let store = ObjectStore::open(std::path::Path::new(&path))
            .ok()?
            .window(4)
            .own_disk();
        let a = Arc::new(Archive {
            id,
            name,
            config: ArchiveConfig {
                path,
                gateways: vec![self.id],
            },
            identity,
            store: Arc::new(store),
            checked: parking_lot::Mutex::new(None),
        });
        self.disks.lock().insert(id, a.clone());
        Some(a)
    }

    /// The store holding this host's working object `key` (ADR-077): one
    /// of its disks for a new file placed there, else its primary.
    pub fn working_store(&self, key: ObjectKey) -> Arc<ObjectStore> {
        self.working_store_id(key).1
    }

    /// `working_store` with the store's id.
    pub fn working_store_id(&self, key: ObjectKey) -> (StoreId, Arc<ObjectStore>) {
        let on = self.st.lock().working_on.get(&key).copied();
        if let Some(s) = on
            && let Some(d) = self.disk(s)
        {
            return (s, d.store.clone());
        }
        (self.id.live_store(), self.store.clone())
    }

    /// Forget where working object `key` was (its ownership ended).
    pub fn working_done(&self, key: ObjectKey) {
        self.st.lock().working_on.remove(&key);
    }

    /// The command ending a write epoch of `generation` whose working
    /// object is in store `on`: `Finalize` records the copy on this host's
    /// primary, so one on a disk (ADR-077) has that record moved to the
    /// disk in the same step, with commands every host already applies.
    pub fn finalize_on(
        &self,
        file: FileId,
        epoch: nest_types::Epoch,
        generation: Generation,
        size: u64,
        mtime: nest_types::Timestamp,
        on: StoreId,
    ) -> nest_meta::Command {
        let fin = nest_meta::Command::Finalize {
            file,
            epoch,
            size,
            mtime,
            now: nest_types::Timestamp::now(),
        };
        let mine = self.id.live_store();
        if on == mine {
            return fin;
        }
        nest_meta::Command::Batch(vec![
            fin,
            nest_meta::Command::PublishReplica {
                file,
                generation,
                store: on,
            },
            nest_meta::Command::RetireReplica {
                file,
                generation,
                store: mine,
                allow_last: true,
            },
        ])
    }

    /// Where a new file written through this host goes (ADR-077): by the
    /// host's `new-files` policy among its primary and usable disks, a
    /// disk that cannot take it falling back to the primary.
    pub fn pick_new_store(&self) -> StoreId {
        let mine = self.id.live_store();
        let disks = self.disks();
        if disks.is_empty() {
            return mine;
        }
        let policy = self
            .with_reader(|c| {
                c.query_row(
                    "SELECT v FROM kv WHERE k = ?1",
                    [format!("setting:{}", nest_types::NewFiles::key(self.id))],
                    |r| r.get::<_, i64>(0),
                )
            })
            .map(|v| nest_types::NewFiles::decode(v as u64))
            .unwrap_or_default();
        if let Some(s) = policy.fixed_store(self.id) {
            return if s == mine || disks.iter().any(|d| d.id == s) {
                s
            } else {
                mine
            };
        }
        // Room each could still take: the primary keeps its data reserve
        // for the metadata and Raft log (ADR-024).
        let mut room: Vec<(StoreId, u64)> = vec![(
            mine,
            self.store
                .capacity()
                .map(|c| c.free.saturating_sub(self.store.reserve()))
                .unwrap_or(0),
        )];
        room.extend(
            disks
                .iter()
                .filter_map(|d| Some((d.id, d.store.capacity().ok()?.free))),
        );
        pick_by_room(&room, policy, rand::random::<f64>())
    }

    /// This host's disks that are usable now.
    pub fn disks(&self) -> Vec<Arc<Archive>> {
        self.disk_rows()
            .into_iter()
            .filter_map(|(id, _, _)| self.disk(id))
            .collect()
    }

    /// The object store of `store` on this host: its live store, one of
    /// its disks, or an archive it is a gateway for (healthy ones only).
    pub fn store_for(&self, store: StoreId) -> Option<Arc<ObjectStore>> {
        if store == self.id.live_store() {
            Some(self.store.clone())
        } else if store.is_disk() {
            self.disk(store).map(|d| d.store.clone())
        } else {
            self.archive(store).map(|a| a.store.clone())
        }
    }

    /// Where this host may serve `key` from its own disks right now: its
    /// live store, else a disk listed as holding it (ADR-073).
    pub fn servable_local(&self, key: ObjectKey) -> Option<(StoreId, Arc<ObjectStore>)> {
        if self.servable(key) {
            return Some((self.id.live_store(), self.store.clone()));
        }
        if !self.lease_valid() || self.meta.get().is_none() {
            return None;
        }
        let stores: Vec<StoreId> = self
            .with_reader(|c| query::replicas(c, key.file))
            .ok()?
            .into_iter()
            .filter(|r| {
                r.generation == key.generation
                    && r.state == nest_types::ReplicaState::Live
                    && r.store.is_disk()
                    && r.store.host() == Some(self.id)
            })
            .map(|r| r.store)
            .filter(|s| !self.st.lock().fenced.contains(&(*s, key)))
            .collect();
        stores.into_iter().find_map(|s| {
            let d = self.disk(s)?;
            self.matches_replica(s, key, &d.store)
                .then(|| (s, d.store.clone()))
        })
    }

    /// True if this node may serve `key` from archive store `store` now.
    pub fn servable_archive(&self, store: StoreId, key: ObjectKey) -> Option<Arc<Archive>> {
        if !self.lease_valid() {
            return None;
        }
        let a = self.archive(store)?;
        self.matches_replica(store, key, &a.store).then_some(a)
    }

    // After a restart, an old empty copy may still be listed until
    // retirement applies. Treat a size mismatch like a missing object so
    // readers try another source. Leave any partial data for recovery.
    fn matches_replica(&self, store: StoreId, key: ObjectKey, objects: &ObjectStore) -> bool {
        self.with_reader(|c| query::stable_replica_size(c, key.file, key.generation, store))
            .ok()
            .flatten()
            .is_some_and(|size| objects.size(key).is_ok_and(|n| n == size))
    }

    /// Run `f` with a pooled read-only metadata connection.
    pub fn with_reader<T>(
        &self,
        f: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        let c = self.readers.lock().pop();
        let c = match c {
            Some(c) => c,
            None => self.meta().open_reader()?,
        };
        let r = f(&c);
        let mut pool = self.readers.lock();
        if pool.len() < 64 {
            pool.push(c);
        }
        r
    }

    /// `with_reader` on a blocking thread, for reads that grow with the tree,
    /// the links or the number of files. The runtime's own threads also
    /// answer heartbeats: one held up for seconds costs the host its peers,
    /// and a leader its place (#1436).
    pub async fn walk<T: Send + 'static>(
        self: &Arc<Self>,
        f: impl FnOnce(&rusqlite::Connection) -> NestResult<T> + Send + 'static,
    ) -> NestResult<T> {
        let me = self.clone();
        #[cfg(debug_assertions)]
        let hook = self
            .before_walk
            .lock()
            .take_if(|(name, _)| std::any::type_name_of_val(&f).contains(*name));
        tokio::task::spawn_blocking(move || {
            #[cfg(debug_assertions)]
            if let Some(h) = hook.and_then(|(_, h)| h.0.lock().unwrap().take()) {
                h();
            }
            me.with_reader(|c| Ok(f(c)))
        })
        .await
        .map_err(|e| NestError::Io(e.to_string()))?
        .map_err(|e| NestError::Io(format!("metadata: {e}")))?
    }

    /// The in-memory part of `servable`: lease held, not fenced. For
    /// re-checking a copy already found servable (no queries, no I/O).
    pub fn may_serve_now(&self, store: StoreId, key: ObjectKey) -> bool {
        self.lease_valid()
            && !self.st.lock().fenced.contains(&(store, key))
            && self.meta.get().is_some()
    }

    /// Whether the primary replica is eligible and has its committed size.
    pub fn servable(&self, key: ObjectKey) -> bool {
        let mine = self.id.live_store();
        self.may_serve_now(mine, key) && self.matches_replica(mine, key, &self.store)
    }

    /// Wait (bounded) until the node has caught up with the cluster.
    pub async fn wait_caught_up(&self, timeout: std::time::Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        while !self.caught_up() {
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        true
    }

    /// Whether the read lease is currently valid.
    pub fn lease_valid(&self) -> bool {
        self.admitted.load(Ordering::SeqCst)
            && self
                .lease_until
                .lock()
                .is_some_and(|t| std::time::Instant::now() < t)
    }

    /// Number of times this node's read lease lapsed while caught up.
    pub fn lease_lapses(&self) -> u64 {
        self.lease_lapses.load(Ordering::Relaxed)
    }

    /// The configured lease period.
    pub fn lease(&self) -> std::time::Duration {
        self.lease
    }

    /// Whether this node has confirmed its metadata is current since start.
    pub fn caught_up(&self) -> bool {
        self.caught_up.load(Ordering::SeqCst)
    }

    /// Whether this host is held (ADR-090): it keeps objects nothing lists
    /// here instead of removing them.
    pub fn held(&self) -> bool {
        self.held.load(Ordering::SeqCst)
    }

    /// Objects the last sweep kept only because the host is held.
    pub fn held_objects(&self) -> u64 {
        self.held_objects.load(Ordering::Relaxed)
    }

    /// Hold this host from now (its state dir's `HOLD` says so across
    /// restarts), or not. Called before `attach`.
    pub fn set_held(&self, held: bool) {
        self.held.store(held, Ordering::SeqCst);
    }

    /// Release a held host (ADR-090): remove its `HOLD` file, then sweep,
    /// removing what nothing lists here. Refused until it has caught up
    /// with the cluster. With `dry_run`, only count what would go.
    pub async fn release(&self, dry_run: bool) -> anyhow::Result<ReleaseReport> {
        if !self.caught_up() || !self.admitted.load(Ordering::SeqCst) {
            anyhow::bail!("not caught up with the cluster yet: try again shortly");
        }
        // Judge against everything committed before the release was asked
        // for (an adoption just before it, above all).
        self.meta()
            .barrier()
            .await
            .map_err(|e| anyhow::anyhow!("reaching the cluster: {e}"))?;
        let held = self.held();
        let unlisted = self.unlisted().await?;
        if dry_run || !held {
            return Ok(ReleaseReport {
                was_held: held,
                removed: 0,
                unlisted: unlisted.len() as u64,
            });
        }
        let hold = self.state_dir.join(HOLD_FILE);
        match std::fs::remove_file(&hold) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => anyhow::bail!("removing {}: {e}", hold.display()),
        }
        self.held.store(false, Ordering::SeqCst);
        // Make committed metadata durable across a majority of voters before
        // sweeping unlisted objects on explicit operator `release` (#1603 R2).
        self.meta()
            .sync_barrier()
            .await
            .map_err(|e| anyhow::anyhow!("syncing metadata before release sweep: {e}"))?;
        let r = self.reconcile().await?;
        tracing::warn!(
            removed = r.deleted.len(),
            "released: removed what nothing lists here"
        );
        Ok(ReleaseReport {
            was_held: true,
            removed: r.deleted.len() as u64,
            unlisted: unlisted.len() as u64,
        })
    }

    /// Objects in this host's stores that nothing lists here.
    async fn unlisted(&self) -> anyhow::Result<Vec<(StoreId, ObjectKey)>> {
        let meta = self.meta().clone();
        let me = self.id;
        let mut stores: Vec<(StoreId, Arc<ObjectStore>)> =
            vec![(me.live_store(), self.store.clone())];
        stores.extend(self.disks().into_iter().map(|d| (d.id, d.store.clone())));
        tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let c = meta.open_reader()?;
            let owned: HashSet<ObjectKey> = query::owned_by(&c, me)?
                .into_iter()
                .map(|a| ObjectKey::new(a.id, a.generation))
                .collect();
            let mut out = Vec::new();
            for (id, st) in stores {
                let listed: HashSet<ObjectKey> = query::store_inventory(&c, id)?
                    .into_iter()
                    .map(|(f, g)| ObjectKey::new(f, g))
                    .collect();
                for o in st.scan()? {
                    if !listed.contains(&o.key) && !owned.contains(&o.key) {
                        out.push((id, o.key));
                    }
                }
            }
            Ok(out)
        })
        .await?
    }

    /// Wire up the meta node, reconcile local objects with committed
    /// metadata, open the workers, and start background duties.
    /// Start serving on top of `meta`. With `trust_local` the local metadata
    /// is complete enough to reconcile the object store against right away.
    /// Without it (the host crashed, ADR-026) nothing is served until
    /// [`DataNode::admit`], after catching up and an fsck.
    pub async fn attach(
        self: &Arc<Self>,
        meta: Arc<MetaNode>,
        trust_local: bool,
    ) -> anyhow::Result<ReconcileReport> {
        meta.wait_startup_replay().await?;
        let _ = self.meta.set(meta);
        let starting = self.starting.lock().take();
        let report = if trust_local {
            // Startup scan runs before peers are necessarily reachable: route
            // unlisted objects through `enqueue_delete` gated on `applied_index`
            // without waiting on RPCs; `spawn_delete_releaser` releases them
            // once a voter quorum confirms durability (#1603 R2).
            self.scan(false).await?
        } else {
            self.admitted.store(false, Ordering::SeqCst);
            ReconcileReport::default()
        };
        self.clone().spawn_catch_up();
        self.clone().spawn_delete_releaser();
        if trust_local {
            self.clone().spawn_startup_duties();
            self.spawn_first_check(starting);
        } else {
            drop(starting);
        }
        crate::session::spawn(self.clone());
        Ok(report)
    }

    /// Start serving (after the recovery fsck of a host that crashed).
    pub fn admit(&self) {
        // The fsck was its first check; a later snapshot gets its own.
        self.checked.store(true, Ordering::SeqCst);
        self.admitted.store(true, Ordering::SeqCst);
    }

    /// Close producer admission under `delete_gate` and notify all background
    /// tasks to stop. Once this returns, no releaser, delayed retry, effect
    /// handler, or reconciliation task can enqueue new work into `shards` or
    /// `sync_shards`; already-accepted in-flight `pending_sync` operations may
    /// still submit their follow-up `ObjOp::Delete` unlinks so
    /// [`Self::drain_in_flight`] can finish them cleanly.
    pub fn shutdown(&self) {
        self.delete_gate.lock().shutdown_closed = true;
        let _ = self.stopping.send(true);
        let _ = self.starting.lock().take();
    }

    fn is_shutdown_closed(&self) -> bool {
        self.delete_gate.lock().shutdown_closed
    }

    #[cfg(debug_assertions)]
    fn run_before_releaser_release_hook(&self) {
        let durable = self
            .meta
            .get()
            .map_or(0, |m| m.cluster_durable_meta_index());
        let has_ready = self
            .delete_gate
            .lock()
            .held
            .values()
            .any(|h| h.index <= durable);
        if has_ready {
            let hook = self.before_releaser_release.0.lock().unwrap().take();
            if let Some(f) = hook {
                f();
            }
        }
    }

    fn shard(&self, file: FileId) -> &mpsc::UnboundedSender<ObjOp> {
        &self.shards[(file.0 as usize) % SHARDS]
    }

    fn sync_shard(&self, file: FileId) -> &mpsc::UnboundedSender<SyncOp> {
        &self.sync_shards[(file.0 as usize) % SYNC_SHARDS]
    }

    fn submit(&self, op: ObjOp) {
        let file = match &op {
            ObjOp::Delete { key: k, .. } | ObjOp::Prepare { key: k, .. } => k.file,
            ObjOp::Flush(_) => unreachable!("Flush is sent directly to each shard"),
        };
        let _ = self.shard(file).send(op);
    }

    fn submit_sync(&self, op: SyncOp) {
        let file = match &op {
            SyncOp::SyncAndDelete { key, .. } => key.file,
            SyncOp::Flush(_) => unreachable!("Flush is sent directly to each sync shard"),
        };
        let _ = self.sync_shard(file).send(op);
    }

    fn enqueue_sync_delete_locked(
        &self,
        gate: &mut DeleteGate,
        store: StoreId,
        key: ObjectKey,
        index: u64,
        target: ObjectKey,
    ) {
        debug_assert!(!gate.shutdown_closed);
        let (target, seq) = gate.begin_sync(store, key, index, target);
        self.submit_sync(SyncOp::SyncAndDelete {
            store,
            key,
            target,
            seq,
        });
    }

    fn is_sync_seq_active(&self, store: StoreId, key: ObjectKey, seq: u64) -> bool {
        self.delete_gate
            .lock()
            .pending_sync
            .get(&(store, key))
            .is_some_and(|p| p.seq == seq)
    }

    /// Wait until every `ObjOp` already queued on local object-operation
    /// shards — including any checkpoint-gated held deletes (#1603) and any
    /// off-shard pre-delete replacement syncs (#1626) — has been durably
    /// released and finished executing.
    ///
    /// Does not cover delayed retries re-enqueued via `submit_later` or
    /// `submit_sync_later` (such as an `ObjOp::Delete` that hit
    /// `Removal::Claimed` or a replacement sync awaiting retry), which fails
    /// safe for callers like `hfimport --move` by leaving the source entry
    /// aside if a later unlink advances `st_ctime`.
    pub async fn drain_ops(&self) {
        self.flush_shards().await;
        self.flush_held_deletes().await;
        self.flush_shards().await;
    }

    /// Close producer admission, fence any ongoing reconciliation, and wait for
    /// already-dispatched object ops and off-shard pre-delete replacement syncs
    /// (plus any resulting `ObjOp::Delete` ops) without issuing cluster
    /// metadata sync RPCs or releasing deletes still waiting on voter majority
    /// durability.
    ///
    /// Used on orderly shutdown so in-flight pre-delete syncs and follow-up
    /// unlinks finish cleanly before writing the clean-shutdown marker, while
    /// late producers cannot enqueue behind the flush barriers and deferred
    /// held deletes remain intact on disk.
    pub async fn drain_in_flight(&self) {
        self.shutdown();
        // Quiesce any ongoing `reconcile()` / `scan()` (holding `work`
        // exclusively) and any currently executing `ObjOp` before flushing the
        // queues. Late `reconcile()` callers acquiring `work` afterward observe
        // `shutdown_closed` and exit immediately without touching disk.
        drop(self.work.write().await);
        self.flush_shards().await;
        self.flush_sync_shards().await;
        self.flush_shards().await;
    }

    async fn flush_shards(&self) {
        let mut rxs = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            let (tx, rx) = tokio::sync::oneshot::channel();
            if shard.send(ObjOp::Flush(tx)).is_ok() {
                rxs.push(rx);
            }
        }
        for rx in rxs {
            let _ = rx.await;
        }
    }

    async fn flush_sync_shards(&self) {
        let mut rxs = Vec::with_capacity(self.sync_shards.len());
        for shard in &self.sync_shards {
            let (tx, rx) = tokio::sync::oneshot::channel();
            if shard.send(SyncOp::Flush(tx)).is_ok() {
                rxs.push(rx);
            }
        }
        for rx in rxs {
            let _ = rx.await;
        }
    }

    /// True if `index` is already proven durably persisted in `meta.sqlite` on
    /// a majority of voters.
    pub(crate) fn is_meta_durable(&self, index: u64) -> bool {
        index == 0
            || self
                .meta
                .get()
                .is_some_and(|m| m.cluster_durable_meta_index() >= index)
    }

    /// Why `(store, key)` is currently gated from unlinking on disk, if at all.
    pub(crate) fn delete_hold(&self, store: StoreId, key: ObjectKey) -> Option<DeleteHold> {
        self.delete_gate.lock().hold_state(store, key)
    }

    /// True if `(store, key)` is currently held on disk waiting for durable
    /// metadata (#1603) or an off-shard replacement object fsync (#1626).
    pub(crate) fn is_delete_held(&self, store: StoreId, key: ObjectKey) -> bool {
        self.delete_hold(store, key).is_some()
    }

    /// True if any object deletes are currently held waiting for durable
    /// metadata (#1603) or an off-shard replacement object fsync (#1626).
    pub fn has_held_deletes(&self) -> bool {
        !self.delete_gate.lock().is_empty()
    }

    /// Number of distinct object deletes currently held waiting for durable
    /// metadata or off-shard pre-delete replacement sync (for tests and
    /// diagnostics).
    pub fn held_delete_count(&self) -> usize {
        self.delete_gate.lock().distinct_len()
    }

    /// Number of object deletes currently waiting on the off-shard pre-delete
    /// replacement sync queue (#1626; for tests and diagnostics).
    pub fn pending_sync_delete_count(&self) -> usize {
        self.delete_gate.lock().pending_sync.len()
    }

    /// Fence `(store, key)` immediately and either dispatch its unlink now (if
    /// `index` is already durable on a majority of voters) or hold it until
    /// checkpointing / sync advances past `index` (#1603).
    fn enqueue_delete(&self, store: StoreId, key: ObjectKey, index: u64, archive: bool) {
        self.enqueue_delete_with_sync(store, key, index, archive, None);
    }

    /// Same as [`Self::enqueue_delete`], also ensuring `sync_before` (and its
    /// parent shard directory) is fsynced on `store` off the 8 object-op
    /// shards before `key` is unlinked (#1603, #1626).
    fn enqueue_delete_with_sync(
        &self,
        store: StoreId,
        key: ObjectKey,
        index: u64,
        archive: bool,
        sync_before: Option<ObjectKey>,
    ) {
        if !archive {
            self.st.lock().fenced.insert((store, key));
        }
        let durable = self.is_meta_durable(index);
        let mut gate = self.delete_gate.lock();
        if !durable || gate.shutdown_closed {
            gate.insert_held(store, key, index, archive, sync_before);
            let notify = !gate.shutdown_closed;
            drop(gate);
            if notify {
                self.held_notify.notify_one();
            }
            return;
        }
        if archive {
            drop(gate);
            self.spawn_archive_delete(store, key);
        } else if let Some(target) = sync_before {
            self.enqueue_sync_delete_locked(&mut gate, store, key, index, target);
        } else {
            self.submit(ObjOp::Delete { store, key });
        }
    }

    fn spawn_archive_delete(&self, store: StoreId, key: ObjectKey) {
        if *self.stopping.borrow() || self.is_shutdown_closed() {
            return;
        }
        let primary = self
            .archive_row(store)
            .and_then(|(_, c)| c.gateways.first().copied());
        if primary == Some(self.id)
            && let Some(a) = self.archive(store)
        {
            let weak = self.weak.clone();
            let mut stop = self.stopping.subscribe();
            tokio::spawn(async move {
                let start = std::time::Instant::now();
                while let Some(d) = weak.upgrade() {
                    if *stop.borrow() || d.is_shutdown_closed() {
                        return;
                    }
                    match d.remove_archive(a.id, &a.store, key).await {
                        Ok(Removal::Claimed) => {}
                        // Don't strand a worker on an abandoned marker.
                        Err(e)
                            if e.kind() == std::io::ErrorKind::AlreadyExists
                                && start.elapsed() < d.lease() => {}
                        Ok(_) => return,
                        Err(e) => {
                            tracing::error!(?key, store = %a.name, error = %e, "deleting stale archive copy failed");
                            return;
                        }
                    }
                    drop(d);
                    tokio::select! {
                        biased;
                        _ = stop.wait_for(|s| *s) => return,
                        _ = tokio::time::sleep(CLAIMED_RETRY) => {}
                    }
                }
            });
        }
    }

    fn release_ready_held_deletes(&self) -> usize {
        let durable = self
            .meta
            .get()
            .map_or(0, |m| m.cluster_durable_meta_index());
        let mut gate = self.delete_gate.lock();
        if gate.shutdown_closed {
            return 0;
        }
        let ready_keys: Vec<(StoreId, ObjectKey)> = gate
            .held
            .iter()
            .filter_map(|(&k, h)| (h.index <= durable).then_some(k))
            .collect();
        let mut ready = Vec::with_capacity(ready_keys.len());
        for k in ready_keys {
            if let Some(h) = gate.held.remove(&k) {
                ready.push((k.0, k.1, h));
            }
        }
        // Dispatch earlier commits / generations first so a chain of rewrites
        // (`gen 1 -> gen 2 -> gen 3`) on the same file always syncs `gen 2`
        // before unlinking `gen 1`, then syncs `gen 3` before unlinking `gen 2`.
        ready.sort_by_key(|(_, key, h)| (h.index, key.generation));
        let n = ready.len();
        let mut archive_ops = Vec::new();
        for (store, key, h) in ready {
            if h.archive {
                archive_ops.push((store, key));
            } else if let Some(target) = h.sync_before {
                // Move into `pending_sync` and enqueue onto the unbounded sync
                // channel while still holding `delete_gate` so a concurrent
                // `drain_ops()` cannot see `held` empty and flush sync shards
                // before the pre-delete sync is queued.
                self.enqueue_sync_delete_locked(&mut gate, store, key, h.index, target);
            } else {
                // Enqueue onto the unbounded shard channel while still holding
                // `delete_gate` so a concurrent `drain_ops()` cannot see
                // `held` empty and flush shards before the delete is queued.
                self.submit(ObjOp::Delete { store, key });
            }
        }
        drop(gate);
        for (store, key) in archive_ops {
            self.spawn_archive_delete(store, key);
        }
        n
    }

    fn held_index_bounds(&self) -> Option<(u64, u64)> {
        let gate = self.delete_gate.lock();
        let mut min_idx = u64::MAX;
        let mut max_idx = 0u64;
        for h in gate.held.values() {
            min_idx = min_idx.min(h.index);
            max_idx = max_idx.max(h.index);
        }
        (!gate.held.is_empty()).then_some((min_idx, max_idx))
    }

    /// Ensure any currently held object deletes become durably covered, wait
    /// for off-shard pre-delete replacement syncs to finish, and dispatch the
    /// resulting unlinks to shard workers (used by `drain_ops()`,
    /// space-pressure reclamation on `ENOSPC`, and `Claim::look` before
    /// reusing a held key). Returns the number of held deletes released.
    pub async fn flush_held_deletes(&self) -> usize {
        if self.is_shutdown_closed() {
            self.flush_sync_shards().await;
            return 0;
        }
        let mut released = self.release_ready_held_deletes();
        if let Some((_, max_idx)) = self.held_index_bounds()
            && let Some(meta) = self.meta.get()
            && !self.is_shutdown_closed()
        {
            // First check if voters have already checkpointed/synced past
            // `max_idx` (zero fsyncs).
            if meta.refresh_cluster_durable_meta(max_idx).await < max_idx
                && !self.is_shutdown_closed()
            {
                // Still undurable: run one majority `Sync` barrier so we never
                // unlink ahead of durable metadata, failing safe without
                // blocking if quorum is unavailable.
                if let Err(e) = meta.sync_barrier().await {
                    tracing::debug!(error = %e, "flush_held_deletes: sync_barrier failed; keeping deletes held");
                }
            }
            released += self.release_ready_held_deletes();
        }
        // Drain off-shard pre-delete replacement syncs so every sync that
        // succeeded has submitted its follow-up `ObjOp::Delete` to `shards`.
        self.flush_sync_shards().await;
        released
    }

    /// Background task that releases checkpoint-gated held deletes as soon as
    /// a majority of voters has durably persisted `meta.sqlite` through their
    /// committing Raft index (#1603). Sleeps with zero CPU/RPCs when idle.
    fn spawn_delete_releaser(self: Arc<Self>) {
        let weak = self.weak.clone();
        let meta = self.meta().clone();
        let held_notify = self.held_notify.clone();
        let mut local_rx = meta.subscribe_local_durable_meta();
        let mut cluster_rx = meta.subscribe_cluster_durable_meta();
        let mut stop = self.stopping.subscribe();
        drop(self);
        tokio::spawn(async move {
            loop {
                let Some(d) = weak.upgrade() else { return };
                if *stop.borrow() || d.is_shutdown_closed() {
                    return;
                }
                #[cfg(debug_assertions)]
                d.run_before_releaser_release_hook();
                d.release_ready_held_deletes();
                if *stop.borrow() || d.is_shutdown_closed() {
                    return;
                }
                let Some((min_idx, _)) = d.held_index_bounds() else {
                    let notified = held_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    // Re-check after arming so no notification is lost.
                    if d.held_index_bounds().is_some() {
                        continue;
                    }
                    drop(d);
                    tokio::select! {
                        biased;
                        _ = stop.wait_for(|s| *s) => return,
                        _ = notified => continue,
                    }
                };
                drop(d);
                let durable = tokio::select! {
                    biased;
                    _ = stop.wait_for(|s| *s) => return,
                    durable = meta.refresh_cluster_durable_meta(min_idx) => durable,
                };
                if *stop.borrow() {
                    return;
                }
                if durable >= min_idx {
                    if let Some(d) = weak.upgrade() {
                        if d.is_shutdown_closed() {
                            return;
                        }
                        #[cfg(debug_assertions)]
                        d.run_before_releaser_release_hook();
                        d.release_ready_held_deletes();
                        if *stop.borrow() || d.is_shutdown_closed() {
                            return;
                        }
                    }
                    continue;
                }
                let poll = (meta.voter_checkpoint_interval() / 4)
                    .min(std::time::Duration::from_secs(1))
                    .max(std::time::Duration::from_millis(50));
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|s| *s) => return,
                    _ = local_rx.changed() => {}
                    _ = cluster_rx.changed() => {}
                    _ = tokio::time::sleep(poll) => {}
                }
            }
        });
    }

    fn submit_later(&self, op: ObjOp) {
        if *self.stopping.borrow() || self.is_shutdown_closed() {
            return;
        }
        let weak = self.weak.clone();
        let mut stop = self.stopping.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.wait_for(|s| *s) => return,
                _ = tokio::time::sleep(CLAIMED_RETRY) => {}
            }
            if let Some(d) = weak.upgrade()
                && !*d.stopping.borrow()
            {
                #[cfg(debug_assertions)]
                {
                    let hook = d.before_op_retry_enqueue.0.lock().unwrap().take();
                    if let Some(f) = hook {
                        f();
                    }
                }
                let gate = d.delete_gate.lock();
                if !gate.shutdown_closed {
                    d.submit(op);
                }
            }
        });
    }

    fn submit_sync_later(&self, store: StoreId, key: ObjectKey, target: ObjectKey, seq: u64) {
        if *self.stopping.borrow() || self.is_shutdown_closed() {
            return;
        }
        let weak = self.weak.clone();
        let mut stop = self.stopping.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.wait_for(|s| *s) => return,
                _ = tokio::time::sleep(CLAIMED_RETRY) => {}
            }
            if let Some(d) = weak.upgrade()
                && !*d.stopping.borrow()
            {
                #[cfg(debug_assertions)]
                {
                    let hook = d.before_sync_retry_enqueue.0.lock().unwrap().take();
                    if let Some(f) = hook {
                        f();
                    }
                }
                let gate = d.delete_gate.lock();
                if !gate.shutdown_closed
                    && gate
                        .pending_sync
                        .get(&(store, key))
                        .is_some_and(|p| p.seq == seq)
                {
                    d.submit_sync(SyncOp::SyncAndDelete {
                        store,
                        key,
                        target,
                        seq,
                    });
                }
            }
        });
    }

    fn on_event(&self, ev: &SmEvent) {
        match ev {
            SmEvent::Applied { index, effects } => {
                let taps = self.taps.lock().clone();
                for e in effects {
                    self.on_effect(*index, e);
                    for t in &taps {
                        t(*index, e);
                    }
                }
            }
            SmEvent::Resync { .. } => {
                // State was replaced wholesale; reconcile off the apply path
                // with the workers held.
                if self.meta.get().is_none() || self.is_shutdown_closed() {
                    return; // still starting or shutting down
                }
                if !self.admitted.load(Ordering::SeqCst) {
                    // Recovering (ADR-026): the recovery fsck settles the
                    // store, keeping unknown objects the metadata may have
                    // rolled back past. Deleting them here would lose data.
                    return;
                }
                // Before the first check: that one covers the log after the
                // snapshot too.
                if self.checked.load(Ordering::SeqCst) {
                    self.spawn_reconcile();
                }
            }
        }
    }

    /// Reconcile again once what was committed at the start is applied: only
    /// then is it known which copies are listed here (a wiped host started
    /// with no metadata at all). Until then the workers wait, so nothing the
    /// log says about this host's past is done again.
    fn spawn_first_check(&self, starting: Option<OwnedRwLockWriteGuard<()>>) {
        let (weak, meta) = (self.weak.clone(), self.meta().clone());
        let mut stop = self.stopping.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.wait_for(|s| *s) => return,
                _ = meta.wait_current() => {}
            }
            if *stop.borrow() {
                return;
            }
            if let Some(d) = weak.upgrade() {
                if d.is_shutdown_closed() {
                    return;
                }
                d.checked.store(true, Ordering::SeqCst);
                if let Err(e) = d.scan(true).await
                    && !d.is_shutdown_closed()
                {
                    tracing::error!(error = %e, "reconcile failed");
                }
            }
            drop(starting);
        });
    }

    fn spawn_reconcile(&self) {
        if *self.stopping.borrow() || self.is_shutdown_closed() {
            return;
        }
        let weak = self.weak.clone();
        tokio::spawn(async move {
            let Some(d) = weak.upgrade() else { return };
            if *d.stopping.borrow() || d.is_shutdown_closed() {
                return;
            }
            if let Err(e) = d.reconcile().await
                && !d.is_shutdown_closed()
            {
                tracing::error!(error = %e, "reconcile failed");
            }
        });
    }

    fn on_effect(&self, index: u64, e: &Effect) {
        let mine = self.id.live_store();
        if let Effect::ReplicaPublished {
            file,
            generation,
            store,
        }
        | Effect::ReplicaInvalidated {
            file,
            generation,
            store,
        } = e
        {
            let key = ObjectKey::new(*file, *generation);
            self.claims.settled(*store, key);
        }
        match e {
            Effect::ReplicaPublished {
                file,
                generation,
                store,
            } => {
                // Re-published after an earlier invalidation: cancel any
                // superseded held or pre-delete-syncing delete and
                // unconditionally clear the fence immediately so the freshly
                // published copy can serve even if an earlier `ObjOp::Delete`
                // is still queued on a shard.
                let key = ObjectKey::new(*file, *generation);
                let cancelled_sync = self
                    .delete_gate
                    .lock()
                    .cancel_on_publish(*store, key, index);
                if cancelled_sync {
                    self.sync_fault_log.lock().clear(*store, key);
                }
                self.st.lock().fenced.remove(&(*store, key));
            }
            // The archive is gone; its objects now belong to a host's store
            // and stay where they are (ADR-090).
            Effect::StoreAdopted { from, .. } => {
                self.archives.lock().remove(from);
            }
            Effect::ReplicaInvalidated {
                file,
                generation,
                store,
            } if is_archive(*store) => {
                // The primary gateway removes stale archive copies once
                // durable metadata covers `index` (#1603).
                let primary = self
                    .archive_row(*store)
                    .and_then(|(_, c)| c.gateways.first().copied());
                if primary == Some(self.id) {
                    let key = ObjectKey::new(*file, *generation);
                    self.enqueue_delete(*store, key, index, true);
                }
            }
            Effect::ReplicaInvalidated {
                file,
                generation,
                store,
            } if *store == mine || (store.is_disk() && store.host() == Some(self.id)) => {
                let key = ObjectKey::new(*file, *generation);
                self.enqueue_delete(*store, key, index, false);
            }
            Effect::WorkingObjectDeleted {
                file,
                generation,
                owner,
            } if *owner == self.id => {
                let key = ObjectKey::new(*file, *generation);
                let mut st = self.st.lock();
                // Wherever it was being written (ADR-077).
                let on = st.working_on.remove(&key).unwrap_or(mine);
                st.ready.remove(&key);
                drop(st);
                self.enqueue_delete(on, key, index, false);
            }
            Effect::OwnershipGranted {
                file,
                owner,
                generation,
                from_gen,
                ..
            } if *owner == self.id => {
                let key = ObjectKey::new(*file, *generation);
                let from = from_gen.map(|g| ObjectKey::new(*file, g));
                let gate = self.delete_gate.lock();
                if !gate.shutdown_closed {
                    self.submit(ObjOp::Prepare { key, from, index });
                }
            }
            Effect::Orphaned { file, sessions } => {
                let mut st = self.st.lock();
                if st.session.is_some_and(|s| sessions.contains(&s)) {
                    if st.open.get(file).copied().unwrap_or(0) == 0 {
                        st.release.push(*file);
                        drop(st);
                        self.release_notify.notify_one();
                    } else {
                        st.orphans_held.insert(*file);
                    }
                }
            }
            Effect::LocksReleased { .. } => self.lock_notify.notify_waiters(),
            Effect::FileDeleted { file } => {
                let mut st = self.st.lock();
                st.orphans_held.remove(file);
            }
            Effect::SessionExpired { session, .. } => {
                let mut st = self.st.lock();
                if st.session == Some(*session) {
                    // The cluster gave up on us (partition or restart race).
                    st.session = None;
                    drop(st);
                    self.release_notify.notify_one();
                }
            }
            _ => {}
        }
    }

    /// Ensure replacement object `target` (and its shard directory) is durable
    /// on `st` before deleting the superseded generation `old_key` (#1603 R2).
    /// Returns `Ok(true)` if it is safe to proceed with unlinking `old_key`,
    /// or `Ok(false)` if `old_key` must be kept on disk (fail safe).
    fn sync_replacement_before_delete(
        &self,
        store: StoreId,
        st: &ObjectStore,
        target: ObjectKey,
    ) -> std::io::Result<bool> {
        match st.sync_object_and_dir(target) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // If `target` is still listed or being written, refusing to
                // unlink `old_key` preserves the previous generation safely.
                if self.lists(store, target).unwrap_or(true) || self.writing(target) {
                    return Ok(false);
                }
                // `target` was already superseded by a newer generation or file
                // deletion; sync the current live generation if present on this
                // store, otherwise sync the shard dir.
                if let Ok(Some(a)) = self.with_reader(|c| query::getattr(c, target.file))
                    && a.generation > target.generation
                {
                    let cur = ObjectKey::new(target.file, a.generation);
                    if st.exists(cur) {
                        st.sync_object_and_dir(cur)?;
                        return Ok(true);
                    }
                }
                st.sync_object_dir(target)?;
                Ok(true)
            }
            Err(e) => Err(e),
        }
    }

    /// Run one off-shard pre-delete replacement sync (#1626). Only after
    /// `target` (and its shard directory) is durable on disk does this submit
    /// `ObjOp::Delete { store, key }` to the object-op shard queue.
    fn run_pre_delete_sync(&self, store: StoreId, key: ObjectKey, target: ObjectKey, seq: u64) {
        if !self.is_sync_seq_active(store, key, seq) {
            return;
        }
        let Some(st) = self.store_for(store) else {
            // An unmounted disk: its startup reconciliation removes the object
            // once it is back (nothing lists it).
            tracing::warn!(?key, %store, "disk not usable; deleting the copy later");
            let mut gate = self.delete_gate.lock();
            if gate
                .pending_sync
                .get(&(store, key))
                .is_some_and(|p| p.seq == seq)
            {
                gate.pending_sync.remove(&(store, key));
                let still_held = gate.held.contains_key(&(store, key));
                drop(gate);
                self.sync_fault_log.lock().clear(store, key);
                if !still_held {
                    self.st.lock().fenced.remove(&(store, key));
                }
            }
            return;
        };
        #[cfg(debug_assertions)]
        {
            let hook = self.before_pre_delete_sync.0.lock().unwrap().take();
            if let Some(f) = hook {
                f();
            }
        }
        match self.sync_replacement_before_delete(store, &st, target) {
            Ok(true) => {
                let mut gate = self.delete_gate.lock();
                if gate
                    .pending_sync
                    .get(&(store, key))
                    .is_some_and(|p| p.seq == seq)
                {
                    gate.pending_sync.remove(&(store, key));
                    // Enqueue onto the unbounded shard channel while still
                    // holding `delete_gate` so a concurrent `drain_ops()` /
                    // `drain_in_flight()` cannot see `pending_sync` empty and
                    // flush `shards` before the delete is queued (unless a
                    // newer `held` entry still gates deletion on durable
                    // metadata).
                    if !gate.held.contains_key(&(store, key)) {
                        self.submit(ObjOp::Delete { store, key });
                    }
                    drop(gate);
                    if let Some(suppressed) = self.sync_fault_log.lock().clear(store, key) {
                        tracing::info!(
                            ?key,
                            ?target,
                            %store,
                            suppressed,
                            "syncing replacement object before delete recovered"
                        );
                    }
                }
            }
            Ok(false) => {
                if !self.is_sync_seq_active(store, key, seq) {
                    return;
                }
                if let Some(suppressed) =
                    self.sync_fault_log
                        .lock()
                        .record(store, key, SyncFaultKind::Missing)
                {
                    tracing::warn!(
                        ?key,
                        ?target,
                        %store,
                        suppressed,
                        "replacement object missing while still referenced; keeping superseded object on disk and retrying"
                    );
                }
                self.submit_sync_later(store, key, target, seq);
            }
            Err(e) => {
                if !self.is_sync_seq_active(store, key, seq) {
                    return;
                }
                if let Some(suppressed) =
                    self.sync_fault_log
                        .lock()
                        .record(store, key, SyncFaultKind::Io)
                {
                    tracing::error!(
                        ?key,
                        ?target,
                        %store,
                        error = %e,
                        suppressed,
                        "syncing replacement object before delete failed; keeping superseded object on disk and retrying"
                    );
                }
                self.submit_sync_later(store, key, target, seq);
            }
        }
    }

    /// Run one object operation. Idempotent: reconciliation and replayed
    /// effects may repeat work.
    fn run_op(&self, op: ObjOp) -> RunOutcome {
        match op {
            ObjOp::Delete { store, key } => {
                let Some(st) = self.store_for(store) else {
                    // An unmounted disk: its startup reconciliation removes
                    // the object once it is back (nothing lists it).
                    tracing::warn!(?key, %store, "disk not usable; deleting the copy later");
                    self.sync_fault_log.lock().clear(store, key);
                    if !self.is_delete_held(store, key) {
                        self.st.lock().fenced.remove(&(store, key));
                    }
                    return RunOutcome::Done;
                };
                match self.remove_unlisted(store, &st, key) {
                    // Somebody is putting this copy here again, or was as
                    // it was invalidated: look again when they are done.
                    Ok(Removal::Claimed) => self.submit_later(ObjOp::Delete { store, key }),
                    Ok(Removal::Kept) => {
                        if !self.is_delete_held(store, key) {
                            self.st.lock().fenced.remove(&(store, key));
                        }
                    }
                    Ok(Removal::Removed) => {
                        self.deletions.fetch_add(1, Ordering::Relaxed);
                        if !self.is_delete_held(store, key) {
                            self.st.lock().fenced.remove(&(store, key));
                        }
                    }
                    // Stays fenced; startup reconciliation retries.
                    Err(e) => {
                        tracing::error!(?key, error = %e, "deleting invalidated object failed")
                    }
                }
                RunOutcome::Done
            }
            ObjOp::Prepare { key, from, index } => {
                // A new file goes where the host's policy says (ADR-077),
                // chosen here off the apply path; a rewrite converts the
                // copy it has, on the primary.
                if from.is_none() && key.generation.0 == 1 && !self.store.exists(key) {
                    let on = self.pick_new_store();
                    if on != self.id.live_store() {
                        self.st.lock().working_on.insert(key, on);
                    }
                }
                let (store_id, st) = self.working_store_id(key);
                // Ready, nothing to do, or the metadata could not be read;
                // outside, what the disk says.
                let r = if st.exists(key) {
                    Ok(Ok(true))
                } else if let Some(from) = from.filter(|f| st.exists(*f)) {
                    let durable = self.is_meta_durable(index);
                    let shared = st.nlink(from).unwrap_or(2) > 1;
                    if durable && !shared {
                        // Atomic same-directory rename (zero fsync on the first
                        // write path); if a crash rolls the rename back,
                        // reconciliation/fsck recovers `key` from `from`.
                        st.rekey(from, key).map(|_| Ok(true))
                    } else {
                        // Never remove or mutate `from` in place while `index`
                        // is not yet durable on a majority of voters (#1603)
                        // or while `from` shares its inode with another link
                        // (#52798): O(1) staged CoW reflink first, then bounded
                        // staged copy, with zero inline fsyncs on the first-write
                        // path. `key` and its shard dir are synced asynchronously
                        // before `from` is unlinked (and before `Finalize`).
                        match st.reflink_from_no_sync(&st.path(from), key) {
                            Ok(_) => {
                                self.enqueue_delete_with_sync(
                                    store_id,
                                    from,
                                    index,
                                    false,
                                    Some(key),
                                );
                                Ok(Ok(true))
                            }
                            Err(e)
                                if matches!(
                                    e.raw_os_error(),
                                    Some(libc::EOPNOTSUPP | libc::EXDEV | libc::EINVAL)
                                ) =>
                            {
                                let size = st.size(from).unwrap_or(u64::MAX);
                                if shared || size <= REWRITE_COPY_THRESHOLD {
                                    match st.copy_object_no_sync(from, key) {
                                        Ok(_) => {
                                            self.enqueue_delete_with_sync(
                                                store_id,
                                                from,
                                                index,
                                                false,
                                                Some(key),
                                            );
                                            Ok(Ok(true))
                                        }
                                        Err(e)
                                            if e.raw_os_error() == Some(libc::ENOSPC)
                                                && !shared =>
                                        {
                                            return RunOutcome::NeedDurableBeforeRekey {
                                                key,
                                                from,
                                                index,
                                            };
                                        }
                                        Err(e) => Err(e),
                                    }
                                } else {
                                    return RunOutcome::NeedDurableBeforeRekey { key, from, index };
                                }
                            }
                            Err(e) => Err(e),
                        }
                    }
                } else {
                    // Only a file known to be still being written may have
                    // an empty object (a replay of the log asks for others
                    // too). Asked again now that it exists.
                    match self.try_writing(key) {
                        Ok(true) => st.create(key).and_then(|_| match self.try_writing(key) {
                            Ok(true) => Ok(Ok(true)),
                            other => st.delete(key).map(|_| other),
                        }),
                        other => Ok(other),
                    }
                };
                match r {
                    Ok(Ok(true)) => {
                        self.st.lock().ready.insert(key);
                        self.ready_notify.notify_waiters();
                    }
                    Ok(Ok(false)) => {}
                    Ok(Err(e)) => {
                        tracing::warn!(?key, error = %e, "metadata not readable; preparing the object later");
                        self.submit_later(ObjOp::Prepare { key, from, index });
                    }
                    Err(e) => tracing::error!(?key, error = %e, "preparing working object failed"),
                }
                RunOutcome::Done
            }
            ObjOp::Flush(tx) => {
                let _ = tx.send(());
                RunOutcome::Done
            }
        }
    }

    /// Observe every applied effect. The callback runs on the apply path and
    /// must only enqueue work.
    pub fn add_tap(&self, tap: EffectTap) {
        self.taps.lock().push(tap);
    }

    /// A local handle to `file` was opened (FUSE open/create).
    pub fn handle_opened(&self, file: FileId) {
        *self.st.lock().open.entry(file).or_default() += 1;
    }

    /// A local handle to `file` was released. The last close of an
    /// orphaned file releases it cluster-wide.
    pub fn handle_closed(&self, file: FileId) {
        let mut st = self.st.lock();
        let n = st.open.entry(file).or_default();
        *n = n.saturating_sub(1);
        if *n == 0 {
            st.open.remove(&file);
            if st.orphans_held.remove(&file) {
                st.release.push(file);
                drop(st);
                self.release_notify.notify_one();
            }
        }
    }

    /// Wait until the working object for `key` is ready for writes.
    pub async fn wait_ready(&self, key: ObjectKey) {
        loop {
            let notified = self.ready_notify.notified();
            if self.st.lock().ready.contains(&key) {
                return;
            }
            notified.await;
        }
    }

    /// Make the object directory agree with committed metadata, and retire
    /// lost copies. Waits for a scan or an operation under way; operations
    /// asked for meanwhile wait for this.
    pub async fn reconcile(&self) -> anyhow::Result<ReconcileReport> {
        let Some(d) = self.weak.upgrade() else {
            anyhow::bail!("shutting down");
        };
        if d.is_shutdown_closed() {
            anyhow::bail!("shutting down");
        }
        // A task of its own: should the caller give up, the lock still stays
        // until the scan is over.
        tokio::spawn(async move {
            #[cfg(debug_assertions)]
            {
                let hook = d.before_reconcile_lock.0.lock().unwrap().take();
                if let Some(f) = hook {
                    f();
                }
            }
            let _alone = d.work.clone().write_owned().await;
            if d.is_shutdown_closed() {
                anyhow::bail!("shutting down");
            }
            d.scan(true).await
        })
        .await?
    }

    /// [`DataNode::reconcile`] for a caller that has `work` to itself.
    async fn scan(&self, refresh_durable: bool) -> anyhow::Result<ReconcileReport> {
        let Some(d) = self.weak.upgrade() else {
            anyhow::bail!("shutting down");
        };
        if self.is_shutdown_closed() {
            anyhow::bail!("shutting down");
        }
        if refresh_durable {
            let applied = self.meta().applied_index();
            if applied > 0 && !self.is_meta_durable(applied) {
                let mut stop = self.stopping.subscribe();
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|s| *s) => anyhow::bail!("shutting down"),
                    _ = self.meta().refresh_cluster_durable_meta(applied) => {}
                }
            }
        }
        if self.is_shutdown_closed() {
            anyhow::bail!("shutting down");
        }
        let me = self.id;
        let disks: Vec<Arc<Archive>> = self.disks();
        let held = self.held();
        // Each usable disk first (ADR-073); copies on a disk that is not
        // mounted stay listed and unread until it is back. A disk keeps the
        // working objects of files written there (ADR-077), so the
        // primary's pass knows not to recreate them.
        let mut disk_missing = Vec::new();
        let mut on_disks: HashMap<ObjectKey, StoreId> = HashMap::new();
        let mut disk_report = ReconcileReport::default();
        for disk in disks {
            if self.is_shutdown_closed() {
                anyhow::bail!("shutting down");
            }
            let (d, st, id) = (d.clone(), disk.store.clone(), disk.id);
            match tokio::task::spawn_blocking(move || reconcile_disk(&d, &st, id, held)).await? {
                Ok((r, working)) => {
                    disk_report.kept += r.kept;
                    disk_report.held += r.held;
                    disk_report.deleted.extend(r.deleted.iter().copied());
                    disk_missing.extend(r.missing.into_iter().map(|k| (id, k)));
                    on_disks.extend(working.into_iter().map(|k| (k, id)));
                }
                Err(e) if self.is_shutdown_closed() => return Err(e),
                Err(e) => {
                    tracing::error!(disk = %disk.name, error = %e, "reconciling a disk failed")
                }
            }
        }
        if self.is_shutdown_closed() {
            anyhow::bail!("shutting down");
        }
        let elsewhere: HashSet<ObjectKey> = on_disks.keys().copied().collect();
        let mut report =
            tokio::task::spawn_blocking(move || reconcile_blocking(&d, &elsewhere, held)).await??;
        report.kept += disk_report.kept;
        report.held += disk_report.held;
        self.held_objects
            .store(report.held as u64, Ordering::Relaxed);
        if report.held > 0 {
            tracing::warn!(
                objects = report.held,
                "held: kept objects nothing lists here (nest cluster release removes them)"
            );
        }
        report.deleted.extend(disk_report.deleted);
        if !self.is_shutdown_closed() {
            let mine = report.missing.iter().map(|k| (me.live_store(), *k));
            self.spawn_retire(mine.chain(disk_missing).collect());
        }
        let mut st = self.st.lock();
        let mine = me.live_store();
        st.fenced
            .retain(|(s, k)| *s != mine || !report.deleted.contains(k));
        st.working_on.extend(on_disks);
        drop(st);
        let owned = {
            let c = self.meta().open_reader()?;
            query::owned_by(&c, me)?
        };
        for a in owned {
            let key = ObjectKey::new(a.id, a.generation);
            // One granted since the scan is still to be prepared.
            if self.working_store(key).exists(key) {
                self.st.lock().ready.insert(key);
            }
        }
        self.ready_notify.notify_waiters();
        tracing::info!(?report, "reconciled with the cluster's metadata");
        Ok(report)
    }

    /// Keep the read lease fresh: a leader read barrier every quarter lease.
    /// The lease runs from the moment the barrier was started, so it never
    /// outlives what the leader had committed at that point by more than
    /// one period.
    fn spawn_catch_up(self: Arc<Self>) {
        let weak = self.weak.clone();
        let period = self.lease / 4;
        drop(self);
        tokio::spawn(async move {
            loop {
                let Some(d) = weak.upgrade() else { return };
                if *d.stopping.borrow() {
                    return;
                }
                let started = std::time::Instant::now();
                let ok = tokio::time::timeout(d.lease, d.meta().barrier())
                    .await
                    .is_ok_and(|r| r.is_ok());
                if ok {
                    *d.lease_until.lock() = Some(started + d.lease);
                    if !d.caught_up.swap(true, Ordering::SeqCst) {
                        tracing::info!("caught up with the cluster; serving");
                    } else if let Some(since) = d.lapsed_at.lock().take() {
                        tracing::warn!(
                            after_ms = since.elapsed().as_millis() as u64,
                            "serving again: the cluster confirmed this host's lease"
                        );
                    }
                } else if !d.lease_valid() && d.caught_up.load(Ordering::SeqCst) {
                    // Copies here stop being served until the leader
                    // confirms again (a cut-off host must not serve).
                    let mut l = d.lapsed_at.lock();
                    if l.is_none() {
                        *l = Some(std::time::Instant::now());
                        d.lease_lapses.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(
                            "not serving: could not confirm with the cluster within the lease"
                        );
                    }
                }
                drop(d);
                let wait = if ok {
                    period
                } else {
                    std::time::Duration::from_millis(100)
                };
                tokio::time::sleep(wait.saturating_sub(started.elapsed())).await;
            }
        });
    }

    /// Whether the metadata lists this copy while its object is gone. A disk
    /// that cannot tell now loses nothing.
    fn lost(&self, store: StoreId, k: ObjectKey) -> bool {
        let Some(st) = self.store_for(store) else {
            return false;
        };
        match self.with_reader(|c| query::getattr(c, k.file)) {
            Ok(a) => {
                self.lists(store, k).unwrap_or(false) && gone(st.size(k), a.map_or(0, |a| a.size))
            }
            Err(_) => false,
        }
    }

    /// Stop advertising copies whose objects are gone, in the background.
    fn spawn_retire(&self, lost: Vec<(StoreId, ObjectKey)>) {
        if lost.is_empty() {
            return;
        }
        let weak = self.weak.clone();
        tokio::spawn(async move {
            for (store, k) in lost {
                let Some(d) = weak.upgrade() else { return };
                if *d.stopping.borrow() {
                    return;
                }
                d.retire_lost(store, k).await;
            }
        });
    }

    /// Retire one lost copy, holding its claim until the answer is here,
    /// however long that takes. On upgraded clusters the listing identity
    /// also fences delayed requests across restart and dedup pruning.
    async fn retire_lost(&self, store: StoreId, k: ObjectKey) {
        if !self.lost(store, k) {
            return;
        }
        let Some(st) = self.store_for(store) else {
            return;
        };
        let mut stop = self.stopping.subscribe();
        let claim = tokio::select! {
            c = self.claim(store, &st, k) => c,
            _ = stop.wait_for(|s| *s) => return,
        };
        // Retired or put back while this waited.
        if !self.lost(store, k) {
            return;
        }
        tracing::error!(?k, %store, "copy missing from its store; retiring it");
        self.retire_claimed(store, claim, true).await;
    }

    /// Return the claim for any local cleanup only after a definite answer.
    pub(crate) async fn retire_claimed(
        &self,
        store: StoreId,
        claim: Claim,
        allow_last: bool,
    ) -> Option<nest_types::NestResult<Claim>> {
        let k = claim.key();
        let mut stop = self.stopping.subscribe();
        let retire = match self
            .with_reader(|c| query::retirement(c, k.file, k.generation, store, allow_last))
        {
            Ok(cmd) => cmd,
            Err(e) => return Some(Err(nest_types::NestError::Io(e.to_string()))),
        };
        #[cfg(debug_assertions)]
        {
            let hook = self.before_retire.0.lock().unwrap().take();
            if let Some(f) = hook {
                f();
            }
        }
        let legacy = matches!(retire, nest_meta::Command::RetireReplica { .. });
        let settle = async {
            let result = self.meta().propose_settled(retire).await;
            if legacy && matches!(result, Err(nest_types::NestError::Stale)) {
                // Activation crossed this request. Only stamp zero can be
                // the observed pre-activation listing. Never re-read its ID.
                self.meta()
                    .propose_settled(nest_meta::Command::RetireListing {
                        file: k.file,
                        generation: k.generation,
                        store,
                        allow_last,
                        listing: 0,
                    })
                    .await
            } else {
                result
            }
        };
        tokio::select! {
            biased;
            // Unanswered: this process never touches the key again.
            _ = stop.wait_for(|s| *s) => { std::mem::forget(claim); None },
            r = settle => {
                claim.settled();
                if let Err(e) = &r {
                    tracing::warn!(?k, %store, error = %e, "retiring missing replica failed");
                }
                Some(r.map(|_| claim))
            }
        }
    }

    /// After startup: settle ownerships whose writers died with the previous
    /// process.
    fn spawn_startup_duties(self: Arc<Self>) {
        tokio::spawn(async move {
            let meta = self.meta().clone();
            let owned = match meta
                .open_reader()
                .and_then(|c| query::owned_by(&c, self.id))
            {
                Ok(o) => o,
                Err(e) => {
                    tracing::error!(error = %e, "reading owned files failed");
                    return;
                }
            };
            for a in owned {
                let key = ObjectKey::new(a.id, a.generation);
                let (on, st) = self.working_store_id(key);
                let st_sync = st.clone();
                let (size, mtime) = match tokio::task::spawn_blocking(move || {
                    if st_sync.exists(key) {
                        let _ = st_sync.sync_object_and_dir(key);
                    }
                    st_sync.stat(key)
                })
                .await
                {
                    Ok(Ok(s)) => s,
                    _ => (a.size, a.mtime),
                };
                let r = meta
                    .propose(self.finalize_on(a.id, a.epoch, a.generation, size, mtime, on))
                    .await;
                self.working_done(key);
                tracing::info!(file = %a.id, ?r, "finalized ownership left by previous run");
            }
        });
    }
}

/// The store `policy` (weighted or most free) picks from `room` (bytes each
/// could still take), `roll` in `[0, 1)`. A store with no room is never
/// picked unless none has any: then the first (the primary).
pub fn pick_by_room(room: &[(StoreId, u64)], policy: nest_types::NewFiles, roll: f64) -> StoreId {
    let total: u64 = room.iter().map(|(_, r)| r).sum();
    if total == 0 {
        return room[0].0;
    }
    match policy {
        nest_types::NewFiles::MostFree => {
            room.iter()
                .max_by_key(|(s, r)| (*r, std::cmp::Reverse(*s)))
                .expect("non-empty")
                .0
        }
        _ => {
            let mut at = (roll * total as f64) as u64;
            for (s, r) in room {
                if at < *r {
                    return *s;
                }
                at -= r;
            }
            room.iter()
                .rev()
                .find(|(_, r)| *r > 0)
                .expect("some room")
                .0
        }
    }
}

/// Whether a listed copy is gone: its object is not there, or has none of
/// the file's `size` bytes. A disk that fails to answer proves neither.
fn gone(found: std::io::Result<u64>, size: u64) -> bool {
    match found {
        Ok(n) => n == 0 && size > 0,
        Err(e) => e.kind() == std::io::ErrorKind::NotFound,
    }
}

fn reconcile_blocking(
    d: &DataNode,
    elsewhere: &HashSet<ObjectKey>,
    held: bool,
) -> anyhow::Result<ReconcileReport> {
    #[cfg(debug_assertions)]
    {
        let hook = d.before_reconcile.0.lock().unwrap().take();
        if let Some(f) = hook {
            f();
        }
    }
    if d.is_shutdown_closed() {
        anyhow::bail!("shutting down");
    }
    let (store, me) = (&d.store, d.id);
    // One view of both: a copy turned into a working object is in either.
    let mut c = d.meta().open_reader()?;
    let c = c.transaction()?;
    let applied_index = nest_raft::last_applied_index(&c)?;
    let expected: HashSet<ObjectKey> = query::store_inventory(&c, me.live_store())?
        .into_iter()
        .map(|(f, g)| ObjectKey::new(f, g))
        .collect();
    let owned = query::owned_by(&c, me)?;
    drop(c);
    let disk: HashMap<ObjectKey, u64> =
        store.scan()?.into_iter().map(|o| (o.key, o.size)).collect();
    let mut report = ReconcileReport::default();
    let mut keep: HashSet<ObjectKey> = HashSet::new();
    let durable = d.is_meta_durable(applied_index);
    for a in &owned {
        if d.is_shutdown_closed() {
            anyhow::bail!("shutting down");
        }
        let key = ObjectKey::new(a.id, a.generation);
        keep.insert(key);
        if disk.contains_key(&key) || elsewhere.contains(&key) {
            continue;
        }
        // Crash between committing ownership and converting the object:
        // the previous generation's copy is the content (truncated to the
        // recorded size, which is 0 after a truncating acquire).
        let prev = ObjectKey::new(a.id, Generation(a.generation.0.saturating_sub(1)));
        if a.generation.0 > 1 && disk.contains_key(&prev) && !expected.contains(&prev) {
            let shared = store.nlink(prev).unwrap_or(2) > 1;
            if durable && !shared {
                store.rekey(prev, key)?;
                store.open_write(key)?.set_len(a.size)?;
            } else if a.size == 0 {
                // Truncating rewrite before durable metadata: create empty
                // working object and hold `prev` untouched until durable.
                store.create(key)?;
                d.enqueue_delete(me.live_store(), prev, applied_index, false);
            } else {
                // Non-truncating rewrite before durable metadata (or shared
                // inode): clone `prev -> key` via staging, leaving `prev`
                // intact on disk until metadata durably covers `applied_index`.
                match store.reflink_from_no_sync(&store.path(prev), key) {
                    Ok(_) => {}
                    Err(e)
                        if matches!(
                            e.raw_os_error(),
                            Some(libc::EOPNOTSUPP | libc::EXDEV | libc::EINVAL)
                        ) =>
                    {
                        store.copy_object_no_sync(prev, key)?;
                    }
                    Err(e) => return Err(e.into()),
                }
                store.open_write(key)?.set_len(a.size)?;
                d.enqueue_delete_with_sync(me.live_store(), prev, applied_index, false, Some(key));
            }
            report.rekeyed.push(key);
        } else {
            let f = store.create(key)?;
            f.set_len(a.size)?;
            if a.size > 0 {
                tracing::error!(file = %a.id, generation = %a.generation, "working object lost; recreated sparse");
            }
            report.recreated.push(key);
        }
    }
    let mut newest_for_file: HashMap<FileId, Generation> = HashMap::new();
    for k in expected.iter().chain(keep.iter()) {
        newest_for_file
            .entry(k.file)
            .and_modify(|g| {
                if k.generation > *g {
                    *g = k.generation;
                }
            })
            .or_insert(k.generation);
    }
    for k in disk.keys() {
        if d.is_shutdown_closed() {
            anyhow::bail!("shutting down");
        }
        if expected.contains(k) || keep.contains(k) {
            report.kept += 1;
        } else if report
            .rekeyed
            .iter()
            .any(|r| r.file == k.file && r.generation.0 == k.generation.0 + 1)
        {
        } else if held {
            report.held += 1;
        } else if !durable {
            // Restart / post-snapshot scan before `applied_index` is proven
            // durable across a majority of voters (#1603 R2): route unlisted
            // deletes through `enqueue_delete` instead of unlinking at once.
            if let Some(c) = d.try_claim(me.live_store(), store, *k) {
                let unlisted = !c.unanswered()
                    && !d.lists(me.live_store(), *k).unwrap_or(true)
                    && !d.writing(*k);
                drop(c);
                if unlisted {
                    let sync_before = newest_for_file
                        .get(&k.file)
                        .filter(|&&g| g > k.generation)
                        .map(|&g| ObjectKey::new(k.file, g));
                    d.enqueue_delete_with_sync(
                        me.live_store(),
                        *k,
                        applied_index,
                        false,
                        sync_before,
                    );
                }
            }
            report.kept += 1;
        } else if d.remove_unlisted(me.live_store(), store, *k)? == Removal::Removed {
            report.deleted.push(*k);
        } else {
            // Not published yet, or since this looked.
            report.kept += 1;
        }
    }
    report.missing = missing(d, &expected, &disk)?;
    report.deleted.sort();
    Ok(report)
}

/// Listed copies that are not on the disk, or are there without a byte of
/// what the file has (left by a replay of the log). A copy of any other wrong
/// size may hold the only bytes there are: fsck settles those.
fn missing(
    d: &DataNode,
    listed: &HashSet<ObjectKey>,
    disk: &HashMap<ObjectKey, u64>,
) -> anyhow::Result<Vec<ObjectKey>> {
    let mut out = Vec::new();
    for k in listed {
        let gone = match disk.get(k) {
            None => true,
            Some(0) => d
                .with_reader(|c| query::getattr(c, k.file))?
                .is_some_and(|a| a.generation == k.generation && a.size > 0),
            Some(_) => false,
        };
        if gone {
            out.push(*k);
        }
    }
    out.sort();
    Ok(out)
}

/// A disk holds copies and the working objects of new files written to
/// it (ADR-077): keep what metadata lists and what this host still owns,
/// remove the rest, report what is missing. Returns the working objects
/// found too.
fn reconcile_disk(
    d: &DataNode,
    store: &Arc<ObjectStore>,
    id: StoreId,
    held: bool,
) -> anyhow::Result<(ReconcileReport, Vec<ObjectKey>)> {
    if d.is_shutdown_closed() {
        anyhow::bail!("shutting down");
    }
    let mut c = d.meta().open_reader()?;
    let c = c.transaction()?;
    let applied_index = nest_raft::last_applied_index(&c)?;
    let expected: HashSet<ObjectKey> = query::store_inventory(&c, id)?
        .into_iter()
        .map(|(f, g)| ObjectKey::new(f, g))
        .collect();
    let owned: HashSet<ObjectKey> = query::owned_by(&c, d.id)?
        .into_iter()
        .map(|a| ObjectKey::new(a.id, a.generation))
        .collect();
    drop(c);
    let disk: HashMap<ObjectKey, u64> =
        store.scan()?.into_iter().map(|o| (o.key, o.size)).collect();
    let mut report = ReconcileReport::default();
    let mut working = Vec::new();
    let durable = d.is_meta_durable(applied_index);
    let mut newest_for_file: HashMap<FileId, Generation> = HashMap::new();
    for k in expected.iter().chain(owned.iter()) {
        newest_for_file
            .entry(k.file)
            .and_modify(|g| {
                if k.generation > *g {
                    *g = k.generation;
                }
            })
            .or_insert(k.generation);
    }
    for k in disk.keys() {
        if d.is_shutdown_closed() {
            anyhow::bail!("shutting down");
        }
        if expected.contains(k) {
            report.kept += 1;
        } else if owned.contains(k) {
            report.kept += 1;
            working.push(*k);
        } else if held {
            report.held += 1;
        } else if !durable {
            // Restart / post-snapshot scan before `applied_index` is proven
            // durable across a majority of voters (#1603 R2): route unlisted
            // disk deletes through `enqueue_delete` instead of immediate unlink.
            if let Some(c) = d.try_claim(id, store, *k) {
                let unlisted =
                    !c.unanswered() && !d.lists(id, *k).unwrap_or(true) && !d.writing(*k);
                drop(c);
                if unlisted {
                    let sync_before = newest_for_file
                        .get(&k.file)
                        .filter(|&&g| g > k.generation)
                        .map(|&g| ObjectKey::new(k.file, g));
                    d.enqueue_delete_with_sync(id, *k, applied_index, false, sync_before);
                }
            }
            report.kept += 1;
        } else if d.remove_unlisted(id, store, *k)? == Removal::Removed {
            report.deleted.push(*k);
        } else {
            report.kept += 1;
        }
    }
    report.missing = missing(d, &expected, &disk)?;
    Ok((report, working))
}

async fn worker(d: Weak<DataNode>, mut rx: mpsc::UnboundedReceiver<ObjOp>, work: Arc<RwLock<()>>) {
    while let Some(op) = rx.recv().await {
        if let ObjOp::Flush(tx) = op {
            let _ = tx.send(());
            continue;
        }
        let turn = work.clone().read_owned().await;
        let Some(node) = d.upgrade() else { return };
        // Unlinking a large file can take a while; keep it off the runtime.
        let node2 = node.clone();
        let Ok(outcome) = tokio::task::spawn_blocking(move || {
            let _turn = turn;
            node2.run_op(op)
        })
        .await
        else {
            return;
        };
        if let RunOutcome::NeedDurableBeforeRekey { key, from, index } = outcome {
            // Sync metadata durably BEFORE rekeying `from -> key` in place
            // without holding `work`, so reconciliation can never deadlock.
            if *node.stopping.borrow() || node.is_shutdown_closed() {
                continue;
            }
            let mut stop = node.stopping.subscribe();
            let synced = if let Some(meta) = node.meta.get() {
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|s| *s) => false,
                    res = async {
                        meta.refresh_cluster_durable_meta(index).await >= index
                            || meta.sync_barrier().await.is_ok()
                    } => res,
                }
            } else {
                false
            };
            if *node.stopping.borrow() || node.is_shutdown_closed() {
                continue;
            }
            if synced {
                let turn = work.clone().read_owned().await;
                if *node.stopping.borrow() || node.is_shutdown_closed() {
                    continue;
                }
                let node3 = node.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    let _turn = turn;
                    node3.run_op(ObjOp::Prepare {
                        key,
                        from: Some(from),
                        index,
                    })
                })
                .await;
            } else {
                tracing::warn!(
                    ?key,
                    ?from,
                    index,
                    "metadata sync unavailable before non-reflink rekey; retrying"
                );
                node.submit_later(ObjOp::Prepare {
                    key,
                    from: Some(from),
                    index,
                });
            }
        }
    }
}

async fn sync_worker(d: Weak<DataNode>, mut rx: mpsc::UnboundedReceiver<SyncOp>) {
    while let Some(op) = rx.recv().await {
        match op {
            SyncOp::Flush(tx) => {
                let _ = tx.send(());
            }
            SyncOp::SyncAndDelete {
                store,
                key,
                target,
                seq,
            } => {
                let Some(node) = d.upgrade() else { return };
                let node2 = node.clone();
                if tokio::task::spawn_blocking(move || {
                    node2.run_pre_delete_sync(store, key, target, seq);
                })
                .await
                .is_err()
                {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CLAIMED_RETRY, DeleteGate, DeleteHold, FaultLogLimiter, REWRITE_COPY_THRESHOLD,
        SYNC_RETRY_LOG_INTERVAL, SyncFaultKind, gone, pick_by_room,
    };
    use nest_store::ObjectKey;
    use nest_types::{FileId, Generation, NewFiles, StoreId};
    use std::time::{Duration, Instant};

    #[test]
    fn rewrite_copy_threshold_is_4_mib() {
        assert_eq!(REWRITE_COPY_THRESHOLD, 4 * 1024 * 1024);
    }

    #[test]
    fn delete_gate_tracks_held_and_pending_sync_atomically() {
        let mut gate = DeleteGate::default();
        let store = StoreId(1);
        let k1 = ObjectKey::new(FileId(42), Generation(1));
        let k2 = ObjectKey::new(FileId(42), Generation(2));
        let k3 = ObjectKey::new(FileId(42), Generation(3));
        let other = ObjectKey::new(FileId(43), Generation(1));

        assert!(gate.is_empty());
        assert_eq!(gate.distinct_len(), 0);
        assert_eq!(gate.hold_state(store, k1), None);

        // Held delete preserves highest index and highest replacement target generation.
        gate.insert_held(store, k1, 10, false, Some(k3));
        gate.insert_held(store, k1, 8, false, Some(k2));
        assert_eq!(gate.hold_state(store, k1), Some(DeleteHold::Meta));
        assert_eq!(gate.distinct_len(), 1);
        assert_eq!(gate.held[&(store, k1)].index, 10);
        assert_eq!(gate.held[&(store, k1)].sync_before, Some(k3));

        // Moving to pending_sync allocates monotonic seq and never downgrades target/index.
        let (t1, seq1) = gate.begin_sync(store, k1, 10, k3);
        assert_eq!(t1, k3);
        // While present in BOTH `held` and `pending_sync`, `distinct_len` does not double-count
        // and `hold_state` reports `Meta` first.
        assert_eq!(gate.distinct_len(), 1);
        assert_eq!(gate.hold_state(store, k1), Some(DeleteHold::Meta));

        gate.held.remove(&(store, k1));
        assert_eq!(
            gate.hold_state(store, k1),
            Some(DeleteHold::ReplacementSync)
        );
        assert_eq!(gate.distinct_len(), 1);

        // A second `begin_sync` supersedes `seq1` while keeping the higher target/index.
        let (t2, seq2) = gate.begin_sync(store, k1, 9, k2);
        assert_eq!(t2, k3);
        assert_ne!(seq2, seq1);
        assert_eq!(gate.pending_sync[&(store, k1)].index, 10);
        assert_eq!(gate.pending_sync[&(store, k1)].seq, seq2);

        // Separate key counted independently.
        gate.insert_held(store, other, 20, false, None);
        assert_eq!(gate.distinct_len(), 2);

        // Stale ReplicaPublished (index < 10) must NOT cancel `k1`.
        assert!(!gate.cancel_on_publish(store, k1, 9));
        assert_eq!(
            gate.hold_state(store, k1),
            Some(DeleteHold::ReplacementSync)
        );

        // Covering ReplicaPublished (index >= 10) cancels `k1`'s pending sync.
        assert!(gate.cancel_on_publish(store, k1, 10));
        assert_eq!(gate.hold_state(store, k1), None);
        assert_eq!(gate.distinct_len(), 1);

        // Cancelling `other`'s held delete returns false (not a pending sync) and empties gate.
        assert!(!gate.cancel_on_publish(store, other, 20));
        assert!(gate.is_empty());
        assert_eq!(gate.distinct_len(), 0);
    }

    #[tokio::test]
    async fn drain_in_flight_closes_producer_admission_without_attach() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(nest_store::ObjectStore::open(dir.path()).unwrap());
        let (data, _handler) =
            super::DataNode::new(nest_types::NodeId(1), store.clone(), Duration::from_secs(2));
        let k1 = ObjectKey::new(FileId(101), Generation(1));
        let k2 = ObjectKey::new(FileId(101), Generation(2));
        store.create(k1).unwrap();
        store.create(k2).unwrap();

        // Closing admission via `drain_in_flight()` must release any untaken
        // `starting` work guard without deadlocking, keep new deletes held
        // rather than dispatching them, and refuse subsequent `release_ready_held_deletes`.
        tokio::time::timeout(Duration::from_secs(2), data.drain_in_flight())
            .await
            .expect("drain_in_flight must not deadlock when attach() was never called");
        assert!(data.is_shutdown_closed());

        // Attempting to enqueue a durable delete (index 0) after shutdown
        // closes admission must hold it instead of dispatching to shards/sync_shards.
        data.enqueue_delete_with_sync(StoreId(1), k1, 0, false, Some(k2));
        assert_eq!(data.release_ready_held_deletes(), 0);
        assert_eq!(data.pending_sync_delete_count(), 0);
        assert_eq!(data.held_delete_count(), 1);
        data.flush_shards().await;
        data.flush_sync_shards().await;
        data.flush_shards().await;
        assert!(
            store.exists(k1),
            "post-shutdown enqueue must remain held on disk"
        );
        assert!(
            data.reconcile().await.is_err(),
            "reconcile must fail closed once shutdown closes producer admission"
        );
    }

    #[test]
    fn sync_fault_log_limiter_rate_limits_and_clears_on_recovery() {
        let mut limiter = FaultLogLimiter::default();
        let store = StoreId(1);
        let k1 = ObjectKey::new(FileId(10), Generation(1));
        let k2 = ObjectKey::new(FileId(11), Generation(1));
        let t0 = Instant::now();

        // First failure logs immediately with 0 suppressed.
        assert_eq!(
            limiter.record_at(store, k1, SyncFaultKind::Io, t0, SYNC_RETRY_LOG_INTERVAL),
            Some(0)
        );

        // Retrying every 200 ms for the rest of the 60 s window emits zero logs.
        let mut suppressed = 0u64;
        let mut now = t0 + CLAIMED_RETRY;
        while now.duration_since(t0) < SYNC_RETRY_LOG_INTERVAL {
            assert_eq!(
                limiter.record_at(store, k1, SyncFaultKind::Io, now, SYNC_RETRY_LOG_INTERVAL),
                None
            );
            suppressed += 1;
            now += CLAIMED_RETRY;
        }
        assert_eq!(suppressed, 299);

        // A different object still logs immediately while k1 is throttled.
        assert_eq!(
            limiter.record_at(
                store,
                k2,
                SyncFaultKind::Missing,
                t0 + Duration::from_secs(1),
                SYNC_RETRY_LOG_INTERVAL,
            ),
            Some(0)
        );

        // At t0 + 60 s, k1 logs once more carrying the exact suppressed count.
        let t60 = t0 + SYNC_RETRY_LOG_INTERVAL;
        assert_eq!(
            limiter.record_at(store, k1, SyncFaultKind::Io, t60, SYNC_RETRY_LOG_INTERVAL),
            Some(299)
        );
        // Next repeat within the new 60 s window is suppressed again.
        assert_eq!(
            limiter.record_at(
                store,
                k1,
                SyncFaultKind::Io,
                t60 + CLAIMED_RETRY,
                SYNC_RETRY_LOG_INTERVAL,
            ),
            None
        );

        // Fault kind transition (Io -> Missing) logs immediately with suppressed count.
        assert_eq!(
            limiter.record_at(
                store,
                k1,
                SyncFaultKind::Missing,
                t60 + Duration::from_secs(1),
                SYNC_RETRY_LOG_INTERVAL,
            ),
            Some(1)
        );
        // One more suppressed Missing event before recovery.
        assert_eq!(
            limiter.record_at(
                store,
                k1,
                SyncFaultKind::Missing,
                t60 + Duration::from_secs(2),
                SYNC_RETRY_LOG_INTERVAL,
            ),
            None
        );

        // Recovery clears throttle state and returns suppressed count since last log.
        assert_eq!(limiter.clear(store, k1), Some(1));
        assert_eq!(limiter.clear(store, k1), None);

        // After recovery, a fresh failure logs immediately again.
        assert_eq!(
            limiter.record_at(
                store,
                k1,
                SyncFaultKind::Io,
                t60 + Duration::from_secs(3),
                SYNC_RETRY_LOG_INTERVAL,
            ),
            Some(0)
        );
    }

    #[test]
    fn new_files_pick_by_room() {
        let room = [(StoreId(1), 100), (StoreId(2), 300), (StoreId(3), 0)];
        assert_eq!(pick_by_room(&room, NewFiles::MostFree, 0.0), StoreId(2));
        // Weighted: the roll walks the room in order; an empty disk never.
        assert_eq!(pick_by_room(&room, NewFiles::Weighted, 0.0), StoreId(1));
        assert_eq!(pick_by_room(&room, NewFiles::Weighted, 0.24), StoreId(1));
        assert_eq!(pick_by_room(&room, NewFiles::Weighted, 0.26), StoreId(2));
        assert_eq!(
            pick_by_room(&room, NewFiles::Weighted, 0.999_999),
            StoreId(2)
        );
        // About a quarter on the first over many rolls.
        let n = (0..1000)
            .filter(|i| pick_by_room(&room, NewFiles::Weighted, *i as f64 / 1000.0) == StoreId(1))
            .count();
        assert_eq!(n, 250);
        // Nothing has room: the primary, where ENOSPC is reported.
        assert_eq!(
            pick_by_room(&[(StoreId(1), 0), (StoreId(2), 0)], NewFiles::Weighted, 0.5),
            StoreId(1)
        );
    }

    #[test]
    fn only_an_absent_or_empty_object_is_gone() {
        use std::io::{Error, ErrorKind};
        assert!(gone(Err(ErrorKind::NotFound.into()), 10));
        assert!(gone(Err(ErrorKind::NotFound.into()), 0));
        assert!(gone(Ok(0), 10));
        assert!(!gone(Ok(0), 0), "an empty file's copy is empty");
        assert!(!gone(Ok(4), 10), "some bytes: for fsck");
        assert!(!gone(Ok(10), 10));
        for e in [libc_eio(), ErrorKind::PermissionDenied.into()] {
            assert!(!gone(Err(e), 10), "a disk error proves nothing");
        }
        fn libc_eio() -> Error {
            Error::from_raw_os_error(5)
        }
    }

    #[test]
    fn new_files_encoding_round_trips() {
        for p in [
            NewFiles::Weighted,
            NewFiles::MostFree,
            NewFiles::Disk(0),
            NewFiles::Disk(2),
        ] {
            assert_eq!(NewFiles::decode(p.encode()), p);
        }
        let n = nest_types::NodeId(1);
        assert_eq!(NewFiles::Disk(0).fixed_store(n), Some(StoreId(1)));
        assert_eq!(NewFiles::Disk(1).fixed_store(n), Some(n.disk_store(1)));
        assert_eq!(NewFiles::Weighted.fixed_store(n), None);
    }
}
