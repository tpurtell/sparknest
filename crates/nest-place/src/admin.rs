//! Per-node ADMIN service: work that must run on a particular node.

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use nest_data::Vfs;
use nest_rpc::{Handler, Rpc, service};
use nest_types::{FileId, NestError, NestResult, NodeId, StoreId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeInfo {
    pub node: NodeId,
    pub name: String,
    pub mountpoint: Option<String>,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub objects: u64,
    pub object_bytes: u64,
    pub rails: Vec<String>,
    pub serving: bool,
    pub leader: Option<NodeId>,
    pub applied: u64,
    pub version: String,
    /// Cumulative bytes this host read from others / served to others over
    /// the fabric (rates come from differences between polls).
    #[serde(default)]
    pub fabric_read_bytes: u64,
    #[serde(default)]
    pub fabric_served_bytes: u64,
    /// Of the reads served, those answered on the completion thread.
    #[serde(default)]
    pub fabric_served_fast: u64,
    /// Of the reads made, those made on the requesting FUSE thread.
    #[serde(default)]
    pub fabric_read_now: u64,
    /// Bytes this host read from its own disk through sparknest (tracked
    /// reads; rates come from differences between polls).
    #[serde(default)]
    pub local_read_bytes: u64,
    /// Files this host reads directly because reads are scattered (ADR-031).
    /// Retired with the daemon's readahead (ADR-065): always 0, kept so
    /// hosts on either side of an upgrade read each other's replies.
    #[serde(default)]
    pub scattered_files: u64,
    #[serde(default)]
    pub readahead_dropped_bytes: u64,
    #[serde(default)]
    pub readahead_used_bytes: u64,
    /// Read latencies by kind and size, and readahead waste, over the last
    /// 10 s, 1 min and 10 min.
    #[serde(default)]
    pub io_windows: Vec<nest_data::iostats::Window>,
    /// What this host has learned about the sources it reads from
    /// (ADR-030): latency, in flight, recent rate.
    #[serde(default)]
    pub io: Vec<nest_data::balance::SourceReport>,
    /// Measured disk read rate and RDMA link rate, bytes/s (0: unknown).
    #[serde(default)]
    pub disk_read_bps: u64,
    #[serde(default)]
    pub link_bps: u64,
    /// Fabric timing totals (ns) and counts, for diagnosis: reads issued
    /// here (slot wait, window wait, round trip) and served here (slot
    /// wait, read).
    #[serde(default)]
    pub fabric_timing: [u64; 7],
    /// Held (ADR-090): keeping objects nothing lists here until released,
    /// and how many the last sweep kept for that.
    #[serde(default)]
    pub held: bool,
    #[serde(default)]
    pub held_objects: u64,
}

/// One of a host's stores as it reports it: its live store or an extra
/// disk (ADR-073). From `AdminReq::Disks`, which older hosts refuse.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskInfo {
    pub store: StoreId,
    pub name: String,
    pub path: String,
    /// Marker present and the path usable.
    pub healthy: bool,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub objects: u64,
    pub object_bytes: u64,
    /// Measured read rate, bytes/s (0 until measured).
    pub read_bps: u64,
    /// The host's live store (metadata, the Raft log and writes live there).
    pub primary: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreHealth {
    pub healthy: bool,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub objects: u64,
    pub object_bytes: u64,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobProgress {
    pub total_files: u64,
    pub done_files: u64,
    pub total_bytes: u64,
    pub done_bytes: u64,
    pub failed: Vec<(FileId, String)>,
    pub finished: bool,
    /// Cancelled: files not yet copied are skipped (counted in neither
    /// done nor failed), those mid-copy stopped and their partial copies
    /// removed.
    #[serde(default)]
    pub cancelled: bool,
    /// Bytes of files still being copied that have already landed (not in
    /// `done_bytes`), so progress moves within large files. Filled when
    /// the status is read.
    #[serde(default)]
    pub partial_bytes: u64,
}

/// One committed voting member, used to keep peers' `node.toml`
/// `cluster.members` aligned after membership changes (#1429).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoterEntry {
    pub id: u64,
    pub name: String,
    pub addr: String,
    pub lan: Option<String>,
}

/// Callback registered by `sparknestd` to rewrite its local `node.toml`
/// `cluster.members` block atomically.
pub type SyncVotersFn = Arc<dyn Fn(&[VoterEntry]) -> Result<(), String> + Send + Sync>;

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum AdminReq {
    Info,
    /// Replicate these files here: (file, expected size) pairs.
    StartReplicate {
        job: u64,
        files: Vec<(FileId, u64)>,
        parallel: usize,
        /// Store to copy into (this node's live store or an archive it
        /// gateways).
        target: StoreId,
    },
    JobStatus {
        job: u64,
    },
    Evict {
        files: Vec<FileId>,
        store: StoreId,
    },
    /// Prepare an archive store root on this gateway (writes the marker).
    InitStore {
        store: StoreId,
        name: String,
        path: String,
    },
    /// Health and capacity of an archive store as seen from this gateway.
    StoreHealth {
        store: StoreId,
    },
    /// Run on the leader: change Raft membership.
    Membership(MembershipChange),
    /// Run on a gateway of `store`: back up the tree at `root`.
    BackupCreate {
        job: u64,
        name: String,
        root: String,
        store: StoreId,
    },
    BackupRestore {
        job: u64,
        id: u64,
        store: StoreId,
        dst: String,
    },
    BackupDelete {
        id: u64,
        store: StoreId,
    },
    MetaSnapshot {
        store: StoreId,
    },
    /// Evict exact generations (plan steps); moved files are refused.
    EvictExact {
        files: Vec<(FileId, nest_types::Generation)>,
        store: StoreId,
    },
    /// Recent log lines kept in memory on this node.
    Logs(crate::logs::LogQuery),
    /// Stop starting new files for this node-side job.
    CancelJob {
        job: u64,
    },
    /// This host's per-file usage since a time (Unix ms).
    Usage {
        since_ms: u64,
    },
    /// Drop this host's clean page cache (benchmarks), through the fixed
    /// setuid helper; nothing about it comes from the request.
    DropCaches,
    /// The jobs people started on this node (imports, replicates, plans),
    /// so any node's pages can list them.
    Jobs,
    /// Cancel one of this node's own jobs (see `Jobs`).
    CancelOwnJob {
        job: u64,
    },
    /// Download a Hugging Face repo to this node (`Placer::hf_download`),
    /// through its mount's `hub`.
    HfDownload {
        repo: String,
        kind: String,
        revision: Option<String>,
        hub: String,
        hf: Option<String>,
    },
    /// Fetch these files (name, size) of a Hugging Face repo at commit
    /// `sha` into this node's hub: its share of a download
    /// (`Placer::hf_fetch_here`). Answers `JobStarted` with a fetch id.
    HfFetch {
        repo: String,
        kind: String,
        sha: String,
        files: Vec<(String, u64)>,
        hub: String,
    },
    /// Progress of an `HfFetch`; `cancel` stops it.
    HfFetchStatus {
        id: u64,
        cancel: bool,
    },
    /// How this host reaches each peer (`nest net`, ADR-057). Older hosts
    /// cannot decode it and answer with an error.
    Net,
    /// The push loads this host was the hub of (ADR-063), with the time
    /// bins of `group` only. Older hosts answer with an error.
    PushLoads {
        group: Option<u64>,
    },
    /// This host's stores: its live store and each extra disk (ADR-073).
    /// Older hosts cannot decode it and answer with an error.
    Disks,
    /// Prepare one of this host's disks (writes its marker), as InitStore
    /// does for an archive. Older hosts answer with an error.
    InitDisk {
        store: StoreId,
        name: String,
        path: String,
    },
    /// Move this host's copies of `files` from one of its stores to
    /// another, on this host (drain, rebalance). Answers `JobStarted`.
    MoveLocal {
        job: u64,
        files: Vec<(FileId, u64)>,
        from: StoreId,
        to: Vec<StoreId>,
    },
    /// Bytes read so far from each of this host's stores (ADR-077), for
    /// per-disk rates. Answers `StoreReads`; older hosts with an error.
    StoreReads,
    /// Write a metadata backup from this host's own replica into
    /// `<state_dir>/backups/meta/`, keeping `keep` (ADR-090). Answers
    /// `Path`; older hosts with an error.
    MetaBackupHere {
        keep: usize,
    },
    /// Check that each of these objects is in the archive store `store`'s
    /// folder with this size, on this gateway (before an adoption,
    /// ADR-090). Answers `Checked` with the ones that are not; older hosts
    /// with an error.
    CheckArchive {
        store: StoreId,
        files: Vec<(FileId, nest_types::Generation, u64)>,
    },
    /// On the host adopting the archive `store` into `into` (ADR-090): is
    /// the archive's marker (`identity`) where `into` keeps its objects, so
    /// this host sees the very folder the gateway checked? With `finish`,
    /// remove that marker (after the adoption: the folder is the host's
    /// now, and a live store has none). Answers `Started`, or an error.
    AdoptHere {
        store: StoreId,
        into: StoreId,
        identity: String,
        finish: bool,
    },
    /// Release this held host (ADR-090): remove what nothing lists here.
    /// With `dry_run`, only count it. Answers `Released`; older hosts with
    /// an error.
    Release {
        dry_run: bool,
    },
    /// Update `cluster.members` in this host's `node.toml` to match the
    /// current committed voters (#1429). Answers `Started`; older hosts
    /// refuse with an error.
    SyncVoters {
        voters: Vec<VoterEntry>,
    },
    /// Where each source of this hub's push loads spent its time, per
    /// load (ADR-122): beside `PushLoads`, whose records keep the layout
    /// older hosts read. Answers `PushTimes`; older hosts with an error.
    PushTimes,
    /// Run on the holder of disk `store`: mark `store` retiring on this holder
    /// across all batches so concurrent `ProbeReplica` / `confirm_other` calls
    /// see the retiring state immediately (#52724), then retire every copy
    /// recorded on `store` (never refusing `NotFound`, never retiring a file's
    /// last live copy). Answers `DiskCopiesForgotten`.
    ForgetDiskCopies {
        store: StoreId,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum MembershipChange {
    /// Add (or re-add) a node, as voter or learner.
    Add {
        node: NodeId,
        addr: String,
        voter: bool,
    },
    /// Remove a node entirely (it stops voting and receiving the log).
    Remove { node: NodeId },
    /// Move a node off the fabric (`addr` empty: a learner that dials in)
    /// or onto it (a voter at `addr`), ADR-047.
    SetRole { node: NodeId, addr: String },
    /// Keep a node off the vote at `addr`, where the others dial it: an
    /// off-grid host on the LAN (ADR-071).
    OffgridAt { node: NodeId, addr: String },
    /// Explicit, irreversible cluster upgrade (ADR-107).
    ActivateListings,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum AdminResp {
    Info(Box<NodeInfo>),
    Health(StoreHealth),
    Started,
    Job(JobProgress),
    Evicted {
        removed: u64,
        refused: Vec<(FileId, String)>,
    },
    Removed(u64),
    Path(String),
    Err(String),
    Logs(Vec<crate::logs::LogLine>),
    Usage(Vec<nest_data::usage::FileUsage>),
    Dropped(Result<String, String>),
    Jobs(Vec<crate::placer::ClusterJob>),
    JobStarted(u64),
    HfFetch(crate::hfimport::FetchProgress),
    Net(Box<nest_types::NetReport>),
    PushLoads(Vec<nest_data::push_record::Record>),
    Disks(Vec<DiskInfo>),
    StoreReads(Vec<(StoreId, u64)>),
    /// Objects missing from an archive's folder or of another size, with
    /// why (`CheckArchive`).
    Checked(Vec<(FileId, String)>),
    Released(nest_data::ReleaseReport),
    /// Per load (its group): each source's times (`PushTimes`).
    PushTimes(Vec<(u64, Vec<nest_data::push_record::SourceTimes>)>),
    /// Outcome of `ForgetDiskCopies` executed on the disk's holder (#52724).
    DiskCopiesForgotten(Result<u64, NestError>),
}

/// Installed by `sparknest-drop-page-cache --install` (root, setuid, mode
/// 4750, the installing user's group). A fixed path: the daemon never runs
/// anything a request names.
pub const DROP_CACHES_HELPER: &str = "/usr/local/libexec/sparknest/drop-page-cache";

/// Sync and drop this host's clean page cache via the helper.
pub async fn drop_caches_here() -> Result<String, String> {
    let out = tokio::time::timeout(
        Duration::from_secs(120),
        tokio::process::Command::new(DROP_CACHES_HELPER)
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| "timed out after 120 s".to_string())?
    .map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => {
            "helper not installed here: run `sparknest-drop-page-cache --install` on this host"
                .to_string()
        }
        _ => format!("{DROP_CACHES_HELPER}: {e}"),
    })?;
    let text = |b: &[u8]| String::from_utf8_lossy(b).trim().to_string();
    if out.status.success() {
        Ok(text(&out.stdout))
    } else {
        Err(match out.status.code() {
            Some(77) => "helper not installed setuid here: run `sparknest-drop-page-cache --install` on this host".into(),
            _ => text(&out.stderr),
        })
    }
}

/// Files up to this size are replicated in groups, a metadata commit per
/// group (`together`).
const TOGETHER_MAX: u64 = 32 << 20;

/// Groups of at most 256 files and 256 MiB, in order.
fn together(files: &[(FileId, u64)]) -> Vec<&[(FileId, u64)]> {
    let mut out = Vec::new();
    let (mut from, mut bytes) = (0, 0);
    for (i, (_, size)) in files.iter().enumerate() {
        if i > from && (i - from == 256 || bytes + size > 256 << 20) {
            out.push(&files[from..i]);
            (from, bytes) = (i, 0);
        }
        bytes += size;
    }
    if from < files.len() {
        out.push(&files[from..]);
    }
    out
}

#[derive(Default)]
struct AdminJobs {
    active: HashMap<u64, Arc<Mutex<JobProgress>>>,
    /// Job ids cancelled before their start request reached this host, so a
    /// racing start sees the cancel and does nothing.
    cancelled_early: std::collections::VecDeque<u64>,
}

impl AdminJobs {
    const MAX_EARLY_CANCELS: usize = 256;

    /// Register a node-side job. Returns `true` if a `CancelJob` for this id
    /// already arrived before the start request (the job is marked cancelled
    /// and finished so the caller starts nothing).
    fn register(&mut self, job: u64, progress: Arc<Mutex<JobProgress>>) -> bool {
        if self.active.len() > 256 {
            self.active.retain(|_, p| !p.lock().finished);
        }
        if let Some(pos) = self.cancelled_early.iter().position(|&id| id == job) {
            self.cancelled_early.remove(pos);
            let mut p = progress.lock();
            p.cancelled = true;
            p.finished = true;
            drop(p);
            self.active.insert(job, progress);
            return true;
        }
        self.active.insert(job, progress);
        false
    }

    /// Cancel `job` if present; otherwise remember its id so a racing start
    /// sees the cancel immediately. Returns whether `job` was already active.
    fn cancel(&mut self, job: u64) -> bool {
        if let Some(p) = self.active.get(&job) {
            p.lock().cancelled = true;
            return true;
        }
        if !self.cancelled_early.contains(&job) {
            if self.cancelled_early.len() >= Self::MAX_EARLY_CANCELS {
                self.cancelled_early.pop_front();
            }
            self.cancelled_early.push_back(job);
        }
        false
    }
}

pub struct Admin {
    pub(crate) vfs: Arc<Vfs>,
    pub(crate) name: String,
    pub(crate) mountpoint: Option<String>,
    jobs: Mutex<AdminJobs>,
    /// Per replication job, a counter per file in flight: bytes landed so
    /// far, summed into `partial_bytes` when the status is read.
    copying: Mutex<HashMap<u64, Vec<std::sync::Weak<AtomicU64>>>>,
    /// The node's placer, for the requests about its own jobs.
    pub(crate) placer: std::sync::OnceLock<std::sync::Weak<crate::placer::Placer>>,
    /// The host's push service, for its loads' records.
    pub(crate) push: std::sync::OnceLock<std::sync::Weak<nest_data::push::Push>>,
    /// Callback that rewrites this host's `node.toml` `cluster.members` (#1429).
    pub(crate) sync_voters: std::sync::OnceLock<SyncVotersFn>,
    /// Serializes receiver-side barrier + committed-voter check + `node.toml`
    /// rewrite across both remote `AdminReq::SyncVoters` and local syncs (#1486).
    sync_voters_lock: Arc<tokio::sync::Mutex<()>>,
}

fn format_voters(voters: &[VoterEntry]) -> String {
    voters
        .iter()
        .map(|v| match v.lan.as_deref() {
            Some(lan) => format!("{}@{} (id {}, lan {})", v.name, v.addr, v.id, lan),
            None => format!("{}@{} (id {})", v.name, v.addr, v.id),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn stale_voters_error(incoming: &[VoterEntry], committed: &[VoterEntry]) -> String {
    format!(
        "stale voter list: received [{}], but committed voters are [{}]; retry `nest cluster sync-configs`",
        format_voters(incoming),
        format_voters(committed),
    )
}

fn verify_incoming_voters(
    incoming: &[VoterEntry],
    committed: &[VoterEntry],
) -> Result<Vec<VoterEntry>, String> {
    let mut incoming_sorted = incoming.to_vec();
    incoming_sorted.sort_by_key(|v| v.id);
    let mut committed_sorted = committed.to_vec();
    committed_sorted.sort_by_key(|v| v.id);
    if incoming_sorted != committed_sorted {
        return Err(stale_voters_error(&incoming_sorted, &committed_sorted));
    }
    Ok(incoming_sorted)
}

async fn apply_sync_voters<B, BFut, C, CFut, W>(
    lock: Arc<tokio::sync::Mutex<()>>,
    incoming: &[VoterEntry],
    barrier: B,
    committed_voters: C,
    write: W,
) -> Result<(), String>
where
    B: FnOnce() -> BFut,
    BFut: std::future::Future<Output = Result<(), String>>,
    C: FnOnce() -> CFut,
    CFut: std::future::Future<Output = Result<Vec<VoterEntry>, String>>,
    W: FnOnce(&[VoterEntry]) -> Result<(), String> + Send + 'static,
{
    let guard = lock.lock_owned().await;
    barrier().await?;
    let committed = committed_voters().await?;
    let canonical = verify_incoming_voters(incoming, &committed)?;
    // Move the `OwnedMutexGuard` into the blocking writer so dropping/cancelling
    // the caller future (e.g. CLI disconnect during local `cluster_sync_configs`)
    // cannot release `sync_voters_lock` while a detached `spawn_blocking` write
    // is still pending or in progress (#1486).
    let handle = tokio::task::spawn_blocking(move || {
        let res = write(&canonical);
        drop(guard);
        res
    });
    handle.await.map_err(|e| e.to_string())?
}

impl Admin {
    /// Current committed, applied, non-joint voters with their names, fabric
    /// addresses, and any recorded LAN addresses (`lan@<id>`), sorted by node
    /// id. Refuses uncommitted, unapplied, or joint memberships so callers
    /// never persist an unsettled voter set into `node.toml` (#1429).
    pub(crate) fn committed_voters(&self) -> NestResult<Vec<VoterEntry>> {
        let meta = self.vfs.data().meta();
        let voters = meta.committed_voters()?;
        let (names, lans) = (|| -> rusqlite::Result<_> {
            let mut c = meta.open_reader()?;
            let tx = c.transaction()?;
            let names: HashMap<NodeId, String> = nest_meta::query::stores(&tx)?
                .into_iter()
                .filter(|s| s.node.is_some_and(|n| n.live_store() == s.id))
                .filter_map(|s| s.node.map(|n| (n, s.name)))
                .collect();
            let lans: HashMap<NodeId, String> = nest_meta::query::settings(&tx)?
                .into_iter()
                .filter_map(|(k, v)| {
                    let n = nest_types::LanAddr::node_of(&k)?;
                    Some((n, nest_types::LanAddr::decode(v).to_string()))
                })
                .collect();
            Ok((names, lans))
        })()
        .map_err(|e| NestError::Io(e.to_string()))?;
        let voters_after = meta.committed_voters()?;
        if voters_after != voters {
            return Err(NestError::Busy(
                "cluster membership changed while reading committed voters; retry".into(),
            ));
        }
        let mut out: Vec<VoterEntry> = voters
            .into_iter()
            .map(|(id, addr)| VoterEntry {
                id,
                name: names
                    .get(&NodeId(id))
                    .cloned()
                    .unwrap_or_else(|| format!("node{id}")),
                addr,
                lan: lans.get(&NodeId(id)).cloned(),
            })
            .collect();
        out.sort_by_key(|v| v.id);
        Ok(out)
    }

    /// Update this host's `node.toml` `cluster.members` if a config path was
    /// registered by the daemon, after confirming under `sync_voters_lock`
    /// that `voters` matches this host's fresh linearizable committed voter
    /// list (#1486).
    pub(crate) async fn sync_voters_here(
        self: &Arc<Self>,
        voters: &[VoterEntry],
    ) -> Result<(), String> {
        let Some(f) = self.sync_voters.get().cloned() else {
            return Err("no node.toml path configured on this daemon".into());
        };
        let meta = self.vfs.data().meta().clone();
        let a = Arc::clone(self);
        apply_sync_voters(
            Arc::clone(&self.sync_voters_lock),
            voters,
            || async move {
                tokio::time::timeout(meta.propose_deadline(), meta.barrier())
                    .await
                    .map_err(|_| "confirming committed voters: timed out".to_string())?
                    .map_err(|e| format!("confirming committed voters: {e}"))
            },
            || async move {
                tokio::task::spawn_blocking(move || a.committed_voters())
                    .await
                    .map_err(|e| e.to_string())?
                    .map_err(|e| e.to_string())
            },
            move |canonical| f(canonical),
        )
        .await
    }

    /// This host's push records (none without a push service).
    pub(crate) fn push_loads(&self, group: Option<u64>) -> Vec<nest_data::push_record::Record> {
        self.push
            .get()
            .and_then(|w| w.upgrade())
            .map_or_else(Vec::new, |p| p.history(group))
    }

    pub fn register(
        rpc: &Rpc,
        vfs: Arc<Vfs>,
        name: String,
        mountpoint: Option<String>,
    ) -> Arc<Admin> {
        let a = Arc::new(Admin {
            vfs,
            name,
            mountpoint,
            jobs: Mutex::new(AdminJobs::default()),
            copying: Mutex::new(HashMap::new()),
            placer: std::sync::OnceLock::new(),
            push: std::sync::OnceLock::new(),
            sync_voters: std::sync::OnceLock::new(),
            sync_voters_lock: Arc::new(tokio::sync::Mutex::new(())),
        });
        rpc.register(service::ADMIN, Arc::new(AdminService(Arc::downgrade(&a))));
        a
    }

    /// How this host reaches each peer: control path, RDMA link, TCP lanes,
    /// Raft round trips; and its NIC's loss counters (ADR-057).
    pub fn net(&self) -> nest_types::NetReport {
        let d = self.vfs.data();
        let meta = d.meta();
        let m = meta.metrics();
        let me = d.id();
        let raft: HashMap<NodeId, nest_types::PeerRaftStats> =
            meta.raft_peers().into_iter().map(|p| (p.peer, p)).collect();
        let paths: HashMap<NodeId, nest_rpc::PathState> = meta.rpc().paths().into_iter().collect();
        let fabric = self.vfs.fabric();
        let lanes = self.vfs.lanes();
        let peers = m
            .membership_config
            .nodes()
            .map(|(id, _)| NodeId(*id))
            .filter(|n| *n != me)
            .map(|peer| {
                let path = paths.get(&peer);
                nest_types::PeerNet {
                    peer,
                    control_on_standby: path.is_some_and(|p| p.on_standby),
                    control_since_s: path
                        .and_then(|p| p.since.elapsed().ok())
                        .map_or(0, |d| d.as_secs()),
                    failovers: path.map_or(0, |p| p.failovers),
                    returns: path.map_or(0, |p| p.returns),
                    standby_up: path.is_some_and(|p| p.standby_up),
                    standby_rtt_us: path
                        .and_then(|p| p.standby_rtt)
                        .map(|d| d.as_micros() as u64),
                    standby_addr: path.and_then(|p| p.standby_addr).map(|a| a.to_string()),
                    reason: path.and_then(|p| p.reason.clone()),
                    rdma_link: fabric.as_ref().is_some_and(|f| f.has_link(peer)),
                    rdma_protocol: fabric.as_ref().and_then(|f| f.link_protocol(peer)),
                    rdma_backing_off: fabric.as_ref().is_some_and(|f| f.link_failed(peer)),
                    lanes: lanes.as_ref().map_or(0, |l| l.connected(peer) as u32),
                    lanes_writable: lanes.as_ref().is_some_and(|l| l.writable(peer)),
                    raft: raft.get(&peer).cloned(),
                }
            })
            .collect();
        let nic = fabric
            .as_ref()
            .map(|f| nest_fabric::counters::hw_counters(&f.ports()))
            .unwrap_or_default()
            .into_iter()
            .map(|c| {
                let pairs = [
                    ("out_of_sequence", c.out_of_sequence),
                    ("packet_seq_err", c.packet_seq_err),
                    ("local_ack_timeout_err", c.local_ack_timeout_err),
                    ("rnr_nak_retry_err", c.rnr_nak_retry_err),
                    ("np_cnp_sent", c.np_cnp_sent),
                    ("rp_cnp_handled", c.rp_cnp_handled),
                    ("roce_adp_retrans", c.roce_adp_retrans),
                ]
                .into_iter()
                .filter_map(|(k, v)| v.map(|v| (k.to_string(), v)))
                .collect();
                (format!("{}/{}", c.device, c.port), pairs)
            })
            .collect();
        nest_types::NetReport {
            node: me,
            leader: m.current_leader.map(NodeId),
            term: m.current_term,
            peers,
            nic,
        }
    }

    pub fn info(&self) -> NodeInfo {
        let d = self.vfs.data();
        let cap = self.vfs.data().store().capacity().ok();
        // From the metadata, not a directory scan: the UI polls this.
        // Its primary disk only: each extra disk is a place of its own
        // (`AdminReq::Disks`, ADR-073).
        let (objects, object_bytes) = d
            .meta()
            .open_reader()
            .ok()
            .and_then(|c| nest_meta::query::store_usage(&c, d.id().live_store()).ok())
            .unwrap_or((0, 0));
        let fab = self.vfs.fabric();
        let (fabric_read_bytes, fabric_served_bytes) = fab
            .as_ref()
            .map(|f| {
                (
                    f.stats
                        .read_bytes
                        .load(std::sync::atomic::Ordering::Relaxed),
                    f.stats
                        .served_bytes
                        .load(std::sync::atomic::Ordering::Relaxed),
                )
            })
            .unwrap_or((0, 0));
        NodeInfo {
            node: d.id(),
            name: self.name.clone(),
            mountpoint: self.mountpoint.clone(),
            total_bytes: cap.map(|c| c.total).unwrap_or(0),
            free_bytes: cap.map(|c| c.free).unwrap_or(0),
            objects,
            object_bytes,
            rails: self
                .vfs
                .fabric()
                .map(|f| {
                    f.rails()
                        .iter()
                        .map(|r| format!("{}/{}", r.ibdev, r.addr))
                        .collect()
                })
                .unwrap_or_default(),
            serving: d.lease_valid(),
            leader: d.meta().leader(),
            applied: d.meta().applied_index(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            fabric_read_bytes,
            fabric_served_bytes,
            fabric_served_fast: fab.as_ref().map_or(0, |f| {
                f.stats
                    .served_fast
                    .load(std::sync::atomic::Ordering::Relaxed)
            }),
            fabric_read_now: fab.as_ref().map_or(0, |f| {
                f.stats.read_now.load(std::sync::atomic::Ordering::Relaxed)
            }),
            local_read_bytes: self.vfs.local_read_bytes(),
            scattered_files: 0,
            io_windows: self.vfs.io_windows(),
            readahead_dropped_bytes: 0,
            readahead_used_bytes: 0,
            io: self.vfs.io_report(),
            disk_read_bps: self.vfs.disk_read_bps(),
            fabric_timing: fab
                .as_ref()
                .map(|f| {
                    let s = &f.stats;
                    let g = |a: &std::sync::atomic::AtomicU64| {
                        a.load(std::sync::atomic::Ordering::Relaxed)
                    };
                    [
                        g(&s.reads),
                        g(&s.read_slot_wait_ns),
                        g(&s.read_window_wait_ns),
                        g(&s.read_rtt_ns),
                        g(&s.served),
                        g(&s.serve_slot_wait_ns),
                        g(&s.serve_read_ns),
                    ]
                })
                .unwrap_or_default(),
            link_bps: self.vfs.link_bps(),
            held: d.held(),
            held_objects: d.held_objects(),
        }
    }

    async fn init_disk(&self, store: StoreId, name: &str, path: &str) -> AdminResp {
        let d = self.vfs.data();
        let registered = || {
            d.disk_rows()
                .iter()
                .any(|(id, n, p)| *id == store && n == name && p == path)
        };
        // RegisterStore has committed on the caller, but InitDisk can
        // overtake replication here. Catch up before touching the path,
        // leaving half the caller's 30 s deadline for disk I/O.
        if !registered() {
            match tokio::time::timeout(Duration::from_secs(15), d.meta().barrier()).await {
                Err(_) => {
                    return AdminResp::Err(format!("timed out waiting for {path} registration"));
                }
                Ok(Err(e)) => return AdminResp::Err(e.to_string()),
                Ok(Ok(())) => {}
            }
            if !registered() {
                return AdminResp::Err(format!("{path} is not registered as {name} here"));
            }
        }
        let identity = d.store_identity(store, name);
        match nest_store::init_marker(std::path::Path::new(path), &identity) {
            Ok(()) => match d.disk(store) {
                Some(_) => AdminResp::Started,
                None => AdminResp::Err(format!("{path} is not usable as a disk here")),
            },
            Err(e) => AdminResp::Err(e.to_string()),
        }
    }

    /// This host's stores as they are now: the live store first, then
    /// each disk metadata records here (an unusable one marked so).
    /// Blocking: statvfs on each.
    pub fn disks(&self) -> Vec<DiskInfo> {
        let d = self.vfs.data();
        let usage = |s: StoreId| {
            d.with_reader(|c| nest_meta::query::store_usage(c, s))
                .unwrap_or((0, 0))
        };
        let live = d.id().live_store();
        let cap = d.store().capacity().ok();
        let (objects, object_bytes) = usage(live);
        let mut out = vec![DiskInfo {
            store: live,
            name: self.name.clone(),
            path: d.store().root().display().to_string(),
            healthy: true,
            total_bytes: cap.map_or(0, |c| c.total),
            free_bytes: cap.map_or(0, |c| c.free),
            objects,
            object_bytes,
            read_bps: self.vfs.disk_read_bps(),
            primary: true,
        }];
        let rates: HashMap<StoreId, u64> = self.vfs.disk_store_rates().into_iter().collect();
        for (id, name, path) in d.disk_rows() {
            let disk = d.disk(id);
            let cap = disk.as_ref().and_then(|x| x.store.capacity().ok());
            let (objects, object_bytes) = usage(id);
            out.push(DiskInfo {
                store: id,
                name,
                path,
                healthy: disk.as_ref().is_some_and(|x| x.healthy_now()),
                total_bytes: cap.map_or(0, |c| c.total),
                free_bytes: cap.map_or(0, |c| c.free),
                objects,
                object_bytes,
                read_bps: rates.get(&id).copied().unwrap_or(0),
                primary: false,
            });
        }
        out
    }

    /// Move copies between this host's stores, into `to` (the caller's
    /// choice; with several, each file to the one with the most room
    /// left). Progress as a replicate job's.
    fn start_move(
        self: &Arc<Self>,
        job: u64,
        files: Vec<(FileId, u64)>,
        from: StoreId,
        to: Vec<StoreId>,
    ) {
        let progress = Arc::new(Mutex::new(JobProgress {
            total_files: files.len() as u64,
            total_bytes: files.iter().map(|(_, s)| s).sum(),
            ..Default::default()
        }));
        if self.jobs.lock().register(job, progress.clone()) {
            return;
        }
        let vfs = self.vfs.clone();
        tokio::spawn(async move {
            let d = vfs.data().clone();
            let mut room: HashMap<StoreId, u64> = to
                .iter()
                .filter_map(|s| Some((*s, d.store_for(*s)?.capacity().ok()?.free)))
                .collect();
            let mut files = files;
            files.sort_by_key(|(_, size)| std::cmp::Reverse(*size));
            // Pick each file's destination up front, then copy a few at a
            // time per destination.
            let mut picks: Vec<(FileId, u64, StoreId)> = Vec::new();
            for (f, size) in files {
                let Some((&dst, r)) = room
                    .iter_mut()
                    .max_by_key(|(s, r)| (**r, std::cmp::Reverse(**s)))
                else {
                    progress
                        .lock()
                        .failed
                        .push((f, "no usable store to move it to".into()));
                    continue;
                };
                *r = r.saturating_sub(size);
                picks.push((f, size, dst));
            }
            futures::stream::iter(picks)
                .map(|(f, size, dst)| {
                    let vfs = vfs.clone();
                    let progress = progress.clone();
                    async move {
                        if progress.lock().cancelled {
                            return (f, size, None);
                        }
                        match vfs
                            .move_between_until(f, from, dst, || progress.lock().cancelled)
                            .await
                        {
                            Ok(Some(n)) => (f, size, Some(Ok(n))),
                            Ok(None) => (f, size, None),
                            Err(e) => (f, size, Some(Err(e))),
                        }
                    }
                })
                .buffer_unordered(8)
                .for_each(|(f, size, r)| {
                    let mut p = progress.lock();
                    match r {
                        Some(Ok(_)) => {
                            p.done_files += 1;
                            p.done_bytes += size;
                        }
                        Some(Err(e)) => p.failed.push((f, e.to_string())),
                        None => {}
                    }
                    futures::future::ready(())
                })
                .await;
            progress.lock().finished = true;
        });
    }

    fn start_replicate(
        self: &Arc<Self>,
        job: u64,
        files: Vec<(FileId, u64)>,
        parallel: usize,
        target: StoreId,
    ) {
        let progress = Arc::new(Mutex::new(JobProgress {
            total_files: files.len() as u64,
            total_bytes: files.iter().map(|(_, s)| s).sum(),
            ..Default::default()
        }));
        {
            let mut jobs = self.jobs.lock();
            let early = jobs.register(job, progress.clone());
            let live: std::collections::HashSet<u64> = jobs.active.keys().copied().collect();
            self.copying.lock().retain(|j, _| live.contains(j));
            if early {
                return;
            }
        }
        let vfs = self.vfs.clone();
        let me = self.clone();
        tokio::spawn(async move {
            // Another gateway may have evicted a shared store's copy.
            // Catch up inside the registered job: a slow barrier must not
            // delay StartReplicate or hide the job from CancelJob.
            let barrier = vfs.data().meta().barrier().await;
            {
                let mut p = progress.lock();
                if p.cancelled {
                    p.finished = true;
                    return;
                }
                if let Err(e) = barrier {
                    let why = format!("metadata catch-up failed: {e}");
                    p.failed = files.into_iter().map(|(f, _)| (f, why.clone())).collect();
                    p.finished = true;
                    return;
                }
            }
            // A counter for the bytes of a file landed so far.
            let counter = || {
                let copied = Arc::new(AtomicU64::new(0));
                me.copying
                    .lock()
                    .entry(job)
                    .or_default()
                    .push(Arc::downgrade(&copied));
                copied
            };
            // A file that failed is listed in `failed`, not counted as
            // done: its bytes never landed.
            let done = |f: FileId, size: u64, r: Result<u64, NestError>| {
                let mut p = progress.lock();
                match r {
                    Ok(_) => {
                        p.done_files += 1;
                        p.done_bytes += size;
                    }
                    Err(e) => {
                        let path = vfs.path_string(f).unwrap_or_default();
                        tracing::warn!(job, file = f.0, %path, error = %e, "replicate: file not copied");
                        p.failed.push((f, crate::small::why_failed(&path, &e)));
                    }
                }
            };
            let (small, large): (Vec<_>, Vec<_>) = files
                .into_iter()
                .partition(|(_, size)| *size <= TOGETHER_MAX);
            // Small files share their metadata commits: one each would be
            // tens of thousands of log entries for a hub's worth of them.
            // Each is tried once; those no source could serve are returned.
            // Not one whose commit's outcome is unknown: a shared store keeps
            // its claim then (ADR-104), and a second try would only turn
            // "unknown" into "refused".
            let once = async |files: Vec<(FileId, u64)>| {
                let mut again = Vec::new();
                for group in together(&files) {
                    if progress.lock().cancelled {
                        break;
                    }
                    let files: Vec<_> = group
                        .iter()
                        .map(|(f, size)| (*f, *size, counter()))
                        .collect();
                    let r = vfs
                        .replicate_together(files, target, parallel, || progress.lock().cancelled)
                        .await;
                    for ((f, size), r) in group.iter().zip(r) {
                        match r {
                            Some(Err(e)) if nest_data::vfs::no_source(&e) => {
                                again.push((*f, *size, e))
                            }
                            Some(r) => done(*f, *size, r),
                            None => {}
                        }
                    }
                }
                again
            };
            let mut again = once(small).await;
            futures::stream::iter(large)
                .map(|(f, size)| {
                    let (vfs, progress, copied) = (&vfs, &progress, counter());
                    async move {
                        if progress.lock().cancelled {
                            return (f, size, None);
                        }
                        // A cancel stops a file mid-copy too: dropping the
                        // copy removes its partial staging file once the
                        // writes already queued land, and nothing is
                        // published.
                        let stop = async {
                            while !progress.lock().cancelled {
                                tokio::time::sleep(Duration::from_millis(200)).await;
                            }
                        };
                        tokio::select! {
                            r = vfs.replicate_counting(f, target, &copied) => (f, size, Some(r)),
                            _ = stop => (f, size, None),
                        }
                    }
                })
                .buffer_unordered(parallel.max(1))
                .for_each(|(f, size, r)| {
                    if let Some(r) = r {
                        done(f, size, r);
                    }
                    futures::future::ready(())
                })
                .await;
            // Again only after all the others, so they hold none of them up.
            let until = tokio::time::Instant::now() + vfs.copy_wait();
            let mut pause = Duration::from_secs(1);
            while !again.is_empty() && !progress.lock().cancelled {
                let now = tokio::time::Instant::now();
                if now >= until {
                    for (f, size, e) in again {
                        done(f, size, Err(e));
                    }
                    break;
                }
                let next = (now + pause).min(until);
                pause = (pause * 2).min(Duration::from_secs(15));
                while tokio::time::Instant::now() < next && !progress.lock().cancelled {
                    tokio::time::sleep_until(
                        next.min(tokio::time::Instant::now() + Duration::from_millis(200)),
                    )
                    .await;
                }
                again = once(again.into_iter().map(|(f, size, _)| (f, size)).collect()).await;
            }
            progress.lock().finished = true;
            me.copying.lock().remove(&job);
        });
    }

    /// Job `job`'s progress as reported: with `partial_bytes`, the bytes
    /// its files in flight have landed so far.
    fn job_status(&self, job: u64) -> Option<JobProgress> {
        let mut p = self.jobs.lock().active.get(&job)?.lock().clone();
        if let Some(c) = self.copying.lock().get_mut(&job) {
            c.retain(|w| w.strong_count() > 0);
            p.partial_bytes = c
                .iter()
                .filter_map(|w| w.upgrade())
                .map(|n| n.load(Ordering::Relaxed))
                .sum();
        }
        Some(p)
    }

    fn archive(&self, store: StoreId) -> Result<Arc<nest_data::Archive>, String> {
        self.vfs
            .data()
            .archive(store)
            .ok_or_else(|| "this node cannot reach that store (not a gateway, or unmounted)".into())
    }

    fn area(&self, store: StoreId) -> Result<Arc<crate::backup::BackupArea>, String> {
        let arch = self.archive(store)?;
        crate::backup::BackupArea::open(
            std::path::Path::new(&arch.config.path),
            self.vfs.data().id(),
        )
        .map(Arc::new)
        .map_err(|e| e.to_string())
    }

    fn track_job(&self, job: u64) -> Arc<Mutex<JobProgress>> {
        let p = Arc::new(Mutex::new(JobProgress::default()));
        self.jobs.lock().register(job, p.clone());
        p
    }

    /// Is the archive's marker (`identity`) in the folder where this host's
    /// store `into` keeps its objects? With `finish`, remove it (ADR-090).
    pub(crate) fn adopt_here(&self, into: StoreId, identity: &str, finish: bool) -> AdminResp {
        let d = self.vfs.data();
        if into.host() != Some(d.id()) {
            return AdminResp::Err("that store is not this host's".into());
        }
        let Some(st) = d.store_for(into) else {
            return AdminResp::Err("that store is not usable here".into());
        };
        let marker = st.root().join(nest_store::MARKER);
        let found = std::fs::read_to_string(&marker).ok();
        if finish {
            // Removed once; a later run finds it gone, which is done too.
            return match found {
                Some(m) if m.trim() == identity.trim() => match std::fs::remove_file(&marker) {
                    Ok(()) => AdminResp::Started,
                    Err(e) => AdminResp::Err(format!("removing {}: {e}", marker.display())),
                },
                _ => AdminResp::Started,
            };
        }
        match found {
            Some(m) if m.trim() == identity.trim() => AdminResp::Started,
            Some(m) => AdminResp::Err(format!(
                "{} holds another store's marker ({}): not the archive's folder",
                st.root().display(),
                m.trim()
            )),
            None => AdminResp::Err(format!(
                "{} has no marker: this host does not see the archive's folder there (is the state dir that folder?)",
                st.root().display()
            )),
        }
    }

    /// The objects among `files` that are not in the archive `store`'s
    /// folder with the recorded size (ADR-090).
    pub(crate) async fn check_archive(
        &self,
        store: StoreId,
        files: Vec<(FileId, nest_types::Generation, u64)>,
    ) -> AdminResp {
        let Some(arch) = self.vfs.data().archive(store) else {
            return AdminResp::Err(
                "this host cannot reach that archive (not a gateway, or its marker is missing)"
                    .into(),
            );
        };
        let st = arch.store.clone();
        let bad = tokio::task::spawn_blocking(move || {
            files
                .into_iter()
                .filter_map(|(file, generation, size)| {
                    let key = nest_store::ObjectKey::new(file, generation);
                    match std::fs::symlink_metadata(st.path(key)) {
                        Ok(m) if m.is_file() && m.len() == size => None,
                        Ok(m) if m.is_file() => Some((
                            file,
                            format!("{} bytes in the folder, {size} recorded", m.len()),
                        )),
                        Ok(_) => Some((file, "not a regular file".into())),
                        Err(e) => Some((file, format!("not in the folder: {e}"))),
                    }
                })
                .collect::<Vec<_>>()
        })
        .await;
        match bad {
            Ok(b) => AdminResp::Checked(b),
            Err(e) => AdminResp::Err(e.to_string()),
        }
    }

    async fn evict(&self, files: Vec<FileId>, store: StoreId) -> AdminResp {
        let results = self.vfs.evict_from_batch(&files, store).await;
        let mut removed = 0;
        let mut refused = Vec::new();
        for (f, r) in files.into_iter().zip(results) {
            match r {
                Ok(true) => removed += 1,
                Ok(false) => {}
                Err(e) => refused.push((f, e.to_string())),
            }
        }
        AdminResp::Evicted { removed, refused }
    }

    /// Retire every copy recorded on `store` while holding a whole-store
    /// retiring mark on this holder so concurrent `ProbeReplica` /
    /// `confirm_other` requests see the retiring state immediately (#52724).
    pub(crate) async fn forget_disk_copies(&self, store: StoreId) -> NestResult<u64> {
        let _retiring = self.vfs.begin_retire_store(store);
        self.vfs.data().meta().barrier().await?;
        let copies = self
            .vfs
            .data()
            .walk(move |c| {
                nest_meta::query::store_inventory(c, store)
                    .map_err(|e| NestError::Io(format!("metadata: {e}")))
            })
            .await?;
        let mut forgot = 0;
        for chunk in copies.chunks(nest_data::vfs::EVICT_BATCH) {
            let items: Vec<_> = chunk.iter().map(|&(f, g)| (f, g, store)).collect();
            for r in self.vfs.evict_generations_batch(&items).await {
                match r {
                    Ok(()) => forgot += 1,
                    Err(NestError::NotFound) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(forgot)
    }
}

struct AdminService(std::sync::Weak<Admin>);

impl Handler for AdminService {
    fn call(&self, _peer: NodeId, body: Bytes) -> BoxFuture<'static, Result<Bytes, String>> {
        let a = self.0.clone();
        async move {
            let a = a.upgrade().ok_or("shutting down")?;
            let req: AdminReq = nest_rpc::decode(&body).map_err(|e| e.to_string())?;
            let resp = match req {
                AdminReq::Info => {
                    let a = a.clone();
                    match tokio::task::spawn_blocking(move || a.info()).await {
                        Ok(i) => AdminResp::Info(Box::new(i)),
                        Err(e) => AdminResp::Err(e.to_string()),
                    }
                }
                AdminReq::Net => AdminResp::Net(Box::new(a.net())),
                AdminReq::PushLoads { group } => AdminResp::PushLoads(a.push_loads(group)),
                AdminReq::PushTimes => AdminResp::PushTimes(
                    a.push
                        .get()
                        .and_then(|w| w.upgrade())
                        .map_or_else(Vec::new, |p| p.source_times()),
                ),
                AdminReq::StoreReads => AdminResp::StoreReads(a.vfs.store_reads()),
                AdminReq::Disks => {
                    let a = a.clone();
                    match tokio::task::spawn_blocking(move || a.disks()).await {
                        Ok(d) => AdminResp::Disks(d),
                        Err(e) => AdminResp::Err(e.to_string()),
                    }
                }
                AdminReq::InitDisk { store, name, path } => a.init_disk(store, &name, &path).await,
                AdminReq::MoveLocal {
                    job,
                    files,
                    from,
                    to,
                } => {
                    a.start_move(job, files, from, to);
                    AdminResp::Started
                }
                AdminReq::MetaBackupHere { keep } => {
                    let a = a.clone();
                    match tokio::task::spawn_blocking(move || {
                        crate::backup::meta_backup_here(&a.vfs, keep)
                    })
                    .await
                    {
                        Ok(Ok(p)) => AdminResp::Path(p.to_string_lossy().into_owned()),
                        Ok(Err(e)) => AdminResp::Err(e.to_string()),
                        Err(e) => AdminResp::Err(e.to_string()),
                    }
                }
                AdminReq::CheckArchive { store, files } => a.check_archive(store, files).await,
                AdminReq::AdoptHere {
                    store: _,
                    into,
                    identity,
                    finish,
                } => a.adopt_here(into, &identity, finish),
                AdminReq::Release { dry_run } => match a.vfs.data().release(dry_run).await {
                    Ok(r) => AdminResp::Released(r),
                    Err(e) => AdminResp::Err(e.to_string()),
                },
                AdminReq::SyncVoters { voters } => match a.sync_voters_here(&voters).await {
                    Ok(()) => AdminResp::Started,
                    Err(e) => AdminResp::Err(e),
                },
                AdminReq::StartReplicate {
                    job,
                    files,
                    parallel,
                    target,
                } => {
                    a.start_replicate(job, files, parallel, target);
                    AdminResp::Started
                }
                AdminReq::InitStore { store, name, path } => {
                    let d = a.vfs.data();
                    let identity = d.store_identity(store, &name);
                    match nest_store::init_marker(std::path::Path::new(&path), &identity) {
                        Ok(()) => match d.archive(store) {
                            Some(_) => AdminResp::Started,
                            None => AdminResp::Err("store is not usable from this gateway".into()),
                        },
                        Err(e) => AdminResp::Err(e.to_string()),
                    }
                }
                AdminReq::StoreHealth { store } => {
                    let d = a.vfs.data().clone();
                    // Marker and free space only: counting objects comes from
                    // the metadata (listing an archive over SMB takes seconds).
                    let health = tokio::task::spawn_blocking(move || match d.archive(store) {
                        Some(arch) => {
                            let usage = d
                                .with_reader(|c| nest_meta::query::store_usage(c, store))
                                .unwrap_or((0, 0));
                            let cap = arch.store.capacity().ok();
                            StoreHealth {
                                healthy: arch.healthy_now(),
                                total_bytes: cap.map(|c| c.total).unwrap_or(0),
                                free_bytes: cap.map(|c| c.free).unwrap_or(0),
                                objects: usage.0,
                                object_bytes: usage.1,
                                error: None,
                            }
                        }
                        None => StoreHealth {
                            error: Some("marker missing or path unreachable (unmounted?)".into()),
                            ..Default::default()
                        },
                    })
                    .await
                    .unwrap_or_default();
                    AdminResp::Health(health)
                }
                AdminReq::JobStatus { job } => match a.job_status(job) {
                    Some(p) => AdminResp::Job(p),
                    None => AdminResp::Err(format!("no job {job}")),
                },
                AdminReq::Evict { files, store } => a.evict(files, store).await,
                AdminReq::Logs(q) => AdminResp::Logs(crate::logs::recent(&q)),
                AdminReq::DropCaches => AdminResp::Dropped(drop_caches_here().await),
                AdminReq::Jobs => match a.placer.get().and_then(|p| p.upgrade()) {
                    Some(p) => AdminResp::Jobs(p.jobs()),
                    None => AdminResp::Jobs(Vec::new()),
                },
                AdminReq::HfDownload {
                    repo,
                    kind,
                    revision,
                    hub,
                    hf,
                } => {
                    let placer = a.placer.get().and_then(|p| p.upgrade());
                    let mount_hub = a
                        .mountpoint
                        .as_ref()
                        .map(|m| std::path::Path::new(m).join(hub.trim_start_matches('/')));
                    let hf = hf
                        .map(std::path::PathBuf::from)
                        .filter(|p| p.is_file())
                        .or_else(crate::hfimport::find_hf);
                    match (placer, mount_hub, hf) {
                        (Some(p), Some(m), Some(hf)) => {
                            AdminResp::JobStarted(p.hf_download(hf, hub, m, repo, kind, revision))
                        }
                        (_, None, _) => AdminResp::Err("this host has no mount".into()),
                        (_, _, None) => AdminResp::Err("hf is not installed on this host".into()),
                        _ => AdminResp::Err("no placer on this node".into()),
                    }
                }
                AdminReq::HfFetch {
                    repo,
                    kind,
                    sha,
                    files,
                    hub,
                } => match a.placer.get().and_then(|p| p.upgrade()) {
                    Some(p) => match p.hf_fetch_here(&hub, repo, kind, sha, files) {
                        Ok(id) => AdminResp::JobStarted(id),
                        Err(e) => AdminResp::Err(e.to_string()),
                    },
                    None => AdminResp::Err("no placer on this node".into()),
                },
                AdminReq::HfFetchStatus { id, cancel } => {
                    match a.placer.get().and_then(|p| p.upgrade()) {
                        Some(p) => match p.hf_fetch_status_here(id, cancel) {
                            Ok(f) => AdminResp::HfFetch(f),
                            Err(e) => AdminResp::Err(e.to_string()),
                        },
                        None => AdminResp::Err("no placer on this node".into()),
                    }
                }
                AdminReq::CancelOwnJob { job } => match a.placer.get().and_then(|p| p.upgrade()) {
                    Some(p) => match p.cancel_own_job(job).await {
                        Ok(()) => AdminResp::Started,
                        Err(e) => AdminResp::Err(e.to_string()),
                    },
                    None => AdminResp::Err("no placer on this node".into()),
                },
                AdminReq::Usage { since_ms } => {
                    let u = a.vfs.usage().clone();
                    match tokio::task::spawn_blocking(move || u.summary(since_ms)).await {
                        Ok(Ok(v)) => AdminResp::Usage(v),
                        Ok(Err(e)) => AdminResp::Err(e.to_string()),
                        Err(e) => AdminResp::Err(e.to_string()),
                    }
                }
                AdminReq::CancelJob { job } => {
                    if a.jobs.lock().cancel(job) {
                        AdminResp::Started
                    } else {
                        AdminResp::Err(format!("no job {job}"))
                    }
                }
                AdminReq::EvictExact { files, store } => {
                    let items: Vec<_> = files.iter().map(|&(f, g)| (f, g, store)).collect();
                    let results = a.vfs.evict_generations_batch(&items).await;
                    let mut removed = 0;
                    let mut refused = Vec::new();
                    for ((f, _), r) in files.into_iter().zip(results) {
                        match r {
                            Ok(()) => removed += 1,
                            Err(e) => refused.push((f, e.to_string())),
                        }
                    }
                    AdminResp::Evicted { removed, refused }
                }
                AdminReq::ForgetDiskCopies { store } => {
                    AdminResp::DiskCopiesForgotten(a.forget_disk_copies(store).await)
                }
                AdminReq::BackupCreate {
                    job,
                    name,
                    root,
                    store,
                } => match a.area(store) {
                    Ok(area) => {
                        let p = a.track_job(job);
                        let vfs = a.vfs.clone();
                        tokio::spawn(async move {
                            if let Err(e) =
                                crate::backup::create(vfs, area, store, name, root, p.clone()).await
                            {
                                let mut g = p.lock();
                                g.failed.push((FileId(0), e.to_string()));
                                g.finished = true;
                            }
                        });
                        AdminResp::Started
                    }
                    Err(e) => AdminResp::Err(e),
                },
                AdminReq::BackupRestore {
                    job,
                    id,
                    store,
                    dst,
                } => match a.area(store) {
                    Ok(area) => {
                        let p = a.track_job(job);
                        let vfs = a.vfs.clone();
                        tokio::spawn(async move {
                            if let Err(e) =
                                crate::backup::restore(vfs, area, id, dst, p.clone()).await
                            {
                                let mut g = p.lock();
                                g.failed.push((FileId(0), e.to_string()));
                                g.finished = true;
                            }
                        });
                        AdminResp::Started
                    }
                    Err(e) => AdminResp::Err(e),
                },
                AdminReq::BackupDelete { id, store } => match a.area(store) {
                    Ok(area) => match crate::backup::delete(a.vfs.clone(), area, id).await {
                        Ok(n) => AdminResp::Removed(n),
                        Err(e) => AdminResp::Err(e.to_string()),
                    },
                    Err(e) => AdminResp::Err(e),
                },
                AdminReq::MetaSnapshot { store } => match a.archive(store) {
                    Ok(arch) => match crate::backup::meta_snapshot(
                        &a.vfs,
                        std::path::Path::new(&arch.config.path),
                        14,
                    ) {
                        Ok(p) => AdminResp::Path(p.to_string_lossy().into_owned()),
                        Err(e) => AdminResp::Err(e.to_string()),
                    },
                    Err(e) => AdminResp::Err(e),
                },
                AdminReq::Membership(change) => {
                    let meta = a.vfs.data().meta().clone();
                    let r = match change {
                        MembershipChange::ActivateListings => {
                            meta.activate_listings().await.map(|_| ())
                        }
                        MembershipChange::Add { node, addr, voter } => {
                            meta.add_node(node, addr, voter).await
                        }
                        MembershipChange::Remove { node } => meta.remove_node(node).await,
                        MembershipChange::SetRole { node, addr } => meta.set_role(node, addr).await,
                        MembershipChange::OffgridAt { node, addr } => {
                            meta.set_offgrid_addr(node, addr).await
                        }
                    };
                    match r {
                        Ok(()) => AdminResp::Started,
                        Err(e) => AdminResp::Err(e.to_string()),
                    }
                }
            };
            nest_rpc::encode(&resp)
                .map(Bytes::from)
                .map_err(|e| e.to_string())
        }
        .boxed()
    }
}

pub(crate) async fn call(
    rpc: &Rpc,
    node: NodeId,
    req: &AdminReq,
    timeout: Duration,
) -> Result<AdminResp, NestError> {
    let body = nest_rpc::encode(req).map_err(|e| NestError::Io(e.to_string()))?;
    let b = rpc
        .call(node, service::ADMIN, body.into(), timeout)
        .await
        .map_err(|e| NestError::Unavailable(e.to_string()))?;
    match nest_rpc::decode::<AdminResp>(&b).map_err(|e| NestError::Io(e.to_string()))? {
        AdminResp::Err(e) => Err(NestError::Io(e)),
        r => Ok(r),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `Record` as 0.11.2 sends it in a `PushLoads` answer (its fields in
    /// their order). The answer is postcard: fields by position, no names,
    /// so `#[serde(default)]` supplies nothing and a field more or less
    /// shifts everything after it.
    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct Record0112 {
        group: u64,
        hub: String,
        started_ms: u64,
        elapsed_ms: u64,
        outcome: nest_data::push_record::Outcome,
        reason: Option<String>,
        sources: Vec<String>,
        ranks: Vec<String>,
        total_bytes: u64,
        bin_ms: u64,
        bins: Vec<Vec<Vec<u64>>>,
        rdma_slots: Vec<u64>,
        rpc_slots: Vec<u64>,
        local_slots: Vec<u64>,
        source_done_ms: Vec<Option<u64>>,
        rank_done_ms: Vec<Option<u64>>,
        rings: Vec<Option<nest_data::push::RingState>>,
        reorder_lookahead: u64,
        reorder_ms: Option<u64>,
    }

    fn record_0112(group: u64) -> Record0112 {
        Record0112 {
            group,
            hub: format!("hub{group}"),
            started_ms: 1000 + group,
            elapsed_ms: 77,
            outcome: nest_data::push_record::Outcome::Done,
            reason: Some("why".into()),
            sources: vec!["a".into(), "b".into()],
            ranks: vec!["x".into()],
            total_bytes: 5 << 30,
            bin_ms: 250,
            bins: vec![vec![vec![1], vec![2]]],
            rdma_slots: vec![3, 4],
            rpc_slots: vec![0, 1],
            local_slots: vec![5, 0],
            source_done_ms: vec![Some(70), None],
            rank_done_ms: vec![Some(76)],
            rings: vec![None],
            reorder_lookahead: 1024,
            reorder_ms: Some(2),
        }
    }

    fn same(new: &nest_data::push_record::Record, old: &Record0112) {
        assert_eq!(
            (new.group, &new.hub, new.started_ms, new.elapsed_ms),
            (old.group, &old.hub, old.started_ms, old.elapsed_ms)
        );
        assert_eq!((&new.outcome, &new.reason), (&old.outcome, &old.reason));
        assert_eq!((&new.sources, &new.ranks), (&old.sources, &old.ranks));
        assert_eq!(
            (new.total_bytes, new.bin_ms, &new.bins),
            (old.total_bytes, old.bin_ms, &old.bins)
        );
        assert_eq!(
            (&new.rdma_slots, &new.rpc_slots, &new.local_slots),
            (&old.rdma_slots, &old.rpc_slots, &old.local_slots)
        );
        assert_eq!(
            (&new.source_done_ms, &new.rank_done_ms),
            (&old.source_done_ms, &old.rank_done_ms)
        );
        assert_eq!(
            (new.reorder_lookahead, new.reorder_ms, new.rings.len()),
            (old.reorder_lookahead, old.reorder_ms, old.rings.len())
        );
    }

    /// A host of this version and one of 0.11.2 read each other's
    /// `PushLoads` answers, two records in each: the record's layout on the
    /// wire is 0.11.2's, and what is newer travels beside it (`PushTimes`).
    #[test]
    fn push_loads_answers_read_the_same_across_versions() {
        #[derive(Serialize, Deserialize)]
        enum Answer<R> {
            PushLoads(Vec<R>),
        }
        // 0.11.2's bytes into this version's type.
        let old = vec![record_0112(1), record_0112(2)];
        let bytes = nest_rpc::encode(&Answer::PushLoads(old.clone())).unwrap();
        let Answer::PushLoads(new) =
            nest_rpc::decode::<Answer<nest_data::push_record::Record>>(&bytes).unwrap();
        assert_eq!(new.len(), 2);
        for (n, o) in new.iter().zip(&old) {
            same(n, o);
            assert!(n.source_times.is_empty());
        }
        // This version's bytes, with times, into 0.11.2's type.
        let mut with_times = new;
        for r in &mut with_times {
            r.source_times = vec![
                nest_data::push_record::SourceTimes {
                    read_wait_us: 11,
                    pack_us: 22,
                    credit_wait_us: 33,
                    send_wait_us: 44,
                };
                2
            ];
        }
        let bytes = nest_rpc::encode(&Answer::PushLoads(with_times)).unwrap();
        let Answer::PushLoads(back) = nest_rpc::decode::<Answer<Record0112>>(&bytes).unwrap();
        assert_eq!(
            nest_rpc::encode(&back).unwrap(),
            nest_rpc::encode(&old).unwrap()
        );
    }

    #[test]
    fn groups_stay_within_their_count_and_bytes() {
        let sizes = |n: u64, size| (0..n).map(|i| (FileId(i), size)).collect::<Vec<_>>();
        let lens = |f: &[(FileId, u64)]| together(f).iter().map(|g| g.len()).collect::<Vec<_>>();
        assert!(lens(&[]).is_empty());
        assert_eq!(lens(&sizes(600, 1)), [256, 256, 88]);
        assert_eq!(lens(&sizes(9, TOGETHER_MAX)), [8, 1]);
    }

    fn entry(id: u64, lan: Option<&str>) -> VoterEntry {
        VoterEntry {
            id,
            name: format!("n{id}"),
            addr: format!("10.55.0.{id}:7400"),
            lan: lan.map(str::to_string),
        }
    }

    #[tokio::test]
    async fn sync_voters_rejects_stale_old_after_new_and_canonicalizes_valid_input() {
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        let old = vec![
            entry(1, Some("192.168.1.1:7400")),
            entry(2, Some("192.168.1.2:7400")),
            entry(3, Some("192.168.1.3:7400")),
        ];
        let current = vec![
            entry(1, Some("192.168.1.1:7400")),
            entry(2, Some("192.168.1.2:7400")),
        ];
        let written = Arc::new(Mutex::new(Vec::<Vec<VoterEntry>>::new()));

        // Delayed older list [1, 2, 3] arriving after [1, 2] committed is rejected
        // without touching the writer.
        let w = written.clone();
        let err = apply_sync_voters(
            Arc::clone(&lock),
            &old,
            || async { Ok(()) },
            || async { Ok(current.clone()) },
            move |vs| {
                w.lock().push(vs.to_vec());
                Ok(())
            },
        )
        .await
        .expect_err("stale voter list must be rejected");
        assert!(err.contains("stale voter list"), "{err}");
        assert!(err.contains("n3@10.55.0.3:7400"), "{err}");
        assert!(written.lock().is_empty(), "writer must not be called");

        // Same IDs [1, 2] with stale LAN address are also rejected.
        let stale_lan = vec![
            entry(1, Some("192.168.1.1:7400")),
            entry(2, Some("192.168.1.99:7400")),
        ];
        let w = written.clone();
        let err = apply_sync_voters(
            Arc::clone(&lock),
            &stale_lan,
            || async { Ok(()) },
            || async { Ok(current.clone()) },
            move |vs| {
                w.lock().push(vs.to_vec());
                Ok(())
            },
        )
        .await
        .expect_err("stale LAN address must be rejected");
        assert!(err.contains("stale voter list"), "{err}");
        assert!(written.lock().is_empty(), "writer must not be called");

        // Duplicate IDs are rejected.
        let dup = vec![
            entry(1, Some("192.168.1.1:7400")),
            entry(1, Some("192.168.1.1:7400")),
            entry(2, Some("192.168.1.2:7400")),
        ];
        let err = apply_sync_voters(
            Arc::clone(&lock),
            &dup,
            || async { Ok(()) },
            || async { Ok(current.clone()) },
            |_| panic!("writer must not be called on duplicate IDs"),
        )
        .await
        .expect_err("duplicate voter IDs must be rejected");
        assert!(err.contains("stale voter list"), "{err}");

        // Unsorted matching input [2, 1] is canonicalized to [1, 2] and written.
        let unsorted = vec![current[1].clone(), current[0].clone()];
        let w = written.clone();
        apply_sync_voters(
            Arc::clone(&lock),
            &unsorted,
            || async { Ok(()) },
            || async { Ok(current.clone()) },
            move |vs| {
                w.lock().push(vs.to_vec());
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(*written.lock(), vec![current]);
    }

    #[tokio::test]
    async fn sync_voters_serializes_in_flight_write_and_rejects_delayed_replay() {
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        let old = vec![entry(1, None), entry(2, None), entry(3, None)];
        let new = vec![entry(1, None), entry(2, None)];
        let committed = Arc::new(Mutex::new(old.clone()));
        let write_log = Arc::new(Mutex::new(Vec::<Vec<VoterEntry>>::new()));

        let (entered_write_tx, entered_write_rx) = tokio::sync::oneshot::channel();
        let (release_write_tx, release_write_rx) = std::sync::mpsc::channel();
        let new_barrier_started = Arc::new(std::sync::atomic::AtomicBool::new(false));

        // Task 1: starts while committed == [1, 2, 3], pauses inside the blocking
        // writer while holding `OwnedMutexGuard`.
        let t1 = {
            let lock = Arc::clone(&lock);
            let old = old.clone();
            let committed = committed.clone();
            let write_log = write_log.clone();
            tokio::spawn(async move {
                apply_sync_voters(
                    lock,
                    &old,
                    || async { Ok(()) },
                    || {
                        let c = committed.lock().clone();
                        async move { Ok(c) }
                    },
                    move |vs| {
                        let _ = entered_write_tx.send(());
                        let _ = release_write_rx.recv();
                        write_log.lock().push(vs.to_vec());
                        Ok(())
                    },
                )
                .await
            })
        };

        entered_write_rx.await.unwrap();

        // Membership advances to [1, 2], and Task 2 arrives with [1, 2].
        *committed.lock() = new.clone();
        let t2 = {
            let lock = Arc::clone(&lock);
            let committed = committed.clone();
            let write_log = write_log.clone();
            let started = new_barrier_started.clone();
            apply_sync_voters(
                lock,
                &new,
                move || {
                    started.store(true, Ordering::SeqCst);
                    async { Ok(()) }
                },
                move || {
                    let c = committed.lock().clone();
                    async move { Ok(c) }
                },
                move |vs| {
                    write_log.lock().push(vs.to_vec());
                    Ok(())
                },
            )
        };
        tokio::pin!(t2);

        // Task 2 must stay Pending on the mutex until Task 1 finishes writing.
        assert!(
            futures::poll!(t2.as_mut()).is_pending(),
            "newer sync must wait until in-flight sync releases lock"
        );
        assert!(
            !new_barrier_started.load(Ordering::SeqCst),
            "newer sync must not enter barrier while in-flight sync holds lock"
        );

        // Release Task 1: [1, 2, 3] lands first, then Task 2 runs barrier and
        // overwrites with [1, 2].
        release_write_tx.send(()).unwrap();
        t1.await.unwrap().unwrap();
        t2.await.unwrap();
        assert_eq!(*write_log.lock(), vec![old.clone(), new.clone()]);

        // A delayed replay of [1, 2, 3] after Task 2 finished is rejected and
        // never overwrites [1, 2].
        let err = apply_sync_voters(
            Arc::clone(&lock),
            &old,
            || async { Ok(()) },
            || {
                let c = committed.lock().clone();
                async move { Ok(c) }
            },
            |_| panic!("delayed replay must not call writer"),
        )
        .await
        .expect_err("delayed replay must fail");
        assert!(err.contains("stale voter list"), "{err}");
        assert_eq!(write_log.lock().last(), Some(&new));
    }

    #[tokio::test]
    async fn sync_voters_cancelled_caller_keeps_lock_until_stalled_blocking_writer_finishes() {
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        let file_lock = Arc::new(Mutex::new(()));
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_path_buf();

        let old = vec![entry(1, None), entry(2, None), entry(3, None)];
        let new = vec![entry(1, None), entry(2, None)];
        std::fs::write(&path, format_voters(&old)).unwrap();

        let committed = Arc::new(Mutex::new(old.clone()));
        let write_log = Arc::new(Mutex::new(Vec::<Vec<VoterEntry>>::new()));
        let (stalled_tx, stalled_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        // Caller 1 validates [1, 2, 3] and enters `spawn_blocking`, stalling
        // right before acquiring the file lock.
        let mut old_sync = Box::pin(apply_sync_voters(
            Arc::clone(&lock),
            &old,
            || async { Ok(()) },
            || {
                let c = committed.lock().clone();
                async move { Ok(c) }
            },
            {
                let file_lock = file_lock.clone();
                let path = path.clone();
                let write_log = write_log.clone();
                move |vs| {
                    let _ = stalled_tx.send(());
                    let _ = release_rx.recv();
                    let _file_guard = file_lock.lock();
                    std::fs::write(&path, format_voters(vs)).map_err(|e| e.to_string())?;
                    write_log.lock().push(vs.to_vec());
                    Ok(())
                }
            },
        ));

        tokio::select! {
            res = &mut old_sync => panic!("stalled old sync unexpectedly finished: {res:?}"),
            res = stalled_rx => res.unwrap(),
        }
        // Cancel the async caller (modelling CLI/HTTP disconnect) while the
        // detached `spawn_blocking` writer is still stalled before the file lock.
        drop(old_sync);

        // Membership advances to [1, 2] and Caller 2 arrives with [1, 2].
        *committed.lock() = new.clone();
        let new_barrier_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let new_sync = apply_sync_voters(
            Arc::clone(&lock),
            &new,
            {
                let started = new_barrier_started.clone();
                move || {
                    started.store(true, Ordering::SeqCst);
                    async { Ok(()) }
                }
            },
            || {
                let c = committed.lock().clone();
                async move { Ok(c) }
            },
            {
                let file_lock = file_lock.clone();
                let path = path.clone();
                let write_log = write_log.clone();
                move |vs| {
                    let _file_guard = file_lock.lock();
                    std::fs::write(&path, format_voters(vs)).map_err(|e| e.to_string())?;
                    write_log.lock().push(vs.to_vec());
                    Ok(())
                }
            },
        );
        tokio::pin!(new_sync);

        // Caller 2 must stay Pending because the detached blocking writer still
        // holds `OwnedMutexGuard`.
        tokio::task::yield_now().await;
        assert!(
            futures::poll!(new_sync.as_mut()).is_pending(),
            "newer sync must wait until cancelled caller's detached writer finishes"
        );
        assert!(
            !new_barrier_started.load(Ordering::SeqCst),
            "newer sync must not start barrier before detached old writer finishes"
        );

        // Release the stalled old writer: [1, 2, 3] finishes first and drops
        // `OwnedMutexGuard`, then Caller 2 writes [1, 2] as the final file.
        release_tx.send(()).unwrap();
        new_sync.await.unwrap();

        assert_eq!(*write_log.lock(), vec![old, new.clone()]);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), format_voters(&new));
    }

    #[tokio::test]
    async fn sync_voters_refuses_on_receiver_barrier_or_committed_voters_failure() {
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        let voters = vec![entry(1, None), entry(2, None)];

        let err = apply_sync_voters(
            Arc::clone(&lock),
            &voters,
            || async { Err("confirming committed voters: no metadata quorum".into()) },
            || async { panic!("must not read committed voters after barrier failure") },
            |_| panic!("must not write after barrier failure"),
        )
        .await
        .expect_err("barrier failure must abort sync");
        assert!(err.contains("confirming committed voters"), "{err}");

        let err = apply_sync_voters(
            Arc::clone(&lock),
            &voters,
            || async { Ok(()) },
            || async { Err("busy: cluster membership is in a joint configuration; retry".into()) },
            |_| panic!("must not write when committed voters fails"),
        )
        .await
        .expect_err("committed_voters failure must abort sync");
        assert!(err.contains("joint configuration"), "{err}");
    }

    #[test]
    fn early_cancel_stops_a_racing_job_before_it_starts() {
        let mut jobs = AdminJobs::default();
        assert!(!jobs.cancel(42));
        let p = Arc::new(Mutex::new(JobProgress {
            total_files: 3,
            ..Default::default()
        }));
        assert!(jobs.register(42, p.clone()));
        assert!(p.lock().cancelled);
        assert!(p.lock().finished);
        // Active jobs still cancel normally.
        let live = Arc::new(Mutex::new(JobProgress::default()));
        assert!(!jobs.register(99, live.clone()));
        assert!(jobs.cancel(99));
        assert!(live.lock().cancelled);
        assert!(!live.lock().finished);
        // Tombstone list stays bounded.
        for id in 1000..1500 {
            assert!(!jobs.cancel(id));
        }
        assert_eq!(jobs.cancelled_early.len(), AdminJobs::MAX_EARLY_CANCELS);
    }
}
