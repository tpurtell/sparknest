//! The placement coordinator behind the management API.

use crate::admin::{self, AdminReq, AdminResp, JobProgress, NodeInfo};
use crate::selector::{self, Manifest};
use crate::spec::{RuleSpec, Selector};
use nest_data::Vfs;
use nest_data::vfs::surely_kept;
use nest_meta::{Command, StoreClass, query};
use nest_types::{FileId, NestError, NestResult, NodeId, StoreId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// One host's answer to `Placer::net`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NetStatus {
    pub node: NodeId,
    pub name: String,
    pub offgrid: bool,
    pub error: Option<String>,
    pub report: Option<nest_types::NetReport>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HostRef {
    pub node: NodeId,
    pub name: String,
    /// On the LAN only, not the fabric (ADR-047): never part of a Place
    /// spread or `@all`.
    #[serde(default)]
    pub offgrid: bool,
}

/// Where copies go: a node's live store or an archive store, and the node
/// that does the work (the node itself, or a gateway of the archive).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Target {
    pub name: String,
    pub store: StoreId,
    pub node: NodeId,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoreStatus {
    pub id: StoreId,
    pub name: String,
    pub path: String,
    pub gateways: Vec<(String, admin::StoreHealth)>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ClusterJob {
    pub id: u64,
    pub what: String,
    pub hosts: BTreeMap<String, JobProgress>,
    /// Files skipped because they are being written.
    pub pending: u64,
    pub finished: bool,
    pub error: Option<String>,
    /// Unix milliseconds.
    #[serde(default)]
    pub started_ms: u64,
    #[serde(default)]
    pub finished_ms: Option<u64>,
    #[serde(default)]
    pub cancelled: bool,
    /// What happened, for people (e.g. per-repo outcomes of an hf import).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
    /// The host that runs it (where it was started).
    #[serde(default)]
    pub node: String,
    /// Node-side jobs to tell when cancelled.
    #[serde(skip)]
    pub(crate) host_jobs: Vec<(NodeId, u64)>,
    // Several plan steps can copy to the same destination concurrently.
    // Each status replaces just its own part, even after a host restart.
    #[serde(skip)]
    pub(crate) copy_parts: Vec<(String, JobProgress)>,
}

impl ClusterJob {
    /// Active node-side host jobs tracked under this cluster job.
    #[doc(hidden)]
    pub fn host_jobs(&self) -> &[(NodeId, u64)] {
        &self.host_jobs
    }

    // Evictions and skips are recorded only after their outcome is known.
    // Only a copy still in flight can leave a plan host unfinished.
    fn plan_host(&mut self, name: String) -> &mut JobProgress {
        self.hosts.entry(name).or_insert_with(|| JobProgress {
            finished: true,
            ..Default::default()
        })
    }

    fn snapshot(&self) -> Self {
        let mut job = self.clone();
        for (name, part) in std::mem::take(&mut job.copy_parts) {
            let p = job.plan_host(name);
            p.total_files += part.total_files;
            p.done_files += part.done_files;
            p.total_bytes += part.total_bytes;
            p.done_bytes += part.done_bytes;
            p.partial_bytes += part.partial_bytes;
            p.failed.extend(part.failed);
            p.finished &= part.finished;
            p.cancelled |= part.cancelled;
        }
        job
    }
}

/// Whether `asked` names the disk called `name`: exactly, or
/// `raptor:d2` for `raptor (D2)` and the reverse, case aside.
fn disk_name_matches(name: &str, asked: &str) -> bool {
    let canon = |s: &str| {
        let s = s.trim().to_lowercase();
        match s.strip_suffix(')').and_then(|x| x.split_once(" (")) {
            Some((h, d)) => format!("{h}:{d}"),
            None => s,
        }
    };
    canon(name) == canon(asked)
}

/// The UI name of a host's disk `k` (ADR-073): `raptor (D2)` for its
/// first extra disk, the host's own being D1.
pub fn disk_label(host: &str, k: u64) -> String {
    format!("{host} (D{})", k + 1)
}

/// Hosts' stores by host name (`Placer::disks_listing`).
pub type DisksByHost = HashMap<String, Vec<admin::DiskInfo>>;

/// How a job with files it did not get done ends: failed, never done.
pub(crate) fn ended(failed: &[String]) -> NestResult<()> {
    match failed.first() {
        Some(first) => Err(NestError::Io(format!(
            "{} not done (e.g. {first})",
            failed.len()
        ))),
        None => Ok(()),
    }
}

/// The evictions a job sent, by host.
#[derive(Default)]
struct Removed(std::collections::BTreeMap<String, Evictions>);

#[derive(Default)]
struct Evictions {
    /// Copies the host said it removed.
    confirmed: u64,
    /// It may have removed more: no answer, or one that leaves it open.
    maybe_more: bool,
}

impl Removed {
    /// Send an eviction to `host`. Until its answer is noted, it may have
    /// removed any number.
    async fn ask(
        &mut self,
        host: &str,
        sent: impl Future<Output = NestResult<AdminResp>>,
    ) -> NestResult<AdminResp> {
        let answer = sent.await;
        let e = self.0.entry(host.to_string()).or_default();
        match &answer {
            Ok(AdminResp::Evicted { removed, refused }) => {
                e.confirmed += removed;
                e.maybe_more |= !refused.iter().all(|(_, why)| surely_kept(why));
            }
            _ => e.maybe_more = true,
        }
        answer
    }

    fn words(&self) -> String {
        let on: Vec<String> = self
            .0
            .iter()
            .filter_map(|(h, e)| match (e.confirmed, e.maybe_more) {
                (0, false) => None,
                (n, false) => Some(format!("{n} on {h}")),
                (0, true) => Some(format!("unknown on {h}")),
                (n, true) => Some(format!("at least {n} on {h}")),
            })
            .collect();
        if on.is_empty() {
            return "nothing was removed".into();
        }
        format!("copies removed before it stopped: {}", on.join(", "))
    }
}

fn stopped() -> NestError {
    NestError::Io("cancelled".into())
}

/// End a job that removes copies. When it was cancelled, whatever else
/// happened, its result says which copies were gone by then.
fn end_removing(job: &Mutex<ClusterJob>, r: NestResult<()>, removed: &Removed) {
    let mut j = job.lock();
    j.finished = true;
    j.finished_ms = Some(now_ms());
    if !j.cancelled {
        j.error = r.err().map(|e| e.to_string());
        return;
    }
    let gone = removed.words();
    let why = match r {
        Err(e) if e != stopped() => format!(" ({e})"),
        _ => String::new(),
    };
    let e = format!("cancelled; files already copied stay, {gone}{why}");
    j.error = Some(NestError::Io(e).to_string());
}

/// Asked again right before anything is sent that starts copies or removes
/// them: a cancel may have been confirmed during any wait before.
fn cancelled(job: &Mutex<ClusterJob>) -> NestResult<()> {
    if job.lock().cancelled {
        return Err(stopped());
    }
    Ok(())
}

/// Registers a node-side operation in `ClusterJob::host_jobs` while it is
/// active and deregisters it on drop (normal return, error, cancel, panic,
/// or task abort).
struct HostJobGuard<'a> {
    job: &'a Mutex<ClusterJob>,
    entry: (NodeId, u64),
}

impl<'a> HostJobGuard<'a> {
    fn register(job: &'a Mutex<ClusterJob>, node: NodeId, hid: u64) -> NestResult<Self> {
        let mut j = job.lock();
        if j.cancelled {
            return Err(stopped());
        }
        // Known before it starts, so a cancel reaches it whatever becomes
        // of the answer. Under the lock that found it not cancelled: one
        // that comes later finds it in the list.
        j.host_jobs.push((node, hid));
        Ok(Self {
            job,
            entry: (node, hid),
        })
    }
}

impl Drop for HostJobGuard<'_> {
    fn drop(&mut self) {
        let mut j = self.job.lock();
        if let Some(pos) = j.host_jobs.iter().rposition(|x| *x == self.entry) {
            j.host_jobs.swap_remove(pos);
        }
    }
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeStatus {
    pub node: NodeId,
    pub name: String,
    pub info: Option<NodeInfo>,
    pub error: Option<String>,
    /// On the LAN only (ADR-047).
    #[serde(default)]
    pub offgrid: bool,
}

/// Per-host readiness of a selection.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Readiness {
    pub host: String,
    pub files: u64,
    pub bytes: u64,
    pub missing_files: u64,
    pub missing_bytes: u64,
    pub ready: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EvictReport {
    pub host: String,
    pub removed: u64,
    pub refused: Vec<(FileId, String)>,
}

pub struct Placer {
    vfs: Arc<Vfs>,
    admin: Arc<admin::Admin>,
    jobs: Mutex<HashMap<u64, Arc<Mutex<ClusterJob>>>>,
    imports: Mutex<HashMap<u64, Arc<Mutex<crate::import::ImportProgress>>>>,
    /// This host's shares of Hugging Face downloads (`hf_fetch_here`).
    fetches: Mutex<HashMap<u64, Arc<Mutex<crate::hfimport::FetchProgress>>>>,
    /// Hub downloads running from here: asking again for one joins it.
    downloads: Mutex<crate::hfimport::Running>,
    /// Recent answers the web UI asks for every few seconds.
    usage_cache: Mutex<Option<(u64, std::time::Instant, UsageMap)>>,
    stores_cache: Mutex<Option<(std::time::Instant, Vec<StoreStatus>)>>,
    /// Each host's last answer to Info, for live views.
    info_cache: Mutex<HashMap<NodeId, admin::NodeInfo>>,
    /// Other nodes' jobs as last heard, for when one answers slowly.
    jobs_cache: Mutex<HashMap<NodeId, Vec<ClusterJob>>>,
    plans: Mutex<HashMap<u64, crate::plan::Plan>>,
    /// `disks_listing` answer and when it was made.
    disks_cache: Mutex<Option<(std::time::Instant, DisksByHost)>>,
    next_job: AtomicU64,
    dirty: Arc<tokio::sync::Notify>,
    /// Something changed since the last pass over the small files.
    pub(crate) small_dirty: Arc<tokio::sync::Notify>,
    /// Held by a pass over the small files.
    pub(crate) small_pass: tokio::sync::Mutex<()>,
    /// Small files the leader leaves alone for a while.
    pub(crate) small_failed: Mutex<crate::small::Failures>,
    /// Tests: run right before `hfimport::run` awaits the final spread handoff.
    #[cfg(debug_assertions)]
    pub before_final_handoff: nest_store::Hook,
}

/// The leader has metadata backups written this often (ADR-090).
const META_SNAPSHOT_EVERY: Duration = Duration::from_secs(6 * 3600);

/// The group naming the hosts that keep metadata backups (ADR-090).
pub const META_BACKUP_GROUP: &str = "meta-backups";
/// Without that group: this many hosts, those with the most free space.
const META_BACKUP_HOSTS: usize = 3;
/// Backups each host keeps.
const META_BACKUP_KEEP: usize = 14;
/// A replication job starts a host's part again this many times when the
/// host restarts and forgets it (ADR-091), then fails.
const HOST_PART_RESTARTS: u32 = 5;

async fn auto_meta_snapshots(p: std::sync::Weak<Placer>) {
    loop {
        tokio::time::sleep(META_SNAPSHOT_EVERY).await;
        let Some(p) = p.upgrade() else { return };
        if p.vfs.data().meta().leader() != Some(p.vfs.data().id()) {
            continue;
        }
        for (host, r) in p.meta_backup().await.unwrap_or_default() {
            match r {
                Ok(path) => tracing::info!(%host, %path, "metadata backup written"),
                Err(e) => tracing::warn!(%host, error = %e, "metadata backup failed"),
            }
        }
    }
}

/// Tell this host's read balancer every holder's disk rate and our link
/// rate, every 30 s (ADR-030).
async fn share_capacity(p: std::sync::Weak<Placer>) {
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        let Some(p) = p.upgrade() else { return };
        let Ok(st) = p.status_live().await else {
            continue;
        };
        let disks = st
            .iter()
            .filter_map(|n| n.info.as_ref().map(|i| (n.node, i.disk_read_bps)))
            .collect();
        let link = p.vfs.link_bps();
        p.vfs.balancer().set_capacity(disks, link);
    }
}

/// Spread imports leave at least this much (or 5% of the disk) free on a
/// host.
const SPREAD_MARGIN: u64 = 64 << 30;

/// Free space automatic copies leave on a disk of `total` bytes.
pub(crate) fn room_kept(total: u64) -> u64 {
    SPREAD_MARGIN.max(total / 20)
}

/// A release's version, for comparing.
pub fn semver(v: &str) -> (u64, u64, u64) {
    let mut p = v.split(['.', '-']).map(|x| x.parse().unwrap_or(0));
    (
        p.next().unwrap_or(0),
        p.next().unwrap_or(0),
        p.next().unwrap_or(0),
    )
}

/// Finished jobs a host remembers (in memory; the log keeps the rest).
const KEEP_FINISHED_JOBS: usize = 200;

/// Quiet period after the last change before automatic rules are applied.
const AUTO_DEBOUNCE: Duration = Duration::from_secs(5);

async fn auto_reconcile(p: std::sync::Weak<Placer>) {
    loop {
        let Some(dirty) = p.upgrade().map(|p| p.dirty.clone()) else {
            return;
        };
        dirty.notified().await;
        // Debounce: wait until no change for the quiet period.
        while tokio::time::timeout(AUTO_DEBOUNCE, dirty.notified())
            .await
            .is_ok()
        {}
        let Some(p) = p.upgrade() else { return };
        if p.vfs.data().meta().leader() != Some(p.vfs.data().id()) {
            continue;
        }
        let rules = match p.rules() {
            Ok(r) => r,
            Err(_) => continue,
        };
        for (name, spec, _) in rules.into_iter().filter(|(_, s, _)| s.auto) {
            // Skip if an earlier pass for this rule is still running.
            let what = format!("replicate {}", spec.selector.describe());
            if p.jobs().iter().any(|j| !j.finished && j.what == what) {
                continue;
            }
            // Any file settling anywhere wakes every rule: start a job only
            // for a rule that is missing a copy (an idle cluster with a
            // busy writer once ran eight empty jobs every 17 s).
            match p.rule_satisfied(&spec).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(e) => {
                    tracing::debug!(rule = %name, error = %e, "automatic rule not checked");
                    continue;
                }
            }
            match p
                .replicate(spec.selector.clone(), spec.hosts.clone(), 8)
                .await
            {
                Ok(id) => tracing::info!(rule = %name, job = id, "automatic reconcile started"),
                Err(e) => tracing::warn!(rule = %name, error = %e, "automatic reconcile failed"),
            }
        }
    }
}

/// Per-host file usage, by node.
pub type UsageMap = HashMap<NodeId, HashMap<FileId, nest_data::usage::FileUsage>>;

fn sql(e: rusqlite::Error) -> NestError {
    NestError::Io(format!("metadata: {e}"))
}

impl Placer {
    /// Register this node's ADMIN service and its name, and return the
    /// coordinator.
    pub fn start(vfs: Arc<Vfs>, name: String, mountpoint: Option<String>) -> Arc<Placer> {
        let rpc = vfs.data().meta().rpc().clone();
        let admin = admin::Admin::register(&rpc, vfs.clone(), name.clone(), mountpoint);
        let p = Arc::new(Placer {
            vfs: vfs.clone(),
            admin,
            jobs: Mutex::new(HashMap::new()),
            imports: Mutex::new(HashMap::new()),
            fetches: Mutex::new(HashMap::new()),
            downloads: Mutex::default(),
            usage_cache: Mutex::new(None),
            stores_cache: Mutex::new(None),
            info_cache: Mutex::new(HashMap::new()),
            jobs_cache: Mutex::new(HashMap::new()),
            plans: Mutex::new(HashMap::new()),
            disks_cache: Mutex::new(None),
            next_job: AtomicU64::new(rand::random::<u32>() as u64),
            dirty: Arc::new(tokio::sync::Notify::new()),
            small_dirty: Arc::new(tokio::sync::Notify::new()),
            small_pass: tokio::sync::Mutex::new(()),
            small_failed: Mutex::default(),
            #[cfg(debug_assertions)]
            before_final_handoff: nest_store::Hook::default(),
        });
        // Automatic rules: any settled content marks them dirty; the leader
        // reconciles after writes go quiet (debounced per pass, not per file).
        let (dirty, small_dirty) = (p.dirty.clone(), p.small_dirty.clone());
        vfs.data().add_tap(Arc::new(move |_i, e| {
            if matches!(
                e,
                nest_meta::Effect::Finalized { .. } | nest_meta::Effect::EntryChanged { .. }
            ) {
                dirty.notify_one();
                small_dirty.notify_one();
            }
            // A host is back, perhaps upgraded: it lacks what it missed.
            if matches!(e, nest_meta::Effect::SessionOpened { .. }) {
                small_dirty.notify_one();
            }
        }));
        tokio::spawn(auto_reconcile(Arc::downgrade(&p)));
        tokio::spawn(crate::small::auto_small_files(Arc::downgrade(&p)));
        let _ = p.admin.placer.set(Arc::downgrade(&p));
        tokio::spawn(share_capacity(Arc::downgrade(&p)));
        tokio::spawn(auto_meta_snapshots(Arc::downgrade(&p)));
        // Record our name so rules and tools can say "raptor" (needs quorum;
        // retried until it lands).
        let me = vfs.data().id();
        tokio::spawn(async move {
            loop {
                let r = vfs
                    .data()
                    .meta()
                    .propose(Command::RegisterStore {
                        name: name.clone(),
                        class: StoreClass::Live,
                        node: Some(me),
                        config: "{}".into(),
                    })
                    .await;
                match r {
                    Ok(_) | Err(NestError::Exists) => return,
                    Err(_) => tokio::time::sleep(Duration::from_secs(2)).await,
                }
            }
        });
        p
    }

    pub fn vfs(&self) -> &Arc<Vfs> {
        &self.vfs
    }

    pub(crate) fn rpc(&self) -> &nest_rpc::Rpc {
        self.vfs.data().meta().rpc()
    }

    pub(crate) fn conn(&self) -> NestResult<rusqlite::Connection> {
        self.vfs.data().meta().open_reader().map_err(sql)
    }

    /// Every member node with its registered name (id as fallback).
    /// Link this host's push service, so its loads show in `push_loads`.
    pub fn set_push(&self, push: &Arc<nest_data::push::Push>) {
        let _ = self.admin.push.set(Arc::downgrade(push));
    }

    /// Register the callback that rewrites this host's `node.toml`
    /// `cluster.members` on `AdminReq::SyncVoters` (#1429).
    pub fn set_sync_voters(&self, f: admin::SyncVotersFn) {
        let _ = self.admin.sync_voters.set(f);
    }

    /// Every host's push loads (ADR-063), newest first; the time bins of
    /// `group` only. Hosts that do not answer are left out.
    pub async fn push_loads(
        &self,
        group: Option<u64>,
    ) -> NestResult<Vec<nest_data::push_record::Record>> {
        let me = self.vfs.data().id();
        let nodes = self.nodes()?;
        let got = futures::future::join_all(nodes.iter().map(|h| async move {
            if h.node == me {
                return self.admin.push_loads(group);
            }
            match admin::call(
                self.rpc(),
                h.node,
                &AdminReq::PushLoads { group },
                Duration::from_secs(3),
            )
            .await
            {
                Ok(AdminResp::PushLoads(mut v)) => {
                    // Its sources' times are not in the records (their
                    // layout stays what older hosts read); a host that
                    // has none to give answers with an error.
                    let asked = if v.is_empty() {
                        None
                    } else {
                        let wait = Duration::from_secs(3);
                        admin::call(self.rpc(), h.node, &AdminReq::PushTimes, wait)
                            .await
                            .ok()
                    };
                    if let Some(AdminResp::PushTimes(times)) = asked {
                        for (group, t) in times {
                            if let Some(r) = v.iter_mut().find(|r| r.group == group) {
                                r.source_times = t;
                            }
                        }
                    }
                    v
                }
                _ => Vec::new(),
            }
        }))
        .await;
        let mut all: Vec<_> = got.into_iter().flatten().collect();
        all.sort_by_key(|r| std::cmp::Reverse(r.started_ms));
        Ok(all)
    }

    pub fn nodes(&self) -> NestResult<Vec<HostRef>> {
        // Each host's name is its live store's (its disks have their own).
        let names: HashMap<NodeId, String> = query::stores(&self.conn()?)
            .map_err(sql)?
            .into_iter()
            .filter(|s| s.node.is_some_and(|n| n.live_store() == s.id))
            .filter_map(|s| s.node.map(|n| (n, s.name)))
            .collect();
        let m = self.vfs.data().meta().metrics().membership_config;
        let offgrid = self.vfs.offgrid_hosts();
        let mut out: Vec<HostRef> = m
            .nodes()
            .map(|(id, _)| {
                let n = NodeId(*id);
                HostRef {
                    node: n,
                    name: names
                        .get(&n)
                        .cloned()
                        .unwrap_or_else(|| format!("node{id}")),
                    offgrid: offgrid.contains(&n),
                }
            })
            .collect();
        out.sort_by_key(|h| h.node);
        Ok(out)
    }

    /// Expand "@all" and "@group" names (groups may name hosts or stores).
    pub fn expand_names(&self, names: &[String]) -> NestResult<Vec<String>> {
        let groups = query::groups(&self.conn()?).map_err(sql)?;
        let mut out = Vec::new();
        for n in names {
            match n.strip_prefix('@') {
                Some("all" | "offgrid") => out.push(n.clone()),
                Some(g) => match groups.iter().find(|(name, _)| name == g) {
                    Some((_, members)) => out.extend(members.iter().cloned()),
                    None => return Err(NestError::Invalid(format!("unknown group {n:?}"))),
                },
                None => out.push(n.clone()),
            }
        }
        Ok(out)
    }

    pub fn resolve_hosts(&self, hosts: &[String]) -> NestResult<Vec<HostRef>> {
        let hosts = self.expand_names(hosts)?;
        let all = self.nodes()?;
        let mut out: Vec<HostRef> = Vec::new();
        for h in &hosts {
            // @all: the fabric hosts; @offgrid: the hosts off it.
            if h == "@all" || h == "@offgrid" {
                out.extend(
                    all.iter()
                        .filter(|x| x.offgrid == (h == "@offgrid"))
                        .cloned(),
                );
                continue;
            }
            match all
                .iter()
                .find(|x| x.name == *h || format!("node{}", x.node) == *h)
            {
                Some(x) => out.push(x.clone()),
                None => return Err(NestError::Invalid(format!("unknown host {h:?}"))),
            }
        }
        out.sort_by_key(|h| h.node);
        out.dedup_by_key(|h| h.node);
        Ok(out)
    }

    /// Every place copies can go on hosts: each host (its primary disk)
    /// and each extra disk, a place of its own (ADR-073). A disk's `node`
    /// is its store id (`plan::host_of` gives its host).
    pub fn places(&self) -> NestResult<Vec<HostRef>> {
        let hosts = self.nodes()?;
        let mut out = hosts.clone();
        for r in query::stores(&self.conn()?).map_err(sql)? {
            let Some(h) = r.id.host().filter(|_| r.id.is_disk()) else {
                continue;
            };
            let Some(host) = hosts.iter().find(|x| x.node == h) else {
                continue;
            };
            out.push(HostRef {
                node: NodeId(r.id.0),
                name: r.name,
                offgrid: host.offgrid,
            });
        }
        Ok(out)
    }

    /// `resolve_hosts`, where a disk's name is a place too. `@all` and
    /// `@offgrid` stay whole hosts (their primary disks).
    pub fn resolve_places(&self, names: &[String]) -> NestResult<Vec<HostRef>> {
        let names = self.expand_names(names)?;
        let all = self.places()?;
        let mut hosts = Vec::new();
        let mut out = Vec::new();
        for n in &names {
            match all
                .iter()
                .find(|x| x.node.0 >= StoreId::DISK_BASE && disk_name_matches(&x.name, n))
            {
                Some(d) => out.push(d.clone()),
                None => hosts.push(n.clone()),
            }
        }
        out.extend(self.resolve_hosts(&hosts)?);
        out.sort_by_key(|h| h.node);
        out.dedup_by_key(|h| h.node);
        Ok(out)
    }

    pub fn groups(&self) -> NestResult<Vec<(String, Vec<String>)>> {
        query::groups(&self.conn()?).map_err(sql)
    }

    pub async fn set_group(&self, name: &str, members: Vec<String>) -> NestResult<()> {
        self.validate_targets(&members)?;
        self.vfs
            .data()
            .meta()
            .propose(Command::SetGroup {
                name: name.into(),
                members,
            })
            .await
            .map(|_| ())
    }

    pub async fn delete_group(&self, name: &str) -> NestResult<()> {
        let tag = format!("@{name}");
        let users: Vec<String> = self
            .rules()?
            .into_iter()
            .filter(|(_, spec, _)| spec.hosts.contains(&tag))
            .map(|(r, _, _)| r)
            .collect();
        if !users.is_empty() {
            return Err(NestError::Invalid(format!(
                "group {tag} is used by rule(s) {}; change them first",
                users.join(", ")
            )));
        }
        self.vfs
            .data()
            .meta()
            .propose(Command::DeleteGroup { name: name.into() })
            .await
            .map(|_| ())
    }

    /// Archive stores: (id, name, config).
    pub fn archive_stores(&self) -> NestResult<Vec<(StoreId, String, nest_data::ArchiveConfig)>> {
        Ok(query::stores(&self.conn()?)
            .map_err(sql)?
            .into_iter()
            .filter(|r| nest_data::is_archive(r.id))
            .filter_map(|r| {
                serde_json::from_str(&r.config)
                    .ok()
                    .map(|c| (r.id, r.name, c))
            })
            .collect())
    }

    /// Check that every name is a node, "@all", or an archive store.
    pub fn validate_targets(&self, names: &[String]) -> NestResult<()> {
        let names = &self.expand_names(names)?;
        let nodes = self.nodes()?;
        let stores = self.archive_stores()?;
        let places = self.places()?;
        for n in names {
            let known = n == "@all"
                || n == "@offgrid"
                || nodes
                    .iter()
                    .any(|h| h.name == *n || format!("node{}", h.node) == *n)
                || places
                    .iter()
                    .any(|d| d.node.0 >= StoreId::DISK_BASE && disk_name_matches(&d.name, n))
                || stores.iter().any(|(_, s, _)| s == n);
            if !known {
                return Err(NestError::Invalid(format!("unknown host or store {n:?}")));
            }
        }
        Ok(())
    }

    /// Resolve names to targets. Archive stores are worked by their first
    /// gateway that reports the store healthy.
    pub async fn resolve_targets(&self, names: &[String]) -> NestResult<Vec<Target>> {
        let names = &self.expand_names(names)?;
        self.validate_targets(names)?;
        let stores = self.archive_stores()?;
        let node_names: Vec<String> = names
            .iter()
            .filter(|n| !stores.iter().any(|(_, s, _)| s == *n))
            .cloned()
            .collect();
        let mut out: Vec<Target> = self
            .resolve_places(&node_names)?
            .into_iter()
            .map(|h| Target {
                name: h.name,
                store: crate::plan::store_of(h.node),
                node: crate::plan::host_of(h.node),
            })
            .collect();
        for (id, name, cfg) in stores.into_iter().filter(|(_, s, _)| names.contains(s)) {
            let mut chosen = None;
            for g in &cfg.gateways {
                if matches!(self.store_health(*g, id).await, Ok(h) if h.healthy) {
                    chosen = Some(*g);
                    break;
                }
            }
            let node = chosen.ok_or_else(|| {
                NestError::Unavailable(format!("no gateway of store {name} can reach it"))
            })?;
            out.push(Target {
                name,
                store: id,
                node,
            });
        }
        Ok(out)
    }

    async fn store_health(
        &self,
        gateway: NodeId,
        store: StoreId,
    ) -> NestResult<admin::StoreHealth> {
        self.store_health_within(gateway, store, Duration::from_secs(10))
            .await
    }

    async fn store_health_within(
        &self,
        gateway: NodeId,
        store: StoreId,
        within: Duration,
    ) -> NestResult<admin::StoreHealth> {
        match admin::call(
            self.rpc(),
            gateway,
            &AdminReq::StoreHealth { store },
            within,
        )
        .await?
        {
            AdminResp::Health(h) => Ok(h),
            other => Err(NestError::Io(format!("unexpected {other:?}"))),
        }
    }

    /// Register an archive store rooted at `path` on each gateway (a folder:
    /// an SMB share mounted on every node, or a disk on one node) and write
    /// its marker through every gateway.
    pub async fn add_store(
        &self,
        name: &str,
        path: &str,
        gateways: &[String],
    ) -> NestResult<Vec<(String, Result<(), String>)>> {
        let gws = self.resolve_hosts(gateways)?;
        if gws.is_empty() {
            return Err(NestError::Invalid(
                "an archive store needs at least one gateway".into(),
            ));
        }
        let cfg = nest_data::ArchiveConfig {
            path: path.to_string(),
            gateways: gws.iter().map(|g| g.node).collect(),
        };
        let json = serde_json::to_string(&cfg).map_err(|e| NestError::Io(e.to_string()))?;
        let registered = self
            .vfs
            .data()
            .meta()
            .propose(Command::RegisterStore {
                name: name.into(),
                class: StoreClass::Archive,
                node: None,
                config: json,
            })
            .await;
        let id = match registered {
            Ok(nest_meta::Reply::Store(id)) => id,
            Ok(other) => return Err(NestError::Io(format!("unexpected {other:?}"))),
            // Added before (perhaps with a gateway that could not write the
            // marker then): the same folder initializes again, anything
            // else is a conflict.
            Err(NestError::Exists) => {
                let (id, _, old) = self
                    .archive_stores()?
                    .into_iter()
                    .find(|(_, n, _)| n == name)
                    .ok_or(NestError::Exists)?;
                if old.path != path {
                    return Err(NestError::Invalid(format!(
                        "store {name} exists with folder {}",
                        old.path
                    )));
                }
                id
            }
            Err(e) => return Err(e),
        };
        let mut out = Vec::new();
        for g in gws {
            let r = admin::call(
                self.rpc(),
                g.node,
                &AdminReq::InitStore {
                    store: id,
                    name: name.into(),
                    path: path.into(),
                },
                Duration::from_secs(30),
            )
            .await;
            out.push((g.name, r.map(|_| ()).map_err(|e| e.to_string())));
        }
        Ok(out)
    }

    /// Archive stores with the health each gateway reports now.
    pub async fn stores(&self) -> NestResult<Vec<StoreStatus>> {
        let v = self.stores_uncached().await?;
        *self.stores_cache.lock() = Some((std::time::Instant::now(), v.clone()));
        Ok(v)
    }

    /// `stores()`, reusing an answer up to 5 s old: for listings the UI
    /// polls (a NAS share can be slow to report under load). Placement
    /// decisions use `stores()`.
    pub async fn stores_listing(self: &Arc<Self>) -> NestResult<Vec<StoreStatus>> {
        let cached = self.stores_cache.lock().clone();
        match cached {
            Some((at, v)) if at.elapsed() < Duration::from_secs(5) => Ok(v),
            // Stale: answer at once and refresh in the background, so a slow
            // NAS never holds up a live view.
            Some((_, v)) => {
                // One refresh at a time: count this answer as fresh meanwhile.
                *self.stores_cache.lock() = Some((std::time::Instant::now(), v.clone()));
                let me = self.clone();
                tokio::spawn(async move {
                    let _ = me.stores().await;
                });
                Ok(v)
            }
            None => self.stores().await,
        }
    }

    async fn stores_uncached(&self) -> NestResult<Vec<StoreStatus>> {
        let names: HashMap<NodeId, String> = self
            .nodes()?
            .into_iter()
            .map(|h| (h.node, h.name))
            .collect();
        let mut out = Vec::new();
        for (id, name, cfg) in self.archive_stores()? {
            // All gateways at once.
            let names = &names;
            let checks = cfg.gateways.iter().map(|g| async move {
                let h = self
                    .store_health_within(*g, id, Duration::from_secs(4))
                    .await
                    .unwrap_or_else(|e| admin::StoreHealth {
                        error: Some(e.to_string()),
                        ..Default::default()
                    });
                (
                    names.get(g).cloned().unwrap_or_else(|| format!("node{g}")),
                    h,
                )
            });
            let gateways = futures::future::join_all(checks).await;
            out.push(StoreStatus {
                id,
                name,
                path: cfg.path,
                gateways,
            });
        }
        Ok(out)
    }

    /// Whether every stable file `spec` selects has a live copy in each of
    /// its places (files being written are left to their next pass).
    pub async fn rule_satisfied(&self, spec: &RuleSpec) -> NestResult<bool> {
        let m = self.manifest(&spec.selector).await?;
        let places: Vec<StoreId> = self
            .resolve_targets(&spec.hosts)
            .await?
            .into_iter()
            .map(|t| t.store)
            .collect();
        self.vfs
            .data()
            .walk(move |c| {
                for e in m.entries.iter().filter(|e| e.stable) {
                    for s in &places {
                        if !query::has_live_replica(c, e.file, e.generation, *s).map_err(sql)? {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            })
            .await
    }

    pub async fn manifest(&self, sel: &Selector) -> NestResult<Manifest> {
        let vfs = self.vfs.clone();
        selector::resolve(self.vfs.data(), sel, |f| {
            let vfs = vfs.clone();
            async move {
                let (fh, _) = vfs.open(f, 0).await?;
                let r = vfs.read(fh, 0, 4096).await;
                vfs.release(fh, None).await;
                r
            }
        })
        .await
    }

    pub async fn status(&self) -> NestResult<Vec<NodeStatus>> {
        self.status_within(Duration::from_secs(3)).await
    }

    /// `status` for live views: a host that does not answer within a
    /// second is shown as it last answered (a busy host must not hold up
    /// everyone's picture); one that has never answered shows its error.
    pub async fn status_live(&self) -> NestResult<Vec<NodeStatus>> {
        let mut v = self.status_within(Duration::from_millis(900)).await?;
        let last = self.info_cache.lock();
        for n in &mut v {
            if n.info.is_none()
                && let Some(i) = last.get(&n.node)
            {
                n.info = Some(i.clone());
                n.error = None;
            }
        }
        Ok(v)
    }

    async fn status_within(&self, within: Duration) -> NestResult<Vec<NodeStatus>> {
        let nodes = self.nodes()?;
        let infos = futures::future::join_all(nodes.iter().map(|h| async move {
            if h.node == self.vfs.data().id() {
                let a = self.admin.clone();
                let i = tokio::task::spawn_blocking(move || a.info()).await;
                return (h.clone(), i.map_err(|e| NestError::Io(e.to_string())));
            }
            let r = admin::call(self.rpc(), h.node, &AdminReq::Info, within).await;
            (
                h.clone(),
                r.and_then(|r| match r {
                    AdminResp::Info(i) => Ok(*i),
                    _ => Err(NestError::Io("unexpected".into())),
                }),
            )
        }))
        .await;
        {
            let mut c = self.info_cache.lock();
            for (h, r) in &infos {
                if let Ok(i) = r {
                    c.insert(h.node, i.clone());
                }
            }
        }
        Ok(infos
            .into_iter()
            .map(|(h, r)| NodeStatus {
                node: h.node,
                offgrid: h.offgrid,
                name: h.name,
                error: r.as_ref().err().map(|e| e.to_string()),
                info: r.ok(),
            })
            .collect())
    }

    /// Every host's stores (`nest disk ls`, ADR-073): its live store and
    /// each extra disk. A host older than 0.7 answers with its live store
    /// only, built from its info.
    /// Bytes read so far from each store of every host with several disks,
    /// by store name (hosts too old to say are left out).
    pub async fn store_reads(&self, disks: &DisksByHost) -> HashMap<String, u64> {
        let me = self.vfs.data().id();
        let hosts: Vec<HostRef> = self
            .nodes()
            .unwrap_or_default()
            .into_iter()
            .filter(|h| disks.contains_key(&h.name))
            .collect();
        let answers = futures::future::join_all(hosts.iter().map(|h| async move {
            if h.node == me {
                return self.vfs.store_reads();
            }
            match admin::call(
                self.rpc(),
                h.node,
                &AdminReq::StoreReads,
                Duration::from_millis(900),
            )
            .await
            {
                Ok(AdminResp::StoreReads(v)) => v,
                _ => Vec::new(),
            }
        }))
        .await;
        let mut out = HashMap::new();
        for (h, reads) in hosts.iter().zip(answers) {
            for (store, b) in reads {
                if let Some(d) = disks[&h.name].iter().find(|d| d.store == store) {
                    out.insert(d.name.clone(), b);
                }
            }
        }
        out
    }

    /// Where host `node` puts new files written through its mount (ADR-077).
    pub fn new_files(&self, node: NodeId) -> NestResult<nest_types::NewFiles> {
        let key = format!("setting:{}", nest_types::NewFiles::key(node));
        let v = self
            .conn()?
            .query_row("SELECT v FROM kv WHERE k = ?1", [key], |r| {
                r.get::<_, i64>(0)
            });
        let v = match v {
            Ok(v) => Some(v),
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            Err(e) => return Err(sql(e)),
        };
        Ok(v.map(|v| nest_types::NewFiles::decode(v as u64))
            .unwrap_or_default())
    }

    /// Set where `host` puts new files: `weighted`, `most-free`, or one of
    /// its places by name (`raptor` for its primary, `raptor (D2)`).
    /// Only that host reads it, so only it must run a version that does.
    pub async fn set_new_files(&self, host: &str, mode: &str) -> NestResult<nest_types::NewFiles> {
        let h = self
            .nodes()?
            .into_iter()
            .find(|h| h.name == host)
            .ok_or_else(|| NestError::Invalid(format!("no host {host:?}")))?;
        let policy = match mode {
            "weighted" => nest_types::NewFiles::Weighted,
            "most-free" => nest_types::NewFiles::MostFree,
            place => {
                let p = self
                    .resolve_places(&[place.to_string()])?
                    .into_iter()
                    .next()
                    .ok_or_else(|| NestError::Invalid(format!("no place {place:?}")))?;
                let store = crate::plan::store_of(p.node);
                if store.host() != Some(h.node) {
                    return Err(NestError::Invalid(format!(
                        "{place} is not one of {host}'s disks"
                    )));
                }
                if store == h.node.live_store() {
                    nest_types::NewFiles::Disk(0)
                } else {
                    nest_types::NewFiles::Disk((store.0 & 0xff) as u8)
                }
            }
        };
        self.vfs
            .data()
            .meta()
            .propose(Command::SetSetting {
                name: nest_types::NewFiles::key(h.node),
                value: (policy != nest_types::NewFiles::Weighted).then(|| policy.encode()),
            })
            .await?;
        Ok(policy)
    }

    pub async fn disks(&self) -> NestResult<Vec<(HostRef, Result<Vec<admin::DiskInfo>, String>)>> {
        let nodes = self.nodes()?;
        let out = futures::future::join_all(nodes.into_iter().map(|h| async move {
            if h.node == self.vfs.data().id() {
                let a = self.admin.clone();
                let r = tokio::task::spawn_blocking(move || a.disks())
                    .await
                    .map_err(|e| e.to_string());
                return (h, r);
            }
            let r = match admin::call(self.rpc(), h.node, &AdminReq::Disks, Duration::from_secs(4))
                .await
            {
                Ok(AdminResp::Disks(d)) => Ok(d),
                Ok(other) => Err(format!("unexpected {other:?}")),
                Err(e) => match self.info_cache.lock().get(&h.node) {
                    // Older host: one store, as its info describes it.
                    Some(i) => Ok(vec![admin::DiskInfo {
                        store: h.node.live_store(),
                        name: h.name.clone(),
                        path: String::new(),
                        healthy: true,
                        total_bytes: i.total_bytes,
                        free_bytes: i.free_bytes,
                        objects: i.objects,
                        object_bytes: i.object_bytes,
                        read_bps: i.disk_read_bps,
                        primary: true,
                    }]),
                    None => Err(e.to_string()),
                },
            };
            (h, r)
        }))
        .await;
        // Push sources read each disk at its own rate.
        let rates = out
            .iter()
            .filter_map(|(_, r)| r.as_ref().ok())
            .flatten()
            .map(|d| (d.store, d.read_bps))
            .collect();
        self.vfs.balancer().set_store_rates(rates);
        Ok(out)
    }

    /// Hosts with more than one store and their stores, by host name, at
    /// most 10 s old: for the UI's state, which polls (ADR-073).
    pub async fn disks_listing(self: &Arc<Self>) -> DisksByHost {
        let cached = self.disks_cache.lock().clone();
        if let Some((at, v)) = &cached
            && at.elapsed() < Duration::from_secs(10)
        {
            return v.clone();
        }
        // Mark fresh first: one refresh at a time.
        let old = cached.map(|(_, v)| v).unwrap_or_default();
        *self.disks_cache.lock() = Some((std::time::Instant::now(), old.clone()));
        let me = self.clone();
        let refresh = async move {
            let v: DisksByHost = me
                .disks()
                .await
                .unwrap_or_default()
                .into_iter()
                .filter_map(|(h, r)| Some((h.name, r.ok()?)))
                .filter(|(_, d)| d.len() > 1)
                .collect();
            *me.disks_cache.lock() = Some((std::time::Instant::now(), v.clone()));
            v
        };
        if old.is_empty() {
            refresh.await
        } else {
            tokio::spawn(refresh);
            old
        }
    }

    /// Add a disk to `host` at `path` (a mounted, empty directory or one of
    /// this disk's own): registered, then its marker written by the host.
    pub async fn add_disk(
        &self,
        host: &str,
        path: &str,
        name: Option<&str>,
    ) -> NestResult<StoreId> {
        let h = self
            .resolve_hosts(&[host.to_string()])?
            .into_iter()
            .next()
            .ok_or_else(|| NestError::Invalid(format!("unknown host {host:?}")))?;
        let existing = query::stores(&self.conn()?).map_err(sql)?;
        // The same path on the same host again: initialize it again.
        let again = existing.iter().find(|r| {
            r.id.host() == Some(h.node)
                && r.id.is_disk()
                && serde_json::from_str::<nest_data::DiskConfig>(&r.config)
                    .is_ok_and(|c| c.path == path)
        });
        let (id, name) = match again {
            Some(r) => (r.id, r.name.clone()),
            None => {
                // Named for the number its id will carry (never reused).
                let k = self
                    .vfs
                    .data()
                    .with_reader(|c| {
                        c.query_row(
                            "SELECT v FROM kv WHERE k = ?1",
                            [format!("next_disk:{}", h.node.0)],
                            |r| r.get::<_, i64>(0),
                        )
                    })
                    .unwrap_or(1) as u64;
                let name = name.map_or_else(|| disk_label(&h.name, k), str::to_string);
                let cfg = serde_json::to_string(&nest_data::DiskConfig { path: path.into() })
                    .map_err(|e| NestError::Io(e.to_string()))?;
                let r = self
                    .vfs
                    .data()
                    .meta()
                    .propose(Command::RegisterStore {
                        name: name.clone(),
                        class: StoreClass::Disk,
                        node: Some(h.node),
                        config: cfg,
                    })
                    .await?;
                match r {
                    nest_meta::Reply::Store(id) => (id, name),
                    other => return Err(NestError::Io(format!("unexpected {other:?}"))),
                }
            }
        };
        match admin::call(
            self.rpc(),
            h.node,
            &AdminReq::InitDisk {
                store: id,
                name,
                path: path.into(),
            },
            Duration::from_secs(30),
        )
        .await
        {
            Ok(_) => Ok(id),
            Err(e) => Err(NestError::Invalid(format!(
                "registered, but {} could not prepare {path}: {e}",
                h.name
            ))),
        }
    }

    /// A disk by name (`raptor:disk1`) or store id.
    pub fn find_disk(&self, name: &str) -> NestResult<(StoreId, String, NodeId)> {
        query::stores(&self.conn()?)
            .map_err(sql)?
            .into_iter()
            .find(|r| {
                r.id.is_disk() && (disk_name_matches(&r.name, name) || r.id.0.to_string() == name)
            })
            .and_then(|r| Some((r.id, r.name, r.id.host()?)))
            .ok_or_else(|| NestError::Invalid(format!("no disk named {name:?}")))
    }

    /// Move every copy off a disk onto `to`: another of the same host's
    /// stores (by default its primary disk), on the host, never over the
    /// network. Returns the job.
    pub async fn drain_disk(self: &Arc<Self>, name: &str, to: Option<&str>) -> NestResult<u64> {
        let (id, dname, host) = self.find_disk(name)?;
        let dest = match to {
            None => host.live_store(),
            Some(t) => {
                let p = self
                    .resolve_places(&[t.to_string()])?
                    .into_iter()
                    .next()
                    .ok_or_else(|| NestError::Invalid(format!("unknown disk {t:?}")))?;
                if crate::plan::host_of(p.node) != host {
                    return Err(NestError::Invalid(format!(
                        "{} is on another host: a drain stays on the disk's host",
                        p.name
                    )));
                }
                crate::plan::store_of(p.node)
            }
        };
        if dest == id {
            return Err(NestError::Invalid("drain it onto another disk".into()));
        }
        let files: Vec<(FileId, u64)> = self
            .current_in(id)
            .await?
            .into_iter()
            .map(|(f, _, size)| (f, size))
            .collect();
        let hname = self
            .nodes()?
            .into_iter()
            .find(|h| h.node == host)
            .map_or_else(|| format!("node{host}"), |h| h.name);
        self.move_local_job(format!("drain {dname}"), hname, host, files, id, vec![dest])
            .await
    }

    /// The current copies `store` holds, with their sizes.
    async fn current_in(
        &self,
        store: StoreId,
    ) -> NestResult<Vec<(FileId, nest_types::Generation, u64)>> {
        self.vfs
            .data()
            .walk(move |c| {
                Ok(query::store_inventory(c, store)
                    .map_err(sql)?
                    .into_iter()
                    .filter_map(|(f, g)| {
                        let a = query::getattr(c, f).ok()??;
                        (a.generation == g).then_some((f, g, a.size))
                    })
                    .collect())
            })
            .await
    }

    /// Give an archive store's copies to a host's own store, and forget the
    /// archive (ADR-090). The archive's folder must already be where `into`
    /// keeps its objects (that host's state dir, or the disk's folder): only
    /// the metadata changes, no bytes move. A gateway of the archive first
    /// checks every recorded object is in the folder with its size; any
    /// that is not stops the adoption. With `dry_run`, only that check.
    /// Returns the copies handed over.
    pub async fn adopt_store(&self, from: &str, into: &str, dry_run: bool) -> NestResult<u64> {
        let (src, sname, cfg) = self
            .archive_stores()?
            .into_iter()
            .find(|(_, n, _)| n == from)
            .ok_or_else(|| NestError::Invalid(format!("no archive store named {from:?}")))?;
        let place = self
            .resolve_places(&[into.to_string()])?
            .into_iter()
            .next()
            .ok_or_else(|| NestError::Invalid(format!("unknown host or disk {into:?}")))?;
        let dest = crate::plan::store_of(place.node);
        let host = crate::plan::host_of(place.node);
        // The adopting host must see the archive's folder where it keeps
        // its objects: the archive's marker is there.
        let identity = self.vfs.data().store_identity(src, &sname);
        self.adopt_here(host, src, dest, &identity, false).await?;
        let files = self.current_in(src).await?;
        // The first gateway that answers checks the folder.
        let me = self.vfs.data().id();
        let mut last = NestError::Unavailable(format!("no gateway of {sname} answered"));
        let mut checked = None;
        for &gw in &cfg.gateways {
            let mut bad = Vec::new();
            let mut ok = true;
            for chunk in files.chunks(4096) {
                let r = if gw == me {
                    self.admin.check_archive(src, chunk.to_vec()).await
                } else {
                    match admin::call(
                        self.rpc(),
                        gw,
                        &AdminReq::CheckArchive {
                            store: src,
                            files: chunk.to_vec(),
                        },
                        Duration::from_secs(600),
                    )
                    .await
                    {
                        Ok(r) => r,
                        Err(e) => {
                            last = e;
                            ok = false;
                            break;
                        }
                    }
                };
                match r {
                    AdminResp::Checked(b) => bad.extend(b),
                    AdminResp::Err(e) => {
                        last = NestError::Unavailable(e);
                        ok = false;
                        break;
                    }
                    other => {
                        last = NestError::Io(format!("unexpected {other:?}"));
                        ok = false;
                        break;
                    }
                }
            }
            if ok {
                checked = Some(bad);
                break;
            }
        }
        let bad = checked.ok_or(last)?;
        if !bad.is_empty() {
            let sample: Vec<String> = bad
                .iter()
                .take(5)
                .map(|(f, why)| format!("file {f}: {why}"))
                .collect();
            return Err(NestError::Invalid(format!(
                "{} of {} copies in {sname} are not in its folder as recorded ({}); nothing changed",
                bad.len(),
                files.len(),
                sample.join("; ")
            )));
        }
        if dry_run {
            return Ok(files.len() as u64);
        }
        self.vfs
            .data()
            .meta()
            .propose(Command::AdoptStore {
                from: src,
                into: dest,
            })
            .await?;
        // The folder is the host's now: drop the archive's marker. If the
        // host cannot be reached for it, the marker only lingers.
        if let Err(e) = self.adopt_here(host, src, dest, &identity, true).await {
            tracing::warn!(error = %e, "adopted, but the archive's marker is still in the folder");
        }
        // Its objects are listed as its own now: a host held on this folder
        // can sweep normally again. It must have applied the adoption first.
        let name = place
            .name
            .split(':')
            .next()
            .unwrap_or(&place.name)
            .to_string();
        let mut released = Err(NestError::Busy("not tried".into()));
        for _ in 0..30 {
            released = self.release_host(&name, false).await;
            if released.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        if let Err(e) = released {
            tracing::warn!(host = %name, error = %e, "adopted, but the host is still held: run nest cluster release");
        }
        Ok(files.len() as u64)
    }

    /// Release a held host (ADR-090): it removes what nothing lists in its
    /// stores. With `dry_run`, it only counts that.
    pub async fn release_host(
        &self,
        host: &str,
        dry_run: bool,
    ) -> NestResult<nest_data::ReleaseReport> {
        let h = self
            .resolve_hosts(&[host.to_string()])?
            .into_iter()
            .next()
            .ok_or_else(|| NestError::Invalid(format!("unknown host {host:?}")))?;
        if h.node == self.vfs.data().id() {
            return self
                .vfs
                .data()
                .release(dry_run)
                .await
                .map_err(|e| NestError::Busy(e.to_string()));
        }
        match admin::call(
            self.rpc(),
            h.node,
            &AdminReq::Release { dry_run },
            Duration::from_secs(3600),
        )
        .await?
        {
            AdminResp::Released(r) => Ok(r),
            AdminResp::Err(e) => Err(NestError::Busy(e)),
            other => Err(NestError::Io(format!("unexpected {other:?}"))),
        }
    }

    /// Ask the adopting host about (or, with `finish`, remove) the archive's
    /// marker in its store's folder (ADR-090).
    async fn adopt_here(
        &self,
        host: NodeId,
        store: StoreId,
        into: StoreId,
        identity: &str,
        finish: bool,
    ) -> NestResult<()> {
        let r = if host == self.vfs.data().id() {
            self.admin.adopt_here(into, identity, finish)
        } else {
            admin::call(
                self.rpc(),
                host,
                &AdminReq::AdoptHere {
                    store,
                    into,
                    identity: identity.to_string(),
                    finish,
                },
                Duration::from_secs(30),
            )
            .await?
        };
        match r {
            AdminResp::Started => Ok(()),
            AdminResp::Err(e) => Err(NestError::Invalid(e)),
            other => Err(NestError::Io(format!("unexpected {other:?}"))),
        }
    }

    /// Run a `MoveLocal` on `host` as a cluster job.
    async fn move_local_job(
        self: &Arc<Self>,
        what: String,
        hname: String,
        host: NodeId,
        files: Vec<(FileId, u64)>,
        from: StoreId,
        to: Vec<StoreId>,
    ) -> NestResult<u64> {
        self.remote_job(what, hname, host, move |job| AdminReq::MoveLocal {
            job,
            files,
            from,
            to,
        })
        .await
    }

    /// Forget a disk once nothing is on it (after a drain, or a dead disk
    /// whose copies were forgotten).
    pub async fn remove_disk(&self, name: &str, forget_copies: bool) -> NestResult<u64> {
        let (id, _, _) = self.find_disk(name)?;
        let mut forgot = 0;
        if forget_copies {
            let me = self.vfs.data().id();
            match id.host() {
                Some(h) if h == me => {
                    forgot = self.admin.forget_disk_copies(id).await?;
                }
                Some(peer) => {
                    // Run on the disk's holder so the holder marks the store
                    // retiring immediately for any concurrent `ProbeReplica`
                    // or eviction (#52724). Fall back to `EvictExact` on older
                    // peers, or locally if the holder is offline/recovering
                    // (an offline holder cannot confirm probes anyway).
                    let req = AdminReq::ForgetDiskCopies { store: id };
                    match nest_rpc::typed::call(
                        self.rpc(),
                        peer,
                        nest_rpc::service::ADMIN,
                        &req,
                        Duration::from_secs(600),
                    )
                    .await
                    {
                        Ok(AdminResp::DiskCopiesForgotten(res)) => forgot = res?,
                        Ok(other) => {
                            return Err(NestError::Io(format!("unexpected {other:?}")));
                        }
                        Err(nest_rpc::RpcError::Remote(_)) => {
                            forgot = self.forget_disk_copies_legacy_remote(peer, id).await?;
                        }
                        Err(
                            e @ (nest_rpc::RpcError::Unreachable(..)
                            | nest_rpc::RpcError::Timeout(..)
                            | nest_rpc::RpcError::Lost(..)
                            | nest_rpc::RpcError::NoService(..)
                            | nest_rpc::RpcError::Refused(..)),
                        ) => {
                            tracing::info!(
                                %peer,
                                store = %id,
                                error = %e,
                                "disk holder unreachable; retiring disk copies from coordinator"
                            );
                            forgot = self.forget_disk_copies_local_fallback(id).await?;
                        }
                        Err(e) => return Err(NestError::Io(e.to_string())),
                    }
                }
                None => {
                    forgot = self.forget_disk_copies_local_fallback(id).await?;
                }
            }
        }
        self.vfs
            .data()
            .meta()
            .propose(Command::DeleteStore { store: id })
            .await?;
        Ok(forgot)
    }

    async fn forget_disk_copies_local_fallback(&self, id: StoreId) -> NestResult<u64> {
        let copies = self
            .vfs
            .data()
            .walk(move |c| query::store_inventory(c, id).map_err(sql))
            .await?;
        let mut forgot = 0;
        for chunk in copies.chunks(nest_data::vfs::EVICT_BATCH) {
            let items: Vec<_> = chunk.iter().map(|&(f, g)| (f, g, id)).collect();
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

    async fn forget_disk_copies_legacy_remote(&self, peer: NodeId, id: StoreId) -> NestResult<u64> {
        let copies = self
            .vfs
            .data()
            .walk(move |c| query::store_inventory(c, id).map_err(sql))
            .await?;
        let mut forgot = 0;
        for chunk in copies.chunks(nest_data::vfs::EVICT_BATCH) {
            let req = AdminReq::EvictExact {
                files: chunk.to_vec(),
                store: id,
            };
            match admin::call(self.rpc(), peer, &req, Duration::from_secs(600)).await? {
                AdminResp::Evicted { removed, refused } => {
                    forgot += removed;
                    for (_, why) in refused {
                        if why == NestError::NotFound.to_string() {
                            continue;
                        }
                        if why == NestError::Busy("last live copy".into()).to_string() {
                            return Err(NestError::Busy("last live copy".into()));
                        }
                        return Err(NestError::Busy(why));
                    }
                }
                other => return Err(NestError::Io(format!("unexpected {other:?}"))),
            }
        }
        Ok(forgot)
    }

    /// Every host's view of the network (`nest net`, ADR-057). A host that
    /// cannot answer (down, or older than 0.5.0) carries its error.
    pub async fn net(&self) -> NestResult<Vec<NetStatus>> {
        let nodes = self.nodes()?;
        let reports = futures::future::join_all(nodes.into_iter().map(|h| async move {
            let r = if h.node == self.vfs.data().id() {
                Ok(self.admin.net())
            } else {
                admin::call(self.rpc(), h.node, &AdminReq::Net, Duration::from_secs(3))
                    .await
                    .and_then(|r| match r {
                        AdminResp::Net(n) => Ok(*n),
                        AdminResp::Err(e) => Err(NestError::Io(e)),
                        _ => Err(NestError::Io("unexpected".into())),
                    })
            };
            NetStatus {
                node: h.node,
                name: h.name,
                offgrid: h.offgrid,
                error: r.as_ref().err().map(|e| e.to_string()),
                report: r.ok(),
            }
        }))
        .await;
        Ok(reports)
    }

    /// Which hosts hold a complete current copy of everything selected.
    pub async fn readiness(
        &self,
        sel: &Selector,
        hosts: &[String],
    ) -> NestResult<(Manifest, Vec<Readiness>)> {
        let m = self.manifest(sel).await?;
        let hosts: Vec<Target> = if hosts.is_empty() {
            // Every host and disk, plus every archive store (without
            // health checks).
            let mut t: Vec<Target> = self
                .places()?
                .into_iter()
                .map(|h| Target {
                    name: h.name,
                    store: crate::plan::store_of(h.node),
                    node: crate::plan::host_of(h.node),
                })
                .collect();
            t.extend(
                self.archive_stores()?
                    .into_iter()
                    .map(|(id, name, cfg)| Target {
                        name,
                        store: id,
                        node: cfg.gateways.first().copied().unwrap_or_default(),
                    }),
            );
            t
        } else {
            let hosts = &self.expand_names(hosts)?;
            self.validate_targets(hosts)?;
            let stores = self.archive_stores()?;
            let mut t: Vec<Target> = self
                .resolve_places(
                    &hosts
                        .iter()
                        .filter(|n| !stores.iter().any(|(_, s, _)| s == *n))
                        .cloned()
                        .collect::<Vec<_>>(),
                )?
                .into_iter()
                .map(|h| Target {
                    name: h.name,
                    store: crate::plan::store_of(h.node),
                    node: crate::plan::host_of(h.node),
                })
                .collect();
            t.extend(
                stores
                    .into_iter()
                    .filter(|(_, s, _)| hosts.contains(s))
                    .map(|(id, name, cfg)| Target {
                        name,
                        store: id,
                        node: cfg.gateways.first().copied().unwrap_or_default(),
                    }),
            );
            t
        };
        self.vfs
            .data()
            .walk(move |c| {
                let mut out = Vec::new();
                for h in hosts {
                    let mut r = Readiness {
                        host: h.name.clone(),
                        files: m.entries.len() as u64,
                        bytes: m.bytes(),
                        missing_files: 0,
                        missing_bytes: 0,
                        ready: false,
                    };
                    for e in &m.entries {
                        let held = query::has_live_replica(c, e.file, e.generation, h.store)
                            .map_err(sql)?;
                        if !(e.stable && held) {
                            r.missing_files += 1;
                            r.missing_bytes += e.size;
                        }
                    }
                    r.ready = r.missing_files == 0;
                    out.push(r);
                }
                Ok((m, out))
            })
            .await
    }

    /// Make every host hold a complete copy of the selection. Returns a job
    /// id; progress via [`Placer::job`].
    pub async fn replicate(
        self: &Arc<Self>,
        sel: Selector,
        hosts: Vec<String>,
        parallel: usize,
    ) -> NestResult<u64> {
        // Eviction commits on the target. Catch up before selecting files
        // and skipping copies that still appear live on this planner.
        self.vfs.data().meta().barrier().await?;
        let m = self.manifest(&sel).await?;
        let hosts = self.resolve_targets(&hosts).await?;
        let (id, job) = self.new_job(format!("replicate {}", sel.describe()));
        // Jobs live in memory only; the log is what outlives a restart.
        tracing::info!(
            job = id,
            selector = %sel.describe(),
            to = ?hosts.iter().map(|h| &h.name).collect::<Vec<_>>(),
            files = m.entries.len(),
            bytes = m.bytes(),
            "replicate started"
        );
        let me = self.clone();
        tokio::spawn(async move {
            let r = me.run_replicate(&job, m, hosts, parallel).await;
            let r = r.and_then(|failed| ended(&failed));
            let mut j = job.lock();
            j.finished = true;
            j.finished_ms = Some(now_ms());
            j.error = r.err().map(|e| e.to_string());
        });
        Ok(id)
    }

    pub(crate) fn new_job(&self, what: String) -> (u64, Arc<Mutex<ClusterJob>>) {
        let id = self.next_job.fetch_add(1, Ordering::Relaxed);
        let job = Arc::new(Mutex::new(ClusterJob {
            id,
            what,
            started_ms: now_ms(),
            ..Default::default()
        }));
        self.add_job(id, job.clone());
        (id, job)
    }

    /// Copy `m` onto `hosts` as (part of) `job`; the files that were not
    /// copied, and why.
    pub(crate) async fn run_replicate(
        &self,
        job: &Mutex<ClusterJob>,
        m: Manifest,
        hosts: Vec<Target>,
        parallel: usize,
    ) -> NestResult<Vec<String>> {
        job.lock().pending = m.entries.iter().filter(|e| !e.stable).count() as u64;
        let m = Arc::new(m);
        // Drain every destination even when another cannot start. Keep
        // transport errors distinct from file failures so a move cannot
        // proceed to its removal phase after an uncertain start.
        let parts = hosts.iter().map(|h| async {
            if job.lock().cancelled {
                return Ok(Vec::new());
            }
            let part = {
                let mut j = job.lock();
                let part = j.copy_parts.len();
                j.copy_parts.push((h.name.clone(), JobProgress::default()));
                part
            };
            self.run_host_part(job, &m, h, parallel, part)
                .await
                .map_err(|e| {
                    job.lock().copy_parts[part].1.finished = true;
                    format!("{}: {e}", h.name)
                })
        });
        let mut errors = Vec::new();
        let mut failed = Vec::new();
        for result in futures::future::join_all(parts).await {
            match result {
                Ok(files) => failed.extend(files),
                Err(e) => errors.push(e),
            }
        }
        if errors.is_empty() {
            Ok(failed)
        } else {
            if let Err(e) = ended(&failed) {
                errors.push(e.to_string());
            }
            Err(NestError::Io(errors.join("; ")))
        }
    }

    async fn run_host_part(
        &self,
        job: &Mutex<ClusterJob>,
        m: &Arc<Manifest>,
        h: &Target,
        parallel: usize,
        part: usize,
    ) -> NestResult<Vec<String>> {
        let Some(mut hid) = self.start_host_part(job, m, h, parallel, part).await? else {
            return Ok(vec![]);
        };
        let mut restarts = 0;
        while !job.lock().cancelled {
            match admin::call(
                self.rpc(),
                h.node,
                &AdminReq::JobStatus { job: hid },
                Duration::from_secs(10),
            )
            .await
            {
                Ok(AdminResp::Job(p)) => {
                    let mut j = job.lock();
                    j.copy_parts[part].1 = p;
                    let progress = &j.copy_parts[part].1;
                    if progress.finished {
                        return Ok(progress.failed.iter().map(|(_, why)| why.clone()).collect());
                    }
                }
                Ok(_) => return Err(NestError::Io("unexpected job status".into())),
                Err(NestError::Io(e)) if e.starts_with("no job ") => {
                    // Jobs live in memory. Restart only what it still lacks (ADR-091).
                    restarts += 1;
                    if restarts > HOST_PART_RESTARTS {
                        return Err(NestError::Unavailable(format!(
                            "lost its part of the job {HOST_PART_RESTARTS} times"
                        )));
                    }
                    job.lock()
                        .notes
                        .push(format!("{} restarted: its part started again", h.name));
                    match self.start_host_part(job, m, h, parallel, part).await {
                        Ok(Some(n)) => hid = n,
                        Ok(None) => return Ok(vec![]),
                        Err(e) => {
                            tracing::warn!(host = %h.name, error = %e, "starting a host's part again failed")
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(host = %h.name, error = %e, "polling replication job failed")
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Ok(vec![])
    }

    /// Start, on `h`, the copies of `m`'s stable files it has no live copy
    /// of; None (and its part marked finished) when it has them all, or the
    /// job was cancelled meanwhile.
    async fn start_host_part(
        &self,
        job: &Mutex<ClusterJob>,
        m: &Arc<Manifest>,
        h: &Target,
        parallel: usize,
        part: usize,
    ) -> NestResult<Option<u64>> {
        let (m, store) = (m.clone(), h.store);
        let files: Vec<(FileId, u64)> = self
            .vfs
            .data()
            .walk(move |c| {
                Ok(m.entries
                    .iter()
                    .filter(|e| e.stable)
                    .filter(|e| {
                        !query::has_live_replica(c, e.file, e.generation, store).unwrap_or(false)
                    })
                    .map(|e| (e.file, e.size))
                    .collect())
            })
            .await?;
        let hid = rand::random::<u64>();
        {
            let mut j = job.lock();
            let none = files.is_empty() || j.cancelled;
            j.copy_parts[part].1 = JobProgress {
                total_files: files.len() as u64,
                total_bytes: files.iter().map(|f| f.1).sum(),
                finished: none,
                ..Default::default()
            };
            if none {
                return Ok(None);
            }
            // Known before it starts, so a cancel reaches it whatever becomes
            // of the answer. Under the lock that found it not cancelled: one
            // that comes later finds it in the list.
            j.host_jobs.push((h.node, hid));
        }
        let started = admin::call(
            self.rpc(),
            h.node,
            &AdminReq::StartReplicate {
                job: hid,
                files,
                parallel,
                target: h.store,
            },
            Duration::from_secs(10),
        )
        .await;
        if started.is_err() || job.lock().cancelled {
            // Cancelled while this host was starting: tell it too. Or no
            // answer: it may have started all the same, watched by nobody.
            let _ = admin::call(
                self.rpc(),
                h.node,
                &AdminReq::CancelJob { job: hid },
                Duration::from_secs(5),
            )
            .await;
        }
        // A lost reply also leaves the outcome of best-effort cancellation
        // uncertain. Keep the host job id in the diagnostic.
        match started {
            Err(NestError::Unavailable(why)) => Err(NestError::Unavailable(format!(
                "{why}; replication job {hid} may still be running"
            ))),
            other => other.map(|_| Some(hid)),
        }
    }

    /// Hand files this node just imported to the hosts with the most free
    /// space (a spread import): each file, largest first, goes to the host
    /// with the most room left after what this batch already gave it,
    /// keeping `SPREAD_MARGIN` free; the target pulls it over the fabric,
    /// then this node's copy is removed (never the last copy: a transfer
    /// that failed leaves the file here). Files this node wins stay.
    pub(crate) async fn spread(
        self: &Arc<Self>,
        files: Vec<(FileId, u64)>,
        progress: &Arc<Mutex<crate::import::ImportProgress>>,
    ) -> NestResult<()> {
        if files.is_empty() {
            return Ok(());
        }
        let me = self.vfs.data().id();
        let mut room: Vec<(NodeId, String, i128)> = self
            .status_live()
            .await?
            .into_iter()
            .filter_map(|n| {
                let i = n.info.as_ref()?;
                if !i.serving {
                    return None;
                }
                let margin = room_kept(i.total_bytes);
                Some((n.node, n.name, i.free_bytes as i128 - margin as i128))
            })
            .collect();
        let mut files = files;
        files.sort_by_key(|f| std::cmp::Reverse(f.1));
        let mut to: HashMap<NodeId, Vec<(FileId, u64)>> = HashMap::new();
        let mut kept = 0u64;
        for (f, size) in files {
            room.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.1.cmp(&b.1)));
            match room.first_mut() {
                Some((node, _, left)) if *left >= size as i128 && *node != me => {
                    *left -= size as i128;
                    to.entry(*node).or_default().push((f, size));
                }
                // This node has the most room (or nobody has room): keep it.
                _ => {
                    if let Some(r) = room.iter_mut().find(|r| r.0 == me) {
                        r.2 -= size as i128;
                    }
                    kept += 1;
                }
            }
        }
        progress.lock().kept_files += kept;
        // Each target pulls its files; wait for all.
        let mut started = Vec::new();
        for (node, files) in &to {
            if progress.lock().cancelled {
                progress.lock().kept_files += files.len() as u64;
                continue;
            }
            let hid = rand::random::<u64>();
            match admin::call(
                self.rpc(),
                *node,
                &AdminReq::StartReplicate {
                    job: hid,
                    files: files.clone(),
                    parallel: 4,
                    target: node.live_store(),
                },
                Duration::from_secs(10),
            )
            .await
            {
                Ok(_) => started.push((*node, hid)),
                Err(e) => {
                    tracing::warn!(node = node.0, error = %e, "spread: could not start a transfer; files stay here");
                    progress.lock().kept_files += files.len() as u64;
                }
            }
        }
        let mut failed: std::collections::HashSet<FileId> = Default::default();
        let mut pending = started.clone();
        while !pending.is_empty() {
            tokio::time::sleep(Duration::from_millis(500)).await;
            if progress.lock().cancelled {
                for (node, hid) in &pending {
                    let _ = admin::call(
                        self.rpc(),
                        *node,
                        &AdminReq::CancelJob { job: *hid },
                        Duration::from_secs(5),
                    )
                    .await;
                }
            }
            let mut still = Vec::new();
            for (node, hid) in pending {
                match admin::call(
                    self.rpc(),
                    node,
                    &AdminReq::JobStatus { job: hid },
                    Duration::from_secs(10),
                )
                .await
                {
                    Ok(AdminResp::Job(p)) if p.finished => {
                        failed.extend(p.failed.iter().map(|(f, _)| *f));
                    }
                    _ => still.push((node, hid)),
                }
            }
            pending = still;
        }
        // This node's staging copies of files now held elsewhere go.
        let store = me.live_store();
        let small = self.small_kept().await?;
        let mut to_evict: Vec<(FileId, u64)> = Vec::new();
        for (node, files) in &to {
            if !started.iter().any(|(n, _)| n == node) {
                continue;
            }
            for &(f, size) in files {
                if failed.contains(&f) || small.contains(f, store) {
                    progress.lock().kept_files += 1;
                    continue;
                }
                to_evict.push((f, size));
            }
        }
        for chunk in to_evict.chunks(nest_data::vfs::EVICT_BATCH) {
            if progress.lock().cancelled {
                progress.lock().kept_files += chunk.len() as u64;
                continue;
            }
            let ids: Vec<FileId> = chunk.iter().map(|&(f, _)| f).collect();
            let results = self.vfs.evict_from_batch(&ids, store).await;
            for (&(f, size), r) in chunk.iter().zip(results) {
                match r {
                    Ok(_) => {
                        let mut p = progress.lock();
                        p.spread_files += 1;
                        p.spread_bytes += size;
                    }
                    Err(e) => {
                        tracing::warn!(file = f.0, error = %e, "spread: kept this copy");
                        progress.lock().kept_files += 1;
                    }
                }
            }
        }
        Ok(())
    }

    /// Import a local directory into the namespace (this node's store).
    pub fn import(self: &Arc<Self>, opts: crate::import::ImportOptions) -> u64 {
        let what = format!("import {} -> {}", opts.src.display(), opts.dst);
        let mountpoint = self.admin.mountpoint.clone();
        tracing::info!(src = %opts.src.display(), dst = %opts.dst, r#move = opts.r#move, copy = opts.copy, "import started");
        self.local_job(what, move |vfs, progress, notes| async move {
            crate::import::run_with_notes(vfs, opts, mountpoint.as_deref(), progress, notes).await
        })
    }

    /// Internal import used exclusively by `Node::mount_with_rescue` (ADR-027)
    /// to move files rescued from a bare mountpoint out of
    /// `<state_dir>/unmounted-<stamp>` into `/.lost+found/`.
    pub fn import_rescued(self: &Arc<Self>, src: std::path::PathBuf, dst: String) -> u64 {
        let what = format!("import {} -> {}", src.display(), dst);
        let mountpoint = self.admin.mountpoint.clone();
        tracing::info!(src = %src.display(), %dst, "rescued unmounted import started");
        self.local_job(what, move |vfs, progress, _| async move {
            crate::import::run_rescued(
                vfs,
                crate::import::ImportOptions {
                    src,
                    dst,
                    r#move: true,
                    seal: crate::import::SealMode::None,
                    copy: true,
                },
                mountpoint.as_deref(),
                progress,
            )
            .await
        })
    }

    /// Bring a Hugging Face cache into the hub (see `hfimport`).
    pub fn hf_import(self: &Arc<Self>, opts: crate::hfimport::HfImportOptions) -> u64 {
        let what = format!(
            "hf import {} -> {}{}",
            opts.src.display(),
            opts.hub,
            if opts.spread { " (spread)" } else { "" }
        );
        let me = self.clone();
        let mountpoint = self.admin.mountpoint.clone();
        tracing::info!(src = %opts.src.display(), hub = %opts.hub, r#move = opts.r#move, hf = ?opts.hf, "hf import started");
        self.local_job(what, move |vfs, progress, notes| async move {
            let outcomes = Arc::new(Mutex::new(Vec::new()));
            let spread = opts.spread.then(|| me.clone());
            let r = crate::hfimport::run_with_mountpoint(
                vfs,
                opts,
                mountpoint.as_deref(),
                progress,
                outcomes.clone(),
                notes.clone(),
                spread,
            )
            .await;
            let mut n = notes.lock();
            for o in outcomes.lock().iter() {
                n.push(format!(
                    "{}: {}{}{}",
                    o.repo,
                    o.status,
                    if o.moved { ", moved" } else { "" },
                    if o.note.is_empty() {
                        String::new()
                    } else {
                        format!(" ({})", o.note)
                    }
                ));
            }
            r
        })
    }

    /// Download to this node what the cluster lacks of a Hugging Face repo
    /// (see `hfimport::download`): files the hub cache holds anywhere stay
    /// where they are. Progress is what this node gained against hf's size
    /// of the missing files.
    #[allow(clippy::too_many_arguments)]
    pub fn hf_download(
        self: &Arc<Self>,
        hf: std::path::PathBuf,
        hub: String,
        mount_hub: std::path::PathBuf,
        repo: String,
        kind: String,
        revision: Option<String>,
    ) -> u64 {
        let what = format!("hf download {}", at_revision(&repo, &revision));
        tracing::info!(%repo, %kind, "hf download started");
        let me = self.clone();
        self.local_job(what, move |_vfs, progress, notes| async move {
            let repo_type = if kind.starts_with("dataset") {
                "dataset"
            } else {
                "model"
            };
            let sel = Selector::Hf {
                hub,
                repo: repo.clone(),
                revision: None,
                repo_type: repo_type.into(),
            };
            let here = me.vfs.data().id();
            // Only what the cluster lacks is fetched (hf skips files the hub
            // cache holds, wherever they are); nothing is moved here.
            match crate::hfimport::download_size(
                &hf,
                &mount_hub,
                &repo,
                &kind,
                revision.as_deref(),
                false,
            )
            .await
            {
                Ok(s) => {
                    let mut p = progress.lock();
                    p.total_files = s.missing_files;
                    p.total_bytes = s.missing_bytes;
                }
                Err(e) => notes.lock().push(e.to_string()),
            }
            // Progress is what this node holds beyond what it held before.
            let prog = progress.clone();
            let (h, m, r, k, v) = (
                hf.clone(),
                mount_hub.clone(),
                repo.clone(),
                kind.clone(),
                revision.clone(),
            );
            let store = here.live_store();
            let held = async || -> Option<(u64, u64)> {
                let m = me.manifest(&sel).await.ok()?;
                let r = me.vfs.data().walk(move |c| {
                    Ok(m.entries
                        .iter()
                        .filter(|e| {
                            e.stable
                                && store.host().is_some_and(|n| {
                                    query::host_holds(c, e.file, e.generation, n).unwrap_or(false)
                                })
                        })
                        .fold((0, 0), |(n, b), e| (n + 1, b + e.size)))
                });
                Some(r.await.unwrap_or((0, 0)))
            };
            let (n0, b0) = held().await.unwrap_or((0, 0));
            let dl = tokio::spawn(async move {
                crate::hfimport::download(&h, &m, &r, &k, v.as_deref(), || prog.lock().cancelled)
                    .await
            });
            while !dl.is_finished() {
                tokio::time::sleep(Duration::from_secs(2)).await;
                if let Some((n, b)) = held().await {
                    let mut p = progress.lock();
                    p.files = n.saturating_sub(n0);
                    p.copied_bytes = b.saturating_sub(b0);
                }
            }
            let r = dl.await.map_err(|e| NestError::Io(e.to_string()))?;
            if let Some((n, b)) = held().await {
                let mut p = progress.lock();
                p.files = n.saturating_sub(n0);
                p.copied_bytes = b.saturating_sub(b0);
            }
            r
        })
    }

    /// Start `hf_download` on `host` (this node when it is this node's name
    /// or empty); returns the job id (listed with every host's jobs).
    #[allow(clippy::too_many_arguments)]
    pub async fn hf_download_on(
        self: &Arc<Self>,
        host: &str,
        hf: Option<String>,
        hub: String,
        repo: String,
        kind: String,
        revision: Option<String>,
    ) -> NestResult<u64> {
        let here = self.vfs.data().id();
        let target = if host.is_empty() {
            here
        } else {
            self.resolve_hosts(&[host.to_string()])?
                .first()
                .map(|h| h.node)
                .ok_or(NestError::NotFound)?
        };
        if target == here {
            let mount_hub = self
                .admin
                .mountpoint
                .as_ref()
                .map(|m| std::path::Path::new(m).join(hub.trim_start_matches('/')))
                .ok_or_else(|| NestError::Invalid("this host has no mount".into()))?;
            let hf = hf
                .map(std::path::PathBuf::from)
                .filter(|p| p.is_file())
                .or_else(crate::hfimport::find_hf)
                .ok_or_else(|| NestError::Invalid("hf is not installed on this host".into()))?;
            return Ok(self.hf_download(hf, hub, mount_hub, repo, kind, revision));
        }
        match admin::call(
            self.rpc(),
            target,
            &AdminReq::HfDownload {
                repo,
                kind,
                revision,
                hub,
                hf: None,
            },
            Duration::from_secs(10),
        )
        .await?
        {
            AdminResp::JobStarted(id) => Ok(id),
            AdminResp::Err(e) => Err(NestError::Invalid(e)),
            other => Err(NestError::Io(format!("unexpected {other:?}"))),
        }
    }

    /// The hub directory through this host's mount.
    fn mount_hub(&self, hub: &str) -> NestResult<std::path::PathBuf> {
        self.admin
            .mountpoint
            .as_ref()
            .map(|m| std::path::Path::new(m).join(hub.trim_start_matches('/')))
            .ok_or_else(|| NestError::Invalid("this host has no mount".into()))
    }

    /// Fetch these files of `repo` at commit `sha` here (one host's share of
    /// a download); returns an id for `hf_fetch_status_here`.
    pub fn hf_fetch_here(
        self: &Arc<Self>,
        hub: &str,
        repo: String,
        kind: String,
        sha: String,
        files: Vec<(String, u64)>,
    ) -> NestResult<u64> {
        let mount_hub = self.mount_hub(hub)?;
        crate::hfimport::driver(None)?;
        let id = self.next_job.fetch_add(1, Ordering::Relaxed);
        let p = Arc::new(Mutex::new(crate::hfimport::FetchProgress::new(&files)));
        {
            let mut f = self.fetches.lock();
            if f.len() > 256 {
                f.retain(|_, p| !p.lock().finished);
            }
            f.insert(id, p.clone());
        }
        tracing::info!(%repo, files = files.len(), "hf fetch started");
        tokio::spawn(async move {
            let r =
                crate::hfimport::fetch_files(None, &mount_hub, &repo, &kind, &sha, p.clone()).await;
            let mut g = p.lock();
            if let Err(e) = r {
                g.error = Some(e.to_string());
            }
            g.finished = true;
        });
        Ok(id)
    }

    /// A fetch started here; `cancel` stops it.
    pub fn hf_fetch_status_here(
        &self,
        id: u64,
        cancel: bool,
    ) -> NestResult<crate::hfimport::FetchProgress> {
        let p = self
            .fetches
            .lock()
            .get(&id)
            .cloned()
            .ok_or(NestError::NotFound)?;
        let mut g = p.lock();
        if cancel {
            g.cancelled = true;
        }
        Ok(g.clone())
    }

    async fn hf_fetch_on(
        self: &Arc<Self>,
        node: NodeId,
        hub: &str,
        repo: &str,
        kind: &str,
        sha: &str,
        files: Vec<(String, u64)>,
    ) -> NestResult<u64> {
        if node == self.vfs.data().id() {
            return self.hf_fetch_here(hub, repo.into(), kind.into(), sha.into(), files);
        }
        match admin::call(
            self.rpc(),
            node,
            &AdminReq::HfFetch {
                repo: repo.into(),
                kind: kind.into(),
                sha: sha.into(),
                files,
                hub: hub.into(),
            },
            Duration::from_secs(10),
        )
        .await?
        {
            AdminResp::JobStarted(id) => Ok(id),
            other => Err(NestError::Io(format!("unexpected {other:?}"))),
        }
    }

    async fn hf_fetch_status(
        &self,
        node: NodeId,
        id: u64,
        cancel: bool,
    ) -> NestResult<crate::hfimport::FetchProgress> {
        if node == self.vfs.data().id() {
            return self.hf_fetch_status_here(id, cancel);
        }
        match admin::call(
            self.rpc(),
            node,
            &AdminReq::HfFetchStatus { id, cancel },
            Duration::from_secs(5),
        )
        .await?
        {
            AdminResp::HfFetch(p) => Ok(p),
            other => Err(NestError::Io(format!("unexpected {other:?}"))),
        }
    }

    /// Download a Hugging Face repo spread over `hosts`, places as in Place
    /// (every serving fabric host when empty; one for a single-place
    /// download): the files no host has, each on the place assigned to it,
    /// so its only copy lands there. A file for a host's extra disk is
    /// fetched through that host's mount and then moved onto the disk
    /// (ADR-075).
    /// At most `in_flight` files download at once across the cluster; a
    /// fetch that stalls is given up on, and a host that fails twice in a
    /// row hands its files to the others (`hfimport::Schedule`). Without
    /// `revision`, a repo the hub
    /// has is finished at its cached revision; a new one at its main branch,
    /// whose ref is then written. Returns the job id, and whether it was
    /// already running here for that commit (a second ask joins it).
    /// `update`: take the branch at the Hub's newest commit, then replace or
    /// keep the one it named (ADR-095).
    #[allow(clippy::too_many_arguments)]
    pub async fn hf_download_spread(
        self: &Arc<Self>,
        hub: String,
        repo: String,
        kind: String,
        revision: Option<String>,
        hosts: Vec<String>,
        in_flight: usize,
        update: Option<crate::hfimport::Previous>,
    ) -> NestResult<(u64, bool)> {
        use crate::hfimport::{FetchHost, Previous};
        let mount_hub = self.mount_hub(&hub)?;
        let is_sha = |r: &str| r.len() == 40 && r.bytes().all(|b| b.is_ascii_hexdigit());
        if update.is_some() && revision.as_deref().is_some_and(is_sha) {
            return Err(NestError::Invalid(
                "an update names a branch, not a commit".into(),
            ));
        }
        let cached = crate::hfimport::cached_revision(&mount_hub, &repo, &kind);
        let rev = crate::hfimport::resolve_revision(
            &mount_hub,
            &repo,
            &kind,
            revision.as_deref(),
            update.is_some(),
        );
        // Planned before the job starts, so a wrong name fails the request.
        let plan =
            crate::hfimport::repo_plan(None, &mount_hub, &repo, &kind, rev.as_deref()).await?;
        let branch = match (&revision, &cached) {
            _ if update.is_some() => Some(revision.clone().unwrap_or_else(|| "main".into())),
            (None, None) => Some("main".to_string()),
            (Some(r), _) if !is_sha(r) => Some(r.clone()),
            _ => None,
        };
        // An update replaces or keeps the commit the branch named, if any
        // and not already the newest (ADR-095).
        let previous = update.and_then(|u| {
            let b = branch.as_deref()?;
            let old = crate::hfimport::cached_ref(&mount_hub, &repo, &kind, b)?;
            (old != plan.sha).then_some((u, old))
        });
        // Where: the places named (hosts, a host's disks, off-grid hosts;
        // ADR-075), else every serving fabric host; room is free space
        // above the margin spread imports keep.
        let status = self.status().await?;
        let offgrid = self.vfs.offgrid_hosts();
        let wanted: Vec<HostRef> = if hosts.is_empty() {
            self.nodes()?
                .into_iter()
                .filter(|h| !offgrid.contains(&h.node))
                .filter(|h| {
                    status
                        .iter()
                        .any(|s| s.node == h.node && s.info.as_ref().is_some_and(|i| i.serving))
                })
                .collect()
        } else {
            self.resolve_places(&hosts)?
        };
        // Every host's stores: a disk's room, and which hosts have several
        // (their files may land on another than the one asked for).
        let disks: HashMap<StoreId, admin::DiskInfo> = self
            .disks()
            .await?
            .into_iter()
            .filter_map(|(_, r)| r.ok())
            .flatten()
            .map(|d| (d.store, d))
            .collect();
        // A place named alone gets what fits in its free space; places the
        // planner chooses among keep the margin.
        let named_one = hosts.len() == 1 && wanted.len() == 1;
        let mut nodes = Vec::new();
        let mut fhosts = Vec::new();
        // Per place, the store its files must end on once fetched: the
        // mount writes them where the host puts new files (ADR-077), so on
        // a host with several disks they are moved if they landed on
        // another (None: a one-disk host, where they always land right).
        let mut onto: Vec<Option<StoreId>> = Vec::new();
        for p in &wanted {
            let node = crate::plan::host_of(p.node);
            let store = crate::plan::store_of(p.node);
            let serving = status
                .iter()
                .find(|s| s.node == node)
                .and_then(|s| s.info.as_ref())
                .filter(|i| i.serving);
            let (free, total) = if store == node.live_store() {
                serving.map_or((0, 0), |i| (i.free_bytes, i.total_bytes))
            } else {
                match (serving, disks.get(&store).filter(|d| d.healthy)) {
                    (Some(_), Some(d)) => (d.free_bytes, d.total_bytes),
                    _ => (0, 0),
                }
            };
            nodes.push(node);
            let several = store != node.live_store()
                || disks
                    .values()
                    .any(|d| d.store.host() == Some(node) && !d.primary);
            onto.push(several.then_some(store));
            fhosts.push(FetchHost {
                name: p.name.clone(),
                room: if named_one {
                    free
                } else {
                    free.saturating_sub(SPREAD_MARGIN.max(total / 20))
                },
            });
        }
        if fhosts.is_empty() {
            return Err(NestError::Invalid("no host to download to".into()));
        }
        // What the hub lacks at that commit. A file whose blob the repo
        // already has (another revision shares it) is only linked: it is
        // still given to a host, which makes its pointer, but takes no room.
        let repo_path = mount_hub.join(crate::hfimport::repo_dir(&kind, &repo));
        let snap = repo_path.join("snapshots").join(&plan.sha);
        let all: Vec<(String, u64)> = plan
            .files
            .iter()
            .map(|f| (f.name.clone(), f.size))
            .collect();
        let (missing, present, linked): (Vec<_>, Vec<_>, usize) = {
            let snap = snap.clone();
            let blobs = repo_path.join("blobs");
            let files = plan.files.clone();
            tokio::task::spawn_blocking(move || {
                let (mut missing, mut present, mut linked) = (Vec::new(), Vec::new(), 0);
                for f in files {
                    if std::fs::metadata(snap.join(&f.name)).is_ok() {
                        present.push((f.name, f.size));
                    } else if f
                        .blob
                        .as_deref()
                        .is_some_and(|b| !b.contains('/') && blobs.join(b).exists())
                    {
                        linked += 1;
                        missing.push((f.name, 0));
                    } else {
                        missing.push((f.name, f.size));
                    }
                }
                (missing, present, linked)
            })
            .await
            .map_err(|e| NestError::Io(e.to_string()))?
        };
        let assigned = crate::hfimport::assign_files(&missing, &fhosts);

        let key = (kind.clone(), repo.clone(), plan.sha.clone());
        let (id, attached) = self.downloads.lock().claim(
            &key,
            // Not listed yet: claimed by a request still setting it up.
            |j| {
                self.jobs.lock().get(&j).is_none_or(|j| {
                    let j = j.lock();
                    !j.finished && !j.cancelled
                })
            },
            || self.next_job.fetch_add(1, Ordering::Relaxed),
        );
        if attached {
            tracing::info!(job = id, %repo, sha = %plan.sha, "hf download already running");
            return Ok((id, true));
        }

        let job = Arc::new(Mutex::new(ClusterJob {
            id,
            what: match previous {
                // "hf download " first: cancelling and the Models view's
                // running downloads go by it.
                Some((u, ref old)) => format!(
                    "hf download {}@{} (update {:.7} -> {:.7}, {})",
                    repo,
                    branch.as_deref().unwrap_or("main"),
                    old,
                    plan.sha,
                    if u == Previous::Keep {
                        "keeping the old"
                    } else {
                        "replacing the old"
                    }
                ),
                None => format!("hf download {}", at_revision(&repo, &revision)),
            },
            started_ms: now_ms(),
            ..Default::default()
        }));
        {
            let mut j = job.lock();
            if !present.is_empty() {
                j.notes.push(format!(
                    "{} of {} files already in the cluster",
                    present.len(),
                    all.len()
                ));
            }
            if linked > 0 {
                j.notes.push(format!(
                    "{linked} files are shared with a revision already here: linked, not fetched"
                ));
            }
            if update.is_some() && previous.is_none() {
                j.notes.push(format!(
                    "the hub's {} already is the newest ({:.7})",
                    branch.as_deref().unwrap_or("main"),
                    plan.sha
                ));
            }
            for (i, h) in fhosts.iter().enumerate() {
                let mine: Vec<&(String, u64)> = missing
                    .iter()
                    .zip(&assigned)
                    .filter(|(_, a)| **a == Some(i))
                    .map(|(f, _)| f)
                    .collect();
                if !mine.is_empty() {
                    j.hosts.insert(
                        h.name.clone(),
                        admin::JobProgress {
                            total_files: mine.len() as u64,
                            total_bytes: mine.iter().map(|f| f.1).sum(),
                            ..Default::default()
                        },
                    );
                }
            }
            let unplaced: Vec<&str> = missing
                .iter()
                .zip(&assigned)
                .filter(|(_, a)| a.is_none())
                .map(|(f, _)| f.0.as_str())
                .collect();
            if !unplaced.is_empty() {
                j.error = Some(format!(
                    "no host has room for {} files (e.g. {})",
                    unplaced.len(),
                    unplaced[0]
                ));
            }
        }
        self.add_job(id, job.clone());
        tracing::info!(job = id, %repo, sha = %plan.sha, files = missing.len(), hosts = fhosts.len(), in_flight, "hf download started");

        let sched = crate::hfimport::Schedule::new(fhosts, &missing, &assigned);
        let ref_path = branch.clone().map(|b| {
            mount_hub
                .join(crate::hfimport::repo_dir(&kind, &repo))
                .join("refs")
                .join(b)
        });
        let snap_ns = format!(
            "{}/{}/snapshots/{}",
            hub.trim_end_matches('/'),
            crate::hfimport::repo_dir(&kind, &repo),
            plan.sha
        );
        let plan_files = plan.files.iter().map(|f| f.name.clone()).collect();
        let sha = plan.sha.clone();
        let run = SpreadRun {
            id,
            repo: repo.clone(),
            sha: sha.clone(),
            plan_files,
            snap,
            snap_ns,
            ref_path,
            branch,
            previous,
            nodes,
            onto,
            in_flight,
            sched,
            job,
        };
        let ops = PlacerSpreadOps {
            placer: self.clone(),
            hub,
            mount_hub,
            repo,
            kind,
            sha,
        };
        let me = self.clone();
        tokio::spawn(async move {
            run_hf_download_spread(run, ops).await;
            me.downloads.lock().release(&key, id);
        });
        Ok((id, false))
    }

    /// Move freshly fetched files of a snapshot (`dir`, a namespace path)
    /// onto `node`'s store `to` from whichever of its other stores they
    /// landed on (ADR-075, ADR-077). When `job` is given, cancelling it
    /// stops after the walk and before each `MoveLocal`, and cancels any
    /// `MoveLocal` already in flight. Returns the files that could not be
    /// moved (they stay where they are), or `Err` when `job` was cancelled.
    pub async fn settle_onto(
        self: &Arc<Self>,
        job: Option<&Mutex<ClusterJob>>,
        node: NodeId,
        dir: &str,
        names: Vec<String>,
        to: StoreId,
    ) -> NestResult<Vec<String>> {
        if let Some(job) = job {
            cancelled(job)?;
        }
        let (dir, wanted) = (dir.to_string(), names.clone());
        let found = self.vfs.data().walk(move |c| {
            let mut unmoved = Vec::new();
            // By the store of the host's that holds each now; those on `to`
            // already stay.
            let mut by_from: BTreeMap<StoreId, Vec<(FileId, u64)>> = BTreeMap::new();
            for n in wanted {
                // A snapshot entry is a link into blobs/: the blob moves.
                let m = match selector::resolve_tree(c, &format!("{dir}/{n}")) {
                    Ok(m) if !m.entries.is_empty() => m,
                    _ => {
                        unmoved.push(n);
                        continue;
                    }
                };
                for e in m.entries {
                    let at = query::replicas(c, e.file)
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|r| r.state == nest_types::ReplicaState::Live)
                        .map(|r| r.store)
                        .filter(|s| s.host() == Some(node))
                        .collect::<Vec<_>>();
                    if !at.contains(&to) {
                        by_from
                            .entry(at.first().copied().unwrap_or(node.live_store()))
                            .or_default()
                            .push((e.file, e.size));
                    }
                }
            }
            Ok((by_from, unmoved))
        });
        let found = found.await;
        if let Some(job) = job {
            cancelled(job)?;
        }
        let Ok((by_from, mut unmoved)) = found else {
            return Ok(names);
        };
        for (from, files) in by_from {
            if let Some(job) = job {
                cancelled(job)?;
            }
            unmoved.extend(self.move_on(job, node, files, from, to).await?);
        }
        Ok(unmoved)
    }

    /// Run `settle_onto` as a cancellable `"hf download ..."` cluster job,
    /// returning its job id (for tests driving cancellation through
    /// `cancel_job`).
    #[doc(hidden)]
    pub fn settle_onto_job(
        self: &Arc<Self>,
        node: NodeId,
        dir: String,
        names: Vec<String>,
        to: StoreId,
    ) -> u64 {
        let (id, job) = self.new_job(format!("hf download settle {dir}"));
        let me = self.clone();
        tokio::spawn(async move {
            let r = me.settle_onto(Some(&job), node, &dir, names, to).await;
            let mut j = job.lock();
            j.finished = true;
            j.finished_ms = Some(now_ms());
            j.error = r.err().map(|e| e.to_string());
        });
        id
    }

    /// One `MoveLocal` on `node`, waited for; the files not moved, or `Err`
    /// when `job` was cancelled.
    async fn move_on(
        &self,
        job: Option<&Mutex<ClusterJob>>,
        node: NodeId,
        files: Vec<(FileId, u64)>,
        from: StoreId,
        to: StoreId,
    ) -> NestResult<Vec<String>> {
        let mut unmoved = Vec::new();
        let hid = rand::random::<u64>();
        let _guard = match job {
            Some(job) => Some(HostJobGuard::register(job, node, hid)?),
            None => None,
        };
        let started = admin::call(
            self.rpc(),
            node,
            &AdminReq::MoveLocal {
                job: hid,
                files: files.clone(),
                from,
                to: vec![to],
            },
            Duration::from_secs(30),
        )
        .await;
        let is_cancelled = || job.is_some_and(|j| j.lock().cancelled);
        if started.is_err() || is_cancelled() {
            // Cancelled while this host was starting: tell it too. Or no
            // answer: it may have started all the same, watched by nobody.
            let _ = admin::call(
                self.rpc(),
                node,
                &AdminReq::CancelJob { job: hid },
                Duration::from_secs(5),
            )
            .await;
        }
        if let Err(e) = started {
            if is_cancelled() {
                return Err(stopped());
            }
            tracing::warn!(error = %e, store = to.0, "moving downloaded files onto the disk");
            unmoved.extend(files.iter().map(|(f, _)| format!("file {}", f.0)));
            return Ok(unmoved);
        }
        let mut misses = 0u32;
        loop {
            let wait = if is_cancelled() {
                Duration::from_millis(50)
            } else {
                Duration::from_millis(500)
            };
            tokio::time::sleep(wait).await;
            let cancelled_now = is_cancelled();
            match admin::call(
                self.rpc(),
                node,
                &AdminReq::JobStatus { job: hid },
                Duration::from_secs(10),
            )
            .await
            {
                Ok(AdminResp::Job(p)) if p.finished => {
                    if cancelled_now || is_cancelled() || p.cancelled {
                        return Err(stopped());
                    }
                    for (f, why) in p.failed {
                        tracing::warn!(file = f.0, error = %why, "downloaded file not moved onto its disk");
                        unmoved.push(format!("file {}", f.0));
                    }
                    return Ok(unmoved);
                }
                Ok(AdminResp::Job(p)) => {
                    misses = 0;
                    if (cancelled_now || is_cancelled()) && !p.cancelled {
                        let _ = admin::call(
                            self.rpc(),
                            node,
                            &AdminReq::CancelJob { job: hid },
                            Duration::from_secs(5),
                        )
                        .await;
                    }
                }
                Ok(_) => {}
                Err(NestError::Io(e)) if e.starts_with("no job ") => {
                    tracing::warn!(node = node.0, job = hid, error = %e, "move onto disk lost on host");
                    if cancelled_now || is_cancelled() {
                        return Err(stopped());
                    }
                    unmoved.extend(files.iter().map(|(f, _)| format!("file {}", f.0)));
                    return Ok(unmoved);
                }
                Err(e) => {
                    misses += 1;
                    tracing::warn!(error = %e, "polling a move onto a disk");
                    if (cancelled_now || is_cancelled()) && misses >= 3 {
                        return Err(stopped());
                    }
                }
            }
        }
    }

    /// Download a Hugging Face repo into an archive store (ADR-055), on
    /// this host, a gateway of it: the files the hub lacks at that commit
    /// are fetched into a scratch hub on the archive's own filesystem, then
    /// imported from there (hard links, nothing copied twice) and the
    /// scratch hub removed. Returns the job id.
    pub async fn hf_download_archive(
        self: &Arc<Self>,
        hub: String,
        repo: String,
        kind: String,
        revision: Option<String>,
        archive: String,
    ) -> NestResult<u64> {
        let a = self.archive_here(&archive)?;
        let mount_hub = self.mount_hub(&hub)?;
        crate::hfimport::driver(None)?;
        let cached = crate::hfimport::cached_revision(&mount_hub, &repo, &kind);
        let plan = crate::hfimport::repo_plan(
            None,
            &mount_hub,
            &repo,
            &kind,
            crate::hfimport::resolve_revision(&mount_hub, &repo, &kind, revision.as_deref(), false)
                .as_deref(),
        )
        .await?;
        let is_sha = |r: &str| r.len() == 40 && r.bytes().all(|b| b.is_ascii_hexdigit());
        let branch = match (&revision, &cached) {
            (None, None) => Some("main".to_string()),
            (Some(r), _) if !is_sha(r) => Some(r.clone()),
            _ => None,
        };
        let repo_dir = crate::hfimport::repo_dir(&kind, &repo);
        let snap = mount_hub.join(&repo_dir).join("snapshots").join(&plan.sha);
        let all: Vec<(String, u64)> = plan
            .files
            .iter()
            .map(|f| (f.name.clone(), f.size))
            .collect();
        let missing: Vec<(String, u64)> = {
            let snap = snap.clone();
            tokio::task::spawn_blocking(move || {
                all.into_iter()
                    .filter(|(n, _)| std::fs::metadata(snap.join(n)).is_err())
                    .collect()
            })
            .await
            .map_err(|e| NestError::Io(e.to_string()))?
        };
        let need: u64 = missing.iter().map(|f| f.1).sum();
        let free = a.store.capacity().map(|c| c.free).unwrap_or(0);
        if need > free {
            return Err(NestError::Invalid(format!(
                "archive {archive} has {} GiB free; the download needs {} GiB",
                free >> 30,
                need.div_ceil(1 << 30)
            )));
        }
        // Scratch hubs live beside the archive's objects, one directory per
        // gateway; whatever an earlier run left there is stale.
        let scratch_root = std::path::Path::new(&a.config.path)
            .join(format!("hf-download-{}", self.vfs.data().id().0));
        let id = self.next_job.load(Ordering::Relaxed);
        let scratch = scratch_root.join(format!("{}-{id}", now_ms()));
        {
            let (root, me) = (scratch_root.clone(), scratch.clone());
            tokio::task::spawn_blocking(move || {
                if let Ok(rd) = std::fs::read_dir(&root) {
                    for e in rd.flatten() {
                        if e.path() != me {
                            let _ = std::fs::remove_dir_all(e.path());
                        }
                    }
                }
                std::fs::create_dir_all(me.join("hub"))
            })
            .await
            .map_err(|e| NestError::Io(e.to_string()))?
            .map_err(|e| NestError::Io(format!("{}: {e}", scratch.display())))?;
        }
        let what = format!(
            "hf download {} -> archive {archive}",
            at_revision(&repo, &revision)
        );
        tracing::info!(%repo, %archive, sha = %plan.sha, files = missing.len(), "hf download into an archive started");
        Ok(
            self.local_job(what, move |vfs, progress, notes| async move {
                {
                    let mut p = progress.lock();
                    p.total_files = missing.len() as u64;
                    p.total_bytes = need;
                }
                if missing.is_empty() {
                    notes.lock().push("already complete in the cluster".into());
                }
                let scratch_hub = scratch.join("hub");
                // 1. Fetch into the scratch hub, mirroring byte progress.
                let fetch = Arc::new(Mutex::new(crate::hfimport::FetchProgress::new(&missing)));
                let run = if missing.is_empty() {
                    Ok(())
                } else {
                    let (h, r, k, sha, f) = (
                        scratch_hub.clone(),
                        repo.clone(),
                        kind.clone(),
                        plan.sha.clone(),
                        fetch.clone(),
                    );
                    let task = tokio::spawn(async move {
                        crate::hfimport::fetch_files(None, &h, &r, &k, &sha, f).await
                    });
                    while !task.is_finished() {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        let f = fetch.lock();
                        let mut p = progress.lock();
                        p.copied_bytes = f.done_bytes();
                        if p.cancelled {
                            drop(p);
                            drop(f);
                            fetch.lock().cancelled = true;
                        }
                    }
                    task.await.map_err(|e| NestError::Io(e.to_string()))?
                };
                let failed: Vec<String> = fetch
                    .lock()
                    .files
                    .iter()
                    .filter(|f| f.state != crate::hfimport::FetchState::Done)
                    .map(|f| {
                        if f.error.is_empty() {
                            f.name.clone()
                        } else {
                            format!("{}: {}", f.name, f.error)
                        }
                    })
                    .collect();
                // 2. Import what arrived (a repo whose files all failed has
                // nothing to import). Progress stays at the bytes downloaded;
                // files count as they are imported.
                let arrived = fetch
                    .lock()
                    .files
                    .iter()
                    .any(|f| f.state == crate::hfimport::FetchState::Done);
                let imported = if arrived {
                    let outcomes = Arc::new(Mutex::new(Vec::new()));
                    let opts = crate::hfimport::HfImportOptions {
                        src: scratch_hub.join(&repo_dir),
                        hub: hub.clone(),
                        mount_hub: Some(mount_hub.clone()),
                        hf: None,
                        r#move: false,
                        copy: true,
                        spread: false,
                        archive: Some(archive.clone()),
                    };
                    // The import counts its own files; the job's totals stay
                    // what was downloaded.
                    let ip = Arc::new(Mutex::new(crate::import::ImportProgress::default()));
                    let r =
                        crate::hfimport::run(vfs.clone(), opts, ip.clone(), outcomes.clone(), None)
                            .await;
                    let ip = ip.lock().clone();
                    let mut p = progress.lock();
                    p.files = ip.files + ip.adopted;
                    p.errors.extend(ip.errors);
                    drop(p);
                    let mut n = notes.lock();
                    for o in outcomes.lock().iter() {
                        if o.status != "done" {
                            n.push(format!("{}: {} ({})", o.repo, o.status, o.note));
                        }
                    }
                    r
                } else {
                    Ok(())
                };
                // 3. The scratch hub goes, whatever happened (and its parent
                // when nothing else is downloading there).
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = std::fs::remove_dir_all(&scratch);
                    scratch.parent().map(std::fs::remove_dir)
                })
                .await;
                run?;
                imported?;
                if let Some(b) = branch {
                    let ref_path = mount_hub.join(&repo_dir).join("refs").join(b);
                    let sha = plan.sha.clone();
                    let at = ref_path.clone();
                    let written = tokio::task::spawn_blocking(move || {
                        if let Some(d) = at.parent() {
                            let _ = std::fs::create_dir_all(d);
                        }
                        std::fs::write(&at, &sha)
                    })
                    .await
                    .map_err(std::io::Error::other)
                    .flatten();
                    if let Err(e) = written {
                        let e = format!("writing {}: {e}", ref_path.display());
                        progress.lock().errors.push(e);
                    }
                }
                if !failed.is_empty() {
                    return Err(NestError::Io(format!(
                        "{} files failed (e.g. {}); run it again to fetch them",
                        failed.len(),
                        failed[0]
                    )));
                }
                Ok(())
            }),
        )
    }

    /// Archive store `name`, which this host must be a healthy gateway of
    /// (`hfimport::archive_here`); otherwise the error names its gateways.
    pub fn archive_here(&self, name: &str) -> NestResult<Arc<nest_data::Archive>> {
        crate::hfimport::archive_here(&self.vfs, name).map_err(|e| {
            let gateways = self.archive_stores().ok().and_then(|v| {
                v.into_iter()
                    .find(|(_, n, _)| n == name)
                    .map(|(_, _, c)| c.gateways)
            });
            match (e, gateways) {
                (NestError::Invalid(m), Some(g)) if m.contains("not a gateway") => {
                    let names = self.nodes().unwrap_or_default();
                    let g: Vec<String> = g
                        .iter()
                        .map(|id| {
                            names
                                .iter()
                                .find(|h| h.node == *id)
                                .map_or(id.0.to_string(), |h| h.name.clone())
                        })
                        .collect();
                    NestError::Invalid(format!(
                        "archive {name} is reached through {}; run this there",
                        g.join(", ")
                    ))
                }
                (e, _) => e,
            }
        })
    }

    /// Delete Hugging Face repos from the hub through `hf cache rm` (see
    /// `hfimport::remove`), as a job whose note is hf's summary.
    pub fn hf_remove(
        self: &Arc<Self>,
        hf: std::path::PathBuf,
        mount_hub: std::path::PathBuf,
        targets: Vec<String>,
    ) -> u64 {
        let what = format!("hf rm {}", targets.join(" "));
        tracing::info!(?targets, "hf rm started");
        let me = self.clone();
        self.local_job(what, move |_vfs, progress, notes| async move {
            let before = me.rules_alive().await;
            let r = crate::hfimport::remove(&hf, &mount_hub, &targets, false).await;
            // Rules on what hf deleted (the repos, or blobs only they
            // used) have nothing left to hold: remove them, and say so.
            let dropped = me.drop_rules_gone(&before).await;
            progress.lock().finished = true;
            if let Ok(v) = &r {
                notes.lock().push(format!("hf: {v}"));
            }
            if !dropped.is_empty() {
                notes.lock().push(format!(
                    "rules removed (what they held was deleted): {}",
                    dropped.join(", ")
                ));
            }
            r.map(|_| ())
        })
    }

    /// Convert `repos` (default: every repo with its own blobs) to the
    /// hub's shared blob store (`hfimport::share`), one after another.
    pub fn hf_share(
        self: &Arc<Self>,
        hf: Option<std::path::PathBuf>,
        mount_hub: std::path::PathBuf,
        repos: Vec<String>,
        verify: bool,
    ) -> u64 {
        let what = if repos.is_empty() {
            "hf share (every repo)".to_string()
        } else {
            format!("hf share {}", repos.join(" "))
        };
        tracing::info!(?repos, "hf share started");
        self.local_job(what, move |_vfs, progress, notes| async move {
            let repos = if repos.is_empty() {
                let hub = mount_hub.clone();
                tokio::task::spawn_blocking(move || crate::hfimport::unshared_repos(&hub))
                    .await
                    .map_err(|e| NestError::Io(e.to_string()))??
            } else {
                repos
            };
            progress.lock().total_files = repos.len() as u64;
            let (mut moved, mut linked, mut freed) = (0u64, 0u64, 0u64);
            for repo in repos {
                if progress.lock().cancelled {
                    break;
                }
                let p = progress.clone();
                match crate::hfimport::share(hf.as_deref(), &mount_hub, &repo, false, verify, |b| {
                    p.lock().bytes += b
                })
                .await
                {
                    Ok(o) => {
                        moved += o.moved;
                        linked += o.linked;
                        freed += o.freed;
                        let mut n = notes.lock();
                        for s in &o.skipped {
                            n.push(format!("{repo}: kept {s}"));
                        }
                        for w in &o.warnings {
                            n.push(format!("{repo}: {w}"));
                        }
                    }
                    Err(e) => progress.lock().errors.push(e.to_string()),
                }
                progress.lock().files += 1;
            }
            notes.lock().push(format!(
                "{moved} blobs moved into the shared store, {linked} linked to an identical one ({} freed)",
                crate::plan::human(freed)
            ));
            Ok(())
        })
    }

    /// A job that runs on this node over an `ImportProgress`: its progress
    /// is mirrored into the job under this host's name (files, bytes and
    /// rate like any other job), it can be cancelled, and `notes` lines end
    /// up on the job.
    fn local_job<F, Fut>(self: &Arc<Self>, what: String, work: F) -> u64
    where
        F: FnOnce(
                Arc<Vfs>,
                Arc<Mutex<crate::import::ImportProgress>>,
                Arc<Mutex<Vec<String>>>,
            ) -> Fut
            + Send
            + 'static,
        Fut: std::future::Future<Output = NestResult<()>> + Send + 'static,
    {
        let id = self.next_job.fetch_add(1, Ordering::Relaxed);
        let job = Arc::new(Mutex::new(ClusterJob {
            id,
            what,
            started_ms: now_ms(),
            ..Default::default()
        }));
        self.add_job(id, job.clone());
        let progress = Arc::new(Mutex::new(crate::import::ImportProgress::default()));
        self.imports.lock().insert(id, progress.clone());
        let vfs = self.vfs.clone();
        let host = self
            .nodes()
            .ok()
            .and_then(|n| n.into_iter().find(|h| h.node == vfs.data().id()))
            .map(|h| h.name)
            .unwrap_or_else(|| "here".into());
        let notes = Arc::new(Mutex::new(Vec::new()));
        let mirror = {
            let (job, progress, notes) = (job.clone(), progress.clone(), notes.clone());
            move || {
                let p = progress.lock().clone();
                let (df, db) = p.done();
                let mut j = job.lock();
                j.notes = notes.lock().clone();
                j.hosts.insert(
                    host.clone(),
                    admin::JobProgress {
                        total_files: p.total_files,
                        done_files: df,
                        total_bytes: p.total_bytes,
                        done_bytes: db,
                        failed: p.errors.iter().map(|e| (FileId(0), e.clone())).collect(),
                        finished: p.finished,
                        cancelled: p.cancelled,
                        partial_bytes: 0,
                    },
                );
            }
        };
        let ticker = {
            let (mirror, progress) = (mirror.clone(), progress.clone());
            tokio::spawn(async move {
                while !progress.lock().finished {
                    mirror();
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            })
        };
        let fut = work(vfs, progress.clone(), notes);
        tokio::spawn(async move {
            let r = fut.await;
            let r = r.and_then(|()| ended(&progress.lock().errors));
            progress.lock().finished = true;
            ticker.abort();
            mirror();
            let mut j = job.lock();
            j.finished = true;
            j.finished_ms = Some(now_ms());
            j.error = r.err().map(|e| e.to_string());
        });
        id
    }

    pub fn import_progress(&self, id: u64) -> Option<crate::import::ImportProgress> {
        self.imports.lock().get(&id).map(|p| p.lock().clone())
    }

    pub fn job(&self, id: u64) -> Option<ClusterJob> {
        self.jobs.lock().get(&id).map(|j| j.lock().snapshot())
    }

    /// A job by id, wherever in the cluster it runs.
    pub async fn find_job(&self, id: u64) -> Option<ClusterJob> {
        match self.job(id) {
            Some(j) => Some(j),
            None => self.all_jobs().await.into_iter().find(|j| j.id == id),
        }
    }

    /// Cancel a running replicate, offload, import or plan job, on whichever
    /// node runs it: no new files start (those copying finish), and no
    /// eviction is sent afterwards. One a host is already working on runs to
    /// its end; the job's result says what was removed.
    pub async fn cancel_job(&self, id: u64) -> NestResult<()> {
        if self.jobs.lock().contains_key(&id) {
            return self.cancel_own_job(id).await;
        }
        let owner = self
            .jobs_cache
            .lock()
            .iter()
            .find(|(_, js)| js.iter().any(|j| j.id == id))
            .map(|(n, _)| *n);
        let owner = match owner {
            Some(n) => n,
            None => {
                self.all_jobs().await;
                self.jobs_cache
                    .lock()
                    .iter()
                    .find(|(_, js)| js.iter().any(|j| j.id == id))
                    .map(|(n, _)| *n)
                    .ok_or(NestError::NotFound)?
            }
        };
        match admin::call(
            self.rpc(),
            owner,
            &AdminReq::CancelOwnJob { job: id },
            Duration::from_secs(5),
        )
        .await?
        {
            AdminResp::Err(e) => Err(NestError::Invalid(e)),
            _ => Ok(()),
        }
    }

    /// Cancel one of this node's own jobs.
    pub(crate) async fn cancel_own_job(&self, id: u64) -> NestResult<()> {
        let job = self
            .jobs
            .lock()
            .get(&id)
            .cloned()
            .ok_or(NestError::NotFound)?;
        let hosts = {
            let mut j = job.lock();
            if j.finished {
                return Err(NestError::Invalid("job already finished".into()));
            }
            if ![
                "replicate ",
                "offload ",
                "apply plan ",
                "import ",
                "hf import ",
                "hf download ",
            ]
            .iter()
            .any(|k| j.what.starts_with(k))
            {
                return Err(NestError::Invalid(format!(
                    "{} cannot be cancelled",
                    j.what
                )));
            }
            j.cancelled = true;
            j.host_jobs.clone()
        };
        if let Some(p) = self.imports.lock().get(&id) {
            p.lock().cancelled = true;
        }
        tracing::info!(job = id, "job cancelled");
        self.cancel_parts(hosts).await;
        Ok(())
    }

    /// Stop hosts' parts of a job.
    pub(crate) async fn cancel_parts(&self, parts: Vec<(NodeId, u64)>) {
        for (node, hid) in parts {
            if let Err(e) = admin::call(
                self.rpc(),
                node,
                &AdminReq::CancelJob { job: hid },
                Duration::from_secs(5),
            )
            .await
            {
                tracing::warn!(node = node.0, error = %e, "could not cancel a job's part on a host");
            }
        }
    }

    /// The jobs started on this node.
    /// Record a job, keeping the newest `KEEP_FINISHED_JOBS` finished ones.
    fn add_job(&self, id: u64, job: Arc<Mutex<ClusterJob>>) {
        let mut jobs = self.jobs.lock();
        jobs.insert(id, job);
        let mut done: Vec<(u64, u64)> = jobs
            .iter()
            .filter_map(|(id, j)| {
                let j = j.lock();
                j.finished.then(|| (j.finished_ms.unwrap_or(0), *id))
            })
            .collect();
        if done.len() > KEEP_FINISHED_JOBS {
            done.sort_unstable();
            for (_, id) in &done[..done.len() - KEEP_FINISHED_JOBS] {
                jobs.remove(id);
            }
        }
    }

    pub fn jobs(&self) -> Vec<ClusterJob> {
        let mut v: Vec<ClusterJob> = self
            .jobs
            .lock()
            .values()
            .map(|j| j.lock().snapshot())
            .collect();
        for j in &mut v {
            j.node = self.admin.name.clone();
        }
        v.sort_by_key(|j| j.id);
        v
    }

    /// Every node's jobs, oldest first: a node that does not answer in
    /// time contributes what it said last.
    pub async fn all_jobs(&self) -> Vec<ClusterJob> {
        let me = self.vfs.data().id();
        let peers: Vec<NodeId> = self
            .nodes()
            .map(|n| n.into_iter().map(|h| h.node).filter(|n| *n != me).collect())
            .unwrap_or_default();
        let answers = futures::future::join_all(peers.iter().map(|&n| async move {
            let r = admin::call(self.rpc(), n, &AdminReq::Jobs, Duration::from_millis(900)).await;
            (n, r)
        }))
        .await;
        let mut v = self.jobs();
        let mut cache = self.jobs_cache.lock();
        cache.retain(|n, _| peers.contains(n));
        for (n, r) in answers {
            if let Ok(AdminResp::Jobs(js)) = r {
                cache.insert(n, js);
            }
        }
        v.extend(cache.values().flatten().cloned());
        v.sort_by_key(|j| (j.started_ms, j.id));
        v
    }

    /// Remove copies of the selection from `hosts` (never the last live copy).
    pub async fn evict(
        self: &Arc<Self>,
        sel: &Selector,
        hosts: &[String],
    ) -> NestResult<Vec<EvictReport>> {
        let m = self.manifest(sel).await?;
        tracing::info!(selector = %sel.describe(), from = ?hosts, files = m.entries.len(), "evict");
        let files: Vec<FileId> = m.entries.iter().map(|e| e.file).collect();
        let small = self.small_kept().await?;
        let mut out = Vec::new();
        for h in self.resolve_targets(hosts).await? {
            let (kept, files): (Vec<FileId>, Vec<FileId>) =
                files.iter().partition(|f| small.contains(**f, h.store));
            match admin::call(
                self.rpc(),
                h.node,
                &AdminReq::Evict {
                    files,
                    store: h.store,
                },
                Duration::from_secs(600),
            )
            .await?
            {
                AdminResp::Evicted {
                    removed,
                    mut refused,
                } => {
                    refused.extend(kept.into_iter().map(|f| {
                        let why = "small hub file: kept on every fabric host (small-file-mib)";
                        (f, why.to_string())
                    }));
                    out.push(EvictReport {
                        host: h.name,
                        removed,
                        refused,
                    })
                }
                other => return Err(NestError::Io(format!("unexpected {other:?}"))),
            }
        }
        Ok(out)
    }

    /// Copy the selection into archive store `store`, then remove every live
    /// copy (the archive copy keeps it available; reads stream through a
    /// gateway, `replicate` recalls it).
    pub async fn offload(
        self: &Arc<Self>,
        sel: Selector,
        store: String,
        parallel: usize,
    ) -> NestResult<u64> {
        let m = self.manifest(&sel).await?;
        let targets = self.resolve_targets(std::slice::from_ref(&store)).await?;
        // An archive store, or an off-grid host (ADR-047): either way the
        // copy there lets the fabric hosts drop theirs.
        let offgrid = self.vfs.offgrid_hosts();
        if targets.len() != 1
            || !(nest_data::is_archive(targets[0].store)
                || offgrid.contains(&NodeId(targets[0].store.0)))
        {
            return Err(NestError::Invalid(format!(
                "{store:?} is neither an archive store nor an off-grid host"
            )));
        }
        let id = self.next_job.fetch_add(1, Ordering::Relaxed);
        let job = Arc::new(Mutex::new(ClusterJob {
            id,
            what: format!("offload {} -> {store}", sel.describe()),
            started_ms: now_ms(),
            ..Default::default()
        }));
        self.add_job(id, job.clone());
        tracing::info!(job = id, selector = %sel.describe(), %store, files = m.entries.len(), bytes = m.bytes(), "offload started");
        let me = self.clone();
        tokio::spawn(async move {
            let mut removed = Removed::default();
            let r = async {
                let failed = me.run_replicate(&job, m.clone(), targets, parallel).await?;
                // Never drop live copies for an offload that did not finish.
                cancelled(&job)?;
                if !failed.is_empty() {
                    return Err(NestError::Io(format!(
                        "{} files failed to reach the archive; live copies kept",
                        failed.len()
                    )));
                }
                let files: Vec<FileId> = m
                    .entries
                    .iter()
                    .filter(|e| e.stable)
                    .map(|e| e.file)
                    .collect();
                // The fabric hosts' copies go; off-grid hosts keep theirs
                // (they are placed on purpose, with the Off-grid mode).
                let nodes: Vec<String> = me
                    .nodes()?
                    .into_iter()
                    .filter(|h| !h.offgrid)
                    .map(|h| h.name)
                    .collect();
                me.evict_files(&job, &files, &nodes, &mut removed).await
            }
            .await;
            end_removing(&job, r, &removed);
        });
        Ok(id)
    }

    /// Remove the copies of `files` from `hosts`, one host after the other,
    /// until `job` is cancelled. `removed`: how many went, by host.
    async fn evict_files(
        &self,
        job: &Mutex<ClusterJob>,
        files: &[FileId],
        hosts: &[String],
        removed: &mut Removed,
    ) -> NestResult<()> {
        let small = self.small_kept().await?;
        for h in self.resolve_targets(hosts).await? {
            cancelled(job)?;
            let req = AdminReq::Evict {
                files: files
                    .iter()
                    .copied()
                    .filter(|f| !small.contains(*f, h.store))
                    .collect(),
                store: h.store,
            };
            let sent = admin::call(self.rpc(), h.node, &req, Duration::from_secs(600));
            match removed.ask(&h.name, sent).await? {
                AdminResp::Evicted { refused, .. } => {
                    if let Some((file, why)) = refused.first() {
                        return Err(NestError::Io(format!(
                            "{} refused {} evictions, first file {file}: {why}",
                            h.name,
                            refused.len()
                        )));
                    }
                }
                AdminResp::Err(e) => return Err(NestError::Io(e)),
                other => return Err(NestError::Io(format!("unexpected {other:?}"))),
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------ usage

    /// Every host's per-file usage since `since_ms`, by node. Hosts that do
    /// not answer are left out (their files look unused: callers that
    /// remove copies must treat a missing host as unknown, not idle).
    pub async fn usage(&self, since_ms: u64) -> NestResult<UsageMap> {
        // Usage moves slowly: the same window within a few seconds is
        // answered from memory (the Models page asks on every refresh).
        let key = since_ms / 60_000;
        if let Some((k, at, v)) = &*self.usage_cache.lock()
            && *k == key
            && at.elapsed() < Duration::from_secs(10)
        {
            return Ok(v.clone());
        }
        let v = self.usage_uncached(since_ms).await?;
        *self.usage_cache.lock() = Some((key, std::time::Instant::now(), v.clone()));
        Ok(v)
    }

    async fn usage_uncached(&self, since_ms: u64) -> NestResult<UsageMap> {
        let nodes = self.nodes()?;
        let me = self.vfs.data().id();
        let got = futures::future::join_all(nodes.iter().map(|h| async move {
            if h.node == me {
                let u = self.vfs.usage().clone();
                let r = tokio::task::spawn_blocking(move || u.summary(since_ms))
                    .await
                    .map_err(|e| NestError::Io(e.to_string()))
                    .and_then(|r| r.map_err(sql))
                    .map(AdminResp::Usage);
                return (h.node, r);
            }
            let r = admin::call(
                self.rpc(),
                h.node,
                &AdminReq::Usage { since_ms },
                Duration::from_secs(3),
            )
            .await;
            (h.node, r)
        }))
        .await;
        let mut out = HashMap::new();
        for (node, r) in got {
            match r {
                Ok(AdminResp::Usage(v)) => {
                    out.insert(node, v.into_iter().map(|u| (u.file, u)).collect());
                }
                Ok(other) => tracing::warn!(node = node.0, "unexpected usage reply {other:?}"),
                Err(e) => tracing::warn!(node = node.0, error = %e, "usage unavailable"),
            }
        }
        Ok(out)
    }

    // ------------------------------------------------------------ caches

    /// Drop the clean page cache on `hosts` (every node when empty), at
    /// once, for benchmarks: (host, outcome).
    pub async fn drop_caches(
        &self,
        hosts: &[String],
    ) -> NestResult<Vec<(String, Result<String, String>)>> {
        let nodes: Vec<_> = if hosts.is_empty() {
            self.nodes()?
        } else {
            self.resolve_hosts(hosts)?
        };
        let me = self.vfs.data().id();
        Ok(
            futures::future::join_all(nodes.into_iter().map(|h| async move {
                let r = if h.node == me {
                    admin::drop_caches_here().await
                } else {
                    match admin::call(
                        self.rpc(),
                        h.node,
                        &AdminReq::DropCaches,
                        Duration::from_secs(130),
                    )
                    .await
                    {
                        Ok(AdminResp::Dropped(r)) => r,
                        Ok(other) => Err(format!("unexpected {other:?}")),
                        Err(e) => Err(e.to_string()),
                    }
                };
                (h.name, r)
            }))
            .await,
        )
    }

    // ------------------------------------------------------------ logs

    /// Recent log lines from `host` (or every node), merged oldest first,
    /// the newest `q.limit` overall. Hosts that do not answer are listed.
    pub async fn logs(
        &self,
        host: Option<&str>,
        q: crate::logs::LogQuery,
    ) -> NestResult<(Vec<(String, crate::logs::LogLine)>, Vec<String>)> {
        self.logs_since(host, q, &HashMap::new()).await
    }

    /// `logs`, with a starting time per host (for following).
    pub async fn logs_since(
        &self,
        host: Option<&str>,
        q: crate::logs::LogQuery,
        since: &HashMap<String, u64>,
    ) -> NestResult<(Vec<(String, crate::logs::LogLine)>, Vec<String>)> {
        let nodes: Vec<_> = self
            .nodes()?
            .into_iter()
            .filter(|h| host.is_none_or(|x| x == h.name))
            .collect();
        if nodes.is_empty() {
            return Err(NestError::NotFound);
        }
        let me = self.vfs.data().id();
        let q = &q;
        let got = futures::future::join_all(nodes.iter().map(|h| async move {
            let mut q = q.clone();
            if let Some(t) = since.get(&h.name) {
                q.since_ms = Some(*t);
            }
            if h.node == me {
                return (h.name.clone(), Ok(crate::logs::recent(&q)));
            }
            let r = admin::call(
                self.rpc(),
                h.node,
                &AdminReq::Logs(q),
                Duration::from_secs(3),
            )
            .await;
            (
                h.name.clone(),
                match r {
                    Ok(AdminResp::Logs(l)) => Ok(l),
                    Ok(other) => Err(format!("unexpected {other:?}")),
                    Err(e) => Err(e.to_string()),
                },
            )
        }))
        .await;
        let mut lines = Vec::new();
        let mut missing = Vec::new();
        for (name, r) in got {
            match r {
                Ok(l) => lines.extend(l.into_iter().map(|l| (name.clone(), l))),
                Err(e) => missing.push(format!("{name}: {e}")),
            }
        }
        lines.sort_by_key(|(_, l)| l.ts_ms);
        let limit = q.limit.unwrap_or(500);
        if lines.len() > limit {
            lines.drain(..lines.len() - limit);
        }
        Ok((lines, missing))
    }

    // ------------------------------------------------------------ plans

    /// Propose a plan to reach `free` bytes free on each named host/@group,
    /// offloading sole copies only into the `archives` named (none: only
    /// redundant copies are removed).
    pub async fn plan(self: &Arc<Self>, goal: crate::plan::Goal) -> NestResult<crate::plan::Plan> {
        self.plan_in(goal, "").await
    }

    /// `plan`, with copies named after the Hugging Face repos under `hub`.
    pub async fn plan_in(
        self: &Arc<Self>,
        goal: crate::plan::Goal,
        hub: &str,
    ) -> NestResult<crate::plan::Plan> {
        let (c, hub) = (self.conn()?, hub.to_string());
        let mut p = crate::plan::make(self, goal).await?;
        p = tokio::task::spawn_blocking(move || crate::plan::label(&c, &hub, &mut p).map(|_| p))
            .await
            .map_err(|e| NestError::Io(e.to_string()))??;
        self.plans.lock().insert(p.id, p.clone());
        Ok(p)
    }

    /// A proposed plan, as last edited.
    pub fn get_plan(&self, id: u64) -> NestResult<crate::plan::Plan> {
        self.plans
            .lock()
            .get(&id)
            .cloned()
            .ok_or(NestError::NotFound)
    }

    /// Edit a proposed plan: skip (`on` false) or take back copies (see
    /// `plan::select`). Returns the plan and how many copies changed.
    pub fn select_plan(
        &self,
        id: u64,
        host: Option<&str>,
        matches: &[String],
        on: bool,
    ) -> NestResult<(crate::plan::Plan, usize)> {
        let mut plans = self.plans.lock();
        let p = plans.get_mut(&id).ok_or(NestError::NotFound)?;
        let n = crate::plan::select(p, host, matches, on);
        Ok((p.clone(), n))
    }

    /// Execute a proposed plan: offloads (copy into the archive, then evict
    /// exactly the planned generations) and evictions.
    pub async fn apply_plan(self: &Arc<Self>, id: u64) -> NestResult<u64> {
        let mut plan = self
            .plans
            .lock()
            .get(&id)
            .cloned()
            .ok_or(NestError::NotFound)?;
        // What the person left in.
        plan.steps = plan.steps.iter().filter_map(|s| s.selected()).collect();
        let jid = self.next_job.fetch_add(1, Ordering::Relaxed);
        let job = Arc::new(Mutex::new(ClusterJob {
            id: jid,
            what: format!("apply plan {id}"),
            started_ms: now_ms(),
            ..Default::default()
        }));
        self.add_job(jid, job.clone());
        tracing::info!(
            job = jid,
            plan = id,
            steps = plan.steps.len(),
            "plan apply started"
        );
        let me = self.clone();
        tokio::spawn(async move {
            let mut removed = Removed::default();
            let r: NestResult<()> = async {
                // Copies onto hosts first, every host at once; removals and
                // offloads after, in order (a removal checks its keeper).
                let adds = plan.steps.iter().filter_map(|step| {
                    let crate::plan::Step::Replicate {
                        host, node, copies, ..
                    } = step
                    else {
                        return None;
                    };
                    // A place: a host's primary disk or one of its disks.
                    let target = Target {
                        name: host.clone(),
                        store: crate::plan::store_of(*node),
                        node: crate::plan::host_of(*node),
                    };
                    let m = Manifest {
                        entries: copies
                            .iter()
                            .map(|c| crate::selector::Entry {
                                file: c.file,
                                generation: c.generation,
                                size: c.size,
                                stable: true,
                                path: c.path.clone(),
                            })
                            .collect(),
                        dangling: vec![],
                    };
                    Some(me.run_replicate(&job, m, vec![target], 8))
                });
                // Files not done, and why; the steps after go on without
                // them. A copy kept because a rule now needs it is not one.
                let mut failed = Vec::new();
                for r in futures::future::join_all(adds).await {
                    failed.append(&mut r?);
                }
                for step in &plan.steps {
                    cancelled(&job)?;
                    if let crate::plan::Step::Replicate { .. } = step {
                        continue;
                    }
                    let requires = match step {
                        crate::plan::Step::Evict { requires, .. } => *requires,
                        _ => None,
                    };
                    let (host, node, copies, store) = match step {
                        crate::plan::Step::Evict {
                            host, node, copies, ..
                        } => (host, *node, copies, None),
                        crate::plan::Step::Offload {
                            host,
                            node,
                            copies,
                            store,
                            ..
                        } => (host, *node, copies, Some(store)),
                        crate::plan::Step::Replicate { .. } => continue, // above
                    };
                    // Revalidate: a rule made since planning may now need
                    // some of these copies here.
                    let required = crate::plan::requirements(&me).await?;
                    let (copies, now_required): (Vec<_>, Vec<_>) = copies
                        .iter()
                        .cloned()
                        .partition(|c| !required.contains_key(&(c.file, node)));
                    if !now_required.is_empty() {
                        let mut j = job.lock();
                        let p = j.plan_host(host.clone());
                        p.total_files += now_required.len() as u64;
                        for c in now_required {
                            let why = format!(
                                "{}: kept, now required by rule {:?}",
                                c.path,
                                required[&(c.file, node)]
                            );
                            p.failed.push((c.file, why));
                        }
                    }
                    if copies.is_empty() {
                        continue;
                    }
                    if let Some(store) = store {
                        let targets = me.resolve_targets(std::slice::from_ref(store)).await?;
                        let m = Manifest {
                            entries: copies
                                .iter()
                                .map(|c| crate::selector::Entry {
                                    file: c.file,
                                    generation: c.generation,
                                    size: c.size,
                                    stable: true,
                                    path: c.path.clone(),
                                })
                                .collect(),
                            dangling: vec![],
                        };
                        failed.append(&mut me.run_replicate(&job, m, targets, 8).await?);
                        cancelled(&job)?;
                    }
                    // Moving: only what the keeping host now holds.
                    let copies: Vec<_> = if copies.iter().any(|x| x.keeper.or(requires).is_some()) {
                        let (keep, skip): (Vec<_>, Vec<_>) = me
                            .vfs
                            .data()
                            .walk(move |c| {
                                Ok(copies.into_iter().partition(|x| {
                                    x.keeper.or(requires).is_none_or(|k| {
                                        let k = crate::plan::store_of(k);
                                        query::has_live_replica(c, x.file, x.generation, k)
                                            .unwrap_or(false)
                                    })
                                }))
                            })
                            .await?;
                        if !skip.is_empty() {
                            let mut j = job.lock();
                            let p = j.plan_host(host.clone());
                            p.total_files += skip.len() as u64;
                            for x in skip {
                                let why =
                                    format!("{}: kept, the target host has no copy yet", x.label());
                                failed.push(why.clone());
                                p.failed.push((x.file, why));
                            }
                        }
                        keep
                    } else {
                        copies
                    };
                    if copies.is_empty() {
                        continue;
                    }
                    // The place's store, removed by its host.
                    let files = copies.iter().map(|c| (c.file, c.generation)).collect();
                    cancelled(&job)?;
                    let req = AdminReq::EvictExact {
                        files,
                        store: crate::plan::store_of(node),
                    };
                    let to = crate::plan::host_of(node);
                    let sent = admin::call(me.rpc(), to, &req, Duration::from_secs(600));
                    match removed.ask(host, sent).await? {
                        AdminResp::Evicted {
                            removed: n,
                            refused,
                        } => {
                            let mut j = job.lock();
                            let p = j.plan_host(host.clone());
                            p.done_files += n;
                            p.total_files += copies.len() as u64;
                            failed.extend(refused.iter().map(|(_, why)| why.clone()));
                            p.failed.extend(refused);
                        }
                        other => return Err(NestError::Io(format!("unexpected {other:?}"))),
                    }
                }
                ended(&failed)
            }
            .await;
            end_removing(&job, r, &removed);
        });
        Ok(jid)
    }

    // ------------------------------------------------------------ backups

    /// Start a job on one node and mirror its progress under `label`.
    async fn remote_job(
        self: &Arc<Self>,
        what: String,
        host: String,
        node: NodeId,
        req: impl FnOnce(u64) -> AdminReq,
    ) -> NestResult<u64> {
        let hid = rand::random::<u64>();
        admin::call(self.rpc(), node, &req(hid), Duration::from_secs(30)).await?;
        let id = self.next_job.fetch_add(1, Ordering::Relaxed);
        let job = Arc::new(Mutex::new(ClusterJob {
            id,
            what,
            started_ms: now_ms(),
            ..Default::default()
        }));
        self.add_job(id, job.clone());
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                match admin::call(
                    me.rpc(),
                    node,
                    &AdminReq::JobStatus { job: hid },
                    Duration::from_secs(10),
                )
                .await
                {
                    Ok(AdminResp::Job(p)) => {
                        let done = p.finished;
                        let failed = p.failed.len();
                        let mut j = job.lock();
                        j.hosts.insert(host.clone(), p);
                        if done {
                            j.finished = true;
                            j.finished_ms = Some(now_ms());
                            if failed > 0 {
                                j.error = Some(format!("{failed} entries failed"));
                            }
                            return;
                        }
                    }
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "polling job failed"),
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });
        Ok(id)
    }

    fn selector_root(&self, sel: &Selector) -> String {
        match sel {
            Selector::Path { path } => path.clone(),
            Selector::Hf {
                hub,
                repo,
                repo_type,
                ..
            } => {
                let prefix = if repo_type == "dataset" {
                    "datasets"
                } else {
                    "models"
                };
                format!(
                    "{}/{prefix}--{}",
                    hub.trim_end_matches('/'),
                    repo.replace('/', "--")
                )
            }
        }
    }

    /// Back up a selection into archive store `store` (retained, versioned).
    pub async fn backup_create(
        self: &Arc<Self>,
        sel: Selector,
        name: String,
        store: String,
    ) -> NestResult<u64> {
        let t = self
            .resolve_targets(std::slice::from_ref(&store))
            .await?
            .pop()
            .ok_or(NestError::NotFound)?;
        if !nest_data::is_archive(t.store) {
            return Err(NestError::Invalid(format!(
                "{store:?} is not an archive store"
            )));
        }
        let root = self.selector_root(&sel);
        let st = t.store;
        self.remote_job(
            format!("backup {} -> {store} as {name}", sel.describe()),
            t.name,
            t.node,
            move |job| AdminReq::BackupCreate {
                job,
                name,
                root,
                store: st,
            },
        )
        .await
    }

    fn backup_store(&self, id: u64) -> NestResult<(StoreId, String)> {
        let rows = query::backups(&self.conn()?).map_err(sql)?;
        let b = rows
            .into_iter()
            .find(|b| b.id == id)
            .ok_or(NestError::NotFound)?;
        let name = self
            .archive_stores()?
            .into_iter()
            .find(|(s, _, _)| *s == b.store)
            .map(|(_, n, _)| n)
            .ok_or(NestError::NotFound)?;
        Ok((b.store, name))
    }

    pub async fn backup_restore(self: &Arc<Self>, id: u64, dst: String) -> NestResult<u64> {
        let (store, name) = self.backup_store(id)?;
        let t = self
            .resolve_targets(std::slice::from_ref(&name))
            .await?
            .pop()
            .ok_or(NestError::NotFound)?;
        self.remote_job(
            format!("restore backup {id} -> {dst}"),
            t.name,
            t.node,
            move |job| AdminReq::BackupRestore {
                job,
                id,
                store,
                dst,
            },
        )
        .await
    }

    pub async fn backup_delete(&self, id: u64) -> NestResult<u64> {
        let (store, name) = self.backup_store(id)?;
        let t = self
            .resolve_targets(std::slice::from_ref(&name))
            .await?
            .pop()
            .ok_or(NestError::NotFound)?;
        match admin::call(
            self.rpc(),
            t.node,
            &AdminReq::BackupDelete { id, store },
            Duration::from_secs(600),
        )
        .await?
        {
            AdminResp::Removed(n) => Ok(n),
            other => Err(NestError::Io(format!("unexpected {other:?}"))),
        }
    }

    pub fn backups(&self) -> NestResult<Vec<query::BackupRow>> {
        query::backups(&self.conn()?).map_err(sql)
    }

    /// The hosts that keep metadata backups (ADR-090): the `meta-backups`
    /// group's members, else the `META_BACKUP_HOSTS` answering hosts with
    /// the most free space.
    pub async fn meta_backup_hosts(&self) -> NestResult<Vec<HostRef>> {
        let named = query::groups(&self.conn()?)
            .map_err(sql)?
            .into_iter()
            .any(|(g, _)| g == META_BACKUP_GROUP);
        if named {
            return self.resolve_hosts(&[format!("@{META_BACKUP_GROUP}")]);
        }
        let mut room: Vec<(u64, HostRef)> = self
            .status()
            .await?
            .into_iter()
            .filter_map(|s| {
                let free = s.info.as_ref()?.free_bytes;
                Some((
                    free,
                    HostRef {
                        node: s.node,
                        name: s.name,
                        offgrid: s.offgrid,
                    },
                ))
            })
            .collect();
        room.sort_by_key(|(free, h)| (std::cmp::Reverse(*free), h.node));
        Ok(room
            .into_iter()
            .take(META_BACKUP_HOSTS)
            .map(|(_, h)| h)
            .collect())
    }

    /// Have each backup host write a metadata backup from its own replica
    /// into its state dir (ADR-090): nothing crosses the network but the
    /// request. Each host's outcome: where it wrote, or why it did not.
    pub async fn meta_backup(&self) -> NestResult<Vec<(String, Result<String, String>)>> {
        let hosts = self.meta_backup_hosts().await?;
        let me = self.vfs.data().id();
        let out = futures::future::join_all(hosts.into_iter().map(|h| async move {
            let r = if h.node == me {
                let vfs = self.vfs.clone();
                tokio::task::spawn_blocking(move || {
                    crate::backup::meta_backup_here(&vfs, META_BACKUP_KEEP)
                })
                .await
                .map_err(|e| e.to_string())
                .and_then(|r| r.map_err(|e| e.to_string()))
                .map(|p| p.to_string_lossy().into_owned())
            } else {
                match admin::call(
                    self.rpc(),
                    h.node,
                    &AdminReq::MetaBackupHere {
                        keep: META_BACKUP_KEEP,
                    },
                    Duration::from_secs(600),
                )
                .await
                {
                    Ok(AdminResp::Path(p)) => Ok(p),
                    Ok(AdminResp::Err(e)) => Err(e),
                    Ok(other) => Err(format!("unexpected {other:?}")),
                    Err(e) => Err(e.to_string()),
                }
            };
            (h.name, r)
        }))
        .await;
        Ok(out)
    }

    /// Snapshot metadata into an archive store (through a healthy gateway).
    pub async fn meta_snapshot(&self, store: &str) -> NestResult<String> {
        let t = self
            .resolve_targets(&[store.to_string()])
            .await?
            .pop()
            .ok_or(NestError::NotFound)?;
        match admin::call(
            self.rpc(),
            t.node,
            &AdminReq::MetaSnapshot { store: t.store },
            Duration::from_secs(600),
        )
        .await?
        {
            AdminResp::Path(p) => Ok(format!("{}:{p}", t.name)),
            other => Err(NestError::Io(format!("unexpected {other:?}"))),
        }
    }

    // ------------------------------------------------------------ membership

    /// Voters, learners and addresses as this node sees them.
    pub fn membership(&self) -> NestResult<serde_json::Value> {
        let m = self.vfs.data().meta().metrics();
        let names: HashMap<NodeId, String> = self
            .nodes()?
            .into_iter()
            .map(|h| (h.node, h.name))
            .collect();
        let mc = m.membership_config.membership();
        let voters: std::collections::BTreeSet<u64> = mc.voter_ids().collect();
        // Recorded LAN addresses (ADR-097).
        let lans: HashMap<NodeId, String> = self
            .vfs
            .data()
            .with_reader(nest_meta::query::settings)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(k, v)| {
                let n = nest_types::LanAddr::node_of(&k)?;
                Some((n, nest_types::LanAddr::decode(v).to_string()))
            })
            .collect();
        let nodes: Vec<serde_json::Value> = mc
            .nodes()
            .map(|(id, n)| {
                serde_json::json!({
                    "id": id,
                    "name": names.get(&NodeId(*id)).cloned().unwrap_or_default(),
                    "addr": n.addr,
                    "voter": voters.contains(id),
                    "lan": lans.get(&NodeId(*id)),
                })
            })
            .collect();
        Ok(
            serde_json::json!({ "leader": m.current_leader, "term": m.current_term, "nodes": nodes, "listing_ids_active": query::listing_ids_enabled(&self.conn()?).map_err(sql)? }),
        )
    }

    /// Current committed, applied, non-joint voters with their names, fabric
    /// addresses, and any recorded LAN addresses (`lan@<id>`), sorted by node
    /// id. Refuses uncommitted, unapplied, or joint memberships so callers
    /// never persist an unsettled voter set into `node.toml` (#1429).
    pub fn voters(&self) -> NestResult<Vec<admin::VoterEntry>> {
        self.admin.committed_voters()
    }

    /// Send a `SyncVoters` update to one host (local or over `service::ADMIN`).
    /// Both paths execute receiver-side `barrier()` + committed-voter
    /// verification under the host's sync mutex before rewriting `node.toml`
    /// (#1486).
    pub async fn sync_voters_to(
        &self,
        target: NodeId,
        voters: Vec<admin::VoterEntry>,
    ) -> Result<(), String> {
        if target == self.vfs.data().id() {
            self.admin.sync_voters_here(&voters).await
        } else {
            match admin::call(
                self.rpc(),
                target,
                &AdminReq::SyncVoters { voters },
                self.vfs.data().meta().propose_deadline() + Duration::from_secs(2),
            )
            .await
            {
                Ok(AdminResp::Started) => Ok(()),
                Ok(AdminResp::Err(e)) => Err(e),
                Ok(other) => Err(format!("unexpected reply {other:?}")),
                Err(NestError::Io(e)) => Err(e),
                Err(e) => Err(e.to_string()),
            }
        }
    }

    /// Update `cluster.members` in `node.toml` on every reachable member of
    /// the cluster to match the current committed voters (#1429). Returns
    /// `(updated_hosts, unreachable_hosts_with_reasons)`.
    pub async fn sync_voters(&self) -> NestResult<(Vec<String>, Vec<(String, String)>)> {
        let voters = self.voters()?;
        let nodes = self.nodes()?;
        let results = futures::future::join_all(nodes.into_iter().map(|h| {
            let voters = voters.clone();
            async move {
                let res = self.sync_voters_to(h.node, voters).await;
                (h.name, res)
            }
        }))
        .await;
        let mut updated = Vec::new();
        let mut unreachable = Vec::new();
        for (name, res) in results {
            match res {
                Ok(()) => updated.push(name),
                Err(reason) => unreachable.push((name, reason)),
            }
        }
        updated.sort();
        unreachable.sort_by(|a, b| a.0.cmp(&b.0));
        Ok((updated, unreachable))
    }

    /// Drop every copy recorded on a host that is gone for good (its disk
    /// lost, the host rebuilt): evicting asks the holder, which cannot
    /// answer, so the records go from here. Refused while the host answers,
    /// and for each record without a confirmed alternative copy.
    /// Returns (retired count, file IDs for retained records).
    pub async fn forget_copies(&self, host: &HostRef) -> NestResult<(u64, Vec<FileId>)> {
        if host.node == self.vfs.data().id() {
            return Err(NestError::Invalid(
                "refusing to forget this node's own copies".into(),
            ));
        }
        if admin::call(
            self.rpc(),
            host.node,
            &AdminReq::Info,
            Duration::from_secs(5),
        )
        .await
        .is_ok()
        {
            return Err(NestError::Invalid(format!(
                "{} answers; evict its copies instead",
                host.name
            )));
        }
        // Its live store and every disk it had (ADR-073).
        let node = host.node;
        let copies = self
            .vfs
            .data()
            .walk(move |c| {
                let mut copies = Vec::new();
                for st in query::stores(c).map_err(sql)? {
                    if st.id.host() == Some(node) {
                        for (f, g) in query::store_inventory(c, st.id).map_err(sql)? {
                            copies.push((f, g, st.id));
                        }
                    }
                }
                let live = node.live_store();
                if !copies.iter().any(|(_, _, s)| *s == live) {
                    for (f, g) in query::store_inventory(c, live).map_err(sql)? {
                        copies.push((f, g, live));
                    }
                }
                Ok(copies)
            })
            .await?;
        tracing::warn!(host = %host.name, copies = copies.len(), "forgetting a lost host's copies");
        let (mut retired, mut kept) = (0, Vec::new());
        for chunk in copies.chunks(nest_data::vfs::EVICT_BATCH) {
            let results = self.vfs.evict_generations_batch(chunk).await;
            for (&(file, _, _), r) in chunk.iter().zip(results) {
                match r {
                    Ok(()) | Err(NestError::NotFound) => retired += 1,
                    Err(NestError::Busy(_) | NestError::Unavailable(_)) => kept.push(file),
                    Err(e) => return Err(e),
                }
            }
        }
        Ok((retired, kept))
    }

    /// Apply a membership change on the leader.
    pub async fn change_membership(&self, change: admin::MembershipChange) -> NestResult<()> {
        let leader = self.vfs.data().meta().leader().ok_or(NestError::NoQuorum)?;
        let activation = matches!(change, admin::MembershipChange::ActivateListings);
        let answer = admin::call(
            self.rpc(),
            leader,
            &AdminReq::Membership(change),
            Duration::from_secs(60),
        )
        .await;
        let answer = if activation {
            answer.map_err(|e| {
                NestError::Io(format!(
                    "activation via leader node {} failed: {e}",
                    leader.0
                ))
            })?
        } else {
            answer?
        };
        match answer {
            AdminResp::Started if activation => self.vfs.data().meta().barrier().await,
            AdminResp::Started => Ok(()),
            other => Err(NestError::Io(format!("unexpected {other:?}"))),
        }
    }

    // ------------------------------------------------------------ rules

    pub fn rules(&self) -> NestResult<Vec<(String, RuleSpec, u64)>> {
        query::rules(&self.conn()?)
            .map_err(sql)?
            .into_iter()
            .map(|r| {
                let spec: RuleSpec = serde_json::from_str(&r.spec)
                    .map_err(|e| NestError::Io(format!("rule {}: {e}", r.name)))?;
                Ok((r.name, spec, r.revision))
            })
            .collect()
    }

    pub async fn set_rule(&self, name: &str, spec: &RuleSpec) -> NestResult<u64> {
        self.validate_targets(&spec.hosts)?;
        let json = serde_json::to_string(spec).map_err(|e| NestError::Io(e.to_string()))?;
        match self
            .vfs
            .data()
            .meta()
            .propose(Command::SetRule {
                name: name.into(),
                spec: json,
                expect_revision: None,
            })
            .await?
        {
            nest_meta::Reply::Revision(r) => Ok(r),
            other => Err(NestError::Io(format!("unexpected {other:?}"))),
        }
    }

    /// A rule's selection, or `None` when what it names is gone: the
    /// path, repo or revision no longer resolves (deleted, pruned,
    /// renamed). Such a rule holds nothing, so plans and reconciles pass
    /// over it rather than fail (a pin on a deleted blob once blocked
    /// every plan for every model). Resolving only fails as invalid for
    /// a missing name or a symlink loop; other errors are passed on.
    pub async fn rule_manifest(&self, sel: &Selector) -> NestResult<Option<Manifest>> {
        match self.manifest(sel).await {
            Ok(m) => Ok(Some(m)),
            Err(NestError::Invalid(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The rules whose selection resolves now: taken before a delete, so
    /// that `drop_rules_gone` removes only what the delete took.
    pub async fn rules_alive(&self) -> HashSet<String> {
        let mut out = HashSet::new();
        for (name, spec, _) in self.rules().unwrap_or_default() {
            if let Ok(Some(_)) = self.rule_manifest(&spec.selector).await {
                out.insert(name);
            }
        }
        out
    }

    /// Delete the rules of `before` whose selection is now gone, after a
    /// delete sparknest ran (`hf rm`, `hf prune`, `nest rm`): a rule on
    /// what was deleted has nothing left to hold. A rule already gone
    /// before is left for people to see, and one that could not be
    /// resolved for another reason is kept. Returns the names removed.
    pub async fn drop_rules_gone(&self, before: &HashSet<String>) -> Vec<String> {
        let mut dropped = Vec::new();
        for (name, spec, _) in self.rules().unwrap_or_default() {
            if !before.contains(&name) {
                continue;
            }
            if let Ok(None) = self.rule_manifest(&spec.selector).await {
                match self.delete_rule(&name).await {
                    Ok(()) => {
                        tracing::info!(rule = %name, selector = %spec.selector.describe(), "rule removed: what it held was deleted");
                        dropped.push(name);
                    }
                    Err(e) => {
                        tracing::warn!(rule = %name, error = %e, "rule on deleted files not removed")
                    }
                }
            }
        }
        dropped
    }

    pub async fn delete_rule(&self, name: &str) -> NestResult<()> {
        self.vfs
            .data()
            .meta()
            .propose(Command::DeleteRule { name: name.into() })
            .await
            .map(|_| ())
    }

    /// Converge one rule (or all when `name` is None). Returns job ids.
    pub async fn reconcile(
        self: &Arc<Self>,
        name: Option<&str>,
        parallel: usize,
    ) -> NestResult<Vec<u64>> {
        let mut ids = Vec::new();
        for (n, spec, _) in self.rules()? {
            if name.is_some_and(|x| x != n) {
                continue;
            }
            // Reconciling every rule passes over one whose files are gone
            // (it holds nothing); asked for by name, it says why it fails.
            if name.is_none() && matches!(self.rule_manifest(&spec.selector).await, Ok(None)) {
                tracing::info!(rule = %n, "not reconciled: what it names is gone");
                continue;
            }
            ids.push(
                self.replicate(spec.selector.clone(), spec.hosts.clone(), parallel)
                    .await?,
            );
        }
        if ids.is_empty() && name.is_some() {
            return Err(NestError::NotFound);
        }
        Ok(ids)
    }
}

/// `org/name@branch` when a revision was asked for, as job names show it
/// (each branch is its own model in the UI).
fn at_revision(repo: &str, revision: &Option<String>) -> String {
    match revision {
        Some(r) => format!("{repo}@{r}"),
        None => repo.to_string(),
    }
}

trait SpreadOps {
    fn poll_interval(&self) -> Duration {
        Duration::from_secs(1)
    }

    fn start_fetch(
        &self,
        node: NodeId,
        files: Vec<(String, u64)>,
    ) -> impl Future<Output = NestResult<u64>> + Send;

    fn fetch_status(
        &self,
        node: NodeId,
        id: u64,
        cancel: bool,
    ) -> impl Future<Output = NestResult<crate::hfimport::FetchProgress>> + Send;

    fn spawn_settle(
        &self,
        job: Arc<Mutex<ClusterJob>>,
        node: NodeId,
        dir: String,
        landed: Vec<String>,
        to: StoreId,
    ) -> tokio::task::JoinHandle<NestResult<Vec<String>>>;

    fn remove_old(&self, old: &str) -> impl Future<Output = NestResult<String>> + Send;
}

struct PlacerSpreadOps {
    placer: Arc<Placer>,
    hub: String,
    mount_hub: std::path::PathBuf,
    repo: String,
    kind: String,
    sha: String,
}

impl SpreadOps for PlacerSpreadOps {
    async fn start_fetch(&self, node: NodeId, files: Vec<(String, u64)>) -> NestResult<u64> {
        self.placer
            .hf_fetch_on(node, &self.hub, &self.repo, &self.kind, &self.sha, files)
            .await
    }

    async fn fetch_status(
        &self,
        node: NodeId,
        id: u64,
        cancel: bool,
    ) -> NestResult<crate::hfimport::FetchProgress> {
        self.placer.hf_fetch_status(node, id, cancel).await
    }

    fn spawn_settle(
        &self,
        job: Arc<Mutex<ClusterJob>>,
        node: NodeId,
        dir: String,
        landed: Vec<String>,
        to: StoreId,
    ) -> tokio::task::JoinHandle<NestResult<Vec<String>>> {
        let placer = self.placer.clone();
        tokio::spawn(async move { placer.settle_onto(Some(&job), node, &dir, landed, to).await })
    }

    async fn remove_old(&self, old: &str) -> NestResult<String> {
        let target = format!(
            "{}{}@{old}",
            if self.kind.starts_with("dataset") {
                "hf-dataset:"
            } else {
                "hf:"
            },
            self.repo
        );
        // hf answers success when it finds nothing to remove; its
        // count says whether the revision went.
        match crate::hfimport::find_hf() {
            Some(hf) => crate::hfimport::remove(&hf, &self.mount_hub, &[target], false)
                .await
                .and_then(|v| match v["revisions_deleted"].as_u64() {
                    Some(n) if n > 0 => Ok(v["freed"].as_str().unwrap_or("?").to_string()),
                    _ => Err(NestError::Invalid(format!("hf removed nothing: {v}"))),
                }),
            None => Err(NestError::Invalid(
                "hf is not installed on this host".into(),
            )),
        }
    }
}

struct SpreadRun {
    id: u64,
    repo: String,
    sha: String,
    plan_files: Vec<String>,
    snap: std::path::PathBuf,
    snap_ns: String,
    ref_path: Option<std::path::PathBuf>,
    branch: Option<String>,
    previous: Option<(crate::hfimport::Previous, String)>,
    nodes: Vec<NodeId>,
    onto: Vec<Option<StoreId>>,
    in_flight: usize,
    sched: crate::hfimport::Schedule,
    job: Arc<Mutex<ClusterJob>>,
}

async fn maybe_remove_previous<O: SpreadOps>(
    job: &Mutex<ClusterJob>,
    old: &str,
    ops: &O,
) -> String {
    if job.lock().cancelled {
        return format!(
            "the previous revision {old:.7} is still here (cancelled); Tidy hub or `nest hf rm` removes it"
        );
    }
    match ops.remove_old(old).await {
        Ok(freed) => format!("removed the previous revision {old:.7} ({freed} freed)"),
        Err(e) => format!(
            "the previous revision {old:.7} is still here ({e}); Tidy hub or `nest hf rm` removes it"
        ),
    }
}

async fn run_hf_download_spread<O: SpreadOps + Sync>(run: SpreadRun, ops: O) {
    use crate::hfimport::{FetchState, Previous};

    let SpreadRun {
        id,
        repo,
        sha,
        plan_files,
        snap,
        snap_ns,
        ref_path,
        branch,
        previous,
        nodes,
        onto,
        in_flight,
        mut sched,
        job,
    } = run;
    /// A fetch with no new bytes for this long is given up on (before its
    /// first byte, a shorter wait: the host may not reach the Hub at all).
    const STALL: Duration = Duration::from_secs(120);
    const FIRST_BYTE: Duration = Duration::from_secs(90);
    struct Running {
        host: usize,
        id: u64,
        last: crate::hfimport::FetchProgress,
        /// Status polls that failed in a row (the host is gone).
        misses: u32,
        bytes: u64,
        moved: std::time::Instant,
    }
    let mut running: Vec<Running> = Vec::new();
    // Moves onto disks, each one fetch's files (ADR-075).
    let mut moves: Vec<tokio::task::JoinHandle<NestResult<Vec<String>>>> = Vec::new();
    let mut settle_stopped = false;
    let mut settle_failed = false;
    let n = sched.hosts.len();
    let mut done_bytes = vec![0u64; n];
    let mut done_files = vec![0u64; n];
    let in_flight = in_flight.max(1);
    loop {
        if job.lock().cancelled {
            for r in &running {
                let _ = ops.fetch_status(nodes[r.host], r.id, true).await;
                if onto[r.host].is_some()
                    && r.last.files.iter().any(|f| f.state == FetchState::Done)
                {
                    settle_stopped = true;
                }
            }
            break;
        }
        while running.len() < in_flight
            && !job.lock().cancelled
            && let Some((h, files)) = sched.next_batch()
        {
            match ops.start_fetch(nodes[h], files.clone()).await {
                Ok(fid) => running.push(Running {
                    host: h,
                    id: fid,
                    last: crate::hfimport::FetchProgress::new(&files),
                    misses: 0,
                    bytes: 0,
                    moved: std::time::Instant::now(),
                }),
                Err(e) => {
                    let why = e.to_string();
                    for f in files {
                        sched.failed(h, f, &why);
                    }
                }
            }
        }
        if job.lock().cancelled {
            continue;
        }
        if running.is_empty() && sched.is_empty() {
            break;
        }
        tokio::time::sleep(ops.poll_interval()).await;
        if job.lock().cancelled {
            continue;
        }
        let mut still = Vec::new();
        for mut r in running.drain(..) {
            let name = sched.hosts[r.host].name.clone();
            match ops.fetch_status(nodes[r.host], r.id, false).await {
                Ok(p) => {
                    r.last = p;
                    r.misses = 0;
                }
                Err(e) => {
                    r.misses += 1;
                    tracing::warn!(error = %e, host = %name, "hf fetch status");
                    // A minute without an answer: its files go again.
                    if r.misses >= 60 {
                        r.last.finished = true;
                        r.last.error = Some(format!("no answer from {name}"));
                    }
                }
            }
            let b = r.last.done_bytes();
            if b != r.bytes {
                r.bytes = b;
                r.moved = std::time::Instant::now();
            }
            let limit = if r.bytes == 0 { FIRST_BYTE } else { STALL };
            if !r.last.finished && r.moved.elapsed() > limit {
                tracing::warn!(host = %name, secs = limit.as_secs(), "hf fetch stalled");
                let _ = ops.fetch_status(nodes[r.host], r.id, true).await;
                r.last.finished = true;
                r.last.error = Some(format!("no progress for {} s", limit.as_secs()));
            }
            if !r.last.finished {
                still.push(r);
                continue;
            }
            let mut landed = Vec::new();
            for f in &r.last.files {
                if f.state == FetchState::Done {
                    done_bytes[r.host] += f.size;
                    done_files[r.host] += 1;
                    sched.done(r.host);
                    landed.push(f.name.clone());
                } else {
                    let why = if f.error.is_empty() {
                        r.last.error.clone().unwrap_or_else(|| "not fetched".into())
                    } else {
                        f.error.clone()
                    };
                    tracing::warn!(file = %f.name, host = %name, error = %why, "hf fetch failed");
                    sched.failed(r.host, (f.name.clone(), f.size), &why);
                }
            }
            // Onto the place's own store, from wherever the mount put them
            // (ADR-075, ADR-077).
            if let Some(to) = onto[r.host]
                && !landed.is_empty()
            {
                if job.lock().cancelled {
                    settle_stopped = true;
                } else {
                    moves.push(ops.spawn_settle(
                        job.clone(),
                        nodes[r.host],
                        snap_ns.clone(),
                        landed,
                        to,
                    ));
                }
            }
        }
        running = still;
        // Progress per host: finished files plus what is arriving.
        let mut j = job.lock();
        for note in sched.notes.drain(..) {
            tracing::warn!(%repo, "{note}");
            j.notes.push(note);
        }
        for i in 0..n {
            let arriving: u64 = running
                .iter()
                .filter(|r| r.host == i)
                .map(|r| r.last.done_bytes())
                .sum();
            let total = sched.given[i];
            if total == 0 && done_bytes[i] == 0 && !j.hosts.contains_key(&sched.hosts[i].name) {
                continue;
            }
            let p = j.hosts.entry(sched.hosts[i].name.clone()).or_default();
            p.total_bytes = total.max(done_bytes[i] + arriving);
            p.done_bytes = done_bytes[i] + arriving;
            p.done_files = done_files[i];
            p.total_files = sched.given_files[i].max(done_files[i]);
        }
    }
    let mut unmoved = Vec::new();
    for m in moves {
        match m.await {
            Ok(Ok(u)) => unmoved.extend(u),
            Ok(Err(e)) if e == stopped() => settle_stopped = true,
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "settling downloaded files failed");
                settle_failed = true;
            }
            Err(e) => {
                tracing::warn!(error = %e, "settling downloaded files failed");
                settle_failed = true;
            }
        }
    }
    // The branch's ref, once its snapshot exists: written up front, a
    // download that fetched nothing (cancelled, every file failed)
    // left a repo whose ref names a commit it does not have, which hf
    // then ignores and cannot delete.
    // An update moves its branch only once every file of the new
    // commit is there (not cancelled, nothing failed): otherwise the
    // old commit stays named and nothing is replaced (ADR-095).
    let mut update_notes = Vec::new();
    let mut replace_old = None;
    // Why the branch does not name the new commit, if it should.
    let mut unnamed = None;
    if let Some(r) = ref_path {
        let names = plan_files;
        let cancelled = job.lock().cancelled;
        let failed = !sched.failed.is_empty();
        let refs_dir = r
            .ancestors()
            .find(|a| a.ends_with("refs"))
            .map(std::path::Path::to_path_buf);
        let b = branch.unwrap_or_default();
        let res = tokio::task::spawn_blocking(move || {
            let mut notes = Vec::new();
            let mut replace = None;
            if !snap.is_dir() {
                return (notes, replace, None);
            }
            if let Some((u, old)) = &previous {
                let whole = !cancelled
                    && !failed
                    && names.iter().all(|n| std::fs::metadata(snap.join(n)).is_ok());
                if !whole {
                    let why = format!(
                        "refs/{b} still names {old:.7}: the new commit is not whole, so nothing was replaced; run it again to finish"
                    );
                    notes.push(why.clone());
                    return (notes, replace, Some(why));
                }
                // A ref naming a commit with no snapshot (a plain
                // hf download that failed) keeps nothing: hf
                // ignores a repo with such a ref (ADR-076).
                let had = snap.parent().is_some_and(|d| d.join(old).is_dir());
                if !had {
                    notes.push(format!(
                        "refs/{b} named {old:.7}, which has no snapshot here: nothing to keep or remove"
                    ));
                }
                if had
                    && *u == Previous::Keep
                    && let Some(refs) = &refs_dir
                {
                    let k = refs.join(crate::hfimport::keep_ref(&b, old));
                    if let Some(d) = k.parent() {
                        let _ = std::fs::create_dir_all(d);
                    }
                    match std::fs::write(&k, old) {
                        Ok(()) => notes.push(format!(
                            "kept {old:.7} as refs/{}",
                            crate::hfimport::keep_ref(&b, old)
                        )),
                        Err(e) => {
                            let why = format!(
                                "could not keep {old:.7} ({e}); refs/{b} left on it"
                            );
                            notes.push(why.clone());
                            return (notes, replace, Some(why));
                        }
                    }
                }
            }
            if let Some(d) = r.parent() {
                let _ = std::fs::create_dir_all(d);
            }
            if let Err(e) = std::fs::write(&r, &sha) {
                let why = format!("writing refs/{b}: {e}");
                notes.push(why.clone());
                return (notes, replace, Some(why));
            }
            if let (Some((Previous::Replace, old)), Some(refs)) = (&previous, &refs_dir)
                && snap.parent().is_some_and(|d| d.join(old).is_dir())
            {
                // Another ref (a tag, someone's pin) still naming the
                // old commit keeps it: `hf cache rm` would drop that
                // ref too.
                let named = crate::hfimport::refs_naming(refs, old);
                if named.is_empty() {
                    replace = Some(old.clone());
                } else {
                    notes.push(format!(
                        "{old:.7} not removed: refs/{} still names it",
                        named.join(", refs/")
                    ));
                }
            }
            (notes, replace, None)
        })
        .await;
        if let Ok((n, rep, why)) = res {
            update_notes = n;
            replace_old = rep;
            unnamed = why;
        }
    }
    if let Some(old) = replace_old {
        update_notes.push(maybe_remove_previous(&job, &old, &ops).await);
    }
    let mut j = job.lock();
    j.notes.append(&mut update_notes);
    j.notes.append(&mut sched.notes);
    if !unmoved.is_empty() {
        j.notes.push(format!(
            "{} files stayed on their host's primary disk, not the disk picked (e.g. {}); `nest replicate` them there",
            unmoved.len(),
            unmoved[0]
        ));
    }
    if settle_stopped {
        j.notes.push(
            "stopped moving downloaded files onto the picked disk (cancelled); some files may still remain on another disk"
                .into(),
        );
    } else if settle_failed {
        j.notes.push(
            "moving downloaded files onto the picked disk failed partway; some files may still remain on another disk"
                .into(),
        );
    }
    for p in j.hosts.values_mut() {
        p.finished = true;
    }
    let failed = &sched.failed;
    if !failed.is_empty() && j.error.is_none() {
        j.error = Some(format!(
            "{} files failed (e.g. {}); run it again to fetch them",
            failed.len(),
            failed[0]
        ));
    }
    if j.error.is_none() && !j.cancelled {
        j.error = unnamed;
    }
    j.finished = true;
    j.finished_ms = Some(now_ms());
    tracing::info!(job = id, %repo, failed = failed.len(), cancelled = j.cancelled, "hf download finished");
}

#[test]
fn repeated_copy_destinations_keep_each_steps_progress() {
    let mut job = ClusterJob::default();
    let failed = |id| JobProgress {
        total_files: 2,
        done_files: 1,
        total_bytes: 30,
        done_bytes: 10,
        failed: vec![(FileId(id), format!("file {id}"))],
        finished: true,
        ..Default::default()
    };
    // The second step finishes first. Replacing the first step's status
    // must neither lose the second failure nor count partial bytes twice.
    job.copy_parts.push((
        "host".into(),
        JobProgress {
            partial_bytes: 7,
            ..Default::default()
        },
    ));
    job.copy_parts.push(("host".into(), failed(2)));
    let live = job.snapshot();
    assert!(!live.hosts["host"].finished);
    assert_eq!(live.hosts["host"].partial_bytes, 7);
    job.copy_parts[0].1 = failed(1);
    let done = job.snapshot();
    let p = &done.hosts["host"];
    assert!(p.finished);
    assert_eq!((p.total_files, p.done_files), (4, 2));
    assert_eq!((p.total_bytes, p.done_bytes, p.partial_bytes), (60, 20, 0));
    assert_eq!(
        p.failed,
        [(FileId(1), "file 1".into()), (FileId(2), "file 2".into())]
    );

    // A later offload with nothing left to copy keeps earlier results,
    // including work recorded directly on the source host.
    job.plan_host("host".into()).total_files += 1;
    job.copy_parts.push((
        "host".into(),
        JobProgress {
            finished: true,
            ..Default::default()
        },
    ));
    let last = job.snapshot();
    assert!(last.hosts["host"].finished);
    assert_eq!(last.hosts["host"].total_files, 5);
    assert_eq!(last.hosts["host"].failed, p.failed);
}

#[cfg(test)]
mod tests {
    use super::*;

    type Answer<'a> = Option<(u64, &'a [NestError])>;

    /// The words for these answers, in order: the host, how many copies it
    /// says it removed, and why it refused others; None: no answer.
    async fn say(answers: &[(&str, Answer<'_>)]) -> String {
        let mut r = Removed::default();
        for (host, answer) in answers {
            let answer = match answer {
                None => Err(NestError::Unavailable("timed out".into())),
                Some((removed, why)) => Ok(AdminResp::Evicted {
                    removed: *removed,
                    refused: why.iter().map(|e| (FileId(1), e.to_string())).collect(),
                }),
            };
            let _ = r.ask(host, async { answer }).await;
        }
        r.words()
    }

    #[tokio::test]
    async fn a_cancelled_job_says_what_was_removed() {
        const NOTHING: &str = "nothing was removed";
        assert_eq!(say(&[]).await, NOTHING);
        assert_eq!(say(&[("n1", Some((0, &[])))]).await, NOTHING);
        assert_eq!(
            say(&[
                ("n2", Some((3, &[]))),
                ("n1", Some((5, &[]))),
                ("n2", Some((1, &[])))
            ])
            .await,
            "copies removed before it stopped: 5 on n1, 4 on n2"
        );
        assert_eq!(
            say(&[("n1", Some((5, &[]))), ("n2", None)]).await,
            "copies removed before it stopped: 5 on n1, unknown on n2"
        );
    }

    /// The refusals of `MetaNode::call_leader` and `wait_applied` can come
    /// after the commit; those before it cannot.
    #[tokio::test]
    async fn a_refusal_may_have_removed_the_copy_all_the_same() {
        let late = "committed, but this host is still applying the log (it is far behind)";
        for why in ["metadata write outcome unknown", late] {
            let open = [NestError::Unavailable(why.into())];
            assert_eq!(
                say(&[("n1", Some((0, &open)))]).await,
                "copies removed before it stopped: unknown on n1"
            );
            assert_eq!(
                say(&[("n1", Some((2, &open))), ("n1", Some((1, &[])))]).await,
                "copies removed before it stopped: at least 3 on n1"
            );
        }
        let kept = [
            NestError::Busy("last live copy".into()),
            NestError::Unavailable("no readable copy confirmed on n2 ([NodeId(2)])".into()),
        ];
        assert_eq!(
            say(&[("n1", Some((0, &kept)))]).await,
            "nothing was removed"
        );
        assert_eq!(
            say(&[("n1", Some((2, &kept)))]).await,
            "copies removed before it stopped: 2 on n1"
        );
        let mixed = [kept[0].clone(), NestError::Unavailable(late.into())];
        assert_eq!(
            say(&[("n1", Some((2, &mixed)))]).await,
            "copies removed before it stopped: at least 2 on n1"
        );
    }

    #[tokio::test]
    async fn host_job_guard_deregisters_on_drop_panic_and_abort() {
        let job = Arc::new(Mutex::new(ClusterJob::default()));
        {
            let _a = HostJobGuard::register(&job, NodeId(2), 11).unwrap();
            let _b = HostJobGuard::register(&job, NodeId(3), 22).unwrap();
            assert_eq!(job.lock().host_jobs, vec![(NodeId(2), 11), (NodeId(3), 22)]);
            drop(_a);
            assert_eq!(job.lock().host_jobs, vec![(NodeId(3), 22)]);
        }
        assert!(job.lock().host_jobs.is_empty());

        // Panic unwind still deregisters.
        let job_panic = job.clone();
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _g = HostJobGuard::register(&job_panic, NodeId(4), 33).unwrap();
            assert_eq!(job_panic.lock().host_jobs, vec![(NodeId(4), 33)]);
            panic!("simulated panic");
        }));
        assert!(caught.is_err());
        assert!(job.lock().host_jobs.is_empty());

        // Aborted async task still deregisters.
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let job_abort = job.clone();
        let handle = tokio::spawn(async move {
            let _g = HostJobGuard::register(&job_abort, NodeId(5), 44).unwrap();
            let _ = entered_tx.send(());
            std::future::pending::<()>().await;
        });
        entered_rx.await.unwrap();
        assert_eq!(job.lock().host_jobs, vec![(NodeId(5), 44)]);
        handle.abort();
        let _ = handle.await;
        assert!(job.lock().host_jobs.is_empty());

        // Cancelled job refuses registration without modifying host_jobs.
        job.lock().cancelled = true;
        assert_eq!(
            HostJobGuard::register(&job, NodeId(6), 55).err(),
            Some(stopped())
        );
        assert!(job.lock().host_jobs.is_empty());
    }

    type StartHook = Box<dyn Fn(NodeId, &[(String, u64)]) -> NestResult<u64> + Send + Sync>;
    type StatusHook =
        Box<dyn Fn(NodeId, u64, bool) -> NestResult<crate::hfimport::FetchProgress> + Send + Sync>;
    type SettleHook = Box<dyn Fn() -> NestResult<Vec<String>> + Send + Sync>;

    type StartedFetch = (NodeId, Vec<(String, u64)>);
    type SettledBatch = (NodeId, String, Vec<String>, StoreId);

    #[derive(Default)]
    struct FakeSpreadOps {
        next_fid: AtomicU64,
        started: Mutex<Vec<StartedFetch>>,
        cancelled_fetches: Mutex<Vec<(NodeId, u64)>>,
        settled: Mutex<Vec<SettledBatch>>,
        removed_old: Mutex<Vec<String>>,
        on_start: Option<StartHook>,
        on_status: Option<StatusHook>,
        on_settle: Option<SettleHook>,
    }

    impl SpreadOps for Arc<FakeSpreadOps> {
        fn poll_interval(&self) -> Duration {
            Duration::from_millis(5)
        }

        async fn start_fetch(&self, node: NodeId, files: Vec<(String, u64)>) -> NestResult<u64> {
            let fid = if let Some(h) = &self.on_start {
                h(node, &files)
            } else {
                Ok(self.next_fid.fetch_add(1, Ordering::Relaxed) + 1)
            };
            self.started.lock().push((node, files));
            fid
        }

        async fn fetch_status(
            &self,
            node: NodeId,
            id: u64,
            cancel: bool,
        ) -> NestResult<crate::hfimport::FetchProgress> {
            if cancel {
                self.cancelled_fetches.lock().push((node, id));
            }
            if let Some(h) = &self.on_status {
                h(node, id, cancel)
            } else {
                Ok(crate::hfimport::FetchProgress {
                    finished: true,
                    cancelled: cancel,
                    ..Default::default()
                })
            }
        }

        fn spawn_settle(
            &self,
            _job: Arc<Mutex<ClusterJob>>,
            node: NodeId,
            dir: String,
            landed: Vec<String>,
            to: StoreId,
        ) -> tokio::task::JoinHandle<NestResult<Vec<String>>> {
            self.settled.lock().push((node, dir, landed, to));
            let res = if let Some(h) = &self.on_settle {
                h()
            } else {
                Ok(Vec::new())
            };
            tokio::spawn(async move { res })
        }

        async fn remove_old(&self, old: &str) -> NestResult<String> {
            self.removed_old.lock().push(old.to_string());
            Ok("1 GiB".into())
        }
    }

    fn spread_run(
        files: &[(String, u64)],
        assigned: &[Option<usize>],
        onto: Vec<Option<StoreId>>,
        in_flight: usize,
        job: Arc<Mutex<ClusterJob>>,
    ) -> SpreadRun {
        let hosts = (0..onto.len())
            .map(|i| crate::hfimport::FetchHost {
                name: format!("n{}", i + 1),
                room: 1 << 40,
            })
            .collect();
        let nodes = (0..onto.len()).map(|i| NodeId(i as u64 + 1)).collect();
        SpreadRun {
            id: 1,
            repo: "org/model".into(),
            sha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
            plan_files: files.iter().map(|(n, _)| n.clone()).collect(),
            snap: std::path::PathBuf::from("/nonexistent/snap"),
            snap_ns: "/hub/models--org--model/snapshots/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                .into(),
            ref_path: None,
            branch: None,
            previous: None,
            nodes,
            onto,
            in_flight,
            sched: crate::hfimport::Schedule::new(hosts, files, assigned),
            job,
        }
    }

    fn done_progress(files: &[(&str, u64)]) -> crate::hfimport::FetchProgress {
        crate::hfimport::FetchProgress {
            files: files
                .iter()
                .map(|(name, size)| crate::hfimport::FetchFile {
                    name: (*name).into(),
                    size: *size,
                    done: *size,
                    state: crate::hfimport::FetchState::Done,
                    error: String::new(),
                })
                .collect(),
            finished: true,
            cancelled: false,
            error: None,
        }
    }

    #[tokio::test]
    async fn hf_download_spread_cancelled_launches_no_sibling_fetches_or_settle() {
        let big = 100 << 20;
        let files = vec![("a.safetensors".into(), big), ("b.safetensors".into(), big)];
        let assigned = vec![Some(0), Some(1)];
        let onto = vec![Some(NodeId(1).disk_store(1)), Some(NodeId(2).disk_store(1))];

        // Already cancelled before loop start: zero fetches, zero settles.
        let job = Arc::new(Mutex::new(ClusterJob {
            cancelled: true,
            ..Default::default()
        }));
        let ops = Arc::new(FakeSpreadOps::default());
        run_hf_download_spread(
            spread_run(&files, &assigned, onto.clone(), 2, job.clone()),
            ops.clone(),
        )
        .await;
        assert!(ops.started.lock().is_empty());
        assert!(ops.settled.lock().is_empty());
        assert!(ops.removed_old.lock().is_empty());
        assert!(job.lock().finished);

        // Cancelled while launching the first batch: sibling batch must not start,
        // the first batch is cancelled via fetch_status, and settle_onto is never spawned.
        let job = Arc::new(Mutex::new(ClusterJob::default()));
        let job_cancel = job.clone();
        let ops = Arc::new(FakeSpreadOps {
            on_start: Some(Box::new(move |_, _| {
                job_cancel.lock().cancelled = true;
                Ok(42)
            })),
            ..Default::default()
        });
        run_hf_download_spread(
            spread_run(&files, &assigned, onto, 2, job.clone()),
            ops.clone(),
        )
        .await;
        assert_eq!(ops.started.lock().len(), 1);
        assert_eq!(*ops.cancelled_fetches.lock(), vec![(NodeId(1), 42)]);
        assert!(ops.settled.lock().is_empty());
        assert!(ops.removed_old.lock().is_empty());
        let j = job.lock();
        assert!(j.finished && j.cancelled, "{j:?}");
    }

    #[tokio::test]
    async fn hf_download_spread_cancelled_skips_settle_and_records_adr075_note() {
        let big = 100 << 20;
        let files = vec![("a.safetensors".into(), big)];
        let assigned = vec![Some(0)];
        let onto = vec![Some(NodeId(1).disk_store(1))];

        // 1. Cancel flips while fetch_status reports the batch finished:
        //    settle_onto is not spawned, and an ADR-075 note is recorded.
        let job = Arc::new(Mutex::new(ClusterJob::default()));
        let job_cancel = job.clone();
        let ops = Arc::new(FakeSpreadOps {
            on_status: Some(Box::new(move |_, _, cancel| {
                assert!(!cancel);
                job_cancel.lock().cancelled = true;
                Ok(done_progress(&[("a.safetensors", big)]))
            })),
            ..Default::default()
        });
        run_hf_download_spread(
            spread_run(&files, &assigned, onto.clone(), 1, job.clone()),
            ops.clone(),
        )
        .await;
        assert!(ops.settled.lock().is_empty());
        {
            let j = job.lock();
            assert!(
                j.notes
                    .iter()
                    .any(|n| n.contains("cancelled") && n.contains("another disk")),
                "expected ADR-075 cancelled settle note, got {:?}",
                j.notes
            );
            assert!(
                !j.notes.iter().any(|n| n.contains("primary disk")),
                "unexpected unmoved filename note: {:?}",
                j.notes
            );
        }

        // 2. settle_onto was spawned before cancel and aborts with stopped():
        //    an ADR-075 note is recorded and stopped() is not pushed into unmoved.
        let two_files = vec![("a.safetensors".into(), big), ("b.safetensors".into(), big)];
        let two_assigned = vec![Some(0), Some(0)];
        let job = Arc::new(Mutex::new(ClusterJob::default()));
        let job_cancel = job.clone();
        let starts = Arc::new(AtomicU64::new(0));
        let ops = Arc::new(FakeSpreadOps {
            on_start: Some(Box::new(move |_, _| {
                let n = starts.fetch_add(1, Ordering::Relaxed) + 1;
                if n == 2 {
                    job_cancel.lock().cancelled = true;
                }
                Ok(n)
            })),
            on_status: Some(Box::new(move |_, _, cancel| {
                if cancel {
                    Ok(crate::hfimport::FetchProgress {
                        finished: true,
                        cancelled: true,
                        ..Default::default()
                    })
                } else {
                    Ok(done_progress(&[("a.safetensors", big)]))
                }
            })),
            on_settle: Some(Box::new(|| Err(stopped()))),
            ..Default::default()
        });
        run_hf_download_spread(
            spread_run(&two_files, &two_assigned, onto.clone(), 1, job.clone()),
            ops.clone(),
        )
        .await;
        assert_eq!(ops.settled.lock().len(), 1);
        {
            let j = job.lock();
            assert!(
                j.notes
                    .iter()
                    .any(|n| n.contains("cancelled") && n.contains("another disk")),
                "expected ADR-075 cancelled settle note, got {:?}",
                j.notes
            );
            assert!(
                !j.notes.iter().any(|n| n.contains("primary disk")),
                "stopped() must not be pushed into unmoved: {:?}",
                j.notes
            );
        }

        // 3. settle_onto fails partway with a non-cancel error:
        //    ADR-075 failure note is recorded instead of stuffing the error into unmoved.
        let job = Arc::new(Mutex::new(ClusterJob::default()));
        let ops = Arc::new(FakeSpreadOps {
            on_status: Some(Box::new(move |_, _, _| {
                Ok(done_progress(&[("a.safetensors", big)]))
            })),
            on_settle: Some(Box::new(|| Err(NestError::Io("disk offline".into())))),
            ..Default::default()
        });
        run_hf_download_spread(
            spread_run(&files, &assigned, onto, 1, job.clone()),
            ops.clone(),
        )
        .await;
        let j = job.lock();
        assert!(
            j.notes
                .iter()
                .any(|n| n.contains("failed partway") && n.contains("another disk")),
            "expected ADR-075 settle failure note, got {:?}",
            j.notes
        );
        assert!(
            !j.notes.iter().any(|n| n.contains("primary disk")),
            "settle error must not be pushed into unmoved: {:?}",
            j.notes
        );
    }

    #[tokio::test]
    async fn hf_download_spread_cancelled_does_not_replace_old_revision() {
        let dir = tempfile::tempdir().unwrap();
        let repo_dir = dir.path().join("models--org--model");
        let old_sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let new_sha = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let old_snap = repo_dir.join("snapshots").join(old_sha);
        let new_snap = repo_dir.join("snapshots").join(new_sha);
        let refs_dir = repo_dir.join("refs");
        std::fs::create_dir_all(&old_snap).unwrap();
        std::fs::create_dir_all(&new_snap).unwrap();
        std::fs::create_dir_all(&refs_dir).unwrap();
        std::fs::write(new_snap.join("a.safetensors"), b"data").unwrap();
        let ref_path = refs_dir.join("main");
        std::fs::write(&ref_path, old_sha).unwrap();

        // 1. Cancelled before ref update: refs/main stays on old_sha and
        //    hf rm is never invoked.
        let job = Arc::new(Mutex::new(ClusterJob {
            cancelled: true,
            ..Default::default()
        }));
        let ops = Arc::new(FakeSpreadOps::default());
        let mut run = spread_run(
            &[("a.safetensors".into(), 4)],
            &[Some(0)],
            vec![None],
            1,
            job.clone(),
        );
        run.snap = new_snap;
        run.ref_path = Some(ref_path.clone());
        run.branch = Some("main".into());
        run.previous = Some((crate::hfimport::Previous::Replace, old_sha.into()));
        run_hf_download_spread(run, ops.clone()).await;

        assert!(ops.removed_old.lock().is_empty());
        assert_eq!(std::fs::read_to_string(&ref_path).unwrap(), old_sha);
        assert!(
            job.lock()
                .notes
                .iter()
                .any(|n| n.contains("refs/main still names")),
            "{:?}",
            job.lock().notes
        );

        // 2. Cancelled after replace_old was decided (post-ref-update gate):
        //    maybe_remove_previous skips hf rm and records the cancelled note.
        let note = maybe_remove_previous(&job, old_sha, &ops).await;
        assert!(ops.removed_old.lock().is_empty());
        assert!(
            note.contains("is still here (cancelled)"),
            "unexpected note: {note}"
        );

        // 3. Control: when not cancelled, maybe_remove_previous invokes remove_old.
        job.lock().cancelled = false;
        let note = maybe_remove_previous(&job, old_sha, &ops).await;
        assert_eq!(*ops.removed_old.lock(), vec![old_sha.to_string()]);
        assert!(note.contains("removed the previous revision"), "{note}");
    }
}
