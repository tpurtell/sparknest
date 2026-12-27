//! The hub's small files are on every fabric host (ADR-103).
//!
//! A model whose weights are spread over the cluster is of no use without
//! its tokenizer or config, so one host going down must not take the only
//! copy of one. This is a rule built in rather than stored: a size limit
//! in a stored rule would be ignored by an older host, which would then
//! copy whole models everywhere.
//!
//! The leader makes the copies (`auto_small_files`), only onto hosts that
//! answer and have room; planners treat the copies as required by a rule.

use crate::admin::{self, AdminReq, AdminResp};
use crate::placer::{ClusterJob, NodeStatus, Placer, Target, now_ms, room_kept, semver};
use crate::selector::{Entry, Manifest};
use nest_data::vfs::NO_SOURCE;
use nest_meta::query::{self, HeldFile};
use nest_types::{FileId, Generation, NestError, NestResult, NodeId, Setting, StoreId};
use parking_lot::Mutex;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The tree the rule covers: the Hugging Face hub.
pub const HUB: &str = "/hf-home/hub";
/// The rule's name in plans.
pub const RULE: &str = "small files";

/// A pass starts this long after the first change it is for, so a
/// download's files go together. Not a quiet period: a host that writes
/// all the time must not hold the copies up.
const GATHER: Duration = Duration::from_secs(10);
/// A pass runs this often without any change, for what an earlier one had
/// to leave (a full disk, a holder that did not answer).
const SWEEP: Duration = Duration::from_secs(600);
/// Copies per host at once.
const PARALLEL: usize = 8;
/// A file no source could serve is left out of the leader's own passes
/// this long, then twice as long each time, up to `LONGEST_PAUSE`.
const FIRST_PAUSE: Duration = SWEEP;
const LONGEST_PAUSE: Duration = Duration::from_secs(6 * 3600);

fn sql(e: rusqlite::Error) -> NestError {
    NestError::Io(format!("metadata: {e}"))
}

/// A small file that lacks a copy on some fabric host.
#[derive(Clone, Debug, Serialize)]
pub struct ShortFile {
    pub path: String,
    pub size: u64,
    /// Hosts and archive stores holding it.
    pub on: Vec<String>,
    /// Fabric hosts without it.
    pub missing: Vec<String>,
    /// Some holder answers.
    pub reachable: bool,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct SmallFiles {
    /// Files up to this many bytes; 0: the rule is off.
    pub limit_bytes: u64,
    /// The hosts that should hold each file.
    pub hosts: Vec<String>,
    /// Hosts that do not answer.
    pub down: Vec<String>,
    /// Hosts that answer but get no copies now, and why.
    pub passed_over: Vec<(String, String)>,
    pub files: u64,
    /// Files lacking a copy on some fabric host; of those, the ones with
    /// one copy only, and the ones no host that answers holds.
    pub short: u64,
    pub single: u64,
    pub unreachable: u64,
    /// The short files, unreachable ones first, then single copies.
    pub list: Vec<ShortFile>,
}

/// The fabric hosts' small hub files: copies there are not to be removed.
pub(crate) struct Kept {
    files: HashSet<FileId>,
    fabric: HashSet<NodeId>,
}

impl Kept {
    pub fn contains(&self, file: FileId, store: StoreId) -> bool {
        self.files.contains(&file) && store.host().is_some_and(|h| self.fabric.contains(&h))
    }
}

impl Placer {
    /// The rule's size limit in bytes (0: off), read from the metadata as
    /// it is now.
    pub fn small_limit(&self) -> NestResult<u64> {
        let s = Setting::SmallFileMib;
        Ok(query::settings(&self.conn()?)
            .map_err(sql)?
            .into_iter()
            .find(|(k, _)| k == s.name())
            .map_or(s.default_value(), |(_, v)| v)
            << 20)
    }

    /// The files the rule covers, with where their copies are.
    /// Goes over the whole hub: only from a blocking thread.
    pub(crate) fn small_held(&self) -> NestResult<Vec<HeldFile>> {
        held_in(&self.conn()?, self.small_limit()?)
    }

    pub(crate) fn fabric_hosts(&self) -> NestResult<HashSet<NodeId>> {
        Ok(self
            .nodes()?
            .into_iter()
            .filter(|h| !h.offgrid)
            .map(|h| h.node)
            .collect())
    }

    pub(crate) async fn small_kept(&self) -> NestResult<Kept> {
        let (limit, fabric) = (self.small_limit()?, self.fabric_hosts()?);
        let files = self
            .vfs()
            .data()
            .walk(move |c| Ok(held_in(c, limit)?.into_iter().map(|f| f.file).collect()))
            .await?;
        Ok(Kept { files, fabric })
    }

    /// The hosts a live copy can be read through: its host, or an
    /// archive's gateways.
    fn servers(&self) -> NestResult<impl Fn(StoreId) -> Vec<NodeId> + use<>> {
        let gateways: HashMap<StoreId, Vec<NodeId>> = self
            .archive_stores()?
            .into_iter()
            .map(|(id, _, cfg)| (id, cfg.gateways))
            .collect();
        Ok(move |s: StoreId| match s.host() {
            Some(h) => vec![h],
            None => gateways.get(&s).cloned().unwrap_or_default(),
        })
    }

    /// Which small files lack copies, the worst first; at most `most`
    /// listed (0: all).
    pub async fn small_files(self: &Arc<Self>, most: usize) -> NestResult<SmallFiles> {
        let status = self.status().await?;
        let me = self.clone();
        blocking(move || me.small_report(&status, most)).await
    }

    fn small_report(&self, status: &[NodeStatus], most: usize) -> NestResult<SmallFiles> {
        let up: HashSet<NodeId> = answering(status).map(|s| s.node).collect();
        let fabric: Vec<&NodeStatus> = status.iter().filter(|s| !s.offgrid).collect();
        let host: HashMap<NodeId, &str> =
            status.iter().map(|s| (s.node, s.name.as_str())).collect();
        let archive: HashMap<StoreId, String> = self
            .archive_stores()?
            .into_iter()
            .map(|(id, name, _)| (id, name))
            .collect();
        let servers = self.servers()?;
        let held = self.small_held()?;
        let mut out = SmallFiles {
            limit_bytes: self.small_limit()?,
            hosts: fabric.iter().map(|s| s.name.clone()).collect(),
            down: status
                .iter()
                .filter(|s| s.info.is_none())
                .map(|s| s.name.clone())
                .collect(),
            files: held.len() as u64,
            ..Default::default()
        };
        let mut short: Vec<(bool, usize, HeldFile)> = Vec::new();
        for f in held {
            let on: HashSet<NodeId> = f.stores.iter().filter_map(|s| s.host()).collect();
            if fabric.iter().all(|s| on.contains(&s.node)) {
                continue;
            }
            let reachable = f
                .stores
                .iter()
                .any(|s| servers(*s).iter().any(|n| up.contains(n)));
            let copies = f.stores.len();
            out.short += 1;
            out.single += u64::from(copies == 1);
            out.unreachable += u64::from(!reachable);
            short.push((reachable, copies, f));
        }
        let work = self.small_work(status, short.iter().map(|(_, _, f)| f))?;
        out.passed_over = work.passed_over;
        short.sort_by_key(|(r, n, f)| (*r, *n, f.file));
        if most > 0 {
            short.truncate(most);
        }
        let c = self.conn()?;
        for (reachable, _, f) in short {
            let mut on: Vec<String> = f
                .stores
                .iter()
                .map(|s| match s.host() {
                    Some(h) => host.get(&h).map_or(format!("node{h}"), |n| n.to_string()),
                    None => archive
                        .get(s)
                        .cloned()
                        .unwrap_or_else(|| format!("store {s}")),
                })
                .collect();
            on.sort();
            on.dedup();
            out.list.push(ShortFile {
                path: query::path_of(&c, f.file)
                    .map_err(sql)?
                    .map_or_else(String::new, |p| String::from_utf8_lossy(&p).into_owned()),
                size: f.size,
                missing: fabric
                    .iter()
                    .filter(|s| !f.stores.iter().any(|x| x.host() == Some(s.node)))
                    .map(|s| s.name.clone())
                    .collect(),
                on,
                reachable,
            });
        }
        Ok(out)
    }

    /// The copies that can be made now: for each fabric host that answers,
    /// the files it lacks and some other host that answers can give it.
    fn small_work<'a>(
        &self,
        status: &[NodeStatus],
        files: impl Iterator<Item = &'a HeldFile>,
    ) -> NestResult<Work> {
        let up: HashSet<NodeId> = answering(status).map(|s| s.node).collect();
        let servers = self.servers()?;
        let mut work: Vec<(&NodeStatus, Vec<Entry>)> = answering(status)
            .filter(|s| !s.offgrid)
            .map(|s| (s, Vec::new()))
            .collect();
        for f in files {
            let from: HashSet<NodeId> = f.stores.iter().flat_map(|s| servers(*s)).collect();
            if !from.iter().any(|n| up.contains(n)) {
                continue;
            }
            for (s, lacks) in &mut work {
                if !f.stores.iter().any(|x| x.host() == Some(s.node)) {
                    lacks.push(Entry {
                        file: f.file,
                        generation: f.generation,
                        size: f.size,
                        stable: true,
                        path: String::new(),
                    });
                }
            }
        }
        let mut out = Work::default();
        for (s, entries) in work {
            let (Some(i), false) = (&s.info, entries.is_empty()) else {
                continue;
            };
            let need: u64 = entries.iter().map(|e| e.size).sum();
            if let Some(why) = passes_over(&i.version, i.free_bytes, i.total_bytes, need) {
                out.passed_over.push((s.name.clone(), why));
            } else {
                out.copies.push((
                    Target {
                        name: s.name.clone(),
                        store: s.node.live_store(),
                        node: s.node,
                    },
                    Manifest {
                        entries,
                        dangling: Vec::new(),
                    },
                ));
            }
        }
        Ok(out)
    }

    /// Make every copy that can be made now, as part of `job`. Returns the
    /// copies that failed, and why. With `all`, also of files that failed
    /// a while ago.
    async fn fill_small(
        self: &Arc<Self>,
        job: &Mutex<ClusterJob>,
        all: bool,
    ) -> NestResult<Vec<String>> {
        let _one = self.small_pass.lock().await;
        let status = self.status().await?;
        let up: Vec<(NodeId, String)> = answering(&status)
            .map(|s| (s.node, s.name.clone()))
            .collect();
        let me = self.clone();
        let (held, work) = blocking(move || {
            let mut held = me.small_held()?;
            let mut failures = me.small_failed.lock();
            failures.keep(&held);
            if !all {
                let now = Instant::now();
                held.retain(|f| failures.due(f, now));
            }
            drop(failures);
            let work = me.small_work(&status, held.iter())?;
            Ok((held, work))
        })
        .await?;
        if work.copies.is_empty() {
            return Ok(Vec::new());
        }
        // Each host's part runs to its end, whatever becomes of another's.
        let copies = futures::future::join_all(work.copies.into_iter().map(|(t, m)| async {
            match self.run_replicate(job, m, vec![t], PARALLEL).await {
                Ok(failed) => failed,
                Err(e) => vec![e.to_string()],
            }
        }));
        tokio::select! {
            r = copies => {
                // Not those that failed for trouble at the host they were for.
                let failed: HashSet<FileId> = job
                    .lock()
                    .copy_parts
                    .iter()
                    .flat_map(|(_, p)| &p.failed)
                    .filter(|(_, why)| why.starts_with(NO_SOURCE))
                    .map(|(f, _)| *f)
                    .collect();
                let mut failures = self.small_failed.lock();
                for f in held.iter().filter(|f| failed.contains(&f.file)) {
                    failures.note(f, Instant::now());
                }
                Ok(r.into_iter().flatten().collect())
            }
            // A replication waits for its target to come back, and each
            // file two minutes for its source: end the pass instead. The
            // next one plans without that host.
            name = self.first_gone(&up) => {
                let parts = job.lock().host_jobs.clone();
                self.cancel_parts(parts).await;
                Err(NestError::Unavailable(format!(
                    "{name} stopped answering; the copies not made yet wait for the next pass"
                )))
            }
        }
    }

    /// Returns once one of `hosts` has missed three checks in a row.
    async fn first_gone(&self, hosts: &[(NodeId, String)]) -> String {
        let mut missed = vec![0; hosts.len()];
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let r = futures::future::join_all(hosts.iter().map(|(n, _)| {
                admin::call(self.rpc(), *n, &AdminReq::Info, Duration::from_secs(3))
            }))
            .await;
            for (i, r) in r.into_iter().enumerate() {
                missed[i] = match r {
                    Ok(AdminResp::Info(_)) => 0,
                    _ => missed[i] + 1,
                };
                if missed[i] == 3 {
                    return hosts[i].1.clone();
                }
            }
        }
    }

    /// Make the missing copies now, as a job.
    pub fn repair_small_files(self: &Arc<Self>) -> u64 {
        let (id, job) = self.new_job("replicate small files".into());
        let me = self.clone();
        tokio::spawn(async move {
            let r = me.fill_small(&job, true).await;
            let r = r.and_then(|failed| crate::placer::ended(&failed));
            let mut j = job.lock();
            j.finished = true;
            j.finished_ms = Some(now_ms());
            j.error = r.err().map(|e| e.to_string());
        });
        id
    }

    /// Of `m`'s settled files, those no host that answers holds, with the
    /// names of their holders. Asks the hosts only if some file is neither
    /// here nor on a host this one is connected to.
    pub async fn unreachable(&self, m: &Arc<Manifest>) -> NestResult<Vec<(String, Vec<String>)>> {
        let me = self.vfs().data().id();
        let servers = self.servers()?;
        let near: HashSet<NodeId> = self
            .nodes()?
            .into_iter()
            .map(|h| h.node)
            .filter(|n| *n == me || self.rpc().connected(*n))
            .collect();
        let m = m.clone();
        let away = self
            .vfs()
            .data()
            .walk(move |c| {
                let mut away: Vec<(String, HashSet<NodeId>)> = Vec::new();
                for e in m.entries.iter().filter(|e| e.stable && e.size > 0) {
                    let on: HashSet<NodeId> = query::replicas(c, e.file)
                        .map_err(sql)?
                        .into_iter()
                        .filter(|r| {
                            r.generation == e.generation
                                && r.state == nest_types::ReplicaState::Live
                        })
                        .flat_map(|r| servers(r.store))
                        .collect();
                    if on.is_disjoint(&near) {
                        away.push((e.path.clone(), on));
                    }
                }
                Ok(away)
            })
            .await?;
        if away.is_empty() {
            return Ok(Vec::new());
        }
        let status = self.status().await?;
        let up: HashSet<NodeId> = answering(&status).map(|s| s.node).collect();
        Ok(away
            .into_iter()
            .filter(|(_, on)| on.is_disjoint(&up))
            .map(|(path, on)| {
                let names = status
                    .iter()
                    .filter(|s| on.contains(&s.node))
                    .map(|s| s.name.clone())
                    .collect();
                (path, names)
            })
            .collect())
    }
}

/// Files no source could serve, such as those whose only listed copy is
/// not there: when the leader tries each again. A file that is rewritten
/// or gets another holder starts afresh.
#[derive(Default)]
pub(crate) struct Failures(HashMap<FileId, Failure>);

struct Failure {
    generation: Generation,
    stores: Vec<StoreId>,
    pause: Duration,
    until: Instant,
}

impl Failure {
    fn is_for(&self, f: &HeldFile) -> bool {
        self.generation == f.generation && self.stores == f.stores
    }
}

impl Failures {
    fn note(&mut self, f: &HeldFile, now: Instant) {
        let pause = match self.0.get(&f.file) {
            Some(x) if x.is_for(f) => (x.pause * 2).min(LONGEST_PAUSE),
            _ => FIRST_PAUSE,
        };
        self.0.insert(
            f.file,
            Failure {
                generation: f.generation,
                stores: f.stores.clone(),
                pause,
                until: now + pause,
            },
        );
    }

    fn due(&self, f: &HeldFile, now: Instant) -> bool {
        self.0
            .get(&f.file)
            .is_none_or(|x| !x.is_for(f) || now >= x.until)
    }

    /// Forget all but the files `held` as they are now.
    fn keep(&mut self, held: &[HeldFile]) {
        if self.0.is_empty() {
            return;
        }
        let held: HashMap<FileId, &HeldFile> = held.iter().map(|f| (f.file, f)).collect();
        self.0
            .retain(|f, x| held.get(f).is_some_and(|h| x.is_for(h)));
    }
}

/// Why a file was not copied, as its job reports it. A path can be any
/// text, so it starts with `NO_SOURCE` only if that is the reason.
pub(crate) fn why_failed(path: &str, e: &NestError) -> String {
    match e {
        NestError::Unavailable(why) if nest_data::vfs::no_source(e) => format!("{why}: {path}"),
        _ => format!("{path}: {e}"),
    }
}

#[derive(Default)]
struct Work {
    copies: Vec<(Target, Manifest)>,
    passed_over: Vec<(String, String)>,
}

/// Why a host that answers gets no copies now, if so.
fn passes_over(version: &str, free: u64, total: u64, need: u64) -> Option<String> {
    // An older host commits copies one by one: tens of thousands of log
    // entries at once. It gets its copies once upgraded.
    if semver(version) < semver(env!("CARGO_PKG_VERSION")) {
        return Some(format!("still runs {version}"));
    }
    (free < need + room_kept(total))
        .then(|| format!("nearly full ({} free)", crate::plan::human(free)))
}

fn answering(status: &[NodeStatus]) -> impl Iterator<Item = &NodeStatus> {
    status
        .iter()
        .filter(|s| s.info.as_ref().is_some_and(|i| i.serving))
}

/// The files of up to `limit` bytes in the hub, with where their copies are.
fn held_in(c: &rusqlite::Connection, limit: u64) -> NestResult<Vec<HeldFile>> {
    match query::resolve(c, HUB.as_bytes()).map_err(sql)? {
        Some(hub) if limit > 0 => query::small_files(c, hub, limit).map_err(sql),
        _ => Ok(Vec::new()),
    }
}

/// Run `f`, which computes for long but waits for nothing, on a blocking
/// thread, for the reason given at `DataNode::walk`. Never `block_on` in it:
/// what it waits for may need a blocking thread itself, and with all of them
/// taken neither would end.
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> NestResult<T> + Send + 'static,
) -> NestResult<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| NestError::Io(e.to_string()))?
}

/// On the leader: after changes, and now and then, make the copies that
/// are missing. Not a job people see, or a busy hub would push theirs out
/// of the list; one log line for a pass that copied something.
pub(crate) async fn auto_small_files(p: std::sync::Weak<Placer>) {
    loop {
        let Some(dirty) = p.upgrade().map(|p| p.small_dirty.clone()) else {
            return;
        };
        let _ = tokio::time::timeout(SWEEP, dirty.notified()).await;
        tokio::time::sleep(GATHER).await;
        let Some(p) = p.upgrade() else { return };
        if p.vfs().data().meta().leader() != Some(p.vfs().data().id()) {
            continue;
        }
        let job = Mutex::new(ClusterJob::default());
        let r = p.fill_small(&job, false).await;
        let (made, hosts) = {
            let j = job.lock();
            let made: u64 = j.copy_parts.iter().map(|(_, p)| p.done_files).sum();
            (made, j.copy_parts.len())
        };
        match r {
            Ok(failed) if failed.is_empty() && made == 0 => {}
            Ok(failed) => tracing::info!(
                copies = made,
                hosts,
                failed = failed.len(),
                first = failed.first().map_or("", |s| s.as_str()),
                "small files copied to every fabric host that lacked them"
            ),
            Err(e) => {
                tracing::warn!(copies = made, error = %e, "copying small files stopped");
                dirty.notify_one();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_that_fails_waits_longer_each_time_until_it_changes() {
        let t = Instant::now();
        let mut f = HeldFile {
            file: FileId(7),
            generation: Generation(1),
            size: 5,
            stores: vec![StoreId(2)],
        };
        let mut x = Failures::default();
        assert!(x.due(&f, t));
        x.note(&f, t);
        assert!(!x.due(&f, t + FIRST_PAUSE / 2));
        assert!(x.due(&f, t + FIRST_PAUSE));
        x.note(&f, t);
        assert!(!x.due(&f, t + FIRST_PAUSE));
        assert!(x.due(&f, t + FIRST_PAUSE * 2));
        for _ in 0..20 {
            x.note(&f, t);
        }
        assert!(x.due(&f, t + LONGEST_PAUSE));
        // Another holder, or another content: at once, and from the start.
        f.stores.push(StoreId(3));
        assert!(x.due(&f, t));
        x.note(&f, t);
        assert!(x.due(&f, t + FIRST_PAUSE));
        x.keep(std::slice::from_ref(&f));
        assert_eq!(x.0.len(), 1);
        f.generation = Generation(2);
        assert!(x.due(&f, t));
        x.keep(&[f]);
        assert!(x.0.is_empty());
    }

    #[test]
    fn only_the_reason_puts_a_file_on_hold_never_its_name() {
        let named = format!("/hub/{NO_SOURCE} (x)");
        let lost = NestError::Unavailable(format!("{NO_SOURCE} (n2: gone)"));
        assert!(why_failed("/hub/a", &lost).starts_with(NO_SOURCE));
        assert!(why_failed(&named, &lost).ends_with(&named));
        assert!(!why_failed(&named, &NestError::NoSpace).starts_with(NO_SOURCE));
        let down = NestError::Unavailable("n3 is off".into());
        assert!(!why_failed(&named, &down).starts_with(NO_SOURCE));
    }

    #[test]
    fn older_and_nearly_full_hosts_get_no_copies() {
        let new = env!("CARGO_PKG_VERSION");
        let (tib, gib) = (1u64 << 40, 1u64 << 30);
        assert_eq!(passes_over(new, tib, 4 * tib, 20 * gib), None);
        assert!(passes_over("0.10.0", tib, 4 * tib, gib).is_some());
        // 5% of the disk stays free, and 64 GiB on a small one.
        assert!(passes_over(new, 210 * gib, 4 * tib, 20 * gib).is_some());
        assert!(passes_over(new, 70 * gib, tib / 2, 10 * gib).is_some());
        assert_eq!(passes_over(new, 80 * gib, tib / 2, 10 * gib), None);
    }
}
