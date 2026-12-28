//! Before Raft starts: versions, crashes and re-founding (ADR-026).
//!
//! Every daemon serves HELLO from the moment it binds, saying which build
//! and Raft format it runs, whether it is still recovering or running, and
//! which *incarnation* of the cluster its metadata belongs to (the re-found
//! it descends from). A host decides how to start:
//!
//! - **Normal**: its Raft state is in this build's format and it did not
//!   crash (or it crashed but a healthy cluster is running: it rejoins and
//!   fscks after catching up);
//! - **Join**: a live cluster runs a different incarnation or this host's
//!   Raft state is in an older format: it sets its Raft state aside and
//!   joins empty (the leader sends a snapshot);
//! - **Refound**: no live cluster, and a majority of members are here
//!   recovering (a full outage, or everyone upgraded): the most advanced
//!   metadata among them (of the latest re-found, then the furthest
//!   applied, ADR-113) seeds a new Raft group.
//!
//! Plans are agreed in two steps so differing views cannot produce two
//! groups: the coordinator (lowest id it sees recovering) proposes, every
//! host accepts at most one plan, and the coordinator commits only once a
//! majority of members accepted. Hosts that do not answer HELLO (an older
//! build still running Raft, or down) never count, so an accidental upgrade
//! of a minority waits instead of taking the cluster.
//!
//! A daemon may end at any point of this and start again (ADR-111). Every
//! host writes the plan down before it changes anything, and first finishes
//! an install it had begun. The seed host then carries on with the plan; the
//! others take part again in the plan their peers are carrying out, or join
//! the cluster once that runs. A plan names the incarnation its seed
//! descends from: on a host of a later one it is outdated.

use crate::config::Config;
use crate::runstate::RunState;
use anyhow::Context;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use nest_raft::MetaNode;
use nest_raft::log_store::{Found, LogStore};
use nest_rpc::{Handler, Rpc, service};
use nest_types::NodeId;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

const SEED_CHUNK: u64 = 4 << 20;
const ACCEPT_TTL: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Recovering {
        dirty: bool,
        /// Raft format of the state on disk (`None`: no Raft state).
        disk_format: Option<u32>,
        /// Applied (term, index) of the metadata on disk.
        applied: Option<(u64, u64)>,
    },
    Running {
        leader: Option<u64>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub id: String,
    pub coordinator: u64,
    /// Whose metadata seeds the new group (it also founds the group).
    pub seed: u64,
    pub participants: Vec<u64>,
}

/// An incarnation without the one it descends from.
fn own(incarnation: Option<&str>) -> &str {
    let id = incarnation.unwrap_or_default();
    id.split_once('-').map_or(id, |(own, _)| own)
}

impl Plan {
    /// An id for a plan whose seed is of incarnation `parent`. It names that
    /// one, as the fields of a plan are fixed by 0.10.3 (postcard).
    fn new_id(parent: Option<&str>) -> String {
        format!("{:016x}-{}", rand::random::<u64>(), own(parent))
    }

    /// Whether metadata of `incarnation` is what this plan starts from or
    /// leads to. Not known of a plan 0.10.3 made: then only the latter.
    fn fits(&self, incarnation: Option<&str>) -> bool {
        let parent = self.id.split_once('-').map(|(_, parent)| parent);
        incarnation == Some(&self.id) || parent == Some(own(incarnation))
    }

    /// Whether the others have gone on without this plan: one has metadata
    /// of another incarnation, and none is at the plan any more.
    fn outdated(&self, infos: &BTreeMap<u64, Info>) -> bool {
        let at_it = |i: &Info| {
            i.incarnation.as_ref() == Some(&self.id)
                || matches!(i.phase, Phase::Recovering { .. })
                    && i.accepted.as_ref().is_some_and(|p| p.id == self.id)
        };
        let later = |i: &Info| i.incarnation.is_some() && !self.fits(i.incarnation.as_deref());
        self.id.contains('-') && infos.values().any(later) && !infos.values().any(at_it)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SeedInfo {
    pub plan: String,
    pub sha256: String,
    pub len: u64,
}

/// Rejoin capability and Raft frontier reported in `HELLO Info` (#1433).
/// Appended last so 0.10.3, 0.11.0, and pre-#1433 0.11.x builds skip it;
/// absence decodes to [`RejoinState::Unknown`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RejoinState {
    /// Pre-#1433 build that does not report rejoin state. Treated fail-closed
    /// for leaderless rejoin (never counted toward running or recovering
    /// rejoin quorum).
    Unknown,
    /// Running or recovering node that is not eligible for leaderless voter
    /// rejoin (e.g. wiped/uninitialized running node, learner, founding
    /// 1-voter seed, participant waiting on a dead seed, non-intact disk, or
    /// committed/accepted re-found plan).
    Ineligible,
    /// Initialized running Raft voter with log frontier `(term, index)` =
    /// `max(last_applied, local_committed, last_log_id)`.
    RunningVoter(u64, u64),
    /// Uncommitted intact recovering voter ready to rejoin its incarnation,
    /// with local effective log `(term, index)` = `max(raft_log, applied)`.
    RecoveringVoter(u64, u64),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Info {
    pub version: String,
    pub raft_format: u32,
    pub phase: Phase,
    pub incarnation: Option<String>,
    pub accepted: Option<Plan>,
    pub committed: bool,
    pub seed: Option<SeedInfo>,
    /// How often the cluster was re-founded up to the metadata on disk, at
    /// least. `None`: a host on 0.10.3, whose answer ends before this field,
    /// or one that runs. Stays before newer trailing fields so 0.10.3 and
    /// 0.11.0 can skip what follows.
    #[serde(deserialize_with = "none_if_absent")]
    pub refounds: Option<u64>,
    /// Whether this build carries non-voting members across a re-found
    /// (ADR-118). `false`: a host on 0.10.3 or 0.11.0, whose answer ends
    /// before this field. Stays before newer trailing fields so older builds
    /// can skip what follows.
    #[serde(deserialize_with = "false_if_absent")]
    pub carries_learners: bool,
    /// Rejoin eligibility and Raft frontier (#1433). `Unknown` on pre-#1433
    /// builds. Stays last so older builds can skip it.
    #[serde(deserialize_with = "unknown_if_absent")]
    pub rejoin_state: RejoinState,
}

fn none_if_absent<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
    Ok(Option::deserialize(d).unwrap_or(None))
}

fn false_if_absent<'de, D: serde::Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    Ok(bool::deserialize(d).unwrap_or(false))
}

fn unknown_if_absent<'de, D: serde::Deserializer<'de>>(d: D) -> Result<RejoinState, D::Error> {
    Ok(RejoinState::deserialize(d).unwrap_or(RejoinState::Unknown))
}

#[derive(Serialize, Deserialize)]
enum HelloReq {
    Info,
    Propose(Plan),
    Commit(String),
    SeedChunk { plan: String, offset: u64 },
    Leads(Option<String>),
}

#[derive(Serialize, Deserialize)]
enum HelloResp {
    Info(Box<Info>),
    Ok,
    Refused(String),
    Chunk(Vec<u8>),
}

struct State {
    phase: Phase,
    incarnation: Option<String>,
    refounds: Option<u64>,
    accepted: Option<(Plan, Instant)>,
    committed: bool,
    /// The seed to hand out, open: its file goes once the plan is done.
    seed: Option<(SeedInfo, Arc<std::fs::File>)>,
    /// Whether this host takes part in agreeing on a plan.
    open: bool,
    /// Local effective `(term, index)` when this recovering host is an intact
    /// configured voter eligible for leaderless rejoin (#1433).
    intact_rejoin_log: Option<(u64, u64)>,
    meta: Option<Arc<MetaNode>>,
}

/// The HELLO service and this host's recovery state.
#[derive(Clone)]
pub struct Hello {
    st: Arc<Mutex<State>>,
}

impl Hello {
    /// `mine`: the plan this seed host was carrying out when it ended. The
    /// others must hear of it with the first answer, or they could agree on
    /// another one.
    pub fn register(
        rpc: &Rpc,
        phase: Phase,
        incarnation: Option<String>,
        refounds: u64,
        mine: Option<&Plan>,
    ) -> Hello {
        let h = Hello {
            st: Arc::new(Mutex::new(State {
                phase,
                incarnation,
                refounds: Some(refounds),
                accepted: mine.map(|p| (p.clone(), Instant::now())),
                committed: mine.is_some(),
                seed: None,
                open: false,
                intact_rejoin_log: None,
                meta: None,
            })),
        };
        rpc.register(service::HELLO, Arc::new(h.clone()));
        h
    }

    /// Give up the plan this host was carrying out: it is free for another.
    fn abandon(&self) {
        let mut st = self.st.lock();
        st.accepted = None;
        st.committed = false;
    }

    /// Take part again in `plan`, which the others have committed.
    fn adopt(&self, plan: &Plan) {
        let mut st = self.st.lock();
        st.accepted = Some((plan.clone(), Instant::now()));
        st.committed = true;
        st.intact_rejoin_log = None;
    }

    /// Enter the recovery loop: accept re-found proposals and, when this host
    /// is an intact uncommitted voter, advertise `RejoinState::RecoveringVoter`.
    fn open_recovery(&self, intact_rejoin_log: Option<(u64, u64)>) {
        let mut st = self.st.lock();
        st.open = true;
        st.intact_rejoin_log = intact_rejoin_log;
    }

    /// Atomically leave re-found plan participation for normal Raft startup in
    /// the existing incarnation, provided no plan has been committed or
    /// accepted (within `ACCEPT_TTL`). Enforces single-lock mutual exclusion so
    /// a voter can never double-vote in both a re-found plan and the old
    /// incarnation (#1433).
    fn try_leave_for_normal(&self) -> bool {
        let mut st = self.st.lock();
        let stale = st
            .accepted
            .as_ref()
            .is_some_and(|(_, at)| !st.committed && at.elapsed() > ACCEPT_TTL);
        if stale {
            st.accepted = None;
        }
        if st.committed || st.accepted.is_some() {
            return false;
        }
        st.open = false;
        st.intact_rejoin_log = None;
        true
    }

    /// Close plan participation once a confirmed live cluster (with a majority
    /// of voters without this host) is running.
    fn close_for_live(&self) {
        let mut st = self.st.lock();
        st.open = false;
        st.intact_rejoin_log = None;
        st.accepted = None;
        st.committed = false;
    }

    /// Raft is up: report the leader from now on.
    pub fn running(&self, meta: Arc<MetaNode>, incarnation: Option<String>) {
        let mut st = self.st.lock();
        st.meta = Some(meta);
        st.incarnation = incarnation;
        st.refounds = None;
        st.open = false;
        st.intact_rejoin_log = None;
        st.phase = Phase::Running { leader: None };
    }

    fn info(&self) -> Info {
        let st = self.st.lock();
        let (phase, rejoin_state) = match (&st.phase, &st.meta) {
            (Phase::Running { .. }, Some(m)) => (
                Phase::Running {
                    leader: m.leader().map(|l| l.0),
                },
                match m.voter_frontier() {
                    Some((term, index)) => RejoinState::RunningVoter(term, index),
                    None => RejoinState::Ineligible,
                },
            ),
            (p, _) => {
                let free = st.open
                    && !st.committed
                    && st
                        .accepted
                        .as_ref()
                        .is_none_or(|(_, at)| at.elapsed() > ACCEPT_TTL);
                let rs = match (free, st.intact_rejoin_log) {
                    (true, Some((term, index))) => RejoinState::RecoveringVoter(term, index),
                    _ => RejoinState::Ineligible,
                };
                (p.clone(), rs)
            }
        };
        Info {
            version: env!("CARGO_PKG_VERSION").to_string(),
            raft_format: nest_raft::RAFT_FORMAT,
            phase,
            incarnation: st.incarnation.clone(),
            accepted: st.accepted.as_ref().map(|(p, _)| p.clone()),
            committed: st.committed,
            seed: st.seed.as_ref().map(|(s, _)| s.clone()),
            refounds: st.refounds,
            carries_learners: true,
            rejoin_state,
        }
    }
}

impl Handler for Hello {
    fn call(&self, _peer: NodeId, body: Bytes) -> BoxFuture<'static, Result<Bytes, String>> {
        let me = self.clone();
        async move {
            let req: HelloReq = nest_rpc::decode(&body).map_err(|e| e.to_string())?;
            let resp = match req {
                HelloReq::Info => HelloResp::Info(Box::new(me.info())),
                HelloReq::Leads(expected) => {
                    let meta = me.st.lock().meta.clone();
                    if let Some(m) = meta
                        && m.incarnation() == expected
                        && m.leads_now().await
                    {
                        HelloResp::Ok
                    } else {
                        HelloResp::Refused("no live leader of that incarnation".into())
                    }
                }
                HelloReq::Propose(plan) => {
                    let mut st = me.st.lock();
                    let stale = st
                        .accepted
                        .as_ref()
                        .is_some_and(|(_, at)| !st.committed && at.elapsed() > ACCEPT_TTL);
                    if stale {
                        st.accepted = None;
                    }
                    match &st.accepted {
                        _ if !st.open || !matches!(st.phase, Phase::Recovering { .. }) => {
                            HelloResp::Refused("already running".into())
                        }
                        Some((p, _)) if p.id != plan.id => {
                            HelloResp::Refused(format!("accepted plan {}", p.id))
                        }
                        _ => {
                            st.accepted = Some((plan, Instant::now()));
                            HelloResp::Ok
                        }
                    }
                }
                HelloReq::Commit(id) => {
                    let mut st = me.st.lock();
                    if st.accepted.as_ref().is_some_and(|(p, _)| p.id == id) {
                        st.committed = true;
                        HelloResp::Ok
                    } else {
                        HelloResp::Refused("not accepted".into())
                    }
                }
                HelloReq::SeedChunk { plan, offset } => {
                    let file = me
                        .st
                        .lock()
                        .seed
                        .as_ref()
                        .filter(|(s, _)| s.plan == plan)
                        .map(|(_, f)| f.clone());
                    match file {
                        None => HelloResp::Refused("no seed for that plan".into()),
                        Some(f) => match read_chunk(f, offset).await {
                            Ok(b) => HelloResp::Chunk(b),
                            Err(e) => HelloResp::Refused(e.to_string()),
                        },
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

async fn read_chunk(f: Arc<std::fs::File>, offset: u64) -> std::io::Result<Vec<u8>> {
    tokio::task::spawn_blocking(move || {
        use std::os::unix::fs::FileExt;
        let len = f.metadata()?.len();
        let n = len.saturating_sub(offset).min(SEED_CHUNK) as usize;
        let mut buf = vec![0u8; n];
        f.read_exact_at(&mut buf, offset)?;
        Ok(buf)
    })
    .await
    .map_err(std::io::Error::other)?
}

/// Bind ordinary requests on both directions of each socket to the
/// incarnation that Raft starts with. Recovering is transient: its greeting
/// can still name the previous group, even when that is the one we expect.
pub(crate) fn scope_connections(rpc: &Rpc, ours: Option<String>) {
    let last_warning = Mutex::new(None::<Instant>);
    rpc.scope_connections(
        nest_rpc::encode(&HelloReq::Info)
            .expect("unit variant")
            .into(),
        nest_raft::node::read_index_probe(),
        move |bytes| {
            let HelloResp::Info(i) = nest_rpc::decode(bytes)? else {
                return Err(nest_rpc::RpcError::Protocol("expected HELLO Info".into()));
            };
            if !matches!(i.phase, Phase::Running { .. }) {
                return Err(nest_rpc::RpcError::Protocol("peer still recovering".into()));
            }
            if i.incarnation != ours {
                let mut last = last_warning.lock();
                if last.is_none_or(|t| t.elapsed() >= Duration::from_secs(30)) {
                    tracing::warn!(here = ?ours, there = ?i.incarnation, "refusing RPC across cluster incarnations");
                    *last = Some(Instant::now());
                }
                return Err(nest_rpc::RpcError::Protocol(format!(
                    "different cluster incarnation ({:?}, here {:?})",
                    i.incarnation, ours
                )));
            }
            Ok(())
        },
    );
}

async fn ask(
    rpc: &Rpc,
    peer: u64,
    req: &HelloReq,
    timeout: Duration,
) -> Result<HelloResp, nest_rpc::RpcError> {
    let body = nest_rpc::encode(req)?;
    let b = rpc
        .call(NodeId(peer), service::HELLO, body.into(), timeout)
        .await?;
    nest_rpc::decode(&b)
}

async fn infos(rpc: &Rpc, peers: &[u64]) -> BTreeMap<u64, Info> {
    let calls = peers.iter().map(|&p| async move {
        match ask(rpc, p, &HelloReq::Info, Duration::from_secs(1)).await {
            Ok(HelloResp::Info(i)) => Some((p, *i)),
            _ => None,
        }
    });
    futures::future::join_all(calls)
        .await
        .into_iter()
        .flatten()
        .collect()
}

/// What this host holds, read before Raft starts.
#[derive(Clone, Debug)]
pub struct Local {
    pub dirty: bool,
    pub disk: Found,
    /// Last `(term, index)` in `raft.sqlite` (log or `last_purged`), when
    /// `disk == Found::Current`. `None` for an empty/uninitialized database.
    pub raft_log: Option<(u64, u64)>,
    pub applied: Option<(u64, u64)>,
    pub incarnation: Option<String>,
    /// See [`Info::refounds`].
    pub refounds: u64,
    /// Non-voting members (learners) recorded in the local metadata before
    /// recovery, used only to warn if an older seed drops them.
    pub learners: Vec<u64>,
    /// A recovery that was interrupted had set the state aside.
    pub set_aside: bool,
}

/// The re-found the metadata in `dir` descends from.
fn incarnation(dir: &Path) -> anyhow::Result<Option<String>> {
    let meta = dir.join("meta.sqlite");
    let c = nest_meta::schema::open_existing(&meta);
    c.and_then(|c| c.map_or(Ok(None), |c| nest_raft::seed::refound_of(&c)))
        .with_context(|| format!("reading {}", meta.display()))
}

impl Local {
    pub fn read(dir: &Path, run: &RunState, dirty: bool, node: NodeId) -> anyhow::Result<Local> {
        let raft_path = dir.join("raft.sqlite");
        let disk = LogStore::probe(&raft_path, node).context("inspecting raft.sqlite")?;
        let raft_log = if disk == Found::Current {
            LogStore::last_log_term_index(&raft_path).context("reading raft.sqlite log position")?
        } else {
            None
        };
        let meta = dir.join("meta.sqlite");
        let applied = nest_raft::seed::applied_of(&meta)?;
        let existing = nest_meta::schema::open_existing(&meta)?;
        let (refounds, learners) = match existing {
            Some(c) => (
                nest_raft::seed::refounds_of(&c)?,
                nest_raft::seed::known_learners(&c)?.into_keys().collect(),
            ),
            None => (0, vec![]),
        };
        Ok(Local {
            dirty,
            disk,
            raft_log,
            applied,
            incarnation: incarnation(dir)?,
            refounds,
            learners,
            set_aside: run.was_set_aside(),
        })
    }

    /// Effective `(term, index)` this host starts Raft with on a normal rejoin
    /// (matching openraft's `get_initial_state`, which advances past `applied`).
    pub fn effective_log(&self) -> Option<(u64, u64)> {
        self.raft_log.max(self.applied)
    }

    pub fn phase(&self) -> Phase {
        Phase::Recovering {
            dirty: self.dirty,
            disk_format: match self.disk {
                Found::Empty => None,
                Found::Current => Some(nest_raft::RAFT_FORMAT),
                Found::Other(v) => Some(v),
            },
            applied: self.applied,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Start Raft with the local state on disk. `vote_floor`, when set for a
    /// returning dirty voter, prevents electing a staler candidate over a
    /// running or recovering voter whose log frontier is further ahead (#1433).
    Normal {
        vote_floor: Option<(u64, u64)>,
    },
    /// Join a running cluster afresh, adopting its incarnation.
    Join(Option<String>),
    Refound(Plan),
}

fn vote_floor_for(local: &Local, max_frontier: Option<(u64, u64)>) -> Option<(u64, u64)> {
    if local.dirty && max_frontier > local.effective_log() {
        max_frontier
    } else {
        None
    }
}

/// The hosts that name themselves leader.
fn leaders(infos: &BTreeMap<u64, Info>) -> impl Iterator<Item = (&u64, &Info)> {
    infos
        .iter()
        .filter(|(id, i)| i.phase == Phase::Running { leader: Some(**id) })
}

/// The leader of a running cluster that a majority of its voters follow now.
/// Only this is reason to leave one's own state or plan; this host is in
/// none, so the majority is there without it.
async fn live<'a>(rpc: &Rpc, infos: &'a BTreeMap<u64, Info>) -> Option<&'a Info> {
    let asked = leaders(infos).map(|(id, i)| async move {
        let timeout = Duration::from_secs(2);
        let leads = match ask(rpc, *id, &HelloReq::Leads(i.incarnation.clone()), timeout).await {
            Ok(HelloResp::Ok) => true,
            // Older HELLO handlers reject the unknown variant at decode.
            // Never retry a decoded refusal or a transport failure as META.
            Err(nest_rpc::RpcError::Remote(_)) => {
                nest_raft::node::leads(rpc, NodeId(*id), timeout).await
            }
            _ => false,
        };
        leads.then_some(i)
    });
    futures::future::join_all(asked)
        .await
        .into_iter()
        .flatten()
        .next()
}

/// Fill in the count of re-founds for hosts on 0.10.3, which do not report
/// it: it is the same on every host of that re-found, and 0 without one.
fn share_counts(here: &mut BTreeMap<u64, Info>) {
    let known: BTreeMap<_, _> = here
        .values()
        .filter_map(|i| Some((i.incarnation.clone(), i.refounds?)))
        .chain([(None, 0)])
        .collect();
    for i in here.values_mut() {
        i.refounds = known.get(&i.incarnation).copied();
    }
}

/// Whether the metadata of `a` is surely of an earlier re-found than that of
/// `b`. If nobody here knows the count, it is at least one.
fn older(a: &Info, b: &Info) -> bool {
    match (a.refounds, b.refounds) {
        (Some(a), Some(b)) => a < b,
        (a, _) => a == Some(0),
    }
}

/// Whose metadata seeds a new group: the furthest applied one, unless others
/// are surely of a later re-found; then the furthest applied of those, and so
/// on. On exact ties, prefer a build that carries non-voting members across a
/// re-found (ADR-118) over 0.10.3 or 0.11.0, then lowest id.
fn choose_seed(here: &BTreeMap<u64, Info>) -> Option<u64> {
    let applied = |i: &Info| match i.phase {
        Phase::Recovering { applied, .. } => applied,
        Phase::Running { .. } => None,
    };
    let furthest = |than: Option<&Info>| {
        here.iter()
            .filter(|(_, i)| than.is_none_or(|t| older(t, i)))
            .max_by(|a, b| {
                applied(a.1)
                    .cmp(&applied(b.1))
                    .then(a.1.carries_learners.cmp(&b.1.carries_learners))
                    .then(b.0.cmp(a.0))
            })
    };
    let mut seed = furthest(None)?;
    while let Some(later) = furthest(Some(seed.1)) {
        seed = later;
    }
    Some(*seed.0)
}

/// The hosts whose metadata is of another re-found than the seed's, and not
/// surely an earlier one: what only they know is lost to the namespace.
fn in_doubt(here: &BTreeMap<u64, Info>, seed: u64) -> Vec<u64> {
    let Some(s) = here.get(&seed) else {
        return vec![];
    };
    here.iter()
        .filter(|(_, i)| i.incarnation != s.incarnation && !older(i, s))
        .map(|(id, _)| *id)
        .collect()
}

/// Say which metadata `plan` leaves out although it may be the newer one.
fn warn_in_doubt(cfg: &Config, here: &BTreeMap<u64, Info>, plan: &Plan) {
    let name = |id: u64| {
        let m = cfg.cluster.members.iter().find(|m| m.id.0 == id);
        m.map_or(format!("host {id}"), |m| m.name.clone())
    };
    for id in in_doubt(here, plan.seed) {
        let (seed, other) = (name(plan.seed), name(id));
        tracing::warn!(
            plan = %plan.id,
            "re-founding from the metadata of {seed}, but that of {other} may be newer: it is \
             of another re-found, and not known to be an earlier one. Names only {other} knows \
             are lost; its metadata stays in its state folder, under pre-refound-* or pre-join-*"
        );
    }
}

/// Warn when a host without ADR-118 support (0.10.3 or 0.11.0) seeds the
/// re-found while this host knew non-voting members: it clears `membership`
/// and does not reinstate learners.
fn warn_older_seed(cfg: &Config, local: &Local, here: &BTreeMap<u64, Info>, plan: &Plan) {
    if plan.seed == cfg.node.id.0
        || here.get(&plan.seed).is_none_or(|i| i.carries_learners)
        || local.learners.is_empty()
    {
        return;
    }
    let name = |id: u64| {
        let m = cfg.cluster.members.iter().find(|m| m.id.0 == id);
        m.map_or(format!("host {id}"), |m| m.name.clone())
    };
    let seed = name(plan.seed);
    tracing::warn!(
        plan = %plan.id,
        seed = plan.seed,
        learners = ?local.learners,
        "re-founding from the metadata of {seed} (an older release): non-voting members are \
         not carried over by it and may need `nest cluster add`"
    );
}

/// A plan the others are carrying out, which this host took part in before
/// it was restarted. The seed host must still be at it, or be this one, and
/// this host must not have gone on to a later incarnation.
fn under_way<'a>(infos: &'a BTreeMap<u64, Info>, me: u64, local: &Local) -> Option<&'a Plan> {
    if local.incarnation.is_none() && local.applied.is_none() {
        // No metadata: what this host has gone on to is not known.
        return None;
    }
    let committed = |i: &Info| i.committed && matches!(i.phase, Phase::Recovering { .. });
    infos
        .values()
        .filter(|i| committed(i))
        .filter_map(|i| i.accepted.as_ref())
        .find(|p| {
            p.participants.contains(&me)
                && p.fits(local.incarnation.as_deref())
                && (p.seed == me
                    || infos
                        .get(&p.seed)
                        .is_some_and(|s| committed(s) && s.accepted.as_ref() == Some(*p)))
        })
}

fn others(cfg: &Config) -> Vec<u64> {
    let ids = cfg.cluster.members.iter().map(|m| m.id);
    ids.filter(|id| *id != cfg.node.id).map(|id| id.0).collect()
}

/// Returns once the others have gone on without this host: a running cluster
/// is of another incarnation than `ours`, or `plan` is outdated.
async fn superseded(cfg: &Config, rpc: &Rpc, ours: Option<&str>, plan: Option<&Plan>) {
    let peers = others(cfg);
    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let infos = infos(rpc, &peers).await;
        let other = |i: &Info| i.incarnation.as_deref() != ours;
        if live(rpc, &infos).await.is_some_and(other) || plan.is_some_and(|p| p.outdated(&infos)) {
            return;
        }
    }
}

/// Returns once a cluster runs that was re-founded without this host. It
/// looks only while a majority of its own cluster has not `confirmed` it
/// lately. A leader it knows of is not enough: one that is cut off goes on
/// naming itself.
pub async fn left_behind(cfg: Config, meta: Arc<MetaNode>, confirmed: impl Fn() -> bool) {
    let (rpc, ours, peers) = (meta.rpc(), meta.incarnation(), others(&cfg));
    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        if confirmed() {
            continue;
        }
        let infos = infos(rpc, &peers).await;
        if let Some(i) = live(rpc, &infos).await
            && i.incarnation != ours
        {
            tracing::warn!(?ours, theirs = ?i.incarnation, "another re-found's cluster runs");
            return;
        }
    }
}

/// Run a step of the recovery that waits for others, unless the cluster has
/// been re-founded meanwhile. The error ends the daemon; started again, it
/// joins that cluster or agrees with the others anew.
pub async fn unless_superseded<T>(
    cfg: &Config,
    rpc: &Rpc,
    ours: Option<&str>,
    plan: Option<&Plan>,
    step: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::select! {
        r = step => r,
        () = superseded(cfg, rpc, ours, plan) => anyhow::bail!(
            "the cluster was re-founded without this host while it recovered: \
             start again to join it"
        ),
    }
}

/// Decide how to start (see the module docs). Waits as long as it takes
/// for a majority when a re-found is needed. `plan`: the one this host was
/// carrying out when it ended.
pub async fn decide(
    cfg: &Config,
    rpc: &Rpc,
    hello: &Hello,
    local: &Local,
    plan: Option<&Plan>,
    grace: Duration,
) -> anyhow::Result<Outcome> {
    let me = cfg.node.id.0;
    let voters: Vec<u64> = cfg
        .cluster
        .members
        .iter()
        .filter(|m| m.voter)
        .map(|m| m.id.0)
        .collect();
    let peers: Vec<u64> = cfg
        .cluster
        .members
        .iter()
        .map(|m| m.id.0)
        .filter(|id| *id != me)
        .collect();
    let fresh = local.disk == Found::Empty && local.applied.is_none() && !local.set_aside;
    // State started anew in a recovery counts once the group has filled it.
    let settled = local.disk == Found::Current
        && !local.dirty
        && plan.is_none()
        && (!local.set_aside || local.applied.is_some());
    if fresh || peers.is_empty() {
        return Ok(Outcome::Normal { vote_floor: None });
    }
    if cfg.node.role == crate::config::Role::Offgrid {
        return wait_for_cluster(rpc, &peers, local).await;
    }
    if settled {
        // One quick look: are the others running a later incarnation?
        let infos = infos(rpc, &peers).await;
        return Ok(match live(rpc, &infos).await {
            Some(i) if i.incarnation != local.incarnation => {
                tracing::warn!(
                    ours = ?local.incarnation,
                    theirs = ?i.incarnation,
                    "the cluster was re-founded while this host was away: joining it afresh"
                );
                Outcome::Join(i.incarnation.clone())
            }
            _ => Outcome::Normal { vote_floor: None },
        });
    }
    let intact_disk = voters.contains(&me)
        && local.disk == Found::Current
        && local.raft_log.is_some()
        && local.applied.is_some();
    let intact_voter = intact_disk && plan.is_none();
    let intact_rejoin_log = intact_voter.then(|| local.effective_log()).flatten();
    hello.open_recovery(intact_rejoin_log);
    // The seed host carries on with its plan whoever else is here.
    let mut mine = plan.filter(|p| p.seed == me);
    let need = voters.len() / 2 + 1;
    let mut quorum_since: Option<Instant> = None;
    let mut last_log = Instant::now() - Duration::from_secs(60);
    loop {
        let infos = infos(rpc, &peers).await;
        if let Some(i) = live(rpc, &infos).await {
            hello.close_for_live();
            if intact_disk && i.incarnation == local.incarnation {
                let live_frontier = match i.rejoin_state {
                    RejoinState::RunningVoter(term, index) => Some((term, index)),
                    _ => None,
                };
                return Ok(Outcome::Normal {
                    vote_floor: vote_floor_for(local, live_frontier),
                });
            }
            tracing::warn!(
                disk = ?local.disk,
                "a cluster is running: setting this host's Raft state aside and joining it"
            );
            return Ok(Outcome::Join(i.incarnation.clone()));
        }
        if let Some(p) = mine.filter(|p| p.outdated(&infos)) {
            tracing::warn!(plan = %p.id, "the others went on without this host: giving its plan up");
            hello.abandon();
            mine = None;
        }
        let mut here = infos.clone();
        here.insert(me, hello.info());
        here.retain(|_, i| matches!(i.phase, Phase::Recovering { .. }));
        share_counts(&mut here);
        if let Some(p) = mine.or_else(|| under_way(&infos, me, local)) {
            tracing::warn!(plan = %p.id, seed = p.seed, "carrying on with an interrupted re-found");
            warn_in_doubt(cfg, &here, p);
            warn_older_seed(cfg, local, &infos, p);
            hello.adopt(p);
            return Ok(Outcome::Refound(p.clone()));
        }
        // A plan committed by a coordinator, including us.
        let committed = {
            let st = hello.st.lock();
            st.accepted.clone().filter(|_| st.committed)
        };
        if let Some((p, _)) = committed {
            warn_in_doubt(cfg, &here, &p);
            warn_older_seed(cfg, local, &infos, &p);
            return Ok(Outcome::Refound(p));
        }
        // Going on with intact Raft state gives nothing up, and this host may
        // be what running voters of the same incarnation lack for a quorum
        // (either to confirm an existing leader or to elect one when the leader
        // was among the lost hosts, #1433 / ADR-123).
        //
        // Safety (zero split-brain):
        // - Only intact voters (gapless current-format raft.sqlite with
        //   non-empty log, applied metadata, no pending re-found plan) enter.
        // - Leaderless rejoin is strictly fail-closed on RejoinState::Unknown
        //   (older builds) and RejoinState::Ineligible (wiped/uninitialized
        //   nodes, learners, founding seeds, dead-seed participants, or peers
        //   busy with a re-found plan): both running and recovering voters must
        //   explicitly report RunningVoter/RecoveringVoter with their frontier.
        // - `hello.try_leave_for_normal()` atomically requires `!committed &&
        //   accepted.is_none()` and sets `open = false`, preventing any voter
        //   from double-voting in both a re-found plan and the old incarnation.
        // - Any dirty returnee whose WAL rolled back behind the highest known
        //   frontier sets `vote_floor` and `enable_elect = false` until caught
        //   up, ensuring an up-to-date survivor always wins leadership.
        let mut running_voters_count = 0usize;
        if intact_voter {
            let has_same_leader = infos.iter().any(|(id, i)| {
                voters.contains(id)
                    && i.phase == Phase::Running { leader: Some(*id) }
                    && i.incarnation == local.incarnation
                    && !matches!(i.rejoin_state, RejoinState::Ineligible)
            });
            let running_voters: BTreeMap<u64, (u64, u64)> = infos
                .iter()
                .filter_map(|(id, i)| {
                    if voters.contains(id)
                        && matches!(i.phase, Phase::Running { .. })
                        && i.incarnation == local.incarnation
                        && let RejoinState::RunningVoter(term, index) = i.rejoin_state
                    {
                        Some((*id, (term, index)))
                    } else {
                        None
                    }
                })
                .collect();
            running_voters_count = running_voters.len();
            let recovering_voters: BTreeMap<u64, (u64, u64)> = infos
                .iter()
                .filter_map(|(id, i)| {
                    if voters.contains(id)
                        && matches!(i.phase, Phase::Recovering { .. })
                        && i.incarnation == local.incarnation
                        && !i.committed
                        && i.accepted.is_none()
                        && let RejoinState::RecoveringVoter(term, index) = i.rejoin_state
                    {
                        Some((*id, (term, index)))
                    } else {
                        None
                    }
                })
                .collect();
            let recovering_same = 1 + recovering_voters.len();
            let leaderless_quorum =
                !running_voters.is_empty() && running_voters.len() + recovering_same >= need;
            if (has_same_leader || leaderless_quorum) && hello.try_leave_for_normal() {
                let max_frontier = running_voters
                    .values()
                    .copied()
                    .chain(recovering_voters.values().copied())
                    .max();
                let vote_floor = vote_floor_for(local, max_frontier);
                if !has_same_leader {
                    tracing::info!(
                        running = running_voters.len(),
                        recovering = recovering_same,
                        need,
                        ?vote_floor,
                        "recovery: rejoining running voters of the same incarnation"
                    );
                }
                return Ok(Outcome::Normal { vote_floor });
            }
        }
        // Only voters re-found (an off-grid learner never seeds, ADR-047).
        // One that has committed to a plan accepts no other; it may wait for
        // a seed host that is gone.
        here.retain(|id, i| {
            *id == me
                || voters.contains(id) && i.raft_format == nest_raft::RAFT_FORMAT && !i.committed
        });
        if here.len() >= need {
            let since = *quorum_since.get_or_insert_with(Instant::now);
            let coordinator = here.keys().next().copied();
            let everyone = here.len() >= voters.len();
            if coordinator == Some(me) && (everyone || since.elapsed() >= grace) {
                let seed = choose_seed(&here).unwrap_or(me);
                let of_seed = here.get(&seed).and_then(|i| i.incarnation.as_deref());
                let plan = Plan {
                    id: Plan::new_id(of_seed),
                    coordinator: me,
                    seed,
                    participants: here.keys().copied().collect(),
                };
                if let Some(p) = propose(rpc, hello, &plan, need).await {
                    warn_in_doubt(cfg, &here, &p);
                    warn_older_seed(cfg, local, &infos, &p);
                    return Ok(Outcome::Refound(p));
                }
            }
        } else {
            quorum_since = None;
        }
        if last_log.elapsed() > Duration::from_secs(10) {
            tracing::warn!(
                ready = here.len(),
                running = running_voters_count,
                need,
                "recovery: waiting for a majority of members before re-founding the cluster"
            );
            crate::sdnotify::status(&format!(
                "recovering: {} of {need} members needed are here; waiting",
                here.len()
            ));
            last_log = Instant::now();
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// An off-grid host never takes part in re-founding: it waits for a running
/// cluster and joins it, keeping its Raft state only if that is still the
/// incarnation it belongs to.
async fn wait_for_cluster(rpc: &Rpc, peers: &[u64], local: &Local) -> anyhow::Result<Outcome> {
    let mut last_log = Instant::now() - Duration::from_secs(60);
    loop {
        let infos = infos(rpc, peers).await;
        if let Some(i) = live(rpc, &infos).await {
            return Ok(
                if local.disk == Found::Current && i.incarnation == local.incarnation {
                    Outcome::Normal { vote_floor: None }
                } else {
                    Outcome::Join(i.incarnation.clone())
                },
            );
        }
        if last_log.elapsed() > Duration::from_secs(10) {
            tracing::warn!("off-grid: waiting for the fabric hosts to run a cluster");
            crate::sdnotify::status("off-grid: waiting for a running cluster");
            last_log = Instant::now();
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Two-step agreement: accepted by a majority, then committed.
async fn propose(rpc: &Rpc, hello: &Hello, plan: &Plan, need: usize) -> Option<Plan> {
    {
        let mut st = hello.st.lock();
        match &st.accepted {
            Some((p, _)) if p.id != plan.id => return None,
            _ => st.accepted = Some((plan.clone(), Instant::now())),
        }
    }
    let others: Vec<u64> = plan
        .participants
        .iter()
        .copied()
        .filter(|p| *p != plan.coordinator)
        .collect();
    let acks = futures::future::join_all(others.iter().map(|&p| async move {
        matches!(
            ask(
                rpc,
                p,
                &HelloReq::Propose(plan.clone()),
                Duration::from_secs(2)
            )
            .await,
            Ok(HelloResp::Ok)
        )
    }))
    .await;
    let accepted = 1 + acks.iter().filter(|a| **a).count();
    if accepted < need {
        hello.st.lock().accepted = None;
        return None;
    }
    hello.st.lock().committed = true;
    for &p in &others {
        let _ = ask(
            rpc,
            p,
            &HelloReq::Commit(plan.id.clone()),
            Duration::from_secs(2),
        )
        .await;
    }
    tracing::warn!(plan = %plan.id, seed = plan.seed, participants = ?plan.participants, "re-founding the cluster");
    Some(plan.clone())
}

fn seed_path(dir: &Path, plan: &Plan) -> PathBuf {
    dir.join("refound").join(format!("seed-{}.sqlite", plan.id))
}

/// Install the seed of `plan` if its copy is here (whole, as it appears by
/// rename) and that is not done. Needs no other host, so a host that ended
/// on the way does this first: then its metadata is either the old or the
/// seed's when it counts for a plan. Returns whether there was something
/// to do.
pub fn finish_install(dir: &Path, plan: &Plan) -> anyhow::Result<bool> {
    let seed = seed_path(dir, plan);
    if !seed.try_exists()? || incarnation(dir)?.as_ref() == Some(&plan.id) {
        return Ok(false);
    }
    nest_meta::schema::check(&seed).map_err(anyhow::Error::msg)?;
    let aside = nest_raft::seed::install(dir, &seed, &plan.id)?;
    tracing::warn!(aside = %aside.display(), plan = %plan.id, "installed the re-found seed; previous Raft state kept aside");
    Ok(true)
}

/// Carry out a committed plan up to installing the seed; the caller then
/// starts Raft (the seed host founds the group). What an earlier run of the
/// daemon has done of it stays.
pub async fn execute(cfg: &Config, rpc: &Rpc, hello: &Hello, plan: &Plan) -> anyhow::Result<()> {
    let dir = cfg.node.state_dir.clone();
    std::fs::create_dir_all(dir.join("refound"))?;
    let seed_path = seed_path(&dir, plan);
    if plan.seed == cfg.node.id.0 {
        let (m, s, id) = (dir.join("meta.sqlite"), seed_path.clone(), plan.id.clone());
        let sha = tokio::task::spawn_blocking(move || match s.exists() {
            true => nest_raft::seed::sha256_file(&s),
            false => nest_raft::seed::build(&m, &s, &id),
        })
        .await??;
        let file = std::fs::File::open(&seed_path)?;
        let info = SeedInfo {
            plan: plan.id.clone(),
            sha256: sha,
            len: file.metadata()?.len(),
        };
        hello.st.lock().seed = Some((info, Arc::new(file)));
    } else if !seed_path.exists() && incarnation(&dir)?.as_ref() != Some(&plan.id) {
        let fetch = fetch_seed(rpc, plan, &seed_path);
        unless_superseded(cfg, rpc, Some(&plan.id), Some(plan), fetch).await?;
    }
    nest_raft::step::at("seed ready");
    let plan = plan.clone();
    tokio::task::spawn_blocking(move || finish_install(&dir, &plan)).await??;
    Ok(())
}

async fn fetch_seed(rpc: &Rpc, plan: &Plan, to: &Path) -> anyhow::Result<()> {
    // Wait for the seed host to build it.
    let info = loop {
        if let Ok(HelloResp::Info(i)) =
            ask(rpc, plan.seed, &HelloReq::Info, Duration::from_secs(2)).await
        {
            match i.seed {
                Some(s) if s.plan == plan.id => break s,
                // It was restarted after the group was founded.
                _ => anyhow::ensure!(
                    matches!(i.phase, Phase::Recovering { .. }),
                    "the seed host is done with the re-found: start again to join the cluster"
                ),
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let mut buf = Vec::with_capacity(info.len as usize);
    while (buf.len() as u64) < info.len {
        match ask(
            rpc,
            plan.seed,
            &HelloReq::SeedChunk {
                plan: plan.id.clone(),
                offset: buf.len() as u64,
            },
            Duration::from_secs(30),
        )
        .await
        {
            Ok(HelloResp::Chunk(b)) if !b.is_empty() => buf.extend_from_slice(&b),
            Ok(HelloResp::Refused(e)) => {
                anyhow::bail!("the seed host does not hand out the seed any more: {e}")
            }
            _ => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
    let tmp = to.with_extension("tmp");
    let tmp2 = tmp.clone();
    tokio::task::spawn_blocking(move || std::fs::write(&tmp2, &buf)).await??;
    let got = nest_raft::seed::sha256_file(&tmp)?;
    anyhow::ensure!(
        got == info.sha256,
        "seed checksum mismatch ({got} != {}): not installing",
        info.sha256
    );
    nest_raft::seed::put(&tmp, to)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(of: Option<&str>, refounds: Option<u64>, applied: (u64, u64)) -> Info {
        Info {
            version: "0".into(),
            raft_format: nest_raft::RAFT_FORMAT,
            phase: Phase::Recovering {
                dirty: true,
                disk_format: Some(nest_raft::RAFT_FORMAT),
                applied: Some(applied),
            },
            incarnation: of.map(Into::into),
            accepted: None,
            committed: false,
            seed: None,
            refounds,
            carries_learners: refounds.is_some(),
            rejoin_state: RejoinState::Unknown,
        }
    }

    /// The seed among hosts 1, 2, ... and the hosts in doubt.
    fn seed(hosts: &[Info]) -> (u64, Vec<u64>) {
        let mut here: BTreeMap<u64, Info> = (1..).zip(hosts.iter().cloned()).collect();
        share_counts(&mut here);
        let s = choose_seed(&here).unwrap();
        (s, in_doubt(&here, s))
    }

    #[test]
    fn ties_prefer_a_build_that_carries_learners() {
        let v0103 = |of, at| info(of, None, at);
        let v0110 = |of, n, at| {
            let mut i = info(of, Some(n), at);
            i.carries_learners = false;
            i
        };
        let new = |of, n, at| info(of, Some(n), at);
        // Exact tie in the same incarnation: prefer the newer host (3) over 0.10.3 (2).
        assert_eq!(
            seed(&[
                new(None, 0, (1, 5)),
                v0103(None, (1, 9)),
                new(None, 0, (1, 9))
            ]),
            (3, vec![])
        );
        // Exact tie against 0.11.0 (which also reports refounds): still prefer 3.
        assert_eq!(
            seed(&[
                new(None, 0, (1, 5)),
                v0110(None, 0, (1, 9)),
                new(None, 0, (1, 9))
            ]),
            (3, vec![])
        );
        // Strictly further metadata on 0.10.3 or 0.11.0 still wins.
        assert_eq!(
            seed(&[
                new(None, 0, (1, 5)),
                v0103(None, (1, 10)),
                new(None, 0, (1, 9))
            ]),
            (2, vec![])
        );
        assert_eq!(
            seed(&[
                new(None, 0, (1, 5)),
                v0110(None, 0, (1, 10)),
                new(None, 0, (1, 9))
            ]),
            (2, vec![])
        );
    }

    #[test]
    fn the_latest_refound_seeds_then_the_furthest_applied() {
        let first = info(None, Some(0), (9, 900));
        let a = |at| info(Some("a"), Some(1), at);
        assert_eq!(seed(&[a((1, 5)), first.clone(), a((1, 7))]), (3, vec![]));
        assert_eq!(seed(&[a((1, 7)), a((1, 7)), first]), (1, vec![]));
        let b = info(Some("b"), Some(2), (1, 3));
        assert_eq!(seed(&[a((2, 9)), b, a((1, 7))]), (2, vec![]));
        // Started from a seed, but nothing applied since.
        let mut installed = a((0, 0));
        installed.phase = Phase::Recovering {
            dirty: true,
            disk_format: None,
            applied: None,
        };
        let first = info(None, Some(0), (9, 900));
        assert_eq!(seed(&[first, installed]), (2, vec![]));
    }

    #[test]
    fn a_tie_between_refounds_is_in_doubt() {
        let (a, b) = (
            info(Some("a"), Some(1), (1, 5)),
            info(Some("b"), Some(1), (1, 9)),
        );
        assert_eq!(seed(&[a, b]), (2, vec![1]));
    }

    /// Hosts on 0.10.3 do not report the count.
    #[test]
    fn an_unknown_count_changes_nothing_unless_the_order_is_sure() {
        let old = |of, at| info(of, None, at);
        let new = |of, n, at| info(of, Some(n), at);
        // Never re-founded: surely the oldest, whoever says so.
        let hosts = [old(None, (9, 900)), new(Some("a"), 1, (1, 5))];
        assert_eq!(seed(&hosts), (2, vec![]));
        let hosts = [new(None, 0, (9, 900)), old(Some("a"), (1, 5))];
        assert_eq!(seed(&hosts), (2, vec![]));
        // Unknown: the furthest applied one, as 0.10.3 chooses.
        let hosts = [new(Some("a"), 1, (1, 5)), old(Some("b"), (1, 9))];
        assert_eq!(seed(&hosts), (2, vec![1]));
        let hosts = [new(Some("a"), 1, (1, 9)), old(Some("b"), (1, 5))];
        assert_eq!(seed(&hosts), (1, vec![2]));
        // The same re-found.
        let hosts = [new(Some("a"), 1, (1, 5)), old(Some("a"), (1, 9))];
        assert_eq!(seed(&hosts), (2, vec![]));
    }

    /// The count belongs to the re-found: one host that knows it is enough.
    #[test]
    fn a_count_holds_for_every_host_of_that_refound() {
        let old = |of, at| info(Some(of), None, at);
        let new = |of, n, at| info(Some(of), Some(n), at);
        let (a, b) = (new("a", 1, (9, 900)), new("b", 2, (1, 3)));
        // Host 3 is of the latest re-found too, and further.
        let hosts = [a.clone(), b.clone(), old("b", (1, 9))];
        assert_eq!(seed(&hosts), (3, vec![]));
        // Host 3 is the furthest, but of the re-found known to be earlier.
        assert_eq!(seed(&[a, b.clone(), old("a", (9, 901))]), (2, vec![]));
        // Nobody knows the count of c: the furthest applied one, in doubt.
        let hosts = [b.clone(), old("c", (1, 2)), old("c", (1, 9))];
        assert_eq!(seed(&hosts), (3, vec![1]));
        let hosts = [new("b", 2, (1, 20)), old("c", (1, 2)), old("c", (1, 9))];
        assert_eq!(seed(&hosts), (1, vec![2, 3]));
    }

    #[tokio::test]
    async fn leader_discovery_uses_the_reply_instead_of_the_version() {
        async fn bind(id: u64) -> Rpc {
            Rpc::bind(nest_rpc::RpcConfig {
                node: NodeId(id),
                cluster: "discovery".into(),
                secret: b"test".to_vec(),
                listen: "127.0.0.1:0".parse().unwrap(),
                connect_timeout: Duration::from_secs(2),
            })
            .await
            .unwrap()
        }
        let (client, leader) = (bind(1).await, bind(2).await);
        client.set_peer(NodeId(2), leader.local_addr());
        let mut i = info(None, None, (1, 5));
        i.phase = Phase::Running { leader: Some(2) };
        i.version = "0.10.0".into();
        let mut peers = BTreeMap::from([(2, i)]);
        leader.register(
            service::HELLO,
            Arc::new(|_: NodeId, _: Bytes| async { Err("unknown variant".into()) }.boxed()),
        );
        leader.register(
            service::META,
            Arc::new(|_: NodeId, body: Bytes| {
                async move {
                    assert_eq!(body, nest_raft::node::read_index_probe());
                    // Legacy postcard MetaResp::ReadIndex(5).
                    Ok(nest_rpc::encode(&(1u8, 5u64)).unwrap().into())
                }
                .boxed()
            }),
        );
        assert!(live(&client, &peers).await.is_some());
        // A real refusal wins even when the advertised version looks old.
        peers.get_mut(&2).unwrap().version = "0.10.3".into();
        leader.register(
            service::HELLO,
            Arc::new(|_: NodeId, _: Bytes| {
                async {
                    Ok(nest_rpc::encode(&HelloResp::Refused("not leader".into()))
                        .unwrap()
                        .into())
                }
                .boxed()
            }),
        );
        assert!(live(&client, &peers).await.is_none());
        client.shutdown();
        leader.shutdown();
    }

    #[test]
    fn the_greeting_works_with_0_10_3_and_0_11_0() {
        #[derive(Serialize, Deserialize)]
        struct Info0103 {
            version: String,
            raft_format: u32,
            phase: Phase,
            incarnation: Option<String>,
            accepted: Option<Plan>,
            committed: bool,
            seed: Option<SeedInfo>,
        }
        #[derive(Serialize, Deserialize)]
        enum Resp0103 {
            Info(Box<Info0103>),
        }
        #[derive(Serialize, Deserialize)]
        struct Info0110 {
            version: String,
            raft_format: u32,
            phase: Phase,
            incarnation: Option<String>,
            accepted: Option<Plan>,
            committed: bool,
            seed: Option<SeedInfo>,
            #[serde(deserialize_with = "none_if_absent")]
            refounds: Option<u64>,
        }
        #[derive(Serialize, Deserialize)]
        enum Resp0110 {
            Info(Box<Info0110>),
        }
        #[derive(Serialize, Deserialize)]
        struct Info0113 {
            version: String,
            raft_format: u32,
            phase: Phase,
            incarnation: Option<String>,
            accepted: Option<Plan>,
            committed: bool,
            seed: Option<SeedInfo>,
            #[serde(deserialize_with = "none_if_absent")]
            refounds: Option<u64>,
            #[serde(deserialize_with = "false_if_absent")]
            carries_learners: bool,
        }
        #[derive(Serialize, Deserialize)]
        enum Resp0113 {
            Info(Box<Info0113>),
        }

        let mut ours = info(Some("a"), Some(3), (1, 5));
        ours.rejoin_state = RejoinState::RunningVoter(7, 42);
        assert!(ours.carries_learners);
        let bytes = nest_rpc::encode(&HelloResp::Info(Box::new(ours.clone()))).unwrap();

        // 0.10.3 decodes our greeting and skips all trailing fields.
        let Resp0103::Info(old) = nest_rpc::decode(&bytes).unwrap();
        assert_eq!(
            (&old.phase, &old.incarnation),
            (&ours.phase, &ours.incarnation)
        );
        let old_bytes = nest_rpc::encode(&Resp0103::Info(old)).unwrap();
        let HelloResp::Info(got) = nest_rpc::decode(&old_bytes).unwrap() else {
            panic!("not an Info");
        };
        assert_eq!(
            (
                got.phase,
                got.refounds,
                got.carries_learners,
                got.rejoin_state
            ),
            (ours.phase.clone(), None, false, RejoinState::Unknown)
        );

        // 0.11.0 decodes our greeting with refounds intact and skips what follows.
        let Resp0110::Info(mid) = nest_rpc::decode(&bytes).unwrap();
        assert_eq!(
            (&mid.phase, &mid.incarnation, mid.refounds),
            (&ours.phase, &ours.incarnation, Some(3))
        );
        let mid_bytes = nest_rpc::encode(&Resp0110::Info(mid)).unwrap();
        let HelloResp::Info(got) = nest_rpc::decode(&mid_bytes).unwrap() else {
            panic!("not an Info");
        };
        assert_eq!(
            (
                got.phase,
                got.refounds,
                got.carries_learners,
                got.rejoin_state
            ),
            (ours.phase.clone(), Some(3), false, RejoinState::Unknown)
        );

        // Pre-#1433 0.11.3/0.11.4 decodes carries_learners intact and skips rejoin_state.
        let Resp0113::Info(pre) = nest_rpc::decode(&bytes).unwrap();
        assert_eq!(
            (
                &pre.phase,
                &pre.incarnation,
                pre.refounds,
                pre.carries_learners
            ),
            (&ours.phase, &ours.incarnation, Some(3), true)
        );
        let pre_bytes = nest_rpc::encode(&Resp0113::Info(pre)).unwrap();
        let HelloResp::Info(got) = nest_rpc::decode(&pre_bytes).unwrap() else {
            panic!("not an Info");
        };
        assert_eq!(
            (
                got.phase,
                got.refounds,
                got.carries_learners,
                got.rejoin_state
            ),
            (ours.phase, Some(3), true, RejoinState::Unknown)
        );

        // Current build preserves all RejoinState variants.
        for rs in [
            RejoinState::Unknown,
            RejoinState::Ineligible,
            RejoinState::RunningVoter(7, 42),
            RejoinState::RecoveringVoter(5, 19),
        ] {
            let mut msg = info(Some("a"), Some(3), (1, 5));
            msg.rejoin_state = rs;
            let raw = nest_rpc::encode(&HelloResp::Info(Box::new(msg))).unwrap();
            let HelloResp::Info(got) = nest_rpc::decode(&raw).unwrap() else {
                panic!("not an Info");
            };
            assert_eq!(got.rejoin_state, rs);
        }
    }

    #[test]
    fn vote_floor_only_applies_to_dirty_voters_behind_frontier() {
        let mk = |dirty, raft_log, applied| Local {
            dirty,
            disk: Found::Current,
            raft_log,
            applied,
            incarnation: None,
            refounds: 0,
            learners: vec![],
            set_aside: false,
        };
        // Clean voter never takes a vote floor.
        assert_eq!(
            vote_floor_for(&mk(false, Some((5, 10)), Some((5, 10))), Some((5, 12))),
            None
        );
        // Dirty voter behind frontier gets floor.
        assert_eq!(
            vote_floor_for(&mk(true, Some((5, 10)), Some((5, 10))), Some((5, 12))),
            Some((5, 12))
        );
        // Dirty voter at or ahead of frontier (including higher term) gets None.
        assert_eq!(
            vote_floor_for(&mk(true, Some((5, 12)), Some((5, 10))), Some((5, 12))),
            None
        );
        assert_eq!(
            vote_floor_for(&mk(true, Some((6, 1)), Some((5, 10))), Some((5, 12))),
            None
        );
        assert_eq!(
            vote_floor_for(&mk(true, Some((5, 10)), Some((5, 10))), None),
            None
        );
    }

    #[tokio::test]
    async fn leave_for_normal_and_propose_are_mutually_exclusive() {
        let rpc = Rpc::bind(nest_rpc::RpcConfig {
            node: NodeId(1),
            cluster: "mutex".into(),
            secret: b"test".to_vec(),
            listen: "127.0.0.1:0".parse().unwrap(),
            connect_timeout: Duration::from_secs(1),
        })
        .await
        .unwrap();
        let hello = Hello::register(
            &rpc,
            Phase::Recovering {
                dirty: true,
                disk_format: Some(nest_raft::RAFT_FORMAT),
                applied: Some((1, 10)),
            },
            None,
            0,
            None,
        );
        hello.open_recovery(Some((1, 10)));
        assert_eq!(
            hello.info().rejoin_state,
            RejoinState::RecoveringVoter(1, 10)
        );
        let plan = Plan {
            id: "p1-".into(),
            coordinator: 2,
            seed: 2,
            participants: vec![1, 2, 3],
        };
        // Accepting a proposal blocks leaving for Normal and flips rejoin_state
        // to Ineligible so peers stop counting us toward leaderless rejoin.
        let resp = hello
            .call(
                NodeId(2),
                nest_rpc::encode(&HelloReq::Propose(plan.clone()))
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
        assert!(matches!(nest_rpc::decode(&resp), Ok(HelloResp::Ok)));
        assert_eq!(hello.info().rejoin_state, RejoinState::Ineligible);
        assert!(!hello.try_leave_for_normal());
        // A confirmed live cluster without this host closes participation and
        // clears plan state cleanly.
        hello.close_for_live();
        assert!(!hello.st.lock().open);
        assert!(hello.st.lock().accepted.is_none());
        assert!(!hello.st.lock().committed);
        assert_eq!(hello.info().rejoin_state, RejoinState::Ineligible);

        // Conversely, once leaving for Normal succeeds, Propose is refused.
        hello.open_recovery(Some((1, 10)));
        assert!(hello.try_leave_for_normal());
        assert_eq!(hello.info().rejoin_state, RejoinState::Ineligible);
        let resp = hello
            .call(
                NodeId(2),
                nest_rpc::encode(&HelloReq::Propose(plan)).unwrap().into(),
            )
            .await
            .unwrap();
        assert!(matches!(nest_rpc::decode(&resp), Ok(HelloResp::Refused(_))));
        rpc.shutdown();
    }

    /// Mixed-version fail-closed test (#1433 / Review #5121): when leaderless
    /// running peers report `RejoinState::Unknown` (0.10.3 / 0.11.0 / 0.11.3
    /// builds) or `Ineligible`, `decide()` MUST NOT take the leaderless rejoin
    /// path. Once running peers explicitly report `RunningVoter(term, index)`
    /// (and enough voters are present), `decide()` rejoins immediately with the
    /// exact `vote_floor`.
    #[tokio::test]
    async fn leaderless_rejoin_fails_closed_on_unknown_and_ineligible_peers() {
        async fn bind(id: u64) -> Rpc {
            Rpc::bind(nest_rpc::RpcConfig {
                node: NodeId(id),
                cluster: "failclosed".into(),
                secret: b"test".to_vec(),
                listen: "127.0.0.1:0".parse().unwrap(),
                connect_timeout: Duration::from_secs(1),
            })
            .await
            .unwrap()
        }

        // 7-voter cluster (need = 4). Node 1 is returning dirty at (5, 100);
        // nodes 2..=4 are running leaderless; node 5 is also returning dirty;
        // nodes 6..=7 are off.
        let rpcs: Vec<Rpc> = futures::future::join_all((1..=5).map(bind)).await;
        let members: Vec<crate::config::Member> = (1..=7)
            .map(|id| {
                let addr = if id <= 5 {
                    rpcs[(id - 1) as usize].local_addr()
                } else {
                    "127.0.0.1:1".parse().unwrap()
                };
                crate::config::Member {
                    id: NodeId(id),
                    name: format!("n{id}"),
                    addr,
                    lan: None,
                    lanes: None,
                    voter: true,
                }
            })
            .collect();
        let cfg = Config {
            node: crate::config::NodeSection {
                id: NodeId(1),
                name: "n1".into(),
                state_dir: PathBuf::from("/tmp/unused"),
                data_dir: None,
                disk_transfers: None,
                mountpoint: None,
                listen: rpcs[0].local_addr(),
                api_listen: None,
                data_reserve_gib: 0,
                role: crate::config::Role::Fabric,
                lanes_listen: None,
                lanes: 1,
                lanes_fabric: 0,
                counters_listen: None,
            },
            cluster: crate::config::ClusterSection {
                name: "failclosed".into(),
                secret_file: PathBuf::from("/tmp/unused"),
                members,
            },
            fabric: Default::default(),
            fuse: Default::default(),
            hf: Default::default(),
            push: Default::default(),
        };
        for m in &cfg.cluster.members {
            if m.id != NodeId(1) {
                rpcs[0].set_peer(m.id, m.addr);
            }
        }
        let local = Local {
            dirty: true,
            disk: Found::Current,
            raft_log: Some((5, 100)),
            applied: Some((5, 100)),
            incarnation: None,
            refounds: 0,
            learners: vec![],
            set_aside: false,
        };

        let set_peer_info = |rpc: &Rpc, phase: Phase, rs: RejoinState| {
            let mut msg = info(None, Some(0), (5, 100));
            msg.phase = phase;
            msg.rejoin_state = rs;
            let raw = nest_rpc::encode(&HelloResp::Info(Box::new(msg))).unwrap();
            rpc.register(
                service::HELLO,
                Arc::new(move |_: NodeId, _: Bytes| {
                    let raw = raw.clone();
                    async move { Ok(Bytes::from(raw)) }.boxed()
                }),
            );
        };

        // Case 1: 3 running peers on pre-#1433 build (Running + Unknown) + 1
        // recovering peer (RecoveringVoter): MUST fail closed (no rejoin).
        for r in &rpcs[1..=3] {
            set_peer_info(r, Phase::Running { leader: None }, RejoinState::Unknown);
        }
        set_peer_info(
            &rpcs[4],
            Phase::Recovering {
                dirty: true,
                disk_format: Some(nest_raft::RAFT_FORMAT),
                applied: Some((5, 100)),
            },
            RejoinState::RecoveringVoter(5, 100),
        );
        let hello1 = Hello::register(&rpcs[0], local.phase(), None, 0, None);
        let res = tokio::time::timeout(
            Duration::from_millis(900),
            decide(
                &cfg,
                &rpcs[0],
                &hello1,
                &local,
                None,
                Duration::from_secs(10),
            ),
        )
        .await;
        assert!(
            res.is_err(),
            "running peers with RejoinState::Unknown must fail closed and not trigger leaderless rejoin"
        );

        // Case 2: 2 running RunningVoter peers + 1 recovering peer on old build
        // (RejoinState::Unknown) -> only 2 + 1 (me) = 3 < 4 -> MUST fail closed.
        set_peer_info(
            &rpcs[1],
            Phase::Running { leader: None },
            RejoinState::RunningVoter(5, 105),
        );
        set_peer_info(
            &rpcs[2],
            Phase::Running { leader: None },
            RejoinState::RunningVoter(5, 100),
        );
        set_peer_info(
            &rpcs[3],
            Phase::Running { leader: None },
            RejoinState::Ineligible,
        );
        set_peer_info(
            &rpcs[4],
            Phase::Recovering {
                dirty: true,
                disk_format: Some(nest_raft::RAFT_FORMAT),
                applied: Some((5, 100)),
            },
            RejoinState::Unknown,
        );
        let hello2 = Hello::register(&rpcs[0], local.phase(), None, 0, None);
        let res = tokio::time::timeout(
            Duration::from_millis(900),
            decide(
                &cfg,
                &rpcs[0],
                &hello2,
                &local,
                None,
                Duration::from_secs(10),
            ),
        )
        .await;
        assert!(
            res.is_err(),
            "Ineligible running and Unknown recovering peers must not count toward leaderless quorum"
        );

        // Case 3: once peer 5 reports RecoveringVoter(5, 108) (2 running + 2
        // recovering = 4 >= 4), decide() returns Normal with vote_floor = max(105, 108) = (5, 108).
        set_peer_info(
            &rpcs[4],
            Phase::Recovering {
                dirty: true,
                disk_format: Some(nest_raft::RAFT_FORMAT),
                applied: Some((5, 108)),
            },
            RejoinState::RecoveringVoter(5, 108),
        );
        let hello3 = Hello::register(&rpcs[0], local.phase(), None, 0, None);
        let out = tokio::time::timeout(
            Duration::from_secs(3),
            decide(
                &cfg,
                &rpcs[0],
                &hello3,
                &local,
                None,
                Duration::from_secs(10),
            ),
        )
        .await
        .expect("4 eligible voters must trigger rejoin")
        .unwrap();
        assert_eq!(
            out,
            Outcome::Normal {
                vote_floor: Some((5, 108))
            }
        );

        for r in rpcs {
            r.shutdown();
        }
    }
}
