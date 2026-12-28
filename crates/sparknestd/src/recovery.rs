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

/// Full OpenRaft log position `(term, node_id, index)`, matching OpenRaft's
/// `leader_id_adv` total order where `(T, 7, 101) > (T, 1, 102)` (#1433).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LogPos {
    pub term: u64,
    pub node_id: u64,
    pub index: u64,
}

impl LogPos {
    pub fn from_log_id(l: nest_raft::LogId) -> Self {
        let lid = l.committed_leader_id();
        LogPos {
            term: lid.term,
            node_id: lid.node_id,
            index: l.index(),
        }
    }

    pub fn to_log_id(self) -> nest_raft::LogId {
        nest_raft::LogId::new(
            *nest_raft::Vote::new_committed(self.term, self.node_id).leader_id(),
            self.index,
        )
    }

    pub fn from_tuple((term, node_id, index): (u64, u64, u64)) -> Self {
        LogPos {
            term,
            node_id,
            index,
        }
    }

    pub fn to_tuple(self) -> (u64, u64, u64) {
        (self.term, self.node_id, self.index)
    }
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
    /// rejoin (e.g. wiped/uninitialized running node, learner, uncommitted
    /// pending learner promotion, founding 1-voter seed, participant waiting
    /// on a dead seed, non-intact/set-aside/relaxed-dirty disk, or fenced/busy
    /// recovering node).
    Ineligible,
    /// Initialized committed running Raft voter with full OpenRaft log
    /// frontier `max(last_applied, local_committed, last_log_id)`.
    RunningVoter(LogPos),
    /// Uncommitted, unfenced, intact, durable-log recovering voter ready to
    /// rejoin its incarnation, with full OpenRaft effective log
    /// `max(raft_log, applied_log_id)`.
    RecoveringVoter(LogPos),
    /// Recovering host carrying out a committed re-found plan, optionally
    /// reporting the seed's parent-incarnation applied frontier for stale-plan
    /// freshness validation on `under_way` resumption.
    Refounding(Option<LogPos>),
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
    /// True while an incoming `HelloReq::Propose` is fsyncing the durable
    /// rejoin fence to `run.json`, blocking concurrent `try_leave_for_normal`.
    proposing: bool,
    /// Durable rejoin fence loaded from / persisted to `run.json`: while equal
    /// to `Some(st.incarnation)`, this host accepted a re-found proposal out of
    /// that incarnation and MUST NOT rejoin it without a confirmed live
    /// majority (#1433).
    fenced_incarnation: Option<Option<String>>,
    /// Current incarnation's local applied [`LogPos`] from `meta.sqlite`
    /// (used when committing a brand-new re-found plan seeded from this host,
    /// #1433 / Review #5394).
    local_applied: Option<LogPos>,
    /// Parent-incarnation applied frontier of the active committed plan's seed.
    seed_applied: Option<LogPos>,
    /// Local effective [`LogPos`] when this recovering host is an intact,
    /// committed, unfenced, durable-log voter eligible for leaderless rejoin.
    intact_rejoin_log: Option<LogPos>,
    meta: Option<Arc<MetaNode>>,
}

/// The HELLO service and this host's recovery state.
#[derive(Clone)]
pub struct Hello {
    st: Arc<Mutex<State>>,
    runstate: Option<Arc<Mutex<RunState>>>,
}

fn expire_accepted(st: &mut State) {
    if st
        .accepted
        .as_ref()
        .is_some_and(|(_, at)| !st.committed && at.elapsed() > ACCEPT_TTL)
    {
        st.accepted = None;
    }
}

impl Hello {
    /// `mine`: the plan (and its parent-incarnation seed applied position) this
    /// seed host was carrying out when it ended. The others must hear of it
    /// with the first answer, or they could agree on another one.
    pub fn register(
        rpc: &Rpc,
        phase: Phase,
        incarnation: Option<String>,
        refounds: u64,
        mine: Option<(&Plan, Option<LogPos>)>,
        local_applied: Option<LogPos>,
        runstate: Option<Arc<Mutex<RunState>>>,
    ) -> Hello {
        let fenced_incarnation = runstate.as_ref().and_then(|rs| {
            rs.lock()
                .fenced_incarnation()
                .map(|f| f.incarnation.clone())
        });
        let h = Hello {
            st: Arc::new(Mutex::new(State {
                phase,
                incarnation,
                refounds: Some(refounds),
                accepted: mine.map(|(p, _)| (p.clone(), Instant::now())),
                committed: mine.is_some(),
                seed: None,
                open: false,
                proposing: false,
                fenced_incarnation,
                local_applied,
                seed_applied: mine.and_then(|(_, pos)| pos),
                intact_rejoin_log: None,
                meta: None,
            })),
            runstate,
        };
        rpc.register(service::HELLO, Arc::new(h.clone()));
        h
    }

    async fn persist_fence(&self, inc: Option<String>) -> Result<(), String> {
        let Some(rs) = self.runstate.clone() else {
            return Ok(());
        };
        tokio::task::spawn_blocking(move || rs.lock().fence_rejoin(inc))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())
    }

    /// Give up the plan this host was carrying out: it is free for another.
    fn abandon(&self) {
        let mut st = self.st.lock();
        st.accepted = None;
        st.committed = false;
        st.seed_applied = None;
    }

    /// Take part again in `plan`, which the others have committed.
    fn adopt(&self, plan: &Plan, seed_applied: Option<LogPos>) {
        let mut st = self.st.lock();
        st.accepted = Some((plan.clone(), Instant::now()));
        st.committed = true;
        st.seed_applied = seed_applied.or(st.seed_applied);
        st.intact_rejoin_log = None;
    }

    /// Enter the recovery loop: accept re-found proposals and, when this host
    /// is an intact, unfenced, durable-log voter, advertise
    /// `RejoinState::RecoveringVoter`.
    fn open_recovery(&self, intact_rejoin_log: Option<LogPos>) {
        let mut st = self.st.lock();
        st.open = true;
        st.intact_rejoin_log = intact_rejoin_log;
    }

    /// Atomically leave re-found plan participation for normal Raft startup in
    /// the existing incarnation, provided no plan has been committed, accepted,
    /// or durably fenced for this incarnation (nor is a `Propose` fsync in
    /// flight). Enforces single-lock + durable mutual exclusion so a voter can
    /// never double-vote in both a re-found plan and the old incarnation (#1433).
    fn try_leave_for_normal(&self) -> bool {
        let mut st = self.st.lock();
        expire_accepted(&mut st);
        if st.proposing
            || st.committed
            || st.accepted.is_some()
            || st.fenced_incarnation.as_ref() == Some(&st.incarnation)
        {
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
        st.fenced_incarnation = None;
        st.seed_applied = None;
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
        let mut st = self.st.lock();
        // Expire any stale uncommitted acceptance under lock BEFORE building
        // `accepted` and `rejoin_state` so they are always mutually consistent
        // (#1433 / Review #5388).
        expire_accepted(&mut st);
        let (phase, rejoin_state) = match (&st.phase, &st.meta) {
            (Phase::Running { .. }, Some(m)) => (
                Phase::Running {
                    leader: m.leader().map(|l| l.0),
                },
                match m.voter_frontier() {
                    Some(log_id) => RejoinState::RunningVoter(LogPos::from_log_id(log_id)),
                    None => RejoinState::Ineligible,
                },
            ),
            (p, _) => {
                let rs = if st.committed {
                    RejoinState::Refounding(st.seed_applied)
                } else {
                    let free = st.open
                        && !st.proposing
                        && st.accepted.is_none()
                        && st.fenced_incarnation.as_ref() != Some(&st.incarnation);
                    match (free, st.intact_rejoin_log) {
                        (true, Some(pos)) => RejoinState::RecoveringVoter(pos),
                        _ => RejoinState::Ineligible,
                    }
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
                    let fence_inc = {
                        let mut st = me.st.lock();
                        expire_accepted(&mut st);
                        match &st.accepted {
                            _ if !st.open
                                || !matches!(st.phase, Phase::Recovering { .. })
                                || st.proposing =>
                            {
                                Err(HelloResp::Refused("already running".into()))
                            }
                            Some((p, _)) if p.id != plan.id => {
                                Err(HelloResp::Refused(format!("accepted plan {}", p.id)))
                            }
                            _ => {
                                st.proposing = true;
                                st.intact_rejoin_log = None;
                                Ok(st.incarnation.clone())
                            }
                        }
                    };
                    match fence_inc {
                        Err(refused) => refused,
                        Ok(inc) => match me.persist_fence(inc.clone()).await {
                            Err(e) => {
                                me.st.lock().proposing = false;
                                HelloResp::Refused(format!("could not persist rejoin fence: {e}"))
                            }
                            Ok(()) => {
                                let mut st = me.st.lock();
                                st.proposing = false;
                                st.fenced_incarnation = Some(inc);
                                st.intact_rejoin_log = None;
                                if !st.open || !matches!(st.phase, Phase::Recovering { .. }) {
                                    HelloResp::Refused("already running".into())
                                } else {
                                    st.accepted = Some((plan, Instant::now()));
                                    HelloResp::Ok
                                }
                            }
                        },
                    }
                }
                HelloReq::Commit(id) => {
                    let mut st = me.st.lock();
                    if st.accepted.as_ref().is_some_and(|(p, _)| p.id == id) {
                        st.committed = true;
                        st.seed_applied = st.seed_applied.or(st.local_applied);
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
    /// Last full OpenRaft [`nest_raft::LogId`] (`(term, node_id, index)`) in
    /// `raft.sqlite` (log or `last_purged`), when `disk == Found::Current`.
    /// `None` for an empty/uninitialized database.
    pub raft_log: Option<nest_raft::LogId>,
    /// Whether `raft.sqlite` on disk carries durable proof (`durable_log = true`)
    /// that all acknowledged appends before shutdown/power loss were fsynced
    /// (`synchronous=FULL`) and no dirty-rejoin repair is pending (#1433).
    pub durable_log: bool,
    /// Whether `raft.sqlite` on disk still has an incomplete dirty-rejoin
    /// repair pending (`repair_pending = true` or `repair_floor.is_some()`,
    /// #1433 / Review #5394).
    pub repair_pending: bool,
    /// Persisted dirty-rejoin repair floor from `raft.sqlite`, if any
    /// (#1433 / Review #5394).
    pub repair_floor: Option<nest_raft::LogId>,
    /// Fsynced Raft vote (`save_vote`, always `PRAGMA synchronous = FULL`) in
    /// `raft.sqlite`, when `disk == Found::Current`.
    pub saved_vote: Option<nest_raft::Vote>,
    pub applied: Option<(u64, u64)>,
    /// Full applied OpenRaft [`nest_raft::LogId`] (`(term, node_id, index)`)
    /// from `meta.sqlite`.
    pub applied_log_id: Option<nest_raft::LogId>,
    /// Whether this node is a committed voter in `meta.sqlite`'s persisted Raft
    /// `membership` row of `RAFT_FORMAT` (#1433).
    pub committed_voter: bool,
    /// Parent-incarnation applied frontier bound strictly to the active
    /// `run.plan()` (if any), never inherited from a completed earlier re-found
    /// (#1433 / Review #5394).
    pub plan_seed_applied: Option<LogPos>,
    pub incarnation: Option<String>,
    /// See [`Info::refounds`].
    pub refounds: u64,
    /// Non-voting members (learners) recorded in the local metadata before
    /// recovery, used only to warn if an older seed drops them.
    pub learners: Vec<u64>,
    /// A recovery that was interrupted had set the state aside.
    pub set_aside: bool,
    /// Whether `run.json` holds a durable rejoin fence for `incarnation`
    /// (this host previously accepted a re-found proposal out of it, #1433).
    pub rejoin_fenced: bool,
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
        let (raft_log, durable_log, repair_pending, repair_floor, saved_vote) = if disk
            == Found::Current
        {
            let (repair_pending, repair_floor) = LogStore::repair_state_on_disk(&raft_path)
                .context("reading raft.sqlite repair state")?;
            (
                LogStore::last_log_id(&raft_path).context("reading raft.sqlite log position")?,
                LogStore::is_durable_log_on_disk(&raft_path)
                    .context("reading raft.sqlite durable_log flag")?,
                repair_pending,
                repair_floor,
                LogStore::saved_vote(&raft_path).context("reading raft.sqlite saved vote")?,
            )
        } else {
            (None, false, false, None, None)
        };
        let meta = dir.join("meta.sqlite");
        let applied_log_id = nest_raft::seed::applied_log_id_of(&meta)?;
        let applied = applied_log_id.map(|l| (l.committed_leader_id().term, l.index()));
        let existing = nest_meta::schema::open_existing(&meta)?;
        let (refounds, learners, committed_voter, meta_seed_applied) = match existing {
            Some(c) => (
                nest_raft::seed::refounds_of(&c)?,
                nest_raft::seed::known_learners(&c)?.into_keys().collect(),
                nest_raft::seed::is_committed_voter(&c, node)?,
                nest_raft::seed::seed_applied_of(&c)?.map(LogPos::from_log_id),
            ),
            None => (0, vec![], false, None),
        };
        let inc = incarnation(dir)?;
        // Bind `plan_seed_applied` strictly to an active `run.plan()`:
        // - When `plan` is already installed (`inc == Some(p.id)`), read
        //   `meta_seed_applied` (already keyed by `p.id`) or `run.seed_applied_for(p.id)`.
        // - When still on the parent incarnation before installing `p`, use
        //   `run.seed_applied_for(p.id)` or the current incarnation's `applied_log_id`.
        // - When no plan is active (`run.plan().is_none()`), leave `None` so
        //   a subsequent re-found never inherits a prior re-found's seed position.
        let plan_seed_applied = run.plan().and_then(|p| {
            if inc.as_deref() == Some(p.id.as_str()) {
                meta_seed_applied.or_else(|| run.seed_applied_for(&p.id).map(LogPos::from_tuple))
            } else {
                run.seed_applied_for(&p.id)
                    .map(LogPos::from_tuple)
                    .or_else(|| applied_log_id.map(LogPos::from_log_id))
            }
        });
        let rejoin_fenced = run.is_rejoin_fenced(inc.as_deref());
        Ok(Local {
            dirty,
            disk,
            raft_log,
            durable_log,
            repair_pending,
            repair_floor,
            saved_vote,
            applied,
            applied_log_id,
            committed_voter,
            plan_seed_applied,
            incarnation: inc,
            refounds,
            learners,
            set_aside: run.was_set_aside(),
            rejoin_fenced,
        })
    }

    /// Effective full OpenRaft [`nest_raft::LogId`] (`(term, node_id, index)`)
    /// this host starts Raft with on a normal rejoin (matching openraft's
    /// `get_initial_state`, which advances past `applied_log_id`).
    pub fn effective_log(&self) -> Option<nest_raft::LogId> {
        self.raft_log.max(self.applied_log_id)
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
    /// running or recovering voter whose full OpenRaft [`nest_raft::LogId`]
    /// frontier is further ahead (#1433).
    Normal {
        vote_floor: Option<nest_raft::LogId>,
    },
    /// Join a running cluster afresh, adopting its incarnation.
    Join(Option<String>),
    Refound(Plan),
}

fn vote_floor_for(local: &Local, max_frontier: Option<LogPos>) -> Option<nest_raft::LogId> {
    let max_id = max_frontier.map(LogPos::to_log_id);
    let persisted = local.repair_floor;
    if !local.dirty && persisted.is_none() {
        return None;
    }
    let candidate = match (max_id, persisted) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    let effective = local.effective_log();
    match (effective, candidate) {
        (Some(cur), Some(floor)) if cur < floor => Some(floor),
        (None, Some(floor)) => Some(floor),
        // Keep enforcing an unfinished persisted `repair_floor` until
        // `clear_repair_floor` / `complete_repair` durably fsyncs past it.
        (_, Some(_)) if persisted.is_some() => persisted,
        _ => None,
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
/// it was restarted. The seed host must still be at it, or be this one, this
/// host must not have gone on to a later incarnation, and (when still on the
/// parent incarnation) this host's applied metadata must not have advanced
/// beyond the seed's recorded applied frontier (#1433 / Review #5388).
fn under_way<'a>(
    infos: &'a BTreeMap<u64, Info>,
    me: u64,
    local: &Local,
) -> Option<(&'a Plan, Option<LogPos>)> {
    if local.incarnation.is_none() && local.applied.is_none() {
        // No metadata: what this host has gone on to is not known.
        return None;
    }
    let committed = |i: &Info| i.committed && matches!(i.phase, Phase::Recovering { .. });
    let local_applied_pos = local.applied_log_id.map(LogPos::from_log_id);
    infos
        .values()
        .filter(|i| committed(i))
        .filter_map(|i| i.accepted.as_ref())
        .find_map(|p| {
            if !p.participants.contains(&me) || !p.fits(local.incarnation.as_deref()) {
                return None;
            }
            let seed_info = if p.seed == me {
                None
            } else {
                let s = infos.get(&p.seed)?;
                if !committed(s) || s.accepted.as_ref() != Some(p) {
                    return None;
                }
                Some(s)
            };
            let seed_applied = seed_info.and_then(|s| match s.rejoin_state {
                RejoinState::Refounding(pos) => pos,
                _ => None,
            });
            // If we have not yet installed `p` (still on the parent
            // incarnation) and our applied metadata has already moved strictly
            // past `p`'s seed frontier, `p` is stale and must NOT overwrite
            // our newer committed writes.
            if local.incarnation.as_deref() != Some(p.id.as_str())
                && let (Some(ours), Some(theirs)) = (local_applied_pos, seed_applied)
                && ours > theirs
            {
                tracing::warn!(
                    plan = %p.id,
                    ?ours,
                    ?theirs,
                    "refusing to resume stale re-found plan whose seed is behind local applied metadata"
                );
                return None;
            }
            Some((p, seed_applied))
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
        && !local.repair_pending
        && local.repair_floor.is_none()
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
        && local.applied_log_id.is_some()
        && local.committed_voter;
    let intact_voter = intact_disk && !local.set_aside && plan.is_none() && !local.rejoin_fenced;
    // Leaderless rejoin requires durable Raft log proof when dirty (`durable_log`),
    // guaranteeing this voter never silently rolled back an acknowledged append
    // even if another survivor holding a committed suffix is partitioned,
    // delayed on HELLO, or running a pre-#1433 build (#1433 / Review #5388).
    let can_leaderless_rejoin = intact_voter
        && !local.repair_pending
        && local.repair_floor.is_none()
        && (!local.dirty || local.durable_log);
    let intact_rejoin_log = can_leaderless_rejoin
        .then(|| local.effective_log().map(LogPos::from_log_id))
        .flatten();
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
                    RejoinState::RunningVoter(pos) => Some(pos),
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
        if let Some((p, seed_applied)) = mine
            .map(|p| (p, local.plan_seed_applied))
            .or_else(|| under_way(&infos, me, local))
        {
            tracing::warn!(plan = %p.id, seed = p.seed, "carrying on with an interrupted re-found");
            warn_in_doubt(cfg, &here, p);
            warn_older_seed(cfg, local, &infos, p);
            hello.adopt(p, seed_applied);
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
        // Safety (zero split-brain, zero committed-entry overwrite):
        // - `intact_voter` requires configured + committed Raft voter
        //   membership, gapless current-format raft.sqlite with non-empty log,
        //   applied metadata, `!set_aside`, `plan.is_none()`, and no durable
        //   re-found proposal fence (`!rejoin_fenced`).
        // - Leaderless rejoin additionally requires `!dirty || durable_log`
        //   (on-disk proof that voter `raft.sqlite` appends were fsynced under
        //   `synchronous=FULL`), so no voter in the rejoin quorum suffered
        //   silent WAL rollback even if another voter is partitioned, delayed
        //   on HELLO, or running a pre-#1433 build.
        // - Strictly fail-closed on RejoinState::Unknown (older builds) and
        //   RejoinState::Ineligible (wiped/uninitialized, learners, pending
        //   uncommitted learner promotions, founding seeds, dead-seed
        //   participants, set-aside, relaxed-dirty, or fenced/busy peers).
        // - `hello.try_leave_for_normal()` atomically checks `!proposing &&
        //   !committed && accepted.is_none() && !fenced` and sets `open=false`.
        // - Full OpenRaft LogId `(term, node_id, index)` is preserved end-to-end
        //   for `vote_floor` defense-in-depth.
        let mut running_voters_count = 0usize;
        if intact_voter {
            let running_voters: BTreeMap<u64, LogPos> = infos
                .iter()
                .filter_map(|(id, i)| {
                    if voters.contains(id)
                        && matches!(i.phase, Phase::Running { .. })
                        && i.incarnation == local.incarnation
                        && let RejoinState::RunningVoter(pos) = i.rejoin_state
                    {
                        Some((*id, pos))
                    } else {
                        None
                    }
                })
                .collect();
            running_voters_count = running_voters.len();
            let recovering_voters: BTreeMap<u64, LogPos> = infos
                .iter()
                .filter_map(|(id, i)| {
                    if voters.contains(id)
                        && matches!(i.phase, Phase::Recovering { .. })
                        && i.incarnation == local.incarnation
                        && !i.committed
                        && i.accepted.is_none()
                        && let RejoinState::RecoveringVoter(pos) = i.rejoin_state
                    {
                        Some((*id, pos))
                    } else {
                        None
                    }
                })
                .collect();
            let recovering_same = 1 + recovering_voters.len();
            // Fsynced-Vote Exact-Leader Rejoin (ADR-026 + #1433): even in
            // relaxed mode (`!durable_log`), `save_vote` is ALWAYS fsynced
            // under `synchronous=FULL` and never rolls back. If a running voter
            // `id` currently leads in the EXACT committed `(term, id)` already
            // fsynced in `local.saved_vote` (and has appended in `(term, id)`),
            // then:
            //   1. This host never voted for or accepted entries from any
            //      higher leader > (term, id).
            //   2. Any higher leader > (term, id) that committed an entry
            //      fsynced `vote > (term, id)` on a quorum Q, leaving <= N - Q
            //      < Q voters matching `(term, id)` — so a stale leader plus
            //      matching returnees can never form a quorum.
            //   3. Running `id` suffered zero WAL rollback and holds every
            //      entry committed in <= (term, id), and `vote_floor` (`>= pos`)
            //      protects against electing a staler candidate if `id` later
            //      crashes.
            let same_committed_leader = local.saved_vote.is_some_and(|v| {
                v.is_committed()
                    && infos.iter().any(|(id, i)| {
                        voters.contains(id)
                            && i.phase == Phase::Running { leader: Some(*id) }
                            && i.incarnation == local.incarnation
                            && matches!(
                                i.rejoin_state,
                                RejoinState::RunningVoter(pos)
                                    if pos.term == v.leader_id().term
                                        && pos.node_id == *id
                                        && *id == v.leader_id().node_id
                            )
                    })
            });
            let rejoin_quorum = (can_leaderless_rejoin || same_committed_leader)
                && !running_voters.is_empty()
                && running_voters.len() + recovering_same >= need;
            if rejoin_quorum && hello.try_leave_for_normal() {
                let max_frontier = running_voters
                    .values()
                    .copied()
                    .chain(recovering_voters.values().copied())
                    .max();
                let vote_floor = vote_floor_for(local, max_frontier);
                tracing::info!(
                    running = running_voters.len(),
                    recovering = recovering_same,
                    need,
                    same_committed_leader,
                    ?vote_floor,
                    "recovery: rejoining running voters of the same incarnation"
                );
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
                let seed_applied = if seed == me {
                    local.applied_log_id.map(LogPos::from_log_id)
                } else {
                    here.get(&seed).and_then(|i| match i.rejoin_state {
                        RejoinState::RecoveringVoter(pos) => Some(pos),
                        RejoinState::Refounding(pos) => pos,
                        _ => None,
                    })
                };
                let plan = Plan {
                    id: Plan::new_id(of_seed),
                    coordinator: me,
                    seed,
                    participants: here.keys().copied().collect(),
                };
                if let Some(p) = propose(rpc, hello, &plan, need, seed_applied).await {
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
async fn propose(
    rpc: &Rpc,
    hello: &Hello,
    plan: &Plan,
    need: usize,
    seed_applied: Option<LogPos>,
) -> Option<Plan> {
    let (inc, prev_rejoin_log) = {
        let mut st = hello.st.lock();
        expire_accepted(&mut st);
        if !st.open || st.proposing || st.committed {
            return None;
        }
        match &st.accepted {
            Some((p, _)) if p.id != plan.id => return None,
            _ => {
                st.accepted = Some((plan.clone(), Instant::now()));
                let prev = st.intact_rejoin_log.take();
                (st.incarnation.clone(), prev)
            }
        }
    };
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
        let mut st = hello.st.lock();
        st.accepted = None;
        if st.fenced_incarnation.as_ref() != Some(&st.incarnation) {
            st.intact_rejoin_log = prev_rejoin_log;
        }
        return None;
    }
    // Durably fence rejoin on the coordinator BEFORE committing and sending
    // `Commit(plan.id)` to peers (#1433 / Review #5388).
    if let Err(e) = hello.persist_fence(inc.clone()).await {
        tracing::warn!(plan = %plan.id, error = %e, "could not persist coordinator rejoin fence; aborting re-found commit");
        let mut st = hello.st.lock();
        st.accepted = None;
        if st.fenced_incarnation.as_ref() != Some(&st.incarnation) {
            st.intact_rejoin_log = prev_rejoin_log;
        }
        return None;
    }
    {
        let mut st = hello.st.lock();
        st.fenced_incarnation = Some(inc);
        st.seed_applied = if plan.seed == plan.coordinator {
            seed_applied.or(st.local_applied)
        } else {
            seed_applied
        };
        st.committed = true;
    }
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
        ours.rejoin_state = RejoinState::RunningVoter(LogPos {
            term: 7,
            node_id: 3,
            index: 42,
        });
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
            RejoinState::RunningVoter(LogPos {
                term: 7,
                node_id: 3,
                index: 42,
            }),
            RejoinState::RecoveringVoter(LogPos {
                term: 5,
                node_id: 1,
                index: 19,
            }),
            RejoinState::Refounding(Some(LogPos {
                term: 5,
                node_id: 7,
                index: 101,
            })),
            RejoinState::Refounding(None),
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

    fn pos(term: u64, node_id: u64, index: u64) -> LogPos {
        LogPos {
            term,
            node_id,
            index,
        }
    }

    fn lid(term: u64, node_id: u64, index: u64) -> nest_raft::LogId {
        pos(term, node_id, index).to_log_id()
    }

    fn mk_local(
        dirty: bool,
        raft_log: Option<LogPos>,
        applied: Option<LogPos>,
        durable_log: bool,
        committed_voter: bool,
        set_aside: bool,
        rejoin_fenced: bool,
    ) -> Local {
        Local {
            dirty,
            disk: Found::Current,
            raft_log: raft_log.map(LogPos::to_log_id),
            durable_log,
            repair_pending: false,
            repair_floor: None,
            saved_vote: None,
            applied: applied.map(|p| (p.term, p.index)),
            applied_log_id: applied.map(LogPos::to_log_id),
            committed_voter,
            plan_seed_applied: None,
            incarnation: None,
            refounds: 0,
            learners: vec![],
            set_aside,
            rejoin_fenced,
        }
    }

    /// Full OpenRaft `(term, node_id, index)` ordering in `vote_floor_for`:
    /// `(5, 7, 101)` strictly outranks `(5, 1, 102)` (#1433 / Review #5388).
    #[test]
    fn vote_floor_only_applies_to_dirty_voters_behind_full_log_id_frontier() {
        let mk = |dirty, r, a| mk_local(dirty, r, a, true, true, false, false);
        // Clean voter never takes a vote floor.
        assert_eq!(
            vote_floor_for(
                &mk(false, Some(pos(5, 1, 10)), Some(pos(5, 1, 10))),
                Some(pos(5, 1, 12))
            ),
            None
        );
        // Dirty voter behind frontier gets floor.
        assert_eq!(
            vote_floor_for(
                &mk(true, Some(pos(5, 1, 10)), Some(pos(5, 1, 10))),
                Some(pos(5, 1, 12))
            ),
            Some(lid(5, 1, 12))
        );
        // Same-term, different-leader: local `(5, 1, 102)` is strictly behind
        // frontier `(5, 7, 101)` under OpenRaft `leader_id_adv`, so vote_floor
        // MUST be set to `(5, 7, 101)`!
        assert_eq!(
            vote_floor_for(
                &mk(true, Some(pos(5, 1, 102)), Some(pos(5, 1, 102))),
                Some(pos(5, 7, 101))
            ),
            Some(lid(5, 7, 101))
        );
        // Conversely, local `(5, 7, 101)` is strictly ahead of `(5, 1, 102)`.
        assert_eq!(
            vote_floor_for(
                &mk(true, Some(pos(5, 7, 101)), Some(pos(5, 7, 101))),
                Some(pos(5, 1, 102))
            ),
            None
        );
        // Higher term always outranks lower term.
        assert_eq!(
            vote_floor_for(
                &mk(true, Some(pos(6, 1, 1)), Some(pos(5, 1, 10))),
                Some(pos(5, 7, 101))
            ),
            None
        );
        assert_eq!(
            vote_floor_for(&mk(true, Some(pos(5, 1, 10)), Some(pos(5, 1, 10))), None),
            None
        );
    }

    #[tokio::test]
    async fn leave_for_normal_propose_durable_fence_and_expired_info_consistency() {
        let dir = tempfile::tempdir().unwrap();
        let (rs, _) = RunState::begin(dir.path(), "boot-1").unwrap();
        let rs = Arc::new(Mutex::new(rs));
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
            Some(pos(1, 1, 10)),
            Some(rs.clone()),
        );
        hello.open_recovery(Some(pos(1, 1, 10)));
        assert_eq!(
            hello.info().rejoin_state,
            RejoinState::RecoveringVoter(pos(1, 1, 10))
        );
        let plan = Plan {
            id: "p1-".into(),
            coordinator: 2,
            seed: 2,
            participants: vec![1, 2, 3],
        };
        // Accepting a proposal durably fences rejoin in run.json, flips
        // rejoin_state to Ineligible, and blocks try_leave_for_normal.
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
        assert!(rs.lock().is_rejoin_fenced(None));
        assert_eq!(hello.info().rejoin_state, RejoinState::Ineligible);
        assert!(!hello.try_leave_for_normal());

        // Even after ACCEPT_TTL expires:
        // 1. `hello.info()` clears `accepted` to `None` under the lock (never
        //    serializing stale `accepted: Some(_)` inconsistently);
        // 2. Durable fence STILL keeps `rejoin_state == Ineligible` and blocks
        //    `try_leave_for_normal()` across TTL expiry and restarts!
        {
            let mut st = hello.st.lock();
            st.accepted = Some((
                plan.clone(),
                Instant::now() - ACCEPT_TTL - Duration::from_secs(1),
            ));
        }
        let after_ttl = hello.info();
        assert!(
            after_ttl.accepted.is_none(),
            "expired uncommitted acceptance must be cleared before serializing Info"
        );
        assert_eq!(
            after_ttl.rejoin_state,
            RejoinState::Ineligible,
            "durable proposal fence must survive ACCEPT_TTL expiry"
        );
        assert!(!hello.try_leave_for_normal());

        // Restarting from run.json preserves the durable rejoin fence.
        let (rs_restarted, _) = RunState::begin(dir.path(), "boot-2").unwrap();
        assert!(rs_restarted.is_rejoin_fenced(None));

        // A confirmed live cluster without this host closes participation and
        // clears plan state cleanly.
        hello.close_for_live();
        assert!(!hello.st.lock().open);
        assert!(hello.st.lock().accepted.is_none());
        assert!(!hello.st.lock().committed);
        assert_eq!(hello.info().rejoin_state, RejoinState::Ineligible);

        // Conversely, once leaving for Normal succeeds (unfenced), Propose is refused.
        hello.open_recovery(Some(pos(1, 1, 10)));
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

    /// Review #5388 [IMPORTANT] #1: two running voters + two returnees whose
    /// in-memory acceptance expired (unfenced): `Hello::info()` clears expired
    /// `accepted` under the lock so both advertise `accepted: None` and
    /// `RecoveringVoter` consistently, avoiding mutual exclusion.
    #[tokio::test]
    async fn expired_acceptance_clears_consistently_for_two_running_two_returning() {
        async fn bind(id: u64) -> Rpc {
            Rpc::bind(nest_rpc::RpcConfig {
                node: NodeId(id),
                cluster: "expire".into(),
                secret: b"test".to_vec(),
                listen: "127.0.0.1:0".parse().unwrap(),
                connect_timeout: Duration::from_secs(1),
            })
            .await
            .unwrap()
        }
        // 7 voters (need=4): n1 and n2 are recovering with expired uncommitted
        // acceptance (no fence); n3 and n4 are running voters; n5..=n7 are off.
        let rpcs: Vec<Rpc> = futures::future::join_all((1..=4).map(bind)).await;
        let members: Vec<crate::config::Member> = (1..=7)
            .map(|id| {
                let addr = if id <= 4 {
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
        let mk_cfg = |id: u64| Config {
            node: crate::config::NodeSection {
                id: NodeId(id),
                name: format!("n{id}"),
                state_dir: PathBuf::from("/tmp/unused"),
                data_dir: None,
                disk_transfers: None,
                mountpoint: None,
                listen: rpcs[(id - 1) as usize].local_addr(),
                api_listen: None,
                data_reserve_gib: 0,
                role: crate::config::Role::Fabric,
                lanes_listen: None,
                lanes: 1,
                lanes_fabric: 0,
                counters_listen: None,
            },
            cluster: crate::config::ClusterSection {
                name: "expire".into(),
                secret_file: PathBuf::from("/tmp/unused"),
                members: members.clone(),
            },
            fabric: Default::default(),
            fuse: Default::default(),
            hf: Default::default(),
            push: Default::default(),
        };
        for (idx, rpc) in rpcs.iter().enumerate().take(2) {
            for m in &members {
                if m.id != NodeId((idx + 1) as u64) {
                    rpc.set_peer(m.id, m.addr);
                }
            }
        }
        for r in &rpcs[2..4] {
            let mut msg = info(None, Some(0), (5, 100));
            msg.phase = Phase::Running { leader: None };
            msg.rejoin_state = RejoinState::RunningVoter(pos(5, 3, 100));
            let raw = nest_rpc::encode(&HelloResp::Info(Box::new(msg))).unwrap();
            r.register(
                service::HELLO,
                Arc::new(move |_: NodeId, _: Bytes| {
                    let raw = raw.clone();
                    async move { Ok(Bytes::from(raw)) }.boxed()
                }),
            );
        }
        let local = mk_local(
            true,
            Some(pos(5, 3, 100)),
            Some(pos(5, 3, 100)),
            true,
            true,
            false,
            false,
        );
        let expired_plan = Plan {
            id: "old-".into(),
            coordinator: 7,
            seed: 7,
            participants: vec![1, 2, 7],
        };
        let h1 = Hello::register(&rpcs[0], local.phase(), None, 0, None, None, None);
        let h2 = Hello::register(&rpcs[1], local.phase(), None, 0, None, None, None);
        for h in [&h1, &h2] {
            h.st.lock().accepted = Some((
                expired_plan.clone(),
                Instant::now() - ACCEPT_TTL - Duration::from_secs(1),
            ));
        }
        let (cfg1, cfg2) = (mk_cfg(1), mk_cfg(2));
        let (r1, r2) = tokio::time::timeout(
            Duration::from_secs(3),
            futures::future::join(
                decide(&cfg1, &rpcs[0], &h1, &local, None, Duration::from_secs(10)),
                decide(&cfg2, &rpcs[1], &h2, &local, None, Duration::from_secs(10)),
            ),
        )
        .await
        .expect("both expired returnees must agree and rejoin without mutual exclusion");
        assert_eq!(r1.unwrap(), Outcome::Normal { vote_floor: None });
        assert_eq!(r2.unwrap(), Outcome::Normal { vote_floor: None });
        for r in rpcs {
            r.shutdown();
        }
    }

    /// Review #5388 [BLOCKER] #2 Layer 2: `under_way` refuses a stale committed
    /// plan whose seed applied frontier is strictly behind this host's applied
    /// metadata in the parent incarnation.
    #[test]
    fn under_way_rejects_stale_plan_behind_local_applied_metadata() {
        let plan = Plan {
            id: "stale-".into(),
            coordinator: 1,
            seed: 1,
            participants: vec![1, 2],
        };
        let mut seed_info = info(None, Some(0), (5, 10));
        seed_info.committed = true;
        seed_info.accepted = Some(plan.clone());
        seed_info.rejoin_state = RejoinState::Refounding(Some(pos(5, 1, 10)));
        let infos = BTreeMap::from([(1u64, seed_info)]);

        // Host 2 has NOT moved past seed's `(5, 1, 10)` -> allowed to resume.
        let at_seed = mk_local(
            true,
            Some(pos(5, 1, 10)),
            Some(pos(5, 1, 10)),
            true,
            true,
            false,
            true,
        );
        assert_eq!(
            under_way(&infos, 2, &at_seed).map(|(p, _)| p.id.as_str()),
            Some("stale-")
        );

        // Host 2 rejoined C and applied newer entry `(6, 2, 11)` -> MUST refuse!
        let newer = mk_local(
            true,
            Some(pos(6, 2, 11)),
            Some(pos(6, 2, 11)),
            true,
            true,
            false,
            false,
        );
        assert!(
            under_way(&infos, 2, &newer).is_none(),
            "under_way must refuse stale plan when local applied metadata advanced beyond seed"
        );

        // Same-term higher leader `(5, 3, 9) > (5, 1, 10)` under leader_id_adv -> MUST refuse!
        let same_term_higher = mk_local(
            true,
            Some(pos(5, 3, 9)),
            Some(pos(5, 3, 9)),
            true,
            true,
            false,
            false,
        );
        assert!(under_way(&infos, 2, &same_term_higher).is_none());
    }

    /// Mixed-version, relaxed-dirty, set-aside, stale-config, and full LogId
    /// fail-closed tests (#1433 / Reviews #5121 & #5388).
    #[tokio::test]
    async fn leaderless_rejoin_fails_closed_on_unknown_ineligible_relaxed_set_aside_and_uncommitted_voter()
     {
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

        // 7-voter cluster (need = 4). Node 1 is returning dirty at (5, 1, 102);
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
        let local_ok = mk_local(
            true,
            Some(pos(5, 1, 102)),
            Some(pos(5, 1, 102)),
            true,
            true,
            false,
            false,
        );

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
            RejoinState::RecoveringVoter(pos(5, 1, 100)),
        );
        let hello1 = Hello::register(&rpcs[0], local_ok.phase(), None, 0, None, None, None);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(800),
                decide(
                    &cfg,
                    &rpcs[0],
                    &hello1,
                    &local_ok,
                    None,
                    Duration::from_secs(10),
                ),
            )
            .await
            .is_err(),
            "running peers with RejoinState::Unknown must fail closed"
        );

        // Case 2: 2 running RunningVoter peers + 1 recovering peer on old build
        // (RejoinState::Unknown) -> only 2 + 1 (me) = 3 < 4 -> MUST fail closed.
        set_peer_info(
            &rpcs[1],
            Phase::Running { leader: None },
            RejoinState::RunningVoter(pos(5, 7, 101)),
        );
        set_peer_info(
            &rpcs[2],
            Phase::Running { leader: None },
            RejoinState::RunningVoter(pos(5, 1, 100)),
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
        let hello2 = Hello::register(&rpcs[0], local_ok.phase(), None, 0, None, None, None);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(800),
                decide(
                    &cfg,
                    &rpcs[0],
                    &hello2,
                    &local_ok,
                    None,
                    Duration::from_secs(10),
                ),
            )
            .await
            .is_err(),
            "Ineligible running and Unknown recovering peers must not count toward leaderless quorum"
        );

        // Make peer 5 a valid RecoveringVoter so peers 2, 3, 5 = 3 eligible
        // peers (so only node 1's own eligibility is tested below).
        set_peer_info(
            &rpcs[4],
            Phase::Recovering {
                dirty: true,
                disk_format: Some(nest_raft::RAFT_FORMAT),
                applied: Some((5, 100)),
            },
            RejoinState::RecoveringVoter(pos(5, 1, 100)),
        );

        // Case 3a ([BLOCKER] #1): dirty host with durable_log == false MUST fail closed!
        let local_relaxed = mk_local(
            true,
            Some(pos(5, 1, 102)),
            Some(pos(5, 1, 102)),
            false,
            true,
            false,
            false,
        );
        let hello_relaxed =
            Hello::register(&rpcs[0], local_relaxed.phase(), None, 0, None, None, None);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(800),
                decide(
                    &cfg,
                    &rpcs[0],
                    &hello_relaxed,
                    &local_relaxed,
                    None,
                    Duration::from_secs(10),
                ),
            )
            .await
            .is_err(),
            "dirty voter without durable_log proof must fail closed on leaderless rejoin"
        );
        assert_eq!(hello_relaxed.info().rejoin_state, RejoinState::Ineligible);

        // Case 3b ([IMPORTANT] #2): set_aside host MUST fail closed!
        let local_set_aside = mk_local(
            true,
            Some(pos(5, 1, 102)),
            Some(pos(5, 1, 102)),
            true,
            true,
            true,
            false,
        );
        let hello_sa =
            Hello::register(&rpcs[0], local_set_aside.phase(), None, 0, None, None, None);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(800),
                decide(
                    &cfg,
                    &rpcs[0],
                    &hello_sa,
                    &local_set_aside,
                    None,
                    Duration::from_secs(10),
                ),
            )
            .await
            .is_err(),
            "set_aside host must not rejoin leaderless minority"
        );
        assert_eq!(hello_sa.info().rejoin_state, RejoinState::Ineligible);

        // Case 3c ([IMPORTANT] #2): stale config (voter=true in config, but
        // committed_voter == false in meta.sqlite) MUST fail closed!
        let local_non_voter = mk_local(
            true,
            Some(pos(5, 1, 102)),
            Some(pos(5, 1, 102)),
            true,
            false,
            false,
            false,
        );
        let hello_nv =
            Hello::register(&rpcs[0], local_non_voter.phase(), None, 0, None, None, None);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(800),
                decide(
                    &cfg,
                    &rpcs[0],
                    &hello_nv,
                    &local_non_voter,
                    None,
                    Duration::from_secs(10),
                ),
            )
            .await
            .is_err(),
            "host without committed voter membership in meta.sqlite must fail closed"
        );
        assert_eq!(hello_nv.info().rejoin_state, RejoinState::Ineligible);

        // Case 3d ([BLOCKER] #2): durably fenced host MUST fail closed!
        let local_fenced = mk_local(
            true,
            Some(pos(5, 1, 102)),
            Some(pos(5, 1, 102)),
            true,
            true,
            false,
            true,
        );
        let hello_fenced =
            Hello::register(&rpcs[0], local_fenced.phase(), None, 0, None, None, None);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(800),
                decide(
                    &cfg,
                    &rpcs[0],
                    &hello_fenced,
                    &local_fenced,
                    None,
                    Duration::from_secs(10),
                ),
            )
            .await
            .is_err(),
            "host with durable rejoin fence must fail closed"
        );

        // Case 4 ([BLOCKER] #3): eligible durable-log voter at `(5, 1, 102)`
        // sees peer 2 at `(5, 7, 101)` -> rejoins with exact `vote_floor = (5, 7, 101)`!
        let hello_ok = Hello::register(&rpcs[0], local_ok.phase(), None, 0, None, None, None);
        let out = tokio::time::timeout(
            Duration::from_secs(3),
            decide(
                &cfg,
                &rpcs[0],
                &hello_ok,
                &local_ok,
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
                vote_floor: Some(lid(5, 7, 101))
            }
        );

        // Case 5 (Fsynced-Vote Exact-Leader Rejoin): a relaxed dirty voter
        // (`durable_log == false`) may rejoin an unconfirmed running leader `2`
        // ONLY when its fsynced `saved_vote` matches `2`'s exact committed
        // `(term, node_id)` — never when `saved_vote` moved to a higher term.
        let mut stale_leader = info(None, Some(0), (5, 101));
        stale_leader.phase = Phase::Running { leader: Some(2) };
        stale_leader.rejoin_state = RejoinState::RunningVoter(pos(5, 2, 101));
        let raw_leader = nest_rpc::encode(&HelloResp::Info(Box::new(stale_leader))).unwrap();
        rpcs[1].register(
            service::HELLO,
            Arc::new(move |_: NodeId, _: Bytes| {
                let raw = raw_leader.clone();
                async move { Ok(Bytes::from(raw)) }.boxed()
            }),
        );
        // Relaxed dirty voter whose fsynced vote moved to term 6 MUST fail closed
        // against stale term-5 leader 2.
        let mut local_moved_on = mk_local(
            true,
            Some(pos(5, 2, 99)),
            Some(pos(5, 2, 99)),
            false,
            true,
            false,
            false,
        );
        local_moved_on.saved_vote = Some(nest_raft::Vote::new_committed(6, 7));
        let hello_moved =
            Hello::register(&rpcs[0], local_moved_on.phase(), None, 0, None, None, None);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(800),
                decide(
                    &cfg,
                    &rpcs[0],
                    &hello_moved,
                    &local_moved_on,
                    None,
                    Duration::from_secs(10),
                ),
            )
            .await
            .is_err(),
            "relaxed dirty voter with higher fsynced vote (term 6) must NOT rejoin stale term-5 leader"
        );
        // Relaxed dirty voter whose fsynced vote IS exact `(5, 2, committed)`
        // safely rejoins running leader 2 with `vote_floor = (5, 2, 101)`.
        let mut local_same_leader = mk_local(
            true,
            Some(pos(5, 2, 99)),
            Some(pos(5, 2, 99)),
            false,
            true,
            false,
            false,
        );
        local_same_leader.saved_vote = Some(nest_raft::Vote::new_committed(5, 2));
        let hello_same = Hello::register(
            &rpcs[0],
            local_same_leader.phase(),
            None,
            0,
            None,
            None,
            None,
        );
        let out_same = tokio::time::timeout(
            Duration::from_secs(3),
            decide(
                &cfg,
                &rpcs[0],
                &hello_same,
                &local_same_leader,
                None,
                Duration::from_secs(10),
            ),
        )
        .await
        .expect("exact committed leader match must safely rejoin")
        .unwrap();
        assert_eq!(
            out_same,
            Outcome::Normal {
                vote_floor: Some(lid(5, 2, 101))
            }
        );

        for r in rpcs {
            r.shutdown();
        }
    }

    /// Review #5394 [IMPORTANT] #1: across successive re-founds (`I0 -> I1 -> I2`),
    /// `Local::read` and `Hello` must advertise `I1`'s actual `applied_log_id`
    /// when starting `I2`, NEVER `I0`'s stale `refound_seed_applied` stored in
    /// `I1`'s `meta.sqlite`.
    #[tokio::test]
    async fn successive_refounds_do_not_inherit_stale_parent_seed_applied() {
        let dir = tempfile::tempdir().unwrap();
        let meta_i0 = dir.path().join("meta-i0.sqlite");
        {
            let c = nest_meta::open_write(&meta_i0).unwrap();
            c.execute_batch(
                "CREATE TABLE IF NOT EXISTS sm_state (k TEXT PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;",
            )
            .unwrap();
            c.execute(
                "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('last_applied', ?1)",
                rusqlite::params![nest_rpc::encode(&Some((1u64, 1u64, 100u64))).unwrap()],
            )
            .unwrap();
        }
        // Build I1 seed from I0 (last_applied = (1, 1, 100)), install as meta.sqlite,
        // then advance I1 to (1, 1, 20) (lower index than I0's 100!).
        let seed_i1 = dir.path().join("seed-i1.sqlite");
        let inc1 = "1111111111111111-";
        nest_raft::seed::build(&meta_i0, &seed_i1, inc1).unwrap();
        std::fs::copy(&seed_i1, dir.path().join("meta.sqlite")).unwrap();
        {
            let c = nest_meta::open_write(&dir.path().join("meta.sqlite")).unwrap();
            assert_eq!(
                nest_raft::seed::seed_applied_of(&c).unwrap(),
                Some(lid(1, 1, 100)),
                "I1 meta.sqlite records I0's seed applied position"
            );
            c.execute(
                "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('last_applied', ?1)",
                rusqlite::params![nest_rpc::encode(&Some((1u64, 1u64, 20u64))).unwrap()],
            )
            .unwrap();
        }

        // Booting in I1 with no active plan: `plan_seed_applied` MUST be None
        // (must NOT inherit I0's (1, 1, 100)), while `applied_log_id` is I1's (1, 1, 20).
        let (rs, _) = RunState::begin(dir.path(), "boot-1").unwrap();
        let local = Local::read(dir.path(), &rs, true, NodeId(1)).unwrap();
        assert_eq!(local.incarnation.as_deref(), Some(inc1));
        assert_eq!(local.applied_log_id, Some(lid(1, 1, 20)));
        assert_eq!(local.plan_seed_applied, None);

        // Committing a brand-new plan P2 out of I1 must advertise I1's (1, 1, 20)!
        let rpc = Rpc::bind(nest_rpc::RpcConfig {
            node: NodeId(1),
            cluster: "succ".into(),
            secret: b"test".to_vec(),
            listen: "127.0.0.1:0".parse().unwrap(),
            connect_timeout: Duration::from_secs(1),
        })
        .await
        .unwrap();
        let rs = Arc::new(Mutex::new(rs));
        let hello = Hello::register(
            &rpc,
            local.phase(),
            local.incarnation.clone(),
            local.refounds,
            None,
            local.applied_log_id.map(LogPos::from_log_id),
            Some(rs.clone()),
        );
        hello.open_recovery(None);
        let p2 = Plan {
            id: format!("2222222222222222-{}", own(Some(inc1))),
            coordinator: 2,
            seed: 1,
            participants: vec![1, 2],
        };
        let r_prop = hello
            .call(
                NodeId(2),
                nest_rpc::encode(&HelloReq::Propose(p2.clone()))
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
        assert!(matches!(
            nest_rpc::decode::<HelloResp>(&r_prop).unwrap(),
            HelloResp::Ok
        ));
        let r_commit = hello
            .call(
                NodeId(2),
                nest_rpc::encode(&HelloReq::Commit(p2.id.clone()))
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
        assert!(matches!(
            nest_rpc::decode::<HelloResp>(&r_commit).unwrap(),
            HelloResp::Ok
        ));
        assert_eq!(
            hello.info().rejoin_state,
            RejoinState::Refounding(Some(pos(1, 1, 20))),
            "committed P2 must advertise I1's (1, 1, 20), NOT I0's stale (1, 1, 100)"
        );
        rpc.shutdown();
    }
}
