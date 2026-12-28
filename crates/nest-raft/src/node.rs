//! [`MetaNode`]: the replicated metadata service as the daemon sees it.

use crate::durability::{RoleState, is_non_voting_learner_in};
use crate::log_store::LogStore;
use crate::network::{self, NetworkFactory};
use crate::state_machine::{EffectHandler, StateMachine};
use crate::{Raft, Request, Response, TypeConfig};
use anyhow::Context;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use nest_meta::{Command, Reply};
use nest_rpc::{Handler, Rpc, service};
use nest_types::{NestError, NodeId};
use openraft::Instant as _;
use openraft::async_runtime::WatchReceiver;
use openraft::error::{ClientWriteError, RaftError};
use openraft::{BasicNode, ChangeMembers, ReadPolicy, SnapshotPolicy};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

mod leadership;
pub use leadership::{HandoffConfig, PeerHealth};

#[derive(Clone, Debug)]
pub struct MetaNodeConfig {
    pub node: NodeId,
    /// Holds `raft.sqlite`, `meta.sqlite` and `snapshots/`.
    pub dir: PathBuf,
    pub cluster: String,
    pub heartbeat_ms: u64,
    pub election_min_ms: u64,
    pub election_max_ms: u64,
    /// Build a snapshot after this many applied entries.
    pub snapshot_every: u64,
    /// How long a proposal keeps retrying through elections and partitions
    /// before reporting [`NestError::NoQuorum`].
    pub propose_deadline: Duration,
    /// How long a committed proposal waits for this node to apply it (read
    /// your writes). Longer than `propose_deadline`: the outcome is decided,
    /// only this node's view lags (a busy host once fell a minute behind and
    /// reported committed writes as failures).
    pub apply_wait: Duration,
    /// Joining a running cluster with empty state: its incarnation, until
    /// the snapshot it sends brings it along (ADR-026).
    pub join_incarnation: Option<String>,
    /// This host founds a new group ([`MetaNode::found`]). Until the other
    /// voters are in, it alone is a majority, so it answers no client.
    pub founding: bool,
    /// Leadership handoffs: on shutdown and to the preferred leader.
    pub handoff: HandoffConfig,
    /// Interval between background WAL checkpoints.
    pub checkpoint_interval: Duration,
    /// Minimum candidate [`crate::LogId`] (`(term, node_id, index)`) a
    /// returning dirty voter will vote for (and below which it will not
    /// campaign) until its own Raft state catches up to that frontier (#1433).
    pub vote_floor: Option<crate::LogId>,
    /// True when a dirty relaxed-mode voter enters normal rejoin and has not
    /// yet caught up + fsynced its Raft WAL. Persisted durably in `raft.sqlite`
    /// so `RaftReq::DurableLog(true)` cannot certify an incomplete WAL across
    /// a second crash (#1433 / Review #5394).
    pub repair_pending: bool,
}

impl MetaNodeConfig {
    pub fn new(node: NodeId, dir: PathBuf, cluster: impl Into<String>) -> Self {
        MetaNodeConfig {
            node,
            dir,
            cluster: cluster.into(),
            heartbeat_ms: 150,
            election_min_ms: 500,
            election_max_ms: 1000,
            snapshot_every: 50_000,
            propose_deadline: Duration::from_secs(15),
            apply_wait: Duration::from_secs(120),
            join_incarnation: None,
            founding: false,
            handoff: HandoffConfig::default(),
            checkpoint_interval: crate::checkpoint::INTERVAL,
            vote_floor: None,
            repair_pending: false,
        }
    }
}

#[derive(Serialize, Deserialize)]
enum MetaReq {
    Propose(Request),
    ReadIndex,
    /// Make the log durable up to this entry (once it is here).
    Sync(crate::LogId),
    ListingSupport,
    /// Query the highest applied index durably persisted in this voter's
    /// local `meta.sqlite` (read-only, zero disk I/O).
    DurableMeta,
}

#[derive(Serialize, Deserialize)]
enum MetaResp {
    Written {
        index: u64,
        resp: Response,
    },
    ReadIndex(u64),
    NotLeader(Option<u64>),
    /// Definitely not appended: the leader has lost contact with a quorum.
    NoQuorum,
    Failed(String),
    Synced,
    ListingSupport,
    DurableMeta(u64),
}

pub struct MetaNode {
    cfg: MetaNodeConfig,
    raft: Raft,
    log: LogStore,
    rpc: Rpc,
    meta_path: PathBuf,
    /// Identifies this process for request deduplication.
    client: u64,
    /// Commit index recorded by the previous run.
    startup_committed: u64,
    /// The re-found this node's metadata descends from (ADR-026).
    incarnation: Option<String>,
    seq: AtomicU64,
    founding: Arc<AtomicBool>,
    log_tail: Arc<Mutex<Option<crate::LogId>>>,
    vote_floor: Arc<Mutex<Option<crate::LogId>>>,
    lead: Arc<leadership::State>,
    role: Arc<RoleState>,
    /// Shared by membership changes (Raft orders them, and one may wait for
    /// a host for as long as it is off), exclusive for the activation.
    membership_change: tokio::sync::RwLock<()>,
}

struct MetaService {
    raft: Raft,
    log: LogStore,
    role: Arc<RoleState>,
    /// How long a Sync waits for the entry to arrive.
    sync_wait: Duration,
    /// A leader that has not heard from a quorum for this long refuses new
    /// writes instead of appending entries that may commit much later.
    lease_ms: u64,
    /// See [`MetaNodeConfig::founding`].
    founding: Arc<AtomicBool>,
}

impl Handler for MetaService {
    fn call(&self, _peer: NodeId, body: Bytes) -> BoxFuture<'static, Result<Bytes, String>> {
        let raft = self.raft.clone();
        let lease_ms = self.lease_ms;
        let log = self.log.clone();
        let role = self.role.clone();
        let sync_wait = self.sync_wait;
        let founding = self.founding.load(Ordering::SeqCst);
        async move {
            let req: MetaReq = nest_rpc::decode(&body).map_err(|e| e.to_string())?;
            let stale_leader = {
                let m = raft.metrics();
                let m = m.borrow_watched();
                // A sole voter is its own quorum (and its ack time is not
                // refreshed while idle).
                let others = m
                    .membership_config
                    .membership()
                    .voter_ids()
                    .any(|v| v != m.id);
                m.state == openraft::ServerState::Leader
                    && others
                    && m.last_quorum_acked
                        .is_none_or(|t| t.into_inner().elapsed() > Duration::from_millis(lease_ms))
            };
            let resp = match req {
                MetaReq::ListingSupport => MetaResp::ListingSupport,
                MetaReq::DurableMeta => MetaResp::DurableMeta(role.local_durable_meta_index()),
                _ if founding => MetaResp::NoQuorum,
                MetaReq::Propose(_) if stale_leader => MetaResp::NoQuorum,
                MetaReq::Propose(r) => match raft.client_write(r).await {
                    Ok(w) => MetaResp::Written {
                        index: w.log_id.index(),
                        resp: w.data,
                    },
                    Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f))) => {
                        MetaResp::NotLeader(f.leader_id)
                    }
                    Err(e) => MetaResp::Failed(e.to_string()),
                },
                MetaReq::ReadIndex => match raft.get_read_log_id(ReadPolicy::ReadIndex).await {
                    Ok((read, _)) => MetaResp::ReadIndex(read.index()),
                    Err(RaftError::APIError(
                        openraft::error::LinearizableReadError::ForwardToLeader(f),
                    )) => MetaResp::NotLeader(f.leader_id),
                    Err(e) => MetaResp::Failed(e.to_string()),
                },
                MetaReq::Sync(want) => match sync_to(&raft, &log, want, sync_wait).await {
                    Ok(()) => MetaResp::Synced,
                    Err(e) => MetaResp::Failed(e),
                },
            };
            nest_rpc::encode(&resp)
                .map(Bytes::from)
                .map_err(|e| e.to_string())
        }
        .boxed()
    }
}

/// Wait until the local log holds `want` (or purged past it after apply) AND
/// the state machine has applied it into `meta.sqlite`, then fsync both
/// `meta.sqlite` and `raft.sqlite` WALs.
async fn sync_to(
    raft: &Raft,
    log: &LogStore,
    want: crate::LogId,
    wait: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + wait;
    loop {
        let applied = raft.metrics().borrow_watched().last_applied;
        let log2 = log.clone();
        let here = tokio::task::spawn_blocking(move || log2.log_id_at(want.index()))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        let applied_covers = applied.is_some_and(|a| {
            if a.index() == want.index() {
                a == want
            } else {
                a.index() > want.index()
                    && a.committed_leader_id().term >= want.committed_leader_id().term
            }
        });
        let log_covers = here == Some(want)
            || (here.is_none()
                && applied_covers
                && log.purged_next.load(Ordering::Acquire) > want.index());
        if applied_covers && log_covers {
            return log.sync().await.map_err(|e| e.to_string());
        }
        // Not here yet (lagging), not yet applied to meta.sqlite, or
        // superseded locally by the leader soon: wait, then look again.
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(if here == Some(want) {
                "entry was not applied in time".into()
            } else {
                "entry did not arrive in time".into()
            });
        }
        let step = left.min(Duration::from_millis(100));
        if here == Some(want) {
            let _ = raft
                .wait(Some(step))
                .applied_index_at_least(Some(want.index()), "sync barrier apply")
                .await;
        } else {
            let _ = raft
                .wait(Some(step))
                .log_index_at_least(Some(want.index()), "sync barrier")
                .await;
            if here.is_some() {
                // Present but different: give the leader a moment to repair it.
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
}

/// Legacy discovery only, when the peer cannot decode HELLO Leads.
pub fn read_index_probe() -> Bytes {
    nest_rpc::encode(&MetaReq::ReadIndex)
        .expect("unit variant")
        .into()
}

/// Whether `peer` leads a group in which a majority of the voters answer it
/// now. That it names itself leader does not say so: one that lost contact
/// with the others goes on naming itself.
pub async fn leads(rpc: &Rpc, peer: NodeId, timeout: Duration) -> bool {
    rpc.probe_leader(peer, read_index_probe(), timeout, |b| {
        matches!(nest_rpc::decode(b), Ok(MetaResp::ReadIndex(_)))
    })
    .await
}

impl MetaNode {
    /// Recovery discovery only. Never offer a one-voter seed as a live group.
    pub async fn leads_now(&self) -> bool {
        !self.founding.load(Ordering::SeqCst)
            && self
                .raft
                .get_read_log_id(ReadPolicy::ReadIndex)
                .await
                .is_ok()
    }

    /// Open local state and start Raft. Handlers for the RAFT and META
    /// services are registered on `rpc`.
    pub async fn start(
        cfg: MetaNodeConfig,
        rpc: Rpc,
        handler: Arc<dyn EffectHandler>,
    ) -> anyhow::Result<Arc<MetaNode>> {
        std::fs::create_dir_all(&cfg.dir)
            .with_context(|| format!("creating {}", cfg.dir.display()))?;
        let role = RoleState::new_with_interval(cfg.node, cfg.checkpoint_interval);
        let log = LogStore::open_with_role(
            &cfg.dir.join("raft.sqlite"),
            cfg.node,
            cfg.checkpoint_interval,
            role.clone(),
        )
        .context("opening raft log")?;
        let log_handle = log.clone();
        let sm = StateMachine::open_with_role(
            &cfg.dir,
            cfg.node,
            handler,
            cfg.checkpoint_interval,
            role.clone(),
        )
        .context("opening state machine")?;
        let (startup_applied, startup_membership) = sm
            .applied_state_sync()
            .context("reading applied state machine metadata")?;
        let is_committed_learner = startup_membership.log_id().is_some()
            && is_non_voting_learner_in(startup_membership.membership(), cfg.node);
        let max_voter_in_log = log
            .max_voter_membership_after(startup_applied.map_or(0, |l| l.index()))
            .context("scanning raft log for voter promotions")?;
        let has_uncommitted_vote = log
            .has_uncommitted_vote()
            .context("reading persisted vote from raft log")?;
        if let Some(v_idx) = max_voter_in_log {
            role.record_voter_membership(v_idx);
        }
        if is_committed_learner
            && max_voter_in_log.is_none()
            && !has_uncommitted_vote
            && let Some(applied) = startup_applied
            && log
                .reconcile_learner_with_applied(applied)
                .context("reconciling learner raft log with applied metadata")?
        {
            sm.clear_stale_snapshot_below(applied);
            tracing::info!(
                node = cfg.node.0,
                %applied,
                "reconciled learner raft log with applied metadata after ungraceful stop"
            );
        }
        let effective_floor = if !is_committed_learner
            && (cfg.repair_pending
                || cfg.vote_floor.is_some()
                || log.is_repair_pending()
                || log.persisted_repair_floor().is_some())
        {
            log.begin_dirty_repair(cfg.vote_floor)
                .await
                .context("persisting dirty-rejoin repair state")?
        } else {
            cfg.vote_floor
        };
        let startup_committed = log.persisted_committed()?.unwrap_or(0);
        let meta_path = sm.meta_path().to_path_buf();
        let incarnation = crate::seed::refound_of(&nest_meta::open_read(&meta_path)?)?
            .or_else(|| cfg.join_incarnation.clone());
        let config = openraft::Config {
            cluster_name: cfg.cluster.clone(),
            heartbeat_interval: cfg.heartbeat_ms,
            election_timeout_min: cfg.election_min_ms,
            election_timeout_max: cfg.election_max_ms,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(cfg.snapshot_every),
            max_in_snapshot_log_to_keep: 1000,
            // A host that lost its log tail (wiped, or rolled back by a
            // power loss under relaxed durability, ADR-026) rejoins and is
            // repaired instead of stopping the leader.
            allow_log_reversion: Some(true),
            // A leader that resumes its term writes no entry, and its read
            // index leaves out what its log had not yet committed: a barrier
            // would return before that is applied. Elected again, it commits
            // its log first (ADR-111).
            enable_leader_restore: Some(false),
            // A returning dirty voter whose WAL rolled back behind a running or
            // peer voter's frontier must not campaign until caught up (#1433).
            enable_elect: effective_floor.is_none(),
            ..Default::default()
        }
        .validate()?;
        let founding = Arc::new(AtomicBool::new(cfg.founding));
        let log_tail = log.log_tail.clone();
        let vote_floor = Arc::new(Mutex::new(effective_floor));
        let snap_dir = sm.snap_dir().to_path_buf();
        let lead = Arc::new(leadership::State::new());
        let raft = Raft::new(
            cfg.node.0,
            Arc::new(config),
            NetworkFactory {
                purged_next: log.purged_next.clone(),
                rpc: rpc.clone(),
                incarnation: incarnation.clone(),
                stats: lead.stats.clone(),
            },
            log,
            sm,
        )
        .await?;
        if is_committed_learner && max_voter_in_log.is_none() && !has_uncommitted_vote {
            let m_idx = startup_membership.log_id().map(|l| l.index()).unwrap_or(0);
            role.maybe_enter_learner(m_idx)
                .await
                .context("entering learner durability mode on startup")?;
        }
        network::register(
            &rpc,
            raft.clone(),
            log_handle.clone(),
            snap_dir,
            incarnation.clone(),
            lead.legacy.clone(),
            vote_floor.clone(),
        );
        if let Some(floor) = effective_floor {
            let mut m = raft.metrics();
            let vf = vote_floor.clone();
            let lt = log_tail.clone();
            let r = raft.clone();
            let lh = log_handle.clone();
            let reached = move |m: &Metrics| {
                m.last_applied
                    .max(m.local_committed)
                    .max(*lt.lock())
                    .is_some_and(|cur| cur >= floor)
            };
            if reached(&m.borrow_and_update()) {
                if lh.clear_repair_floor(floor).await.is_ok() {
                    *vf.lock() = None;
                    r.runtime_config().elect(true);
                }
            } else {
                tokio::spawn(async move {
                    while m.changed().await.is_ok() {
                        if reached(&m.borrow_and_update()) {
                            match lh.clear_repair_floor(floor).await {
                                Ok(()) => {
                                    let cleared = vf.lock().take().is_some();
                                    r.runtime_config().elect(true);
                                    if cleared {
                                        tracing::info!(
                                            %floor,
                                            "recovery: durably caught up to running cluster log floor; elections re-enabled"
                                        );
                                    }
                                    return;
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        %floor,
                                        error = %e,
                                        "recovery: fsyncing WAL for repair floor failed; keeping vote floor active"
                                    );
                                }
                            }
                        }
                    }
                });
            }
        }
        rpc.register(
            service::META,
            Arc::new(MetaService {
                raft: raft.clone(),
                log: log_handle.clone(),
                role: role.clone(),
                sync_wait: cfg.propose_deadline,
                lease_ms: cfg.election_max_ms,
                founding: founding.clone(),
            }),
        );
        // Every member with an address is dialled there, off-grid hosts
        // included (ADR-071): a learner never gets Raft appends, so this is
        // how the others learn where it is. A member whose address is
        // cleared dials in (ADR-047): stop dialling where it was; it
        // reaches us over the connections it opens. Pinned addresses (an
        // off-grid host's own config) are kept either way.
        {
            let (mut m, rpc, me) = (raft.metrics(), rpc.clone(), cfg.node.0);
            tokio::spawn(async move {
                loop {
                    let nodes: Vec<(NodeId, String)> = m
                        .borrow_and_update()
                        .membership_config
                        .nodes()
                        .filter(|(id, _)| **id != me)
                        .map(|(id, n)| (NodeId(*id), n.addr.clone()))
                        .collect();
                    for (id, addr) in nodes {
                        match addr.parse() {
                            Ok(a) => rpc.set_peer(id, a),
                            Err(_) if addr.is_empty() => rpc.forget_peer(id),
                            Err(_) => {}
                        }
                    }
                    if m.changed().await.is_err() {
                        return;
                    }
                }
            });
        }
        let node = Arc::new(MetaNode {
            cfg,
            raft,
            log: log_handle,
            rpc,
            meta_path,
            client: rand::random(),
            startup_committed,
            incarnation,
            seq: AtomicU64::new(1),
            founding,
            log_tail,
            vote_floor,
            lead,
            role,
            membership_change: tokio::sync::RwLock::new(()),
        });
        leadership::watch_leader(&node);
        leadership::watch_preferred(&node);
        leadership::watch_durable_log(&node);
        Ok(node)
    }

    /// Normal proposal budget for callers waiting on a background operation.
    pub fn propose_deadline(&self) -> Duration {
        self.cfg.propose_deadline
    }

    pub fn id(&self) -> NodeId {
        self.cfg.node
    }

    /// Whether this node is currently running in non-voting learner durability
    /// mode (in-memory Raft log overlay and threshold-triggered metadata
    /// checkpointing under `synchronous=NORMAL`).
    pub fn is_learner_durability(&self) -> bool {
        self.role.is_learner()
    }

    /// Current voter periodic SQLite WAL checkpoint interval active on this
    /// node (reflecting live `wal-checkpoint-secs` cluster setting updates).
    pub fn voter_checkpoint_interval(&self) -> Duration {
        self.role.voter_checkpoint_interval()
    }

    /// Highest Raft log index known to be durably persisted in this node's
    /// local `meta.sqlite`.
    pub fn local_durable_meta_index(&self) -> u64 {
        self.role.local_durable_meta_index()
    }

    /// Highest Raft log index proven durably persisted in `meta.sqlite` on a
    /// majority of voters.
    pub fn cluster_durable_meta_index(&self) -> u64 {
        self.role.cluster_durable_meta_index()
    }

    /// Watch receiver notified whenever this node's local `meta.sqlite`
    /// durable index advances.
    pub fn subscribe_local_durable_meta(&self) -> tokio::sync::watch::Receiver<u64> {
        self.role.subscribe_local_durable_meta()
    }

    /// Watch receiver notified whenever the cluster majority-durable
    /// `meta.sqlite` index advances.
    pub fn subscribe_cluster_durable_meta(&self) -> tokio::sync::watch::Receiver<u64> {
        self.role.subscribe_cluster_durable_meta()
    }

    /// Poll voters' local `meta.sqlite` durable indices (read-only atomic
    /// reads, zero disk I/O / zero fsyncs) and advance
    /// [`Self::cluster_durable_meta_index`] to the highest index proven durable
    /// across a quorum of every joint voter configuration.
    ///
    /// Returns early as soon as the proven quorum index reaches `want`, or as
    /// soon as remaining unanswered voters cannot mathematically reach `want`.
    pub async fn refresh_cluster_durable_meta(&self, want: u64) -> u64 {
        let already = self.role.cluster_durable_meta_index();
        if already >= want {
            return already;
        }
        let m = self.metrics();
        let membership = m.membership_config.membership().clone();
        let voters: Vec<u64> = membership.voter_ids().collect();
        let joint: Vec<BTreeSet<u64>> = membership.get_joint_config().to_vec();
        if voters.is_empty() || joint.is_empty() {
            return already;
        }
        let me = self.cfg.node.0;
        let mut reported: BTreeMap<u64, u64> = BTreeMap::new();
        let mut pending: BTreeSet<u64> = voters.iter().copied().collect();
        let mut legacy_voters = BTreeSet::new();
        if pending.remove(&me) {
            reported.insert(me, self.role.local_durable_meta_index());
        }
        let best = quorum_durable_bound(&joint, &reported, &BTreeSet::new());
        if best >= want || quorum_durable_bound(&joint, &reported, &pending) < want {
            self.role.advance_cluster_durable_meta(best);
            return self.role.cluster_durable_meta_index();
        }
        let Ok(body_vec) = nest_rpc::encode(&MetaReq::DurableMeta) else {
            return self.role.cluster_durable_meta_index();
        };
        let body: Bytes = body_vec.into();
        let mut calls = futures::stream::FuturesUnordered::new();
        for v in pending.iter().copied() {
            let (rpc, body) = (self.rpc.clone(), body.clone());
            self.learn_addr(NodeId(v));
            calls.push(async move {
                let res = rpc
                    .call(NodeId(v), service::META, body, Duration::from_secs(2))
                    .await;
                (v, res)
            });
        }
        use futures::StreamExt;
        while let Some((v, res)) = calls.next().await {
            pending.remove(&v);
            match res {
                Ok(b) => {
                    if let Ok(MetaResp::DurableMeta(idx)) = nest_rpc::decode::<MetaResp>(&b) {
                        reported.insert(v, idx);
                    }
                }
                Err(nest_rpc::RpcError::Remote(_)) => {
                    // Pre-0.11.5 voter cannot decode `MetaReq::DurableMeta`.
                    legacy_voters.insert(v);
                }
                Err(_) => {}
            }
            let lower = quorum_durable_bound(&joint, &reported, &BTreeSet::new());
            if lower >= want {
                self.role.advance_cluster_durable_meta(lower);
                return self.role.cluster_durable_meta_index();
            }
            let upper = quorum_durable_bound(&joint, &reported, &pending);
            if upper < want {
                break;
            }
        }
        let mut best = quorum_durable_bound(&joint, &reported, &BTreeSet::new());
        // Rolling-upgrade fallback: only when pre-0.11.5 voters mathematically
        // prevent an upgraded quorum from forming in every joint voter config
        // (for example 2 of 3 voters still on pre-0.11.5) does an upgraded
        // voter fall back to its own local durable `meta.sqlite` index. When
        // only 1 of 3 voters is pre-0.11.5, the remaining upgraded voters
        // still form a quorum and must all durably persist `meta.sqlite`.
        // Learners never take this fallback and wait for an upgraded quorum
        // (or an explicit `sync_barrier()`).
        if best < want
            && !legacy_voters.is_empty()
            && voters.contains(&me)
            && !upgraded_quorum_possible(&joint, &voters, &legacy_voters)
        {
            best = best.max(self.role.local_durable_meta_index());
        }
        self.role.advance_cluster_durable_meta(best);
        self.role.cluster_durable_meta_index()
    }

    /// Test-only inspection of the live `meta.sqlite` writer connection's
    /// `(synchronous, journal_size_limit)` pragmas.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn meta_writer_pragmas(&self) -> Option<(i64, i64)> {
        self.role.meta_pragmas()
    }

    /// Test-only inspection of the `(raft.sqlite, meta.sqlite)` checkpointers'
    /// current periodic intervals.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn checkpointer_intervals(&self) -> (Option<Duration>, Option<Duration>) {
        self.role.checkpointer_intervals()
    }

    /// Test-only override of the voter active-WAL size backstop on both
    /// `raft.sqlite` and `meta.sqlite` checkpointers.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_voter_wal_backstop(&self, bytes: u64) {
        self.role.set_voter_wal_backstop(bytes);
    }

    /// Test-only override of the learner metadata checkpoint threshold.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_learner_checkpoint_threshold(&self, bytes: u64) {
        self.role.set_learner_checkpoint_threshold(bytes);
    }

    /// Test-only override of the minimum consecutive checkpoint error duration
    /// before reporting a fatal storage error.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_checkpoint_min_fatal_duration(&self, duration: Duration) {
        self.role.set_checkpoint_min_fatal_duration(duration);
    }

    /// First fatal background storage error (for example repeated WAL
    /// checkpoint failures), if one has occurred.
    pub fn fatal_error(&self) -> Option<String> {
        self.role.fatal_error()
    }

    /// Wait until a background storage task (for example WAL checkpointing)
    /// reports a fatal error requiring this node to stop.
    pub async fn wait_fatal(&self) -> String {
        let mut rx = self.role.fatal_rx();
        loop {
            if let Some(reason) = rx.borrow_and_update().clone() {
                return reason;
            }
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// The re-found this node's metadata descends from, if any.
    pub fn incarnation(&self) -> Option<String> {
        self.incarnation.clone()
    }

    /// Whether voter Raft log appends on this node are currently fsynced
    /// (`synchronous=FULL`) with durable on-disk proof (`durable_log = true`,
    /// #1433).
    pub fn is_durable_log(&self) -> bool {
        self.log.is_durable_log()
    }

    /// Whether dirty-rejoin Raft log repair is still pending on this node
    /// (#1433 / Review #5394).
    pub fn is_repair_pending(&self) -> bool {
        self.log.is_repair_pending()
    }

    /// Active startup vote floor, if any.
    pub fn vote_floor(&self) -> Option<crate::LogId> {
        *self.vote_floor.lock()
    }

    /// Toggle voter durable Raft log appends (`synchronous=FULL` + on-disk
    /// proof) on this node (#1433).
    pub async fn set_durable_log(&self, enabled: bool) -> std::io::Result<()> {
        self.log.set_durable_log(enabled).await
    }

    /// Whether this node is an initialized committed voter in its Raft
    /// membership (and not a one-voter founding seed or still repairing from
    /// an uncertified dirty rejoin), and if so its full OpenRaft
    /// [`crate::LogId`] (`(term, node_id, index)`) frontier
    /// `max(last_applied, local_committed, log_tail)`. Returns `None` while
    /// uninitialized, founding, repairing, pending uncommitted learner
    /// promotion, or demoted/removed.
    ///
    /// Including `log_tail` preserves entries that were quorum-committed by a
    /// leader that lost power before broadcasting the commit index to this
    /// running follower (#1433).
    pub fn voter_frontier(&self) -> Option<crate::LogId> {
        if self.log.is_repair_pending() {
            return None;
        }
        let m = self.metrics();
        voter_frontier_from_metrics(
            self.cfg.node.0,
            self.founding.load(Ordering::SeqCst),
            &m,
            *self.log_tail.lock(),
        )
    }

    /// Finish dirty-rejoin Raft repair once recovery catch-up completes: verify
    /// any remaining `vote_floor` has been met, durably fsync the repaired WAL
    /// and clear persisted `repair_pending`/`repair_floor` (certifying
    /// `durable_log = true` if requested by the leader), then clear the
    /// in-memory `vote_floor` and re-enable elections (#1433 / Review #5394).
    pub async fn finish_dirty_repair(&self) -> std::io::Result<()> {
        if let Some(floor) = *self.vote_floor.lock() {
            let m = self.metrics();
            let cur = m
                .last_applied
                .max(m.local_committed)
                .max(*self.log_tail.lock());
            if cur.is_none_or(|c| c < floor) {
                return Err(std::io::Error::other(format!(
                    "cannot finish dirty repair before reaching floor {floor} (at {cur:?})"
                )));
            }
        }
        self.log.complete_repair().await?;
        if self.vote_floor.lock().take().is_some() {
            self.raft.runtime_config().elect(true);
        }
        Ok(())
    }

    /// Right after founding a group from a seed: snapshot and drop the log,
    /// so hosts that join later receive the seeded state as a snapshot
    /// rather than replaying a log that does not contain it.
    pub async fn compact_now(&self) -> anyhow::Result<()> {
        let last = self
            .metrics()
            .last_applied
            .ok_or_else(|| anyhow::anyhow!("nothing applied yet"))?;
        // OpenRaft ignores a trigger while another build is running.
        // Retry when that snapshot arrives short of our target, and also
        // if a redundant build finishes without changing the metrics.
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut snapshot = self.metrics().snapshot;
        let upto = loop {
            if let Some(s) = snapshot
                && s.index() >= last.index()
            {
                break s.index();
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            anyhow::ensure!(
                !remaining.is_zero(),
                "timed out taking snapshot through {last}"
            );
            self.raft.trigger().snapshot().await?;
            let wait = self.raft.wait(Some(remaining.min(Duration::from_secs(1))));
            match wait
                .metrics(|m| m.snapshot != snapshot, "re-found snapshot")
                .await
            {
                Ok(m) => snapshot = m.snapshot,
                Err(openraft::metrics::WaitError::Timeout(..)) => {
                    snapshot = self.metrics().snapshot
                }
                Err(e) => return Err(e.into()),
            }
        };
        self.raft.trigger().purge_log(upto).await?;
        self.raft
            .wait(Some(Duration::from_secs(30)))
            .metrics(
                |m| m.purged.is_some_and(|p| p.index() >= upto),
                "re-found purge",
            )
            .await?;
        Ok(())
    }

    /// Found a group from this host's metadata: alone at first, with a
    /// snapshot and no log before anyone joins, so every other host (taking
    /// part or late) catches up from a snapshot holding the seeded state,
    /// never from a log without it. Returns once every host in `voters`
    /// votes and every host in `learners` was reinstated alongside them. Run
    /// again after it was interrupted, it does the rest.
    pub async fn found(
        &self,
        me: BTreeMap<u64, BasicNode>,
        voters: &BTreeMap<u64, BasicNode>,
        learners: &BTreeMap<u64, BasicNode>,
    ) -> anyhow::Result<()> {
        self.bootstrap(me).await?;
        loop {
            let m = self.metrics();
            let leads = m.state == openraft::ServerState::Leader;
            let now = m.committed_membership_config.membership();
            let have_voters: BTreeSet<u64> = now.voter_ids().collect();
            let have_nodes: BTreeSet<u64> = now.nodes().map(|(id, _)| *id).collect();
            // `expand_to` adds all missing voters and learners together before
            // promoting `voters`. Once voters have expanded past the index-0
            // bootstrap, any missing learner was removed after founding.
            let expanded = m
                .committed_membership_config
                .log_id()
                .is_some_and(|l| l.index() > 0);
            let learners_done = learners.is_empty()
                || learners.keys().all(|l| have_nodes.contains(l))
                || (expanded && voters.len() > 1);
            // Once others vote, one of them may lead after a restart: then
            // `finish_joint` ends the change there.
            let done = now.get_joint_config().len() == 1 || (!leads && m.current_leader.is_some());
            if done && voters.keys().all(|v| have_voters.contains(v)) && learners_done {
                self.founding.store(false, Ordering::SeqCst);
                return Ok(());
            }
            if leads && m.last_applied.is_some() {
                crate::step::at("founded");
                let r = async {
                    self.compact_now().await?;
                    crate::step::at("compacted");
                    self.expand_to(voters.clone(), learners.clone()).await
                }
                .await;
                if let Err(e) = r {
                    tracing::warn!(error = %format!("{e:#}"), "founding the group: trying again");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// On the leader: end a change of voters whose caller is gone (it ended,
    /// or lost leadership) between its two steps. Until then the old voters
    /// and the new ones are both needed; in a group that is being founded
    /// the old ones are one host.
    async fn finish_joint(&self) {
        let m = self.metrics();
        if m.membership_config.membership().get_joint_config().len() == 1
            || m.membership_config != m.committed_membership_config
        {
            return;
        }
        // Held by a change still at work here.
        let Ok(_guard) = self.membership_change.try_write() else {
            return;
        };
        let to_last = ChangeMembers::AddVoterIds(BTreeSet::new());
        match self.raft.change_membership(to_last, true).await {
            Ok(_) => tracing::warn!("finished an interrupted change of voters"),
            Err(e) => tracing::warn!(error = %e, "an interrupted change of voters stays open"),
        }
    }

    /// Make every host in `voters` a voter and reinstate every host in
    /// `learners` as a non-voting learner (adding all missing nodes in one
    /// membership entry before promoting `voters`). Returns once the change
    /// commits; absent hosts catch up when they return.
    pub async fn expand_to(
        &self,
        voters: BTreeMap<u64, BasicNode>,
        learners: BTreeMap<u64, BasicNode>,
    ) -> anyhow::Result<()> {
        let _guard = self.membership_change.read().await;
        let have: BTreeSet<u64> = self
            .metrics()
            .membership_config
            .membership()
            .nodes()
            .map(|(id, _)| *id)
            .collect();
        let mut add = BTreeMap::new();
        for (id, n) in voters
            .iter()
            .chain(learners.iter().filter(|(id, _)| !voters.contains_key(id)))
        {
            if let Ok(a) = n.addr.parse() {
                self.rpc.set_peer(NodeId(*id), a);
            }
            if !have.contains(id) {
                add.insert(*id, n.clone());
            }
        }
        if !add.is_empty() {
            // Recovery reinstates the prior voters and learners together in
            // one entry, including hosts that have not booted yet. This is
            // not a fresh admission.
            self.raft
                .change_membership(ChangeMembers::AddNodes(add), true)
                .await?;
        }
        crate::step::at("learners added");
        self.raft
            .change_membership(
                ChangeMembers::AddVoterIds(voters.keys().copied().collect()),
                false,
            )
            .await?;
        Ok(())
    }

    pub fn cluster(&self) -> &str {
        &self.cfg.cluster
    }

    pub fn raft(&self) -> &Raft {
        &self.raft
    }

    pub fn rpc(&self) -> &Rpc {
        &self.rpc
    }

    /// Write a consistent copy of the local metadata to `dest` (VACUUM INTO)
    /// and return the log index it reflects. The copy is a complete
    /// namespace at that point, usable offline (`sparknestd export`).
    pub fn snapshot_to(&self, dest: &std::path::Path) -> rusqlite::Result<u64> {
        let c = self.open_reader()?;
        c.execute("VACUUM INTO ?1", rusqlite::params![dest.to_string_lossy()])?;
        let copy = rusqlite::Connection::open_with_flags(
            dest,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let last: Option<Vec<u8>> = copy
            .query_row("SELECT v FROM sm_state WHERE k = 'last_applied'", [], |r| {
                r.get(0)
            })
            .ok();
        let idx = last
            .and_then(|b| postcard::from_bytes::<Option<crate::LogId>>(&b).ok())
            .flatten()
            .map(|l| l.index())
            .unwrap_or(0);
        Ok(idx)
    }

    /// A read-only connection to the local materialized metadata.
    pub fn open_reader(&self) -> rusqlite::Result<rusqlite::Connection> {
        nest_meta::open_read(&self.meta_path)
    }

    /// A snapshot of this node's Raft metrics.
    pub fn metrics(&self) -> Metrics {
        self.raft.metrics().borrow_watched().clone()
    }

    /// Committed, applied, non-joint `(node_id, addr)` voters from this node's
    /// current Raft metrics (#1429). Refuses uncommitted, unapplied, missing
    /// log-id, empty, or joint configurations.
    pub fn committed_voters(&self) -> Result<Vec<(u64, String)>, NestError> {
        committed_voters_from_metrics(&self.metrics())
    }

    pub fn leader(&self) -> Option<NodeId> {
        self.raft
            .metrics()
            .borrow_watched()
            .current_leader
            .map(NodeId)
    }

    pub fn applied_index(&self) -> u64 {
        self.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|l| l.index())
            .unwrap_or(0)
    }

    /// Wait until everything committed before the previous shutdown has been
    /// re-applied locally. The local database may lag the durable log after
    /// a power loss; nothing may be reconciled against it before this.
    pub async fn wait_startup_replay(&self) -> Result<(), NestError> {
        if self.startup_committed == 0 {
            return Ok(());
        }
        self.wait_applied(self.startup_committed).await
    }

    /// Initialize a brand-new cluster with `members` (voters). Does nothing
    /// if this node already has Raft state. Returns whether it initialized.
    pub async fn bootstrap(&self, members: BTreeMap<u64, BasicNode>) -> anyhow::Result<bool> {
        if self.raft.is_initialized().await? {
            return Ok(false);
        }
        for (id, n) in &members {
            if let Ok(a) = n.addr.parse() {
                self.rpc.set_peer(NodeId(*id), a);
            }
        }
        match self.raft.initialize(members).await {
            Ok(()) => Ok(true),
            Err(RaftError::APIError(openraft::error::InitializeError::NotAllowed(_))) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    fn learn_addr(&self, target: NodeId) {
        if self.rpc.peer_addr(target).is_some() {
            return;
        }
        let m = self
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        if let Some(n) = m
            .nodes()
            .find(|(id, _)| **id == target.0)
            .map(|(_, n)| n.clone())
            && let Ok(a) = n.addr.parse()
        {
            self.rpc.set_peer(target, a);
        }
    }

    async fn call_leader(&self, req: &MetaReq) -> Result<(NodeId, MetaResp), NestError> {
        let deadline = Instant::now() + self.cfg.propose_deadline;
        let mut hint = self.leader();
        let body: Bytes = nest_rpc::encode(req)
            .map_err(|e| NestError::Io(e.to_string()))?
            .into();
        // Set when an attempt may have reached a leader without us learning
        // the outcome. Retrying is safe (requests are deduplicated), but if
        // the deadline passes the outcome is unknown, not "not applied".
        let mut uncertain = false;
        loop {
            let target = hint.unwrap_or(self.cfg.node);
            self.learn_addr(target);
            let r = self
                .rpc
                .call(target, service::META, body.clone(), Duration::from_secs(5))
                .await;
            let pause = match r {
                Ok(b) => match nest_rpc::decode::<MetaResp>(&b) {
                    Ok(MetaResp::NotLeader(Some(l))) if l != target.0 => {
                        hint = Some(NodeId(l));
                        Duration::ZERO
                    }
                    Ok(MetaResp::NotLeader(_)) | Ok(MetaResp::NoQuorum) => {
                        hint = self.leader().filter(|l| Some(*l) != hint);
                        Duration::from_millis(50)
                    }
                    Ok(MetaResp::Failed(e)) => {
                        // client_write failed inside the leader, e.g. it
                        // stepped down mid-request: may or may not commit.
                        tracing::debug!(error = %e, "proposal failed on leader; retrying");
                        uncertain = true;
                        hint = None;
                        Duration::from_millis(50)
                    }
                    Ok(resp) => return Ok((target, resp)),
                    Err(e) => return Err(NestError::Io(e.to_string())),
                },
                Err(e) => {
                    if !e.not_delivered() {
                        uncertain = true;
                    }
                    hint = self.leader().filter(|l| Some(*l) != hint);
                    Duration::from_millis(50)
                }
            };
            if Instant::now() + pause > deadline {
                return Err(if uncertain {
                    NestError::Unavailable("metadata write outcome unknown".into())
                } else {
                    NestError::NoQuorum
                });
            }
            tokio::time::sleep(pause).await;
        }
    }

    /// Wait until the local state machine has applied `index`.
    pub async fn wait_applied(&self, index: u64) -> Result<(), NestError> {
        self.raft
            .wait(Some(self.cfg.apply_wait))
            .applied_index_at_least(Some(index), "sparknest read-your-writes")
            .await
            .map(|_| ())
            .map_err(|_| {
                NestError::Unavailable(
                    "committed, but this host is still applying the log (it is far behind)".into(),
                )
            })
    }

    /// Wait, however long it takes, until everything that was committed when
    /// a leader first answered is applied here.
    pub async fn wait_current(&self) {
        let pause = || tokio::time::sleep(Duration::from_millis(100));
        let index = loop {
            match self.call_leader(&MetaReq::ReadIndex).await {
                Ok((_, MetaResp::ReadIndex(index))) => break index,
                _ => pause().await,
            }
        };
        while self.wait_applied(index).await.is_err() {
            pause().await;
        }
    }

    /// Replicate `cmd` and return its outcome once it is also applied on
    /// this node (so local reads observe it). Retries through leader
    /// changes; a retried request is applied at most once.
    pub async fn propose(&self, cmd: Command) -> Result<Reply, NestError> {
        let req = Request {
            client: self.client,
            seq: self.seq.fetch_add(1, Ordering::Relaxed),
            cmd,
        };
        match self.call_leader(&MetaReq::Propose(req)).await? {
            (_, MetaResp::Written { index, resp }) => {
                self.wait_applied(index).await?;
                resp.0
            }
            _ => Err(NestError::Io("unexpected meta response".into())),
        }
    }

    /// [`MetaNode::propose`] without giving up: returns once the outcome is
    /// known and applied here. It is always the same request, so one that
    /// was only delayed changes nothing when it arrives after the answer, as
    /// long as the state machine remembers it (`DEDUP_WINDOW` entries). A new
    /// process has a new identity: what the old one sent counts anew (#1360).
    pub async fn propose_settled(&self, cmd: Command) -> Result<Reply, NestError> {
        let req = MetaReq::Propose(Request {
            client: self.client,
            seq: self.seq.fetch_add(1, Ordering::Relaxed),
            cmd,
        });
        let (index, resp) = loop {
            match self.call_leader(&req).await {
                Ok((_, MetaResp::Written { index, resp })) => break (index, resp),
                _ => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        };
        while self.wait_applied(index).await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        resp.0
    }

    /// Durability barrier (ADR-026, ADR-123): return once a majority of voters
    /// have applied everything this node has seen to `meta.sqlite` and fsynced
    /// both `meta.sqlite` and `raft.sqlite` WALs. Behind an application's
    /// `fsync`/`fsyncdir`, replica evictions, and `--move` imports so metadata
    /// they depend on survives an all-host power outage at any checkpoint
    /// interval.
    pub async fn sync_barrier(&self) -> Result<(), NestError> {
        // Also read `meta.sqlite`'s committed `last_applied` so metadata
        // already visible to local SQLite readers (a moment before openraft
        // refreshes `metrics.last_applied`) is always included in the barrier.
        let db_applied = {
            let path = self.meta_path.clone();
            tokio::task::spawn_blocking(move || -> rusqlite::Result<Option<crate::LogId>> {
                let c = nest_meta::open_read(&path)?;
                crate::state_machine::last_applied(&c)
            })
            .await
            .map_err(|e| NestError::Io(e.to_string()))?
            .map_err(|e| NestError::Io(e.to_string()))?
        };
        let m = self.metrics();
        let Some(want) = m.last_applied.max(db_applied) else {
            return Ok(());
        };
        let membership = m.membership_config.membership().clone();
        let voters: Vec<u64> = membership.voter_ids().collect();
        let joint = membership.get_joint_config();
        let body: Bytes = nest_rpc::encode(&MetaReq::Sync(want))
            .map_err(|e| NestError::Io(e.to_string()))?
            .into();
        let mut calls = futures::stream::FuturesUnordered::new();
        for v in voters {
            let (rpc, body) = (self.rpc.clone(), body.clone());
            self.learn_addr(NodeId(v));
            let timeout = self.cfg.propose_deadline;
            calls.push(async move {
                let resp = rpc
                    .call(NodeId(v), service::META, body, timeout)
                    .await
                    .ok()
                    .and_then(|b| nest_rpc::decode::<MetaResp>(&b).ok());
                (v, resp)
            });
        }
        use futures::StreamExt;
        let mut acked = BTreeSet::new();
        while let Some((v, r)) = calls.next().await {
            if matches!(r, Some(MetaResp::Synced)) {
                acked.insert(v);
                let quorum = !joint.is_empty()
                    && joint.iter().all(|cfg| {
                        let hits = cfg.iter().filter(|id| acked.contains(id)).count();
                        hits > cfg.len() / 2
                    });
                if quorum {
                    self.role.advance_cluster_durable_meta(want.index());
                    return Ok(());
                }
            }
        }
        Err(NestError::NoQuorum)
    }

    /// Linearizable read barrier: after this returns, the local database
    /// reflects every write committed before the call started.
    pub async fn barrier(&self) -> Result<(), NestError> {
        match self.call_leader(&MetaReq::ReadIndex).await? {
            (_, MetaResp::ReadIndex(index)) => self.wait_applied(index).await,
            _ => Err(NestError::Io("unexpected meta response".into())),
        }
    }

    // None is an absent peer, Some(false) a peer that rejected the RPC.
    // Admission permits add-before-start, activation needs positive proof.
    async fn listing_support(&self, peer: NodeId) -> Option<bool> {
        let body = nest_rpc::encode(&MetaReq::ListingSupport).ok()?.into();
        match self
            .rpc
            .call(peer, service::META, body, Duration::from_secs(2))
            .await
        {
            Ok(reply) => Some(matches!(
                nest_rpc::decode(&reply),
                Ok(MetaResp::ListingSupport)
            )),
            Err(nest_rpc::RpcError::Remote(_)) => Some(false),
            Err(_) => None,
        }
    }

    fn listings_active(&self) -> rusqlite::Result<bool> {
        nest_meta::query::listing_ids_enabled(&self.open_reader()?)
    }

    /// Leader-only. Probe before taking the admission lock, then recheck
    /// membership under the lock before committing the one-way transition.
    pub async fn activate_listings(&self) -> anyhow::Result<u64> {
        let (read, _) = self.raft.get_read_log_id(ReadPolicy::ReadIndex).await?;
        self.wait_applied(read.index()).await?;
        if self.listings_active()? {
            return Ok(self.applied_index());
        }
        let pending =
            || anyhow::anyhow!("membership change pending, retry activation once it finishes");
        drop(self.membership_change.try_write().map_err(|_| pending())?);
        let metrics = self.metrics();
        let members = metrics.membership_config;
        if members != metrics.committed_membership_config
            || members.membership().get_joint_config().len() != 1
        {
            return Err(pending());
        }
        let peers = members
            .nodes()
            .map(|(id, _)| NodeId(*id))
            .filter(|id| *id != self.id());
        futures::future::try_join_all(peers.map(|peer| async move {
            match self.listing_support(peer).await {
                Some(true) => (),
                Some(false) => anyhow::bail!(
                    "node {} does not support listing IDs, upgrade it before activation",
                    peer.0
                ),
                None => anyhow::bail!("node {} did not answer the listing support check", peer.0),
            }
            Ok::<_, anyhow::Error>(())
        }))
        .await?;
        let _guard = self.membership_change.try_write().map_err(|_| pending())?;
        let checked = self.metrics();
        anyhow::ensure!(
            checked.membership_config == members && checked.committed_membership_config == members,
            "membership changed during activation, retry"
        );
        let written = self
            .raft
            .client_write(Request {
                client: self.client,
                seq: self.seq.fetch_add(1, Ordering::Relaxed),
                cmd: Command::EnableListingIds,
            })
            .await?;
        written.data.0?;
        Ok(written.log_id.index())
    }

    async fn check_admission(&self, id: NodeId) -> anyhow::Result<()> {
        let (read, _) = self.raft.get_read_log_id(ReadPolicy::ReadIndex).await?;
        self.wait_applied(read.index()).await?;
        if self.listings_active()? {
            anyhow::ensure!(
                self.listing_support(id).await != Some(false),
                "host {id} rejected listing support probe"
            );
        }
        Ok(())
    }

    /// Add a node as learner, then optionally promote it to voter.
    pub async fn add_node(&self, id: NodeId, addr: String, voter: bool) -> anyhow::Result<()> {
        let _guard = self.membership_change.read().await;
        if let Ok(a) = addr.parse() {
            self.rpc.set_peer(id, a);
        }
        self.check_admission(id).await?;
        // A voter must catch up before it is promoted; a learner (an
        // off-grid host, added before it first starts) catches up whenever
        // it connects.
        self.raft
            .add_learner(id.0, BasicNode { addr }, voter)
            .await?;
        if voter {
            self.raft
                .change_membership(ChangeMembers::AddVoterIds(BTreeSet::from([id.0])), false)
                .await?;
        }
        Ok(())
    }

    /// Move a host off the fabric (`addr` empty: a learner that dials in,
    /// ADR-047) or onto it (a voter at `addr`). Off-grid: it stops voting at
    /// once and its address is cleared, so others stop dialling it. Onto the
    /// fabric: its address is set while still a learner, then it is promoted.
    pub async fn set_role(&self, id: NodeId, addr: String) -> anyhow::Result<()> {
        let _guard = self.membership_change.read().await;
        let one = BTreeSet::from([id.0]);
        let node = BTreeMap::from([(id.0, BasicNode { addr: addr.clone() })]);
        if addr.is_empty() {
            let voters = self
                .metrics()
                .membership_config
                .membership()
                .voter_ids()
                .count();
            anyhow::ensure!(
                voters > 3,
                "taking {id} off the fabric would leave {} voters; keep at least three",
                voters - 1
            );
            self.raft
                .change_membership(ChangeMembers::RemoveVoters(one), true)
                .await?;
            self.raft
                .change_membership(ChangeMembers::SetNodes(node), false)
                .await?;
        } else {
            if let Ok(a) = addr.parse() {
                self.rpc.set_peer(id, a);
            }
            self.check_admission(id).await?;
            self.raft
                .change_membership(ChangeMembers::SetNodes(node), false)
                .await?;
            self.raft
                .change_membership(ChangeMembers::AddVoterIds(one), false)
                .await?;
        }
        Ok(())
    }

    /// Keep `id` off the vote and give it `addr`, where the others dial it
    /// (ADR-071): an off-grid host on the LAN, reached like any member. A
    /// voter stops voting first (as `set_role` to off-grid).
    pub async fn set_offgrid_addr(&self, id: NodeId, addr: String) -> anyhow::Result<()> {
        let a: std::net::SocketAddr = addr
            .parse()
            .with_context(|| format!("{addr} is not ip:port"))?;
        let voter = self
            .metrics()
            .membership_config
            .membership()
            .voter_ids()
            .any(|v| v == id.0);
        if voter {
            self.set_role(id, String::new()).await?;
        }
        let _guard = self.membership_change.read().await;
        self.rpc.set_peer(id, a);
        self.check_admission(id).await?;
        let node = BTreeMap::from([(id.0, BasicNode { addr })]);
        self.raft
            .change_membership(ChangeMembers::SetNodes(node), false)
            .await?;
        Ok(())
    }

    pub async fn remove_node(&self, id: NodeId) -> anyhow::Result<()> {
        let _guard = self.membership_change.read().await;
        self.raft
            .change_membership(ChangeMembers::RemoveVoters(BTreeSet::from([id.0])), false)
            .await?;
        self.raft
            .change_membership(ChangeMembers::RemoveNodes(BTreeSet::from([id.0])), false)
            .await?;
        Ok(())
    }
}

/// Extract committed, applied, non-joint `(node_id, addr)` voters from a
/// Raft metrics snapshot (#1429). Refuses uncommitted, unapplied, missing
/// log-id, empty, or joint configurations so callers never persist an
/// unsettled voter set into `node.toml`.
pub fn committed_voters_from_metrics(m: &Metrics) -> Result<Vec<(u64, String)>, NestError> {
    if m.membership_config != m.committed_membership_config {
        return Err(NestError::Busy(
            "cluster membership change is uncommitted; retry once it settles".into(),
        ));
    }
    let Some(mem_log_id) = m.membership_config.log_id() else {
        return Err(NestError::Unavailable(
            "cluster membership has no committed log id yet".into(),
        ));
    };
    let Some(applied) = m.last_applied else {
        return Err(NestError::Unavailable(
            "cluster membership has not been applied locally yet".into(),
        ));
    };
    if mem_log_id.index() > applied.index() {
        return Err(NestError::Busy(format!(
            "cluster membership at log index {} is not applied yet (last_applied {}); retry once it settles",
            mem_log_id.index(),
            applied.index()
        )));
    }
    let membership = m.membership_config.membership();
    let joint = membership.get_joint_config();
    if joint.len() > 1 {
        return Err(NestError::Busy(
            "cluster membership is in a joint configuration; retry once the membership change finishes"
                .into(),
        ));
    }
    let Some(voters) = joint.first().filter(|vs| !vs.is_empty()) else {
        return Err(NestError::Unavailable(
            "cluster membership has no committed voters".into(),
        ));
    };
    let mut out = Vec::with_capacity(voters.len());
    for &id in voters {
        let Some(node) = membership.get_node(&id) else {
            return Err(NestError::Unavailable(format!(
                "committed voter {id} is missing node metadata in cluster membership"
            )));
        };
        out.push((id, node.addr.clone()));
    }
    Ok(out)
}

/// Compute the highest index guaranteed to be held by a strict majority in
/// every voter configuration of `joint`. Any voter in `pending_max` is treated
/// as `u64::MAX` (for upper-bound early exit); any other missing voter is `0`.
fn quorum_durable_bound(
    joint: &[BTreeSet<u64>],
    reported: &BTreeMap<u64, u64>,
    pending_max: &BTreeSet<u64>,
) -> u64 {
    if joint.is_empty() {
        return 0;
    }
    let mut min_quorum = u64::MAX;
    for cfg in joint {
        if cfg.is_empty() {
            return 0;
        }
        let mut vals: Vec<u64> = cfg
            .iter()
            .map(|id| {
                if pending_max.contains(id) {
                    u64::MAX
                } else {
                    reported.get(id).copied().unwrap_or(0)
                }
            })
            .collect();
        vals.sort_unstable_by(|a, b| b.cmp(a));
        // Index `len / 2` (0-based) is the `(floor(len/2) + 1)`-th highest
        // value, so at least a strict majority of `cfg` is >= this value.
        let quorum_val = vals[vals.len() / 2];
        min_quorum = min_quorum.min(quorum_val);
    }
    min_quorum
}

/// True if voters not known to be legacy pre-0.11.5 can still form a strict
/// majority in every voter configuration of `joint`.
fn upgraded_quorum_possible(
    joint: &[BTreeSet<u64>],
    voters: &[u64],
    legacy_voters: &BTreeSet<u64>,
) -> bool {
    let upgraded: BTreeSet<u64> = voters
        .iter()
        .copied()
        .filter(|v| !legacy_voters.contains(v))
        .collect();
    quorum_durable_bound(joint, &BTreeMap::new(), &upgraded) == u64::MAX
}

#[allow(dead_code)]
fn _assert_send(n: &MetaNode) -> impl Send + '_ {
    n.propose(Command::Batch(vec![]))
}

pub type Membership = openraft::Membership<u64, BasicNode>;
pub type Metrics = openraft::RaftMetrics<TypeConfig>;
pub type TC = TypeConfig;

/// Pure frontier calculation for [`MetaNode::voter_frontier`]: returns
/// `Some(max(last_applied, local_committed, log_tail))` (full OpenRaft
/// [`crate::LogId`] `(term, node_id, index)`) only when this node is not a
/// 1-voter founding seed, holds committed AND effective voter membership
/// (excluding uncommitted learner->voter promotions and removed voters), and
/// has committed/applied Raft state (#1433).
fn voter_frontier_from_metrics(
    me: u64,
    founding: bool,
    m: &Metrics,
    log_tail: Option<crate::LogId>,
) -> Option<crate::LogId> {
    if founding {
        return None;
    }
    m.committed_membership_config.log_id().as_ref()?;
    if !m
        .committed_membership_config
        .membership()
        .voter_ids()
        .any(|v| v == me)
        || !m
            .membership_config
            .membership()
            .voter_ids()
            .any(|v| v == me)
    {
        return None;
    }
    let committed = m.last_applied.max(m.local_committed)?;
    Some(committed.max(log_tail.unwrap_or(committed)))
}

#[cfg(test)]
mod committed_voters_tests {
    use super::*;
    use openraft::alias::StoredMembershipOf;

    fn log_id(term: u64, node: u64, index: u64) -> crate::LogId {
        crate::LogId::new(*crate::Vote::new_committed(term, node).leader_id(), index)
    }

    fn nodes(ids: &[u64]) -> BTreeMap<u64, BasicNode> {
        ids.iter()
            .map(|&id| {
                (
                    id,
                    BasicNode {
                        addr: format!("10.55.0.{id}:7400"),
                    },
                )
            })
            .collect()
    }

    fn stored(
        id: Option<crate::LogId>,
        configs: Vec<BTreeSet<u64>>,
        all: &[u64],
    ) -> Arc<StoredMembershipOf<TypeConfig>> {
        let m = Membership::new(configs, nodes(all)).unwrap();
        Arc::new(StoredMembershipOf::<TypeConfig>::new(id, m))
    }

    #[test]
    fn committed_voters_accepts_committed_applied_uniform_membership() {
        let mut m = Metrics::new_initial(1);
        let mem = stored(
            Some(log_id(1, 1, 5)),
            vec![BTreeSet::from([1, 2, 3])],
            &[1, 2, 3, 4],
        );
        m.membership_config = mem.clone();
        m.committed_membership_config = mem;
        m.last_applied = Some(log_id(1, 1, 5));

        assert_eq!(
            committed_voters_from_metrics(&m).unwrap(),
            vec![
                (1, "10.55.0.1:7400".into()),
                (2, "10.55.0.2:7400".into()),
                (3, "10.55.0.3:7400".into()),
            ]
        );
    }

    #[test]
    fn committed_voters_refuses_joint_membership() {
        let mut m = Metrics::new_initial(1);
        let joint = stored(
            Some(log_id(1, 1, 6)),
            vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([1, 2, 4])],
            &[1, 2, 3, 4],
        );
        m.membership_config = joint.clone();
        m.committed_membership_config = joint;
        m.last_applied = Some(log_id(1, 1, 6));

        let err = committed_voters_from_metrics(&m).unwrap_err();
        assert!(
            matches!(err, NestError::Busy(_)),
            "expected Busy, got {err:?}"
        );
        assert!(err.to_string().contains("joint"), "{err}");
    }

    #[test]
    fn committed_voters_refuses_uncommitted_and_unapplied_membership() {
        // 1. Effective membership differs from committed membership.
        let mut uncommitted = Metrics::new_initial(1);
        uncommitted.committed_membership_config = stored(
            Some(log_id(1, 1, 4)),
            vec![BTreeSet::from([1, 2, 3])],
            &[1, 2, 3],
        );
        uncommitted.membership_config = stored(
            Some(log_id(1, 1, 5)),
            vec![BTreeSet::from([1, 2, 3, 4])],
            &[1, 2, 3, 4],
        );
        uncommitted.last_applied = Some(log_id(1, 1, 4));
        let err = committed_voters_from_metrics(&uncommitted).unwrap_err();
        assert!(matches!(err, NestError::Busy(_)), "got {err:?}");
        assert!(err.to_string().contains("uncommitted"), "{err}");

        // 2. Membership log_id is ahead of last_applied.
        let mut unapplied = Metrics::new_initial(1);
        let mem = stored(
            Some(log_id(1, 1, 8)),
            vec![BTreeSet::from([1, 2, 3])],
            &[1, 2, 3],
        );
        unapplied.membership_config = mem.clone();
        unapplied.committed_membership_config = mem;
        unapplied.last_applied = Some(log_id(1, 1, 7));
        let err = committed_voters_from_metrics(&unapplied).unwrap_err();
        assert!(matches!(err, NestError::Busy(_)), "got {err:?}");
        assert!(err.to_string().contains("not applied"), "{err}");

        // 3. last_applied is None.
        let mut no_applied = unapplied.clone();
        no_applied.last_applied = None;
        let err = committed_voters_from_metrics(&no_applied).unwrap_err();
        assert!(matches!(err, NestError::Unavailable(_)), "got {err:?}");
        assert!(err.to_string().contains("not been applied"), "{err}");

        // 4. membership_config.log_id() is None.
        let mut no_log_id = Metrics::new_initial(1);
        let mem = stored(None, vec![BTreeSet::from([1, 2, 3])], &[1, 2, 3]);
        no_log_id.membership_config = mem.clone();
        no_log_id.committed_membership_config = mem;
        no_log_id.last_applied = Some(log_id(1, 1, 1));
        let err = committed_voters_from_metrics(&no_log_id).unwrap_err();
        assert!(matches!(err, NestError::Unavailable(_)), "got {err:?}");
        assert!(err.to_string().contains("no committed log id"), "{err}");

        // 5. Empty voter set.
        let mut empty = Metrics::new_initial(1);
        let mem = Arc::new(StoredMembershipOf::<TypeConfig>::new(
            Some(log_id(1, 1, 1)),
            Membership::default(),
        ));
        empty.membership_config = mem.clone();
        empty.committed_membership_config = mem;
        empty.last_applied = Some(log_id(1, 1, 1));
        let err = committed_voters_from_metrics(&empty).unwrap_err();
        assert!(matches!(err, NestError::Unavailable(_)), "got {err:?}");
    }

    #[test]
    fn quorum_durable_bound_handles_quorums_joint_configs_and_pending_upper_bounds() {
        let single = vec![BTreeSet::from([1])];
        assert_eq!(
            quorum_durable_bound(&single, &BTreeMap::from([(1, 42)]), &BTreeSet::new()),
            42
        );
        assert_eq!(
            quorum_durable_bound(&single, &BTreeMap::new(), &BTreeSet::from([1])),
            u64::MAX
        );

        // 3-voter quorum: 2 of 3 required.
        let three = vec![BTreeSet::from([1, 2, 3])];
        // Self=0, peers 1 & 3 pending => upper bound MUST be u64::MAX so RPCs run.
        assert_eq!(
            quorum_durable_bound(&three, &BTreeMap::from([(2, 0)]), &BTreeSet::from([1, 3])),
            u64::MAX
        );
        // Two voters at 40, one pending => upper bound is 40 (cannot exceed 40).
        assert_eq!(
            quorum_durable_bound(
                &three,
                &BTreeMap::from([(1, 40), (2, 40)]),
                &BTreeSet::from([3]),
            ),
            40
        );
        // Two voters at 50, one at 10 => lower bound is 50.
        assert_eq!(
            quorum_durable_bound(
                &three,
                &BTreeMap::from([(1, 50), (2, 10), (3, 50)]),
                &BTreeSet::new(),
            ),
            50
        );

        // Joint config: must satisfy majority in BOTH configurations.
        let joint = vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([2, 3, 4])];
        assert_eq!(
            quorum_durable_bound(
                &joint,
                &BTreeMap::from([(1, 60), (2, 60), (3, 30), (4, 30)]),
                &BTreeSet::new(),
            ),
            30
        );
        assert_eq!(
            quorum_durable_bound(
                &joint,
                &BTreeMap::from([(1, 60), (2, 60), (3, 55), (4, 30)]),
                &BTreeSet::new(),
            ),
            55
        );

        // Mixed-version rolling upgrade check (#1603 R2 nit):
        // With 1 of 3 voters legacy, the 2 upgraded voters still form a quorum.
        assert!(upgraded_quorum_possible(
            &three,
            &[1, 2, 3],
            &BTreeSet::from([3]),
        ));
        // With 2 of 3 voters legacy, an upgraded quorum is impossible.
        assert!(!upgraded_quorum_possible(
            &three,
            &[1, 2, 3],
            &BTreeSet::from([2, 3]),
        ));
    }

    #[test]
    fn voter_frontier_guards_founding_learners_uninit_uncommitted_and_full_log_id() {
        let mem = stored(
            Some(log_id(1, 1, 5)),
            vec![BTreeSet::from([1, 2, 3])],
            &[1, 2, 3, 4],
        );
        let mut m = Metrics::new_initial(1);
        m.membership_config = mem.clone();
        m.committed_membership_config = mem.clone();

        // Uninitialized (neither last_applied nor local_committed): None.
        assert_eq!(
            voter_frontier_from_metrics(1, false, &m, Some(log_id(1, 1, 5))),
            None
        );

        m.last_applied = Some(log_id(5, 1, 100));
        m.local_committed = Some(log_id(5, 1, 100));

        // Founding 1-voter seed: None.
        assert_eq!(
            voter_frontier_from_metrics(1, true, &m, Some(log_id(5, 1, 100))),
            None
        );

        // Non-voting learner (node 4): None.
        assert_eq!(
            voter_frontier_from_metrics(4, false, &m, Some(log_id(5, 1, 100))),
            None
        );

        // Uncommitted pending learner -> voter promotion (node 4 is in
        // effective membership_config but NOT yet in committed_membership_config):
        // MUST return None (#1433 / Review #5388).
        let mut pending = m.clone();
        pending.membership_config = stored(
            Some(log_id(5, 1, 101)),
            vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([1, 2, 3, 4])],
            &[1, 2, 3, 4],
        );
        assert_eq!(
            voter_frontier_from_metrics(4, false, &pending, Some(log_id(5, 1, 101))),
            None,
            "uncommitted pending learner promotion must not count as a committed voter"
        );
        // Existing committed voter 1 still qualifies during the joint transition.
        assert_eq!(
            voter_frontier_from_metrics(1, false, &pending, Some(log_id(5, 1, 101))),
            Some(log_id(5, 1, 101))
        );

        // Missing committed membership log_id: None.
        let mut no_log_id = m.clone();
        no_log_id.committed_membership_config =
            stored(None, vec![BTreeSet::from([1, 2, 3])], &[1, 2, 3]);
        assert_eq!(
            voter_frontier_from_metrics(1, false, &no_log_id, Some(log_id(5, 1, 100))),
            None
        );

        // Initialized committed voter with log_tail ahead of local_committed/last_applied
        // preserves full OpenRaft LogId `(term, node_id, index)` ordering:
        // `(5, 7, 101) > (5, 1, 102)` even though 101 < 102 (#1433 / Review #5388).
        m.last_applied = Some(log_id(5, 1, 102));
        m.local_committed = Some(log_id(5, 1, 102));
        assert_eq!(
            voter_frontier_from_metrics(1, false, &m, Some(log_id(5, 7, 101))),
            Some(log_id(5, 7, 101))
        );

        // Initialized voter where applied/committed leads log_tail (e.g. snapshot).
        assert_eq!(
            voter_frontier_from_metrics(1, false, &m, Some(log_id(5, 1, 90))),
            Some(log_id(5, 1, 102))
        );
        assert_eq!(
            voter_frontier_from_metrics(1, false, &m, None),
            Some(log_id(5, 1, 102))
        );
    }
}
