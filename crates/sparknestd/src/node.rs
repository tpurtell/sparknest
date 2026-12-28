use crate::config::Config;
use anyhow::Context;
use nest_data::{DataNode, Vfs, VfsConfig};
use nest_raft::{MetaNode, MetaNodeConfig, step};
use nest_rpc::{Rpc, RpcConfig};
use nest_store::ObjectStore;
use openraft::BasicNode;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// Timing knobs. Production defaults; tests shrink them.
#[derive(Clone, Debug)]
pub struct Tuning {
    pub heartbeat_ms: u64,
    pub election_min_ms: u64,
    pub election_max_ms: u64,
    pub snapshot_every: u64,
    pub propose_deadline: Duration,
    pub connect_timeout: Duration,
    pub vfs: VfsConfig,
    /// Read lease period (see `DataNode`).
    pub lease: Duration,
    /// Mount the filesystem if the config names a mountpoint.
    pub mount: bool,
    /// RDMA fabric settings; `None` disables it (TCP data path only).
    pub fabric: Option<nest_fabric::FabricConfig>,
    /// Kernel boot id override (tests simulate a host crash with it).
    pub boot_id: Option<String>,
    /// How long a re-found coordinator waits for more members once a
    /// majority is present (ADR-026).
    pub recovery_grace: Duration,
    /// Leadership handoffs: on shutdown and to the preferred leader
    /// (ADR-057).
    pub handoff: nest_raft::HandoffConfig,
    /// When control requests move to a peer's LAN standby and back
    /// (ADR-057).
    pub standby: nest_rpc::StandbyConfig,
    /// Path to this daemon's `node.toml` file, when loaded from disk (used to
    /// update `cluster.members` on `nest cluster remove`, #1429).
    pub config_path: Option<std::path::PathBuf>,
    /// Interval between background WAL checkpoints.
    pub checkpoint_interval: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Tuning {
            // A heartbeat's budget is this interval (openraft): above a few
            // retransmits at the 5 ms floor (ADR-056), so one lost segment
            // under incast is not a failed heartbeat; elections still fire
            // after 500 ms of silence (> 3 heartbeats).
            heartbeat_ms: 150,
            election_min_ms: 500,
            election_max_ms: 1000,
            snapshot_every: 50_000,
            propose_deadline: Duration::from_secs(15),
            connect_timeout: Duration::from_secs(2),
            vfs: VfsConfig::default(),
            lease: Duration::from_secs(2),
            mount: true,
            fabric: Some(nest_fabric::FabricConfig::default()),
            boot_id: None,
            recovery_grace: Duration::from_secs(10),
            handoff: nest_raft::HandoffConfig::default(),
            standby: nest_rpc::StandbyConfig::default(),
            config_path: None,
            checkpoint_interval: nest_raft::checkpoint::INTERVAL,
        }
    }
}

/// A `lan` standby only works if this host accepts on its LAN address:
/// say so at start when `listen` (or `lanes_listen`) is bound elsewhere.
fn warn_unreachable_standby(cfg: &Config) {
    let Some(me) = cfg.cluster.members.iter().find(|m| m.id == cfg.node.id) else {
        return;
    };
    let Some(lan) = me.lan else { return };
    for (what, l) in [
        ("listen", cfg.node.listen),
        ("lanes_listen", cfg.node.lanes_listen()),
    ] {
        if !l.ip().is_unspecified() && l.ip() != lan.ip() {
            tracing::warn!(
                lan = %lan, %what, addr = %l,
                "this host's LAN standby address is not listened on: set node.{what} to 0.0.0.0"
            );
        }
    }
}

/// A running node: RPC endpoint, replicated metadata, local data service.
pub struct Node {
    pub cfg: Config,
    pub rpc: Rpc,
    pub meta: Arc<MetaNode>,
    pub data: Arc<DataNode>,
    pub vfs: Arc<Vfs>,
    fabric: Arc<parking_lot::Mutex<Option<Arc<nest_fabric::Fabric>>>>,
    pub placer: Arc<nest_place::Placer>,
    /// Push loads (ADR-063).
    pub push: Arc<nest_data::push::Push>,
    api_task: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
    mounted: parking_lot::Mutex<Option<nest_fuse::Mounted>>,
    runstate: Arc<parking_lot::Mutex<crate::runstate::RunState>>,
    /// The mount was refused (e.g. a non-empty mountpoint): keep trying.
    pub retry_mount: std::sync::atomic::AtomicBool,
    /// How the previous run ended.
    pub prior: crate::runstate::Prior,
    /// What the recovery fsck of a crashed host found, if one ran.
    pub recovery: Option<nest_data::fsck::FsckReport>,
}

impl Node {
    /// Start every service in dependency order. With `bootstrap`, a node
    /// with no Raft state initializes a new cluster from `cluster.members`.
    pub async fn start(
        cfg: Config,
        secret: Vec<u8>,
        tuning: Tuning,
        bootstrap: bool,
    ) -> anyhow::Result<Node> {
        let id = cfg.node.id;
        let secret_for_web = secret.clone();
        let lanes_secret = secret.clone();
        std::fs::create_dir_all(&cfg.node.state_dir)
            .with_context(|| format!("creating {}", cfg.node.state_dir.display()))?;
        // Metadata of a newer release is refused before anything else: a
        // recovery would move it aside first (ADR-111).
        let meta_path = cfg.node.state_dir.join("meta.sqlite");
        nest_meta::schema::check(&meta_path).map_err(anyhow::Error::msg)?;
        // The objects' folder must be this host's (ADR-094), checked before
        // the host binds a port or tells the cluster it is starting.
        let first_start = nest_raft::seed::applied_of(&meta_path)?.is_none()
            && !crate::runstate::metadata_set_aside(&cfg.node.state_dir)?;
        crate::datadir::check(&cfg, first_start)?;
        let rpc = Rpc::bind_with(
            RpcConfig {
                node: id,
                cluster: cfg.cluster.name.clone(),
                secret,
                listen: cfg.node.listen,
                connect_timeout: tuning.connect_timeout,
            },
            tuning.standby.clone(),
        )
        .await
        .with_context(|| format!("binding {}", cfg.node.listen))?;
        struct RpcShutdownGuard(Option<Rpc>);
        impl Drop for RpcShutdownGuard {
            fn drop(&mut self) {
                if let Some(rpc) = self.0.take() {
                    rpc.shutdown();
                }
            }
        }
        let mut rpc_guard = RpcShutdownGuard(Some(rpc.clone()));
        let offgrid = cfg.node.role == crate::config::Role::Offgrid;
        for m in &cfg.cluster.members {
            if m.id != id {
                // An off-grid host knows the others by their LAN addresses
                // and dials them; membership's fabric addresses must not
                // replace those (ADR-047).
                if offgrid {
                    rpc.pin_peer(m.id, m.addr);
                } else {
                    rpc.set_peer(m.id, m.addr);
                    // A standby control connection over the LAN (ADR-057).
                    // Kept apart from the membership address, so nothing
                    // learned from Raft replaces it.
                    if let Some(lan) = m.lan {
                        rpc.set_standby(m.id, lan);
                    }
                }
            }
        }
        if !offgrid {
            warn_unreachable_standby(&cfg);
        }
        let boot = tuning
            .boot_id
            .clone()
            .unwrap_or_else(crate::runstate::boot_id);
        let (runstate, prior) = crate::runstate::RunState::begin(&cfg.node.state_dir, &boot)
            .context("recording the run state")?;
        let runstate = Arc::new(parking_lot::Mutex::new(runstate));
        if prior == crate::runstate::Prior::Unchecked || runstate.lock().was_set_aside() {
            tracing::warn!("this host has yet to finish recovering or joining: carrying on");
        } else if prior.dirty() {
            tracing::warn!(
                "this host went down while sparknestd was running: unsynced writes may be lost; \
                 it will catch up with the cluster and check its objects before serving"
            );
        }
        step::at("marked");
        // An install that was interrupted comes first: nothing here is
        // judged while the metadata is half gone.
        let pending_plan = runstate.lock().plan().cloned();
        if let Some(plan) = pending_plan
            && crate::recovery::finish_install(&cfg.node.state_dir, &plan)?
        {
            runstate.lock().installed(plan.seed == id.0)?;
        }
        // Before Raft: how to start (normal, join afresh, or re-found).
        let (local, plan) = {
            let rs = runstate.lock();
            let local = crate::recovery::Local::read(&cfg.node.state_dir, &rs, prior.dirty(), id)?;
            let plan = rs.plan().cloned();
            (local, plan)
        };
        let mine = plan
            .as_ref()
            .filter(|p| p.seed == id.0)
            .map(|p| (p, local.plan_seed_applied));
        let hello = crate::recovery::Hello::register(
            &rpc,
            local.phase(),
            local.incarnation.clone(),
            local.refounds,
            mine,
            local
                .applied_log_id
                .map(crate::recovery::LogPos::from_log_id),
            Some(runstate.clone()),
        );
        let outcome = crate::recovery::decide(
            &cfg,
            &rpc,
            &hello,
            &local,
            plan.as_ref(),
            tuning.recovery_grace,
        )
        .await?;
        step::at("decided");
        // From here until the recovery is done, the marker says how far it
        // is, written before each change it stands for (ADR-111).
        match &outcome {
            crate::recovery::Outcome::Normal { .. } => {
                let mut rs = runstate.lock();
                if rs.plan().is_some() {
                    rs.plan_done()?;
                }
                rs.clear_rejoin_fence()?;
            }
            crate::recovery::Outcome::Join(_) => {
                runstate.lock().set_aside(None)?;
                let aside = nest_raft::seed::discard(&cfg.node.state_dir, "join")?;
                tracing::warn!(aside = %aside.display(), "joining the running cluster afresh");
                runstate.lock().raft_sound()?;
            }
            crate::recovery::Outcome::Refound(plan) => {
                {
                    let mut rs = runstate.lock();
                    if plan.seed == id.0 {
                        let seed_pos = if local.incarnation.as_deref() == Some(plan.id.as_str()) {
                            local.plan_seed_applied
                        } else {
                            local
                                .applied_log_id
                                .map(crate::recovery::LogPos::from_log_id)
                        };
                        rs.set_seed_applied(&plan.id, seed_pos.map(|p| p.to_tuple()))?;
                    }
                    rs.set_aside(Some(plan.clone()))?;
                }
                step::at("written down");
                crate::recovery::execute(&cfg, &rpc, &hello, plan).await?;
                runstate.lock().installed(plan.seed == id.0)?;
            }
        }
        let trust_local = prior.checked()
            && !local.repair_pending
            && local.repair_floor.is_none()
            && matches!(outcome, crate::recovery::Outcome::Normal { .. });
        step::at("installed");
        // Transfers into the live store write directly, 4 × 4 MiB in flight:
        // enough to saturate raptor's NVMe (6.7 GB/s measured; 3.5 at 1),
        // and nothing floods the page cache loaders rely on.
        let store = Arc::new(
            ObjectStore::open(cfg.node.data_dir())
                .context("opening object store")?
                .window(4),
        );
        crate::datadir::mark(&cfg)?;
        store.set_reserve(cfg.node.data_reserve_gib << 30);
        // Held (ADR-090): a first start (no metadata yet) on a folder that
        // already holds objects, which nothing here can judge yet: a store's
        // folder brought to this host. `<state_dir>/HOLD` records it across
        // restarts until `nest cluster release` removes it; creating the file
        // by hand holds a host too. Set before the first sweep.
        let hold_file = cfg.node.state_dir.join(nest_data::HOLD_FILE);
        let first_on_objects = first_start && store.scan().is_ok_and(|o| !o.is_empty());
        if first_on_objects && !hold_file.exists() {
            std::fs::write(
                &hold_file,
                "held: objects not listed here are kept until `nest cluster release`\n",
            )
            .context("writing the HOLD file")?;
        }
        let held = hold_file.exists();
        if held {
            tracing::warn!(
                "held: nothing in this host's stores is removed for being unlisted until `nest cluster release`"
            );
        }
        let (data, handler) = DataNode::with_options(
            id,
            store,
            tuning.lease,
            nest_data::DataOptions {
                state_dir: Some(cfg.node.state_dir.clone()),
                disk_transfers: cfg.node.disk_transfers,
            },
        );
        data.set_held(held);
        let mut mc = MetaNodeConfig::new(id, cfg.node.state_dir.clone(), cfg.cluster.name.clone());
        mc.heartbeat_ms = tuning.heartbeat_ms;
        mc.election_min_ms = tuning.election_min_ms;
        mc.election_max_ms = tuning.election_max_ms;
        mc.snapshot_every = tuning.snapshot_every;
        mc.propose_deadline = tuning.propose_deadline;
        mc.handoff = tuning.handoff.clone();
        mc.checkpoint_interval = tuning.checkpoint_interval;
        if let crate::recovery::Outcome::Normal { vote_floor } = &outcome {
            mc.vote_floor = *vote_floor;
            mc.repair_pending = (prior.dirty() && !local.durable_log)
                || local.repair_pending
                || local.repair_floor.is_some()
                || vote_floor.is_some();
        }
        if let crate::recovery::Outcome::Join(inc) = &outcome {
            mc.join_incarnation = inc.clone();
        }
        let refound = match &outcome {
            crate::recovery::Outcome::Refound(plan) => Some(plan),
            _ => None,
        };
        mc.founding = refound.is_some_and(|p| p.seed == id.0);
        let incarnation = match &outcome {
            crate::recovery::Outcome::Normal { .. } => local.incarnation.clone(),
            crate::recovery::Outcome::Join(id) => id.clone(),
            crate::recovery::Outcome::Refound(plan) => Some(plan.id.clone()),
        };
        crate::recovery::scope_connections(&rpc, incarnation.clone());
        let meta = MetaNode::start(mc, rpc.clone(), handler).await?;
        anyhow::ensure!(
            meta.incarnation() == incarnation,
            "incarnation changed during startup"
        );
        step::at("raft started");
        // A host whose control requests have fallen back to the LAN is not
        // handed leadership (ADR-057): its fabric link is degraded.
        {
            let rpc = rpc.clone();
            meta.set_peer_health(Arc::new(move |peer| {
                !rpc.path(peer).is_some_and(|p| p.degraded)
            }));
        }
        let voters: BTreeMap<u64, BasicNode> = cfg
            .cluster
            .members
            .iter()
            .filter(|m| m.voter)
            .map(|m| {
                (
                    m.id.0,
                    BasicNode {
                        addr: m.addr.to_string(),
                    },
                )
            })
            .collect();
        if let Some(plan) = refound
            && plan.seed == id.0
        {
            // Found alone, snapshot and drop the log before anyone joins, so
            // every other host (participant or late) catches up from a
            // snapshot holding the seeded state, never from a log without it.
            let me_only: BTreeMap<u64, BasicNode> = voters
                .iter()
                .filter(|(v, _)| **v == id.0)
                .map(|(v, n)| (*v, n.clone()))
                .collect();
            let learners: BTreeMap<u64, BasicNode> = meta
                .open_reader()
                .map_err(anyhow::Error::from)
                .and_then(|c| nest_raft::seed::learners_of(&c))?
                .into_iter()
                .filter(|(l, _)| !voters.contains_key(l))
                .map(|(l, addr)| (l, BasicNode { addr }))
                .collect();
            let found = meta.found(me_only, &voters, &learners);
            crate::recovery::unless_superseded(&cfg, &rpc, Some(&plan.id), refound, found).await?;
            step::at("expanded");
            runstate.lock().plan_done()?;
            tracing::warn!(
                plan = %plan.id,
                learners = ?learners.keys().collect::<Vec<_>>(),
                "founded the new Raft group from this host's metadata"
            );
        }
        hello.running(meta.clone(), meta.incarnation());
        if bootstrap && offgrid {
            anyhow::bail!("an off-grid host cannot found a cluster: add it to a running one");
        }
        if bootstrap {
            let members = voters.clone();
            if meta.bootstrap(members).await? {
                tracing::info!("initialized new cluster");
            }
        }
        let report = data.attach(meta.clone(), trust_local).await?;
        tracing::info!(?report, "local store reconciled");
        let vfs = Vfs::new(
            data.clone(),
            if offgrid {
                // Its own copy first, always; never spread over others.
                VfsConfig {
                    passthrough: nest_data::vfs::Passthrough::Always,
                    ..tuning.vfs.clone()
                }
            } else {
                VfsConfig {
                    passthrough: cfg.fuse.passthrough,
                    ..tuning.vfs.clone()
                }
            },
        );
        let recovery = if !trust_local {
            // Unknown objects may be data the metadata forgot unless this
            // host is catching up with the very incarnation it reconciled.
            let orphans = {
                let rs = runstate.lock();
                if rs.was_set_aside() || rs.refound() != meta.incarnation().as_deref() {
                    nest_data::fsck::Orphans::Quarantine
                } else {
                    nest_data::fsck::Orphans::Delete
                }
            };
            let r = Self::recover(&cfg, &data, &vfs, orphans, refound, &runstate).await?;
            step::at("checked");
            runstate.lock().recovered(meta.incarnation())?;
            // The copies of seeds: no plan is left that could use them.
            let _ = std::fs::remove_dir_all(cfg.node.state_dir.join("refound"));
            Some(r)
        } else {
            None
        };
        let fabric = match (cfg.fabric.mode, &tuning.fabric) {
            _ if offgrid => None,
            (crate::config::FabricMode::Tcp, _) | (_, None) => None,
            (mode, Some(fc)) => {
                let mut fc = fc.clone();
                fc.devices = cfg.fabric.devices.clone();
                fc.inflight_bytes = cfg.fabric.inflight_bytes();
                fc.traffic_class = cfg.fabric.traffic_class();
                match nest_fabric::Fabric::start(id, fc, rpc.clone()) {
                    Ok(Some(f)) => {
                        vfs.attach_fabric(f.clone());
                        Some(f)
                    }
                    Ok(None) if mode == crate::config::FabricMode::Rdma => {
                        anyhow::bail!("fabric.mode = rdma but no RoCE rail was found")
                    }
                    Ok(None) => {
                        tracing::info!("no RoCE rail found yet; data path uses TCP meanwhile");
                        None
                    }
                    Err(e) if mode == crate::config::FabricMode::Rdma => return Err(e.into()),
                    Err(e) => {
                        tracing::warn!(error = %e, "RDMA fabric unavailable; data path uses TCP");
                        None
                    }
                }
            }
        };
        let retry_fabric = fabric.is_none()
            && !offgrid
            && cfg.fabric.mode == crate::config::FabricMode::Auto
            && tuning.fabric.is_some();
        // TCP lanes (ADR-048): every host accepts them; an off-grid host
        // dials every member it knows and keeps the lanes open.
        let lanes = nest_fabric::tcp::Lanes::start(
            id,
            cfg.cluster.name.clone(),
            lanes_secret,
            nest_fabric::tcp::LanesConfig {
                per_peer: cfg.node.lanes.max(1),
                ..Default::default()
            },
            Some(cfg.node.lanes_listen()),
        )
        .await
        .with_context(|| format!("binding TCP lanes on {}", cfg.node.lanes_listen()))?;
        vfs.attach_lanes(lanes.clone());
        if offgrid {
            for m in cfg.cluster.members.iter().filter(|m| m.id != id) {
                lanes.dial(m.id, m.lanes());
            }
        } else {
            // Standby data lanes between fabric hosts on the LAN, for when
            // the RDMA link fails (ADR-057): the lower id dials.
            for m in cfg.cluster.members.iter().filter(|m| m.id > id) {
                if let Some(a) = m.lan_lanes() {
                    lanes.dial_n(m.id, a, cfg.node.lanes_fabric);
                }
            }
        }
        // Every member not in this node.toml, and any whose role or LAN
        // record changes, is reached as membership and the recorded LAN
        // addresses say, re-decided every 2 s (ADR-071, ADR-097): an
        // off-grid host reaches a host that moved onto the fabric at its
        // LAN address, fabric hosts keep a standby to fabric hosts only, and
        // hosts that left are let go (ADR-091).
        {
            let (l, m, d, rpc) = (
                Arc::downgrade(&lanes),
                meta.clone(),
                data.clone(),
                rpc.clone(),
            );
            let listed: std::collections::HashSet<nest_types::NodeId> = if offgrid {
                cfg.cluster.members.iter().map(|m| m.id).collect()
            } else {
                Default::default()
            };
            let config_lan: std::collections::HashMap<nest_types::NodeId, std::net::SocketAddr> =
                if offgrid {
                    Default::default()
                } else {
                    cfg.cluster
                        .members
                        .iter()
                        .filter_map(|m| Some((m.id, m.lan?)))
                        .collect()
                };
            let (per_peer, per_fabric) = (cfg.node.lanes.max(1), cfg.node.lanes_fabric);
            let cfg_for_drift = cfg.clone();
            tokio::spawn(async move {
                let mut checked_voters = false;
                loop {
                    let Some(lanes) = l.upgrade() else { return };
                    let mc = m.metrics().membership_config.clone();
                    let voters: std::collections::HashSet<u64> =
                        mc.membership().voter_ids().collect();
                    if !checked_voters && d.caught_up() && !voters.is_empty() {
                        let raft_voters: BTreeMap<u64, String> = mc
                            .membership()
                            .voter_ids()
                            .filter_map(|v| {
                                mc.membership().get_node(&v).map(|n| (v, n.addr.clone()))
                            })
                            .collect();
                        if let Some(diff) =
                            crate::config::voter_config_drift(&cfg_for_drift, &raft_voters)
                        {
                            tracing::warn!(
                                host = %cfg_for_drift.node.name,
                                state_dir = %cfg_for_drift.node.state_dir.display(),
                                %diff,
                                "node.toml cluster.members differs from committed Raft voters; \
                                 update node.toml so a full-outage re-found uses the current voters"
                            );
                        }
                        checked_voters = true;
                    }
                    let records: std::collections::HashMap<
                        nest_types::NodeId,
                        std::net::SocketAddr,
                    > = d
                        .with_reader(nest_meta::query::settings)
                        .unwrap_or_default()
                        .into_iter()
                        .filter_map(|(k, v)| {
                            Some((
                                nest_types::LanAddr::node_of(&k)?,
                                nest_types::LanAddr::decode(v),
                            ))
                        })
                        .collect();
                    let members: BTreeMap<nest_types::NodeId, crate::peers::Peer> = mc
                        .nodes()
                        .map(|(i, n)| {
                            let p = nest_types::NodeId(*i);
                            let peer = crate::peers::Peer {
                                addr: n.addr.parse().ok(),
                                voter: voters.contains(i),
                                lan: records.get(&p).or(config_lan.get(&p)).copied(),
                            };
                            (p, peer)
                        })
                        .collect();
                    let me = crate::peers::Me {
                        id,
                        offgrid,
                        has_addr: members.get(&id).is_some_and(|p| p.addr.is_some()),
                        lanes: per_peer,
                        lanes_fabric: per_fabric,
                    };
                    let standbys: Vec<_> = rpc.paths().into_iter().map(|(n, _)| n).collect();
                    let actions = crate::peers::plan(
                        &me,
                        &listed,
                        &members,
                        &lanes.dialled(),
                        &rpc.pinned_peers(),
                        &standbys,
                    );
                    crate::peers::apply(&actions, &rpc, &lanes);
                    drop(lanes);
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            });
        }
        let fabric = Arc::new(parking_lot::Mutex::new(fabric));
        if retry_fabric {
            // At boot the RoCE addresses may not be configured yet: keep
            // looking for a while instead of staying on TCP until restart.
            let (slot, rpc2, vfs2) = (Arc::downgrade(&fabric), rpc.clone(), vfs.clone());
            let mut fc = tuning.fabric.clone().expect("checked");
            fc.devices = cfg.fabric.devices.clone();
            fc.inflight_bytes = cfg.fabric.inflight_bytes();
            fc.traffic_class = cfg.fabric.traffic_class();
            tokio::spawn(async move {
                for _ in 0..40 {
                    tokio::time::sleep(Duration::from_secs(15)).await;
                    let Some(slot) = slot.upgrade() else { return };
                    if let Ok(Some(f)) = nest_fabric::Fabric::start(id, fc.clone(), rpc2.clone()) {
                        vfs2.attach_fabric(f.clone());
                        *slot.lock() = Some(f);
                        tracing::info!("RoCE rails appeared: RDMA data path enabled");
                        return;
                    }
                }
            });
        }
        let mountpoint = cfg
            .node
            .mountpoint
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned());
        let placer =
            nest_place::Placer::start(vfs.clone(), cfg.node.name.clone(), mountpoint.clone());
        if let Some(config_path) = tuning.config_path.clone() {
            placer.set_sync_voters(Arc::new(move |voters| {
                crate::config::sync_voters_file(&config_path, voters).map_err(|e| format!("{e:#}"))
            }));
        }
        let push = nest_data::push::Push::new(&vfs);
        placer.set_push(&push);
        // Control traffic on the LAN, the fabric the fallback (ADR-068):
        // the cluster setting, followed live.
        {
            let (v, rpc) = (Arc::downgrade(&vfs), rpc.clone());
            tokio::spawn(async move {
                loop {
                    let Some(v) = v.upgrade() else { return };
                    rpc.prefer_standby(v.setting(nest_types::Setting::ControlOnLan) != 0);
                    drop(v);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            });
        }
        let api = nest_api::Api {
            push: Some(push.clone()),
            vfs: vfs.clone(),
            placer: placer.clone(),
            mountpoint,
            hub: cfg.hf.hub(),
            web_token: nest_api::web_token(&secret_for_web),
            web_addr: cfg.node.api_listen,
            host: cfg.node.name.clone(),
            events: Default::default(),
            refs_cache: Default::default(),
        };
        let sock = cfg.api_socket();
        let web_addr = cfg.node.api_listen;
        let counters = {
            let slot = Arc::downgrade(&fabric);
            nest_api::counters::Counters::new(move || slot.upgrade().and_then(|s| s.lock().clone()))
        };
        let (counters_http, counters_sock) = (cfg.node.counters_listen, cfg.counters_socket());
        // 0.4.0 put the socket directly in the state dir (ADR-052).
        let _ = std::fs::remove_file(cfg.node.state_dir.join("rdma-counters.sock"));
        let api_task = tokio::spawn(async move {
            let c2 = counters.clone();
            let counters = async move {
                let http = async move {
                    if let Some(addr) = counters_http
                        && let Err(e) = nest_api::counters::serve_http(c2, addr).await
                    {
                        tracing::error!(error = %e, %addr, "RDMA counters listener stopped");
                    }
                };
                let stream = async move {
                    if let Err(e) =
                        nest_api::counters::serve_stream(counters, counters_sock.clone()).await
                    {
                        tracing::error!(error = %e, socket = %counters_sock.display(), "RDMA counters stream stopped");
                    }
                };
                tokio::join!(http, stream);
            };
            let api_unix = api.clone();
            let unix = async move {
                if let Err(e) = nest_api::serve_unix(api_unix, sock.clone()).await {
                    tracing::error!(error = %e, socket = %sock.display(), "management socket stopped");
                }
            };
            let tcp = async move {
                if let Some(addr) = web_addr
                    && let Err(e) = nest_api::serve_tcp(api, addr).await
                {
                    tracing::error!(error = %e, %addr, "web UI listener stopped");
                }
            };
            tokio::join!(unix, tcp, counters);
        });
        if !cfg.push.socket.is_empty()
            && let Err(e) = nest_data::push::listen(push.clone(), &cfg.push.socket)
        {
            // Engines fall back to reading through the mount.
            tracing::warn!(error = %e, socket = %cfg.push.socket, "push socket unavailable");
        }
        rpc_guard.0 = None;
        let node = Node {
            cfg,
            rpc,
            meta,
            data,
            vfs,
            fabric,
            placer,
            push,
            api_task: parking_lot::Mutex::new(Some(api_task)),
            mounted: parking_lot::Mutex::new(None),
            runstate,
            retry_mount: std::sync::atomic::AtomicBool::new(false),
            prior,
            recovery,
        };
        if tuning.mount
            && let Some(mp) = node.cfg.node.mountpoint.clone()
        {
            // The cluster keeps its copies here either way; only the local
            // mount waits for the problem to be fixed.
            match node.mount_with_rescue(&mp) {
                Ok(()) => crate::sdnotify::status(&format!("serving; mounted at {}", mp.display())),
                Err(e) => {
                    tracing::error!(error = %format!("{e:#}"), "not mounted; will retry");
                    crate::sdnotify::status(&format!("serving the cluster; NOT MOUNTED: {e:#}"));
                    node.retry_mount
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
        } else {
            crate::sdnotify::status("serving (no mountpoint)");
        }
        Ok(node)
    }

    /// Mount the filesystem at `mountpoint` (replacing any current mount).
    /// FUSE over io_uring on this node's mount: (queues, requests served).
    pub fn io_uring(&self) -> Option<(usize, usize)> {
        self.mounted.lock().as_ref().map(|m| m.io_uring())
    }

    /// While `retry_mount` is set, try mounting every few seconds (the
    /// operator fixes the mountpoint; no restart needed). The daemon's main
    /// loop calls this.
    pub async fn keep_mounting(&self) {
        let Some(mp) = self.cfg.node.mountpoint.clone() else {
            return;
        };
        while self.retry_mount.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_secs(5)).await;
            if self.mount_with_rescue(&mp).is_ok() {
                self.retry_mount
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                crate::sdnotify::status(&format!("serving; mounted at {}", mp.display()));
                tracing::info!("mountpoint fixed: mounted");
            }
        }
    }

    /// Mount, first moving aside anything written into the bare mountpoint
    /// and then importing it into `/.lost+found/<run>/<host>/unmounted/`.
    pub fn mount_with_rescue(&self, mp: &std::path::Path) -> anyhow::Result<()> {
        let rescued = if self.cfg.fuse.rescue_unmounted && !self.cfg.fuse.allow_nonempty {
            let stamp = nest_data::fsck::stamp_now();
            crate::strays::rescue(mp, &self.cfg.node.state_dir, &stamp)?.map(|d| (d, stamp))
        } else {
            None
        };
        self.mount_at(mp)?;
        if let Some((dir, stamp)) = rescued {
            let dst = format!("/.lost+found/{stamp}/{}/unmounted", self.cfg.node.name);
            let job = self.placer.import_rescued(dir, dst.clone());
            tracing::warn!(job, to = %dst, "importing files written while sparknest was not mounted");
        }
        Ok(())
    }

    /// The RDMA fabric, once it is up.
    pub fn fabric(&self) -> Option<Arc<nest_fabric::Fabric>> {
        self.fabric.lock().clone()
    }

    pub fn mount_at(&self, mountpoint: &std::path::Path) -> anyhow::Result<()> {
        // Files written into the bare directory (while sparknest was not
        // mounted) would vanish under the mount: refuse unless allowed.
        if !self.cfg.fuse.allow_nonempty
            && let Ok(rd) = std::fs::read_dir(mountpoint)
        {
            let n = rd.count();
            anyhow::ensure!(
                n == 0,
                "mountpoint {} is not empty ({n} entries): files written there while \
                 sparknest was not mounted would be hidden. Move them away (or into \
                 sparknest once mounted elsewhere), or set fuse.allow_nonempty",
                mountpoint.display()
            );
        }
        let m = nest_fuse::mount(
            self.vfs.clone(),
            &nest_fuse::MountConfig {
                mountpoint: mountpoint.to_path_buf(),
                allow_other: self.cfg.fuse.allow_other,
                ttl: Duration::from_millis(self.cfg.fuse.ttl_ms),
                threads: 4,
                io_uring: self.cfg.fuse.io_uring,
            },
        )
        .with_context(|| format!("mounting at {}", mountpoint.display()))?;
        tracing::info!(mountpoint = %mountpoint.display(), "mounted");
        *self.mounted.lock() = Some(m);
        Ok(())
    }

    pub fn unmount(&self) {
        if let Some(m) = self.mounted.lock().take() {
            m.unmount();
        }
    }

    /// A host that crashed: wait until caught up with the cluster, so the
    /// metadata is complete, then settle the object store against it and
    /// start serving (ADR-026).
    async fn recover(
        cfg: &Config,
        data: &Arc<DataNode>,
        vfs: &Arc<Vfs>,
        orphans: nest_data::fsck::Orphans,
        plan: Option<&crate::recovery::Plan>,
        runstate: &Arc<parking_lot::Mutex<crate::runstate::RunState>>,
    ) -> anyhow::Result<nest_data::fsck::FsckReport> {
        crate::sdnotify::status("recovering: catching up with the cluster");
        let catch_up = async {
            let mut waited = 0u64;
            while !data.wait_caught_up(Duration::from_secs(10)).await {
                waited += 10;
                tracing::warn!(
                    seconds = waited,
                    "recovery: still waiting to reach the cluster"
                );
            }
            Ok(())
        };
        let meta = data.meta();
        let ours = meta.incarnation();
        crate::recovery::unless_superseded(cfg, meta.rpc(), ours.as_deref(), plan, catch_up)
            .await?;
        meta.finish_dirty_repair()
            .await
            .context("finishing Raft dirty-rejoin repair")?;
        runstate.lock().raft_sound()?;
        step::at("caught up");
        // Ensure caught-up metadata is durable on a majority of voters before
        // recovery fsck removes superseded or unlisted objects (#1603).
        crate::sdnotify::status("recovering: syncing metadata before fsck");
        meta.sync_barrier().await?;
        crate::sdnotify::status("recovering: checking this host's objects (fsck)");
        let report = vfs
            .fsck(&nest_data::fsck::FsckOptions {
                repair: true,
                orphans,
                deep: false,
                recheck: false,
                settle_owned: true,
                min_age: Duration::ZERO,
                host: cfg.node.name.clone(),
                stamp: nest_data::fsck::stamp_now(),
            })
            .await?;
        // Still pending then: the next start finds them, also where a move
        // that got no answer left them.
        let unsaved = report.unsaved();
        for (_, why) in &unsaved {
            tracing::error!(
                why,
                "recovery: could not save this object, which the cluster does not know; this host does not serve until it is dealt with. If it stays: repair what keeps it from being read, or move the file to a safe place outside the store. The recovery then goes on by itself"
            );
        }
        if let Some((_, why)) = unsaved.first() {
            anyhow::bail!(
                "{} objects unknown to the cluster could not be saved to /.lost+found, the first is {why}. The recovery goes on at the next start",
                unsaved.len()
            );
        }
        tracing::info!(
            objects = report.objects,
            findings = report.findings.len(),
            lost = report.lost(),
            "recovery fsck done; serving"
        );
        data.admit();
        Ok(report)
    }

    /// See [`crate::recovery::left_behind`].
    pub fn left_behind(&self) -> impl Future<Output = ()> + use<> {
        let data = self.data.clone();
        crate::recovery::left_behind(self.cfg.clone(), self.meta.clone(), move || {
            data.lease_valid()
        })
    }

    /// Serve until `stop`, then shut down. An error if the cluster turns out
    /// to have been re-founded without this host, or if a background storage
    /// task fails fatally (for example repeated WAL checkpoint errors).
    pub async fn run(&self, stop: impl Future<Output = ()>) -> anyhow::Result<()> {
        enum Exit {
            Stop,
            LeftBehind,
            Fatal(String),
        }
        let exit = tokio::select! {
            () = stop => Exit::Stop,
            () = self.left_behind() => Exit::LeftBehind,
            reason = self.meta.wait_fatal() => Exit::Fatal(reason),
        };
        if matches!(exit, Exit::LeftBehind) {
            // The next start then waits for that cluster. A quick look could
            // miss it each time, as over a slow link, and end here again.
            if let Err(e) = self.runstate.lock().set_aside(None) {
                tracing::warn!(error = %e, "could not record that this host is to join");
            }
        }
        tracing::info!("shutting down");
        crate::sdnotify::notify("STOPPING=1");
        const FATAL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
        match &exit {
            Exit::Fatal(reason) => {
                if tokio::time::timeout(FATAL_SHUTDOWN_TIMEOUT, self.shutdown_inner(false))
                    .await
                    .is_err()
                {
                    tracing::warn!(
                        timeout = ?FATAL_SHUTDOWN_TIMEOUT,
                        reason = %reason,
                        "shutdown timed out after fatal storage error; exiting for restart"
                    );
                }
            }
            Exit::Stop | Exit::LeftBehind => {
                self.shutdown().await;
            }
        }
        match exit {
            Exit::Stop => Ok(()),
            Exit::LeftBehind => anyhow::bail!(
                "the cluster was re-founded without this host: start again to join it"
            ),
            Exit::Fatal(reason) => anyhow::bail!("fatal storage error: {reason}"),
        }
    }

    pub async fn shutdown(&self) {
        self.shutdown_inner(true).await;
    }

    async fn shutdown_inner(&self, mark_clean: bool) {
        if let Some(t) = self.api_task.lock().take() {
            t.abort();
        }
        self.vfs.end_waits();
        self.unmount();
        if let Some(f) = self.fabric.lock().take() {
            f.shutdown();
        }
        if let Some(l) = self.vfs.lanes() {
            l.shutdown();
        }
        // Close data producer admission under synchronization before shutting
        // down metadata/Raft so no paused releaser, delayed retry, effect, or
        // reconciliation task can enqueue new work behind `drain_in_flight()`.
        self.data.shutdown();
        let flushed = self.meta.shutdown().await;
        if mark_clean {
            // Fences any ongoing reconciliation and drains already-accepted
            // in-flight syncs plus their follow-up unlinks before `end_clean()`.
            self.data.drain_in_flight().await;
        }
        self.rpc.shutdown();
        let fatal = self.meta.fatal_error().is_some();
        if mark_clean && flushed && !fatal {
            if let Err(e) = self.runstate.lock().end_clean() {
                tracing::warn!(error = %e, "could not record a clean shutdown");
            }
        } else {
            tracing::warn!(
                mark_clean,
                flushed,
                fatal,
                "retaining dirty recovery marker because metadata/Raft state did not flush cleanly on shutdown"
            );
            if let Err(e) = self.runstate.lock().mark_dirty() {
                tracing::warn!(error = %e, "could not persist dirty shutdown marker");
            }
        }
    }
}
