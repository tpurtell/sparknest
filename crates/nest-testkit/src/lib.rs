//! In-process multi-node clusters for tests: real nodes (RPC over loopback
//! TCP, Raft, SQLite, object stores in temp directories) with helpers to
//! stop, restart, wipe and partition them.

use nest_types::{FileId, NodeId};
use openraft::BasicNode;
use sparknestd::config::{ClusterSection, Config, FabricSection, FuseSection, Member, NodeSection};
use sparknestd::{Node, Tuning};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub use sparknestd;

pub fn init_tracing() {
    raise_nofile_limit();
    use tracing_subscriber::prelude::*;
    let _ = tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .with(tracing_subscriber::fmt::layer().with_test_writer())
        .with(nest_place::logs::RingLayer)
        .try_init();
}

/// Parallel FUSE tests mount many clusters at once, each opening per-CPU
/// io_uring + eventfd descriptors (128+ FDs per mount on a 64-CPU host).
/// Under the default 1024 soft `RLIMIT_NOFILE` (SSH logins, `systemd-run --user`),
/// tests run out of FDs (`EMFILE`), preventing unmount and hanging FUSE.
/// Raise the soft limit up to `min(hard, 65536)` once per test process.
fn raise_nofile_limit() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        use nix::sys::resource::{Resource, getrlimit, setrlimit};
        if let Ok((soft, hard)) = getrlimit(Resource::RLIMIT_NOFILE) {
            let target = hard.min(65_536);
            if soft < target {
                let _ = setrlimit(Resource::RLIMIT_NOFILE, target, hard);
            }
        }
    });
}

/// Timing suitable for tests: fast elections, short deadlines.
pub fn fast_tuning() -> Tuning {
    Tuning {
        heartbeat_ms: 50,
        election_min_ms: 200,
        election_max_ms: 400,
        snapshot_every: 100_000,
        propose_deadline: Duration::from_secs(5),
        connect_timeout: Duration::from_millis(300),
        vfs: nest_data::VfsConfig {
            finalize_linger: Duration::from_millis(50),
            catch_up_wait: Duration::from_secs(5),
            rpc_timeout: Duration::from_secs(3),
            passthrough: nest_data::Passthrough::Always,
            restart_wait: nest_data::vfs::RESTART_WAIT,
            copy_wait: nest_data::vfs::COPY_RECOVERY_WAIT,
        },
        lease: Duration::from_millis(800),
        mount: false,
        fabric: None,
        boot_id: None,
        recovery_grace: Duration::from_millis(500),
        handoff: nest_raft::HandoffConfig {
            settle: Duration::from_secs(1),
            cooldown: Duration::from_secs(4),
            check_every: Duration::from_millis(100),
            ..Default::default()
        },
        standby: nest_rpc::StandbyConfig {
            silence: Duration::from_millis(300),
            ping_every: Duration::from_millis(100),
            ping_fresh: Duration::from_millis(400),
            redial_every: Duration::from_millis(250),
            return_after: Duration::from_secs(1),
        },
        config_path: None,
        checkpoint_interval: nest_raft::checkpoint::INTERVAL,
    }
}

pub struct TestCluster {
    /// Canonical path of [`Self::dir`], captured before any FUSE mounts exist
    /// inside it so teardown can match `/proc/mounts` without statting dead
    /// `ENOTCONN` mountpoints.
    root: PathBuf,
    pub tuning: Tuning,
    addrs: BTreeMap<u64, SocketAddr>,
    nodes: BTreeMap<u64, Node>,
    /// Simulated kernel boot id per host (see [`TestCluster::power_loss`]).
    boots: BTreeMap<u64, u64>,
    /// Off-grid nodes (ADR-047): learners the others have no address for.
    offgrid: std::collections::BTreeSet<u64>,
    /// Nodes on the "LAN" only (ADR-097): they cannot dial 127.0.0.1, the
    /// "fabric", so any fabric address they use fails.
    lan_only: std::collections::BTreeSet<u64>,
    /// The members a LAN off-grid node's node.toml lists, written when it
    /// joined or moved off the fabric and not regenerated after (as on real
    /// hosts, whose configs nobody edits when another host moves).
    listed: BTreeMap<u64, std::collections::BTreeSet<u64>>,
    /// Each node's TCP lanes address, kept across restarts.
    lanes: BTreeMap<u64, SocketAddr>,
    /// Fabric hosts also reachable on a "LAN" (ADR-057): nodes listen on
    /// every address, 127.0.0.1 plays the fabric and 127.0.0.2 the LAN.
    standby: bool,
    /// Nodes whose objects live in a folder of their own
    /// (`node.data_dir`), apart from their state dir.
    split: std::collections::BTreeSet<u64>,
    /// `node.disk_transfers` per node (unset: the default).
    disk_transfers: BTreeMap<u64, usize>,
    /// Whether fabric hosts' generated configs also list off-grid hosts
    /// (`voter = false`). Default false, matching `scripts/add-offgrid.sh`.
    list_offgrid: bool,
    /// Frozen `cluster.members` snapshots per node (simulating stale
    /// `node.toml` files on hosts that were offline during a move/removal).
    frozen_members: BTreeMap<u64, Vec<Member>>,
    /// Per-node `node.toml` paths wired into `Tuning::config_path` for tests
    /// exercising `AdminReq::SyncVoters`.
    config_paths: BTreeMap<u64, PathBuf>,
    /// Mount paths created via [`TestCluster::mount`], kept as a fallback in
    /// case `/proc/mounts` cannot be opened during teardown.
    tracked_mounts: std::sync::Mutex<Vec<PathBuf>>,
    /// Removed explicitly at the end of [`Drop`] after every node is dropped
    /// and every FUSE mount under `root` is unmounted.
    dir: Option<tempfile::TempDir>,
}

impl TestCluster {
    /// Start `n` voting nodes (ids 1..=n) and bootstrap the cluster.
    pub async fn start(n: u64) -> TestCluster {
        Self::start_with(n, fast_tuning()).await
    }

    pub async fn start_with(n: u64, tuning: Tuning) -> TestCluster {
        Self::start_opts(n, tuning, false).await
    }

    /// The same as [`TestCluster::start`].
    pub async fn start_on_own_ports(n: u64) -> TestCluster {
        Self::start(n).await
    }

    /// Start `n` voting nodes that also have a LAN standby (ADR-057): each
    /// listens on every address, members name 127.0.0.1 as `addr` and
    /// 127.0.0.2 as `lan`. [`TestCluster::cut_fabric`] then cuts the
    /// "fabric" and leaves the "LAN".
    pub async fn start_with_standby(n: u64, tuning: Tuning) -> TestCluster {
        Self::start_opts(n, tuning, true).await
    }

    async fn start_opts(n: u64, tuning: Tuning, standby: bool) -> TestCluster {
        init_tracing();
        let dir = tempfile::tempdir().unwrap();
        let root = dir
            .path()
            .canonicalize()
            .unwrap_or_else(|_| dir.path().to_path_buf());
        let mut c = TestCluster {
            root,
            tuning,
            addrs: BTreeMap::new(),
            nodes: BTreeMap::new(),
            boots: BTreeMap::new(),
            offgrid: Default::default(),
            lan_only: Default::default(),
            listed: BTreeMap::new(),
            lanes: BTreeMap::new(),
            standby,
            split: Default::default(),
            disk_transfers: BTreeMap::new(),
            list_offgrid: false,
            frozen_members: BTreeMap::new(),
            config_paths: BTreeMap::new(),
            tracked_mounts: std::sync::Mutex::new(Vec::new()),
            dir: Some(dir),
        };
        // Pick every node's ports first, so each config names all the
        // standby addresses (they are only read at start).
        // Lanes at the control port + 2, as on real hosts, so the
        // standby lanes are found at `lan` + 2.
        // Reserve pairs during planning, releasing each just before
        // starting its node. A later node's control port can
        // otherwise reuse an earlier node's still-unbound lanes port.
        let mut reserved = Vec::new();
        for id in 1..=n {
            let pair = reserve_port_pair();
            let (l, p) = pair.ports();
            reserved.push((id, pair));
            c.addrs.insert(id, SocketAddr::from(([127, 0, 0, 1], l)));
            c.lanes.insert(id, SocketAddr::from(([127, 0, 0, 1], p)));
        }
        for (id, pair) in reserved {
            let listen = c.listen_addr(c.addrs[&id]);
            drop(pair);
            c.boot(id, listen).await;
        }
        let members: BTreeMap<u64, BasicNode> = c
            .addrs
            .iter()
            .map(|(id, a)| {
                (
                    *id,
                    BasicNode {
                        addr: a.to_string(),
                    },
                )
            })
            .collect();
        for (id, a) in &c.addrs {
            for n in c.nodes.values() {
                n.rpc.set_peer(NodeId(*id), *a);
            }
        }
        c.nodes[&1].meta.bootstrap(members).await.unwrap();
        c.wait_leader().await;
        // Off, or files tests count the copies of would get more by
        // themselves; `small_files.rs` turns it on.
        c.small_files(Some(0)).await;
        // Exercise the same integration suites on both sides of the
        // rolling-upgrade boundary without changing production timing.
        if std::env::var_os("NEST_TEST_ACTIVATE_LISTINGS").is_some() {
            c.activate_listings().await;
        }
        c
    }

    pub async fn activate_listings(&self) {
        let leader = self.wait_leader().await;
        let index = self.node(leader).meta.activate_listings().await.unwrap();
        for node in self.nodes.values() {
            node.meta.wait_applied(index).await.unwrap();
            assert!(
                nest_meta::query::listing_ids_enabled(&node.meta.open_reader().unwrap()).unwrap()
            );
        }
    }

    /// Set the size limit (MiB) of files kept on every fabric host, on all
    /// running nodes; `None` for the default.
    pub async fn small_files(&self, mib: Option<u64>) {
        let n = self.nodes.values().next().expect("a node");
        n.meta
            .propose(nest_meta::Command::SetSetting {
                name: nest_types::Setting::SmallFileMib.name().into(),
                value: mib,
            })
            .await
            .unwrap();
        self.converge().await;
    }

    /// The kernel boot id node `id` starts with (see
    /// [`TestCluster::power_loss`]).
    pub fn boot_id(&self, id: u64) -> String {
        format!("test-boot-{}", self.boots.get(&id).unwrap_or(&0))
    }

    /// Canonical root directory of this cluster's temporary workspace.
    pub fn root_dir(&self) -> &Path {
        &self.root
    }

    pub fn state_dir(&self, id: u64) -> PathBuf {
        self.root.join(format!("node{id}"))
    }

    /// Where node `id` keeps its objects: its own folder once
    /// [`TestCluster::split_data`] was called for it, else its state dir.
    pub fn data_dir(&self, id: u64) -> PathBuf {
        if self.split.contains(&id) {
            self.root.join(format!("data{id}"))
        } else {
            self.state_dir(id)
        }
    }

    /// From node `id`'s next start, keep its objects and staging in a
    /// folder apart from its state dir (`node.data_dir`).
    pub fn split_data(&mut self, id: u64) {
        self.split.insert(id);
    }

    /// Set node `id`'s `node.disk_transfers` from its next start.
    pub fn set_disk_transfers(&mut self, id: u64, n: usize) {
        self.disk_transfers.insert(id, n);
    }

    /// Whether fabric hosts' configs also list off-grid hosts (`voter = false`).
    pub fn set_list_offgrid(&mut self, on: bool) {
        self.list_offgrid = on;
    }

    /// Freeze node `id`'s `cluster.members` as currently generated so later
    /// moves/removals leave `id`'s startup config stale.
    pub fn freeze_members(&mut self, id: u64) {
        let members = self
            .config(id, self.listen_addr(self.addrs[&id]))
            .cluster
            .members;
        self.frozen_members.insert(id, members);
    }

    /// Write node `id`'s current `node.toml` to `<state_dir>/node.toml` and
    /// bind it as `id`'s config path (both for the running node and future
    /// restarts), so `AdminReq::SyncVoters` updates it on disk (#1429).
    pub fn bind_config_file(&mut self, id: u64) -> PathBuf {
        let cfg = self.config(id, self.listen_addr(self.addrs[&id]));
        let path = self.state_dir(id).join("node.toml");
        std::fs::create_dir_all(self.state_dir(id)).unwrap();
        let mut lines = vec![
            "[node]".to_string(),
            format!("id = {}", cfg.node.id.0),
            format!("name = {:?}", cfg.node.name),
            format!("state_dir = {:?}", cfg.node.state_dir.to_string_lossy()),
            format!("listen = {:?}", cfg.node.listen.to_string()),
            format!("lanes = {}", cfg.node.lanes),
            format!("lanes_fabric = {}", cfg.node.lanes_fabric),
            format!("data_reserve_gib = {}", cfg.node.data_reserve_gib),
        ];
        if cfg.node.role == sparknestd::config::Role::Offgrid {
            lines.push("role = \"offgrid\"".to_string());
        }
        if let Some(ll) = cfg.node.lanes_listen {
            lines.push(format!("lanes_listen = {:?}", ll.to_string()));
        }
        lines.push(String::new());
        lines.push("[cluster]".to_string());
        lines.push(format!("name = {:?}", cfg.cluster.name));
        lines.push(format!(
            "secret_file = {:?}",
            cfg.cluster.secret_file.to_string_lossy()
        ));
        lines.push("members = [".to_string());
        for m in &cfg.cluster.members {
            let mut row = format!(
                "  {{ id = {}, name = {:?}, addr = {:?}",
                m.id.0,
                m.name,
                m.addr.to_string()
            );
            if !m.voter {
                row.push_str(", voter = false");
            }
            if let Some(l) = m.lanes {
                row.push_str(&format!(", lanes = {:?}", l.to_string()));
            }
            if let Some(l) = m.lan {
                row.push_str(&format!(", lan = {:?}", l.to_string()));
            }
            row.push_str(" },");
            lines.push(row);
        }
        lines.push("]".to_string());
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        sparknestd::config::Config::load(&path).unwrap();
        self.config_paths.insert(id, path.clone());
        if let Some(node) = self.nodes.get(&id) {
            let p = path.clone();
            node.placer.set_sync_voters(std::sync::Arc::new(move |v| {
                sparknestd::config::sync_voters_file(&p, v).map_err(|e| format!("{e:#}"))
            }));
        }
        path
    }

    /// Where node `id` listens for an address of it: every address when
    /// there is a standby.
    fn listen_addr(&self, a: SocketAddr) -> SocketAddr {
        if self.standby {
            SocketAddr::from(([0, 0, 0, 0], a.port()))
        } else {
            a
        }
    }

    /// Cut every node's fabric (primary) connections to every other node,
    /// leaving the LAN standby (ADR-057). Dialling the fabric is refused
    /// until [`TestCluster::heal`].
    pub fn cut_fabric(&self) {
        for (a, n) in &self.nodes {
            for b in self.nodes.keys().filter(|b| *b != a) {
                n.rpc.filter().cut(NodeId(*b));
            }
        }
    }

    fn config(&self, id: u64, listen: SocketAddr) -> Config {
        Config {
            node: NodeSection {
                data_reserve_gib: 0,
                id: NodeId(id),
                name: format!("n{id}"),
                state_dir: self.state_dir(id),
                data_dir: self.split.contains(&id).then(|| self.data_dir(id)),
                disk_transfers: self.disk_transfers.get(&id).copied(),
                mountpoint: None,
                listen,
                api_listen: None,
                role: if self.offgrid.contains(&id) {
                    sparknestd::config::Role::Offgrid
                } else {
                    sparknestd::config::Role::Fabric
                },
                lanes_listen: Some(
                    self.listen_addr(
                        self.lanes
                            .get(&id)
                            .copied()
                            .unwrap_or_else(|| "127.0.0.1:0".parse().unwrap()),
                    ),
                ),
                lanes: 2,
                lanes_fabric: 1,
                counters_listen: None,
            },
            cluster: ClusterSection {
                name: "testkit".into(),
                secret_file: self.root.join("secret"),
                // Fabric hosts' configs never list off-grid hosts (they
                // cannot dial them); an off-grid host lists every fabric
                // host and itself as a learner.
                // With a standby, an off-grid host lists them at their "LAN"
                // addresses, as on real hosts.
                members: match self.frozen_members.get(&id) {
                    Some(frozen) => frozen.clone(),
                    None => self
                        .addrs
                        .iter()
                        .filter(|(i, _)| match self.listed.get(&id) {
                            Some(l) => l.contains(i),
                            None => self.list_offgrid || **i == id || !self.offgrid.contains(i),
                        })
                        .map(|(i, a)| {
                            let on_lan = self.standby && self.offgrid.contains(&id);
                            (i, if on_lan { lan_addr(*a) } else { *a }, on_lan)
                        })
                        .map(|(i, a, on_lan)| Member {
                            id: NodeId(*i),
                            name: format!("n{i}"),
                            addr: a,
                            voter: !self.offgrid.contains(i),
                            lanes: self
                                .lanes
                                .get(i)
                                .map(|l| if on_lan { lan_addr(*l) } else { *l }),
                            lan: self.standby.then(|| lan_addr(a)),
                        })
                        .collect(),
                },
            },
            fabric: FabricSection::default(),
            fuse: FuseSection {
                allow_other: false,
                ttl_ms: 1000,
                io_uring: true,
                allow_nonempty: false,
                rescue_unmounted: true,
                passthrough: self.tuning.vfs.passthrough,
                balance_reads: true,
            },
            hf: Default::default(),
            push: sparknestd::config::PushSection {
                socket: self.push_socket(id),
            },
        }
    }

    /// Node `id`'s push socket: abstract, unique to this cluster.
    pub fn push_socket(&self, id: u64) -> String {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        self.root.hash(&mut h);
        format!("@sparknest-push-test-{:x}-{id}", h.finish())
    }

    async fn boot(&mut self, id: u64, listen: SocketAddr) {
        let cfg = self.config(id, listen);
        let mut tuning = self.tuning.clone();
        tuning.boot_id = Some(self.boot_id(id));
        tuning.config_path = self.config_paths.get(&id).cloned();
        let node = start_node(cfg, tuning).await;
        if self.lan_only.contains(&id) {
            node.rpc.filter().refuse_ip([127, 0, 0, 1].into());
        }
        self.addrs.insert(id, loopback(node.rpc.local_addr()));
        if let Some(a) = node.vfs.lanes().and_then(|l| l.local_addr()) {
            self.lanes.insert(id, loopback(a));
        }
        self.nodes.insert(id, node);
    }

    /// Mount node `id` at a fresh directory and return its path. Returns
    /// `None` when FUSE is unavailable here (no /dev/fuse).
    pub fn mount(&self, id: u64) -> Option<PathBuf> {
        if !std::path::Path::new("/dev/fuse").exists() {
            return None;
        }
        let mp = self.root.join(format!("mnt{id}"));
        std::fs::create_dir_all(&mp).unwrap();
        self.nodes[&id].mount_at(&mp).unwrap();
        if let Ok(mut tracked) = self.tracked_mounts.lock() {
            tracked.push(mp.clone());
        }
        Some(mp)
    }

    pub fn node(&self, id: u64) -> &Node {
        &self.nodes[&id]
    }

    pub fn is_offgrid(&self, id: u64) -> bool {
        self.offgrid.contains(&id)
    }

    pub fn running(&self) -> Vec<u64> {
        self.nodes.keys().copied().collect()
    }

    pub async fn stop(&mut self, id: u64) {
        let n = self.nodes.remove(&id).expect("node running");
        n.shutdown().await;
    }

    /// Start several stopped nodes at once (after a full outage each one's
    /// start waits for the others).
    pub async fn restart_many(&mut self, ids: &[u64]) {
        let starts: Vec<_> = ids
            .iter()
            .map(|&id| {
                let cfg = self.config(id, self.listen_addr(self.addrs[&id]));
                let mut tuning = self.tuning.clone();
                tuning.boot_id = Some(self.boot_id(id));
                tuning.config_path = self.config_paths.get(&id).cloned();
                async move { (id, start_node(cfg, tuning).await) }
            })
            .collect();
        for (id, n) in futures::future::join_all(starts).await {
            self.addrs.insert(id, loopback(n.rpc.local_addr()));
            if let Some(a) = n.vfs.lanes().and_then(|l| l.local_addr()) {
                self.lanes.insert(id, loopback(a));
            }
            self.nodes.insert(id, n);
        }
    }

    /// Node `id`'s configuration (as its daemon would load it).
    pub fn node_config(&self, id: u64) -> Config {
        self.config(id, self.listen_addr(self.addrs[&id]))
    }

    /// Start node `id` on a throwaway address without registering it, to
    /// watch whether it would come up (e.g. under a timeout). Abandoning the
    /// future leaves nothing on the node's real address.
    pub fn start_detached(&mut self, id: u64) -> impl std::future::Future<Output = Node> + use<> {
        let cfg = self.config(id, "127.0.0.1:0".parse().unwrap());
        let mut tuning = self.tuning.clone();
        tuning.boot_id = Some(self.boot_id(id));
        async move {
            Node::start(cfg, b"testkit-secret".to_vec(), tuning, false)
                .await
                .unwrap()
        }
    }

    /// Add an off-grid node `id` (ADR-047): the leader adds it as a learner
    /// with no address, so every request to it travels over the
    /// connections it opens (as behind NAT).
    pub async fn add_offgrid(&mut self, id: u64) {
        self.offgrid.insert(id);
        let pair = reserve_port_pair();
        let (l, p) = pair.ports();
        self.lanes.insert(id, SocketAddr::from(([127, 0, 0, 1], p)));
        let leader = self.wait_leader().await;
        let meta = self.nodes[&leader].meta.clone();
        let add =
            tokio::spawn(async move { meta.add_node(NodeId(id), String::new(), false).await });
        drop(pair);
        self.boot(id, SocketAddr::from(([127, 0, 0, 1], l))).await;
        add.await.unwrap().unwrap();
    }

    /// Add an off-grid node `id` on the LAN (ADR-071): a learner with its
    /// address in membership, which every host dials, other off-grid hosts
    /// included.
    pub async fn add_offgrid_at(&mut self, id: u64) {
        self.offgrid.insert(id);
        let pair = reserve_port_pair();
        let (l, p) = pair.ports();
        let addr = SocketAddr::from(([127, 0, 0, 1], l));
        self.lanes.insert(id, SocketAddr::from(([127, 0, 0, 1], p)));
        let leader = self.wait_leader().await;
        let meta = self.nodes[&leader].meta.clone();
        let add =
            tokio::spawn(async move { meta.add_node(NodeId(id), addr.to_string(), false).await });
        drop(pair);
        self.boot(id, addr).await;
        add.await.unwrap().unwrap();
    }

    /// Add an off-grid node `id` on the "LAN" of a cluster started with a
    /// standby (ADR-097): registered at its LAN address (127.0.0.2), or with
    /// none (`nat`, it dials in), listing the fabric hosts at theirs, and
    /// unable to dial any 127.0.0.1 ("fabric") address.
    pub async fn add_offgrid_lan(&mut self, id: u64, nat: bool) {
        assert!(self.standby, "start the cluster with a standby");
        self.offgrid.insert(id);
        self.lan_only.insert(id);
        self.freeze_listed(id);
        let pair = reserve_port_pair();
        let (l, p) = pair.ports();
        let addr = SocketAddr::from(([127, 0, 0, 1], l));
        self.addrs.insert(id, addr);
        self.lanes.insert(id, SocketAddr::from(([127, 0, 0, 1], p)));
        let at = if nat {
            String::new()
        } else {
            lan_addr(addr).to_string()
        };
        let leader = self.wait_leader().await;
        let meta = self.nodes[&leader].meta.clone();
        let add = tokio::spawn(async move { meta.add_node(NodeId(id), at, false).await });
        let listen = self.listen_addr(addr);
        drop(pair);
        self.boot(id, listen).await;
        add.await.unwrap().unwrap();
    }

    /// Write node `id`'s member list as its node.toml would be written now:
    /// the fabric hosts and itself.
    fn freeze_listed(&mut self, id: u64) {
        let l = self
            .addrs
            .keys()
            .copied()
            .filter(|i| *i == id || !self.offgrid.contains(i))
            .chain([id])
            .collect();
        self.listed.insert(id, l);
    }

    /// Whether node `id` can dial "fabric" (127.0.0.1) addresses from its
    /// next start (ADR-097).
    pub fn set_lan_only(&mut self, id: u64, lan_only: bool) {
        if lan_only {
            self.lan_only.insert(id);
        } else {
            self.lan_only.remove(&id);
        }
    }

    /// Node `id`'s "fabric" control address (127.0.0.1).
    pub fn fabric_addr(&self, id: u64) -> SocketAddr {
        self.addrs[&id]
    }

    /// Node `id`'s "LAN" control address (127.0.0.2, with a standby).
    pub fn lan_of(&self, id: u64) -> SocketAddr {
        lan_addr(self.addrs[&id])
    }

    /// Configure stopped node `id` as off-grid or fabric for its next start
    /// (its role in membership is changed separately).
    pub fn set_offgrid(&mut self, id: u64, offgrid: bool) {
        if offgrid {
            self.offgrid.insert(id);
            if self.lan_only.contains(&id) || self.listed.contains_key(&id) {
                self.freeze_listed(id);
            }
        } else {
            self.offgrid.remove(&id);
            self.listed.remove(&id);
        }
    }

    /// Restart a stopped node on its original address.
    pub async fn restart(&mut self, id: u64) {
        let addr = self.listen_addr(self.addrs[&id]);
        self.boot(id, addr).await;
    }

    /// Restart a stopped node, returning its start error instead of
    /// panicking (a start that must be refused).
    pub async fn try_restart(&mut self, id: u64) -> anyhow::Result<()> {
        let cfg = self.config(id, self.listen_addr(self.addrs[&id]));
        let mut tuning = self.tuning.clone();
        tuning.boot_id = Some(self.boot_id(id));
        let node = Node::start(cfg, b"testkit-secret".to_vec(), tuning, false).await?;
        self.addrs.insert(id, loopback(node.rpc.local_addr()));
        if let Some(a) = node.vfs.lanes().and_then(|l| l.local_addr()) {
            self.lanes.insert(id, loopback(a));
        }
        self.nodes.insert(id, node);
        Ok(())
    }

    /// Copy a stopped node's state directory: what its disk holds at this
    /// point (see [`TestCluster::power_loss`]).
    pub fn save_disk(&self, id: u64) -> PathBuf {
        assert!(!self.nodes.contains_key(&id), "stop the node first");
        let to = self.root.join(format!("saved-node{id}-{}", rand_suffix()));
        copy_dir(&self.state_dir(id), &to);
        to
    }

    /// Simulate the host losing power: the node stops without an orderly
    /// shutdown, and with `durable` its disk goes back to that saved copy
    /// (everything written since was only in memory). The next start sees a
    /// new boot id, i.e. a host that crashed.
    pub async fn power_loss(&mut self, id: u64, durable: Option<&std::path::Path>) {
        if self.nodes.contains_key(&id) {
            self.stop(id).await;
        }
        let dir = self.state_dir(id);
        if let Some(saved) = durable {
            let _ = std::fs::remove_dir_all(&dir);
            copy_dir(saved, &dir);
        }
        let boot = self.boots.entry(id).or_insert(0);
        let marker = serde_json::json!({ "boot_id": format!("test-boot-{boot}"), "clean": false });
        std::fs::write(dir.join("run.json"), marker.to_string()).unwrap();
        *boot += 1;
    }

    /// Delete a stopped node's entire state directory (disk loss).
    pub fn wipe(&self, id: u64) {
        assert!(!self.nodes.contains_key(&id), "stop the node first");
        let _ = std::fs::remove_dir_all(self.state_dir(id));
    }

    /// Cut the links between two groups of running nodes in both directions.
    pub fn partition(&self, a: &[u64], b: &[u64]) {
        for x in a {
            for y in b {
                if let Some(n) = self.nodes.get(x) {
                    n.rpc.filter().block(NodeId(*y));
                }
                if let Some(n) = self.nodes.get(y) {
                    n.rpc.filter().block(NodeId(*x));
                }
            }
        }
    }

    pub fn heal(&self) {
        for n in self.nodes.values() {
            n.rpc.filter().unblock_all();
        }
    }

    pub async fn wait_leader(&self) -> u64 {
        for _ in 0..400 {
            for n in self.nodes.values() {
                if let Some(l) = n.meta.leader()
                    && self.nodes.contains_key(&l.0)
                {
                    return l.0;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("no leader among running nodes");
    }

    /// Wait until every running node has applied everything any of them has.
    pub async fn converge(&self) {
        // From the databases: a change can be read there a moment before
        // Raft's metrics count it.
        let applied = |id: &u64| {
            let db = self.state_dir(*id).join("meta.sqlite");
            let at = nest_raft::seed::applied_of(&db).unwrap();
            at.map_or(0, |(_, index)| index)
        };
        let target = self.nodes.keys().map(applied).max().unwrap_or(0);
        for _ in 0..400 {
            if self.nodes.keys().all(|n| applied(n) >= target) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("nodes did not converge on index {target}");
    }

    /// Poll `f` until it returns true or the timeout passes.
    pub async fn eventually(
        &self,
        what: &str,
        timeout: Duration,
        mut f: impl FnMut(&Self) -> bool,
    ) {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if f(self) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for (id, n) in &self.nodes {
            eprintln!(
                "node {id}: caught up={}, {:?}",
                n.data.caught_up(),
                n.meta.metrics()
            );
        }
        panic!("timed out waiting for: {what}");
    }

    pub fn lookup(&self, id: u64, parent: FileId, name: &str) -> Option<FileId> {
        let c = self.nodes[&id].meta.open_reader().unwrap();
        nest_meta::query::lookup(&c, parent, name.as_bytes()).unwrap()
    }

    pub fn attr(&self, id: u64, file: FileId) -> Option<nest_types::FileAttr> {
        let c = self.nodes[&id].meta.open_reader().unwrap();
        nest_meta::query::getattr(&c, file).unwrap()
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        // End VFS waits and cleanly unmount every in-process node before
        // dropping them or removing the cluster tempdir.
        for node in self.nodes.values() {
            node.vfs.end_waits();
            node.unmount();
        }
        self.nodes.clear();
        // Catch any remaining `fuse.sparknest` mounts under `self.root`
        // (e.g. from killed child processes, rescue mounts, or detached nodes)
        // before removing the tempdir.
        let mut clean = unmount_sparknest_mounts_under(&self.root);
        if !clean {
            // If `/proc/mounts` could not be read (or a tracked mount remained),
            // attempt direct unmount on explicitly tracked test mount paths.
            if let Ok(tracked) = self.tracked_mounts.lock() {
                for mp in tracked.iter().rev() {
                    if mp.starts_with(&self.root) {
                        unmount_exact_path(mp);
                    }
                }
            }
            clean = sparknest_mounts_under(&self.root).is_ok_and(|m| m.is_empty());
        }
        // Only run `remove_dir_all` via `TempDir::drop` once `/proc/mounts`
        // confirms zero FUSE mounts remain under a safe `self.root`; walking
        // into a live/stuck FUSE mount or an unsafe shallow root during Drop
        // can deadlock or delete too broadly.
        if clean {
            drop(self.dir.take());
        } else if let Some(dir) = self.dir.take() {
            let kept = dir.keep();
            eprintln!(
                "nest-testkit: refusing to remove {} while fuse.sparknest mount status is unknown or mount(s) remain",
                kept.display()
            );
        }
    }
}

/// Decode octal escape sequences (`\040`, `\011`, `\012`, `\134`, ...) used
/// by Linux `/proc/mounts`.
fn unescape_proc_mount_field(raw: &str) -> PathBuf {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && (b'0'..=b'3').contains(&bytes[i + 1])
            && (b'0'..=b'7').contains(&bytes[i + 2])
            && (b'0'..=b'7').contains(&bytes[i + 3])
        {
            let val =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(val);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    PathBuf::from(OsString::from_vec(out))
}

fn is_safe_mount_root(root: &Path) -> bool {
    use std::path::Component;
    root.is_absolute()
        && root
            .components()
            .all(|c| matches!(c, Component::RootDir | Component::Normal(_)))
        && root.components().count() >= 3
}

/// Parse `/proc/mounts` lines and return every `fuse.sparknest` mountpoint
/// strictly located within `root`, sorted deepest-first.
///
/// Returns `None` ("unknown / unsafe root") when `root` is not an absolute
/// normalized path at least 2 directories deep (e.g. `/`, `/tmp`, or `/.tmpX`
/// under `TMPDIR=/`), so callers never mistake an uncheckable shallow root for
/// "nothing mounted" and proceed to `remove_dir_all`.
fn parse_sparknest_mounts_under(proc_mounts: &str, root: &Path) -> Option<Vec<PathBuf>> {
    if !is_safe_mount_root(root) {
        return None;
    }
    let mut mounts: Vec<PathBuf> = proc_mounts
        .lines()
        .filter_map(|line| {
            let mut fields = line.split(' ');
            let _source = fields.next()?;
            let raw_mp = fields.next()?;
            let fstype = fields.next()?;
            if fstype != "fuse.sparknest" {
                return None;
            }
            let mp = unescape_proc_mount_field(raw_mp);
            mp.starts_with(root).then_some(mp)
        })
        .collect();
    // Unmount deepest nested mounts first, breaking ties deterministically.
    mounts.sort_by(|a, b| {
        b.components()
            .count()
            .cmp(&a.components().count())
            .then_with(|| b.as_os_str().len().cmp(&a.as_os_str().len()))
            .then_with(|| a.cmp(b))
    });
    mounts.dedup();
    Some(mounts)
}

/// Return all active (or dead `ENOTCONN`) `fuse.sparknest` mountpoints in
/// `/proc/mounts` located under `root`, sorted deepest-first.
///
/// Returns `Err` if `root` is an unsafe shallow/relative path (fewer than 3
/// normalized components, e.g. `/`, `/tmp`, or `/.tmpX` with `TMPDIR=/`) or
/// if `/proc/mounts` cannot be read.
pub fn sparknest_mounts_under(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    let normalized = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    if !is_safe_mount_root(&normalized) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("unsafe mount root depth: {}", normalized.display()),
        ));
    }
    let proc_mounts = std::fs::read_to_string("/proc/mounts")?;
    parse_sparknest_mounts_under(&proc_mounts, &normalized).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("unsafe mount root depth: {}", normalized.display()),
        )
    })
}

fn is_sparknest_mounted(mp: &Path) -> Option<bool> {
    let proc_mounts = std::fs::read_to_string("/proc/mounts").ok()?;
    Some(proc_mounts.lines().any(|line| {
        let mut fields = line.split(' ');
        let Some(_source) = fields.next() else {
            return false;
        };
        let Some(raw_mp) = fields.next() else {
            return false;
        };
        let Some(fstype) = fields.next() else {
            return false;
        };
        fstype == "fuse.sparknest" && unescape_proc_mount_field(raw_mp) == mp
    }))
}

fn fusermount_bin() -> std::ffi::OsString {
    std::env::var_os("FUSERMOUNT_PATH")
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "fusermount3".into())
}

fn run_fusermount(flag: &str, mp: &Path) -> bool {
    std::process::Command::new(fusermount_bin())
        .args([flag, "--"])
        .arg(mp)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn unmount_exact_path(mp: &Path) {
    let ok = run_fusermount("-u", mp);
    if ok && is_sparknest_mounted(mp) == Some(false) {
        return;
    }
    let _ = run_fusermount("-uz", mp);
    for _ in 0..40 {
        if is_sparknest_mounted(mp) == Some(false) {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
        let _ = run_fusermount("-uz", mp);
    }
}

/// Unmount every `fuse.sparknest` mount located under `root` (exact paths read
/// from `/proc/mounts`), trying `fusermount3 -u` first and falling back to
/// `fusermount3 -uz`. Never touches mounts outside `root`.
///
/// Returns `true` only when `root` has safe depth and `/proc/mounts` confirms
/// zero `fuse.sparknest` mounts remain under `root`.
pub fn unmount_sparknest_mounts_under(root: &Path) -> bool {
    let Ok(mounts) = sparknest_mounts_under(root) else {
        return false;
    };
    for mp in mounts {
        unmount_exact_path(&mp);
    }
    sparknest_mounts_under(root).is_ok_and(|m| m.is_empty())
}

/// The next walk of node 1 whose closure type name contains `name` pauses:
/// `is_there` fires when it arrives; dropping or sending on `go_on` lets it
/// continue.
#[cfg(debug_assertions)]
pub fn hold_walk(
    c: &TestCluster,
    name: &'static str,
) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (there, is_there) = std::sync::mpsc::channel();
    let (go_on, wait) = std::sync::mpsc::channel();
    let hook = nest_store::Hook::default();
    *hook.0.lock().unwrap() = Some(Box::new(move || {
        let _ = there.send(());
        let _ = wait.recv();
    }));
    *c.node(1).data.before_walk.lock() = Some((name, hook));
    (is_there, go_on)
}

/// Wait for a channel returned by [`hold_walk`] (or a test hook) to fire.
#[cfg(debug_assertions)]
pub async fn wait_held(at: std::sync::mpsc::Receiver<()>) {
    tokio::task::spawn_blocking(move || at.recv_timeout(Duration::from_secs(20)).unwrap())
        .await
        .unwrap();
}

/// Bind without listening so early dials cannot connect to a placeholder.
struct PortPair(tokio::net::TcpSocket, tokio::net::TcpSocket);

impl PortPair {
    fn ports(&self) -> (u16, u16) {
        (
            self.0.local_addr().unwrap().port(),
            self.1.local_addr().unwrap().port(),
        )
    }
}

/// The first ports of the blocks for test nodes. Nothing of ours may use
/// them: servers on the build machine do use 18000 up to 59800 (expert ports
/// of a lease: 20000 + 200 * slot), and outgoing connections 32768 to 60999.
const BLOCKS: [u16; 6] = [61_000, 62_000, 63_000, 64_000, 15_000, 16_000];
const BLOCK: u16 = 1000;

/// Two ports for a node, the second for its lanes at the first plus 2. The
/// system gives them to nobody else, also while the node is stopped. They
/// are from a block no other test process uses.
fn reserve_port_pair() -> PortPair {
    use std::sync::LazyLock;
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(0);
    /// The first port of the block, and the socket that keeps it ours.
    static OURS: LazyLock<(u16, std::net::TcpListener)> = LazyLock::new(|| {
        BLOCKS
            .into_iter()
            .find_map(|p| Some((p, std::net::TcpListener::bind(("127.0.0.77", p)).ok()?)))
            .expect("a free block of ports: too many test runs at once")
    });
    loop {
        // 0, 1, 4, 5, 8, ... after the first four, of which one is OURS.
        let n = NEXT.fetch_add(1, Ordering::Relaxed) % ((BLOCK - 4) / 2);
        let port = OURS.0 + 4 + n / 2 * 4 + n % 2;
        let control = tokio::net::TcpSocket::new_v4().unwrap();
        let lanes = tokio::net::TcpSocket::new_v4().unwrap();
        if control.bind(SocketAddr::from(([0; 4], port))).is_ok()
            && lanes.bind(SocketAddr::from(([0; 4], port + 2))).is_ok()
        {
            return PortPair(control, lanes);
        }
    }
}

#[test]
fn standby_reserves_both_ports_during_address_planning() {
    let pair = reserve_port_pair();
    let (control, lanes) = pair.ports();
    assert_eq!(lanes, control + 2);
    for port in [control, lanes] {
        let err = std::net::TcpListener::bind(("0.0.0.0", port)).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
    }
}

#[test]
fn parse_sparknest_mounts_filters_strictly_under_root() {
    let sample = "\
sparknest /mnt/sparknest fuse.sparknest rw,nosuid,nodev,noatime 0 0
sparknest /tmp/.tmpABC/mnt1 fuse.sparknest rw,nosuid,nodev 0 0
sparknest /tmp/.tmpABC/node1/mnt-rescue fuse.sparknest rw,nosuid,nodev 0 0
sparknest /tmp/.tmpABC/node1/mnt-rescue/nested fuse.sparknest rw,nosuid,nodev 0 0
sparknest /tmp/.tmpABC/with\\040space fuse.sparknest rw,nosuid,nodev 0 0
sparknest /tmp/.tmpABCDEF/mnt1 fuse.sparknest rw,nosuid,nodev 0 0
tmpfs /tmp/.tmpABC/nonfuse tmpfs rw,nosuid 0 0
";
    let root = Path::new("/tmp/.tmpABC");
    let got = parse_sparknest_mounts_under(sample, root).unwrap();
    assert_eq!(
        got,
        vec![
            PathBuf::from("/tmp/.tmpABC/node1/mnt-rescue/nested"),
            PathBuf::from("/tmp/.tmpABC/node1/mnt-rescue"),
            PathBuf::from("/tmp/.tmpABC/with space"),
            PathBuf::from("/tmp/.tmpABC/mnt1"),
        ]
    );
    assert_eq!(
        parse_sparknest_mounts_under(sample, Path::new("/tmp/.tmpEMPTY")),
        Some(Vec::new())
    );
}

#[test]
fn shallow_or_relative_root_is_unknown_not_empty() {
    let sample = "sparknest /.tmpABC/mnt1 fuse.sparknest rw 0 0\n";
    for unsafe_root in [
        Path::new("/"),
        Path::new("/tmp"),
        Path::new("/.tmpABC"),
        Path::new("tmp/.tmpABC"),
        Path::new("/tmp/../.tmpABC"),
    ] {
        assert_eq!(
            parse_sparknest_mounts_under(sample, unsafe_root),
            None,
            "expected unknown/unsafe (None) for {}",
            unsafe_root.display()
        );
        let err = sparknest_mounts_under(unsafe_root).unwrap_err();
        assert_eq!(
            err.kind(),
            std::io::ErrorKind::InvalidInput,
            "expected InvalidInput for {}",
            unsafe_root.display()
        );
        assert!(
            !unmount_sparknest_mounts_under(unsafe_root),
            "must refuse to report clean for {}",
            unsafe_root.display()
        );
    }
}

/// The "LAN" (127.0.0.2) address for a "fabric" (127.0.0.1) one, same port.
fn lan_addr(a: SocketAddr) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 2], a.port()))
}

/// An address peers can dial: a node bound to every address is reached on
/// 127.0.0.1 (the "fabric").
fn loopback(a: SocketAddr) -> SocketAddr {
    if a.ip().is_unspecified() {
        SocketAddr::from(([127, 0, 0, 1], a.port()))
    } else {
        a
    }
}

fn rand_suffix() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let p = e.path();
        let dest = to.join(e.file_name());
        if p.is_dir() {
            copy_dir(&p, &dest);
        } else if p.is_file() {
            std::fs::copy(&p, &dest).unwrap();
        }
    }
}

/// Start a node. A restarted node binds its old port (peers know it), which
/// its last run may still be closing: retry the bind rather than fail.
async fn start_node(cfg: Config, tuning: Tuning) -> Node {
    let mut tries = 0;
    loop {
        match Node::start(
            cfg.clone(),
            b"testkit-secret".to_vec(),
            tuning.clone(),
            false,
        )
        .await
        {
            Ok(n) => return n,
            Err(e) if tries < 100 && format!("{e:#}").contains("Address already in use") => {
                tries += 1;
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Err(e) => panic!("starting node: {e:#}"),
        }
    }
}
