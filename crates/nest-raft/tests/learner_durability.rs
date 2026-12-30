//! Unit/integration tests inside `nest-raft` for non-voting learner durability
//! transitions (#1460):
//! - Uncommitted `VoteRequest` (`save_vote` with `!vote.is_committed()`) on a
//!   learner immediately promotes to strict mode and fsyncs `meta.sqlite`
//!   BEFORE `raft.sqlite`.
//! - `install_snapshot` whose membership promotes a learner to a voter
//!   immediately flushes and fsyncs `meta.sqlite` BEFORE `raft.sqlite`.
//! - Orderly shutdown on a learner flushes and syncs `meta.sqlite` BEFORE
//!   `raft.sqlite`.

use nest_meta::Command;
use nest_raft::storage_hook::{DbKind, EventKind, HookEvent, HookGuard};
use nest_raft::{MetaNode, MetaNodeConfig, SmEvent};
use nest_rpc::{Rpc, RpcConfig};
use nest_types::NodeId;
use openraft::BasicNode;
use openraft::raft::VoteRequest;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

struct MiniNode {
    meta: Arc<MetaNode>,
    rpc: Rpc,
}

async fn start_node(dir: &std::path::Path, id: u64, snapshot_every: u64) -> MiniNode {
    let rpc = Rpc::bind(RpcConfig {
        node: NodeId(id),
        cluster: "test".into(),
        secret: b"secret".to_vec(),
        listen: "127.0.0.1:0".parse().unwrap(),
        connect_timeout: Duration::from_millis(500),
    })
    .await
    .unwrap();
    let mut cfg = MetaNodeConfig::new(NodeId(id), dir.join(format!("n{id}")), "test");
    cfg.heartbeat_ms = 50;
    cfg.election_min_ms = 200;
    cfg.election_max_ms = 400;
    cfg.snapshot_every = snapshot_every;
    cfg.propose_deadline = Duration::from_secs(5);
    let meta = MetaNode::start(cfg, rpc.clone(), Arc::new(|_: &SmEvent| {}))
        .await
        .unwrap();
    MiniNode { meta, rpc }
}

async fn wait_leader(nodes: &BTreeMap<u64, MiniNode>) -> u64 {
    for _ in 0..200 {
        for n in nodes.values() {
            if let Some(l) = n.meta.leader()
                && nodes.contains_key(&l.0)
            {
                return l.0;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("no leader");
}

async fn wait_until(desc: &str, f: impl Fn() -> bool) {
    for _ in 0..200 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {desc}");
}

fn assert_meta_synced_before_raft(events: &[HookEvent], ctx: &str) {
    let first_meta_fsync = events
        .iter()
        .position(|e| e.db == DbKind::Meta && matches!(e.kind, EventKind::Fsync(_)))
        .unwrap_or_else(|| panic!("{ctx}: expected meta.sqlite fsync in {events:?}"));
    let first_raft_op = events
        .iter()
        .position(|e| e.db == DbKind::Raft)
        .unwrap_or_else(|| panic!("{ctx}: expected raft.sqlite op in {events:?}"));
    assert!(
        first_meta_fsync < first_raft_op,
        "{ctx}: meta.sqlite must fsync before any raft.sqlite write/fsync (meta={first_meta_fsync}, raft={first_raft_op}, events={events:?})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uncommitted_vote_request_immediately_promotes_learner_to_strict_and_fsyncs() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        nodes.insert(id, start_node(dir.path(), id, 100_000).await);
    }
    let members: BTreeMap<u64, BasicNode> = nodes
        .iter()
        .map(|(&id, n)| {
            (
                id,
                BasicNode {
                    addr: n.rpc.local_addr().to_string(),
                },
            )
        })
        .collect();
    assert!(nodes[&1].meta.bootstrap(members).await.unwrap());
    let leader = wait_leader(&nodes).await;

    // Add node 4 as a non-voting learner.
    let n4 = start_node(dir.path(), 4, 100_000).await;
    let addr4 = n4.rpc.local_addr().to_string();
    nodes.insert(4, n4);
    nodes[&leader]
        .meta
        .add_node(NodeId(4), addr4, false)
        .await
        .unwrap();
    wait_until("node 4 in learner durability mode", || {
        nodes[&4].meta.is_learner_durability()
    })
    .await;

    // Write entries while node 4 is in learner mode (in MemLog, 0 raft disk writes).
    let hook = HookGuard::register(dir.path().join("n4"));
    for i in 0..10u64 {
        nodes[&leader]
            .meta
            .propose(Command::SetSetting {
                name: format!("k-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    let target = nodes[&leader].meta.applied_index();
    wait_until("node 4 applied", || {
        nodes[&4].meta.applied_index() >= target
    })
    .await;
    assert_eq!(hook.stats().raft_disk_writes, 0);
    assert_eq!(hook.stats().total_fsyncs(), 0);
    hook.reset_stats();

    // Silence leader heartbeats so node 4's leader lease expires (openraft
    // rejects VoteRequests while a leader lease is still fresh), then deliver
    // a higher-term uncommitted VoteRequest directly to node 4's Raft instance
    // (as a candidate in a new config could send during a promotion race
    // before AppendEntries arrives).
    for id in 1..=3 {
        nodes[&id].rpc.filter().block(NodeId(4));
        nodes[&4].rpc.filter().block(NodeId(id));
    }
    tokio::time::sleep(Duration::from_millis(550)).await;
    let higher_term = nodes[&4].meta.metrics().current_term + 10;
    let vote = nest_raft::Vote::new(higher_term, 2);
    let last_log = nodes[&4].meta.metrics().last_applied;
    let resp = nodes[&4]
        .meta
        .raft()
        .vote(VoteRequest::new(vote, last_log))
        .await
        .unwrap();
    assert!(resp.vote_granted, "expected vote granted: {resp:?}");
    assert!(
        !nodes[&4].meta.is_learner_durability(),
        "uncommitted vote request must immediately promote out of learner mode"
    );
    let st = hook.stats();
    assert!(
        st.save_vote_fsyncs >= 1 && st.raft_fsyncs >= 1 && st.meta_fsyncs >= 1,
        "uncommitted vote must flush and fsync meta + raft before returning: {st:?}"
    );
    assert_meta_synced_before_raft(&hook.events(), "uncommitted vote promotion");

    for (_, n) in nodes {
        n.meta.shutdown().await;
        n.rpc.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_install_promoting_learner_switches_to_strict_and_fsyncs() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        nodes.insert(id, start_node(dir.path(), id, 20).await);
    }
    let members: BTreeMap<u64, BasicNode> = nodes
        .iter()
        .map(|(&id, n)| {
            (
                id,
                BasicNode {
                    addr: n.rpc.local_addr().to_string(),
                },
            )
        })
        .collect();
    assert!(nodes[&1].meta.bootstrap(members).await.unwrap());
    let leader = wait_leader(&nodes).await;

    let n4 = start_node(dir.path(), 4, 20).await;
    let addr4 = n4.rpc.local_addr().to_string();
    nodes.insert(4, n4);
    nodes[&leader]
        .meta
        .add_node(NodeId(4), addr4.clone(), false)
        .await
        .unwrap();
    wait_until("node 4 in learner mode", || {
        nodes[&4].meta.is_learner_durability()
    })
    .await;

    // With 3 old voters + 1 new voter (total 4), old quorum is {1,2,3} (3/3)
    // and new quorum is {1,2,3} (3/4), so promotion commits while node 4 is
    // partitioned.
    for id in 1..=3 {
        nodes[&id].rpc.filter().block(NodeId(4));
        nodes[&4].rpc.filter().block(NodeId(id));
    }
    let leader = wait_leader(&nodes).await;
    nodes[&leader]
        .meta
        .set_role(NodeId(4), addr4)
        .await
        .unwrap();
    for i in 0..30u64 {
        nodes[&leader]
            .meta
            .propose(Command::SetSetting {
                name: format!("snap-promote-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    nodes[&leader].meta.compact_now().await.unwrap();
    assert!(
        nodes[&4].meta.is_learner_durability(),
        "partitioned learner should still be in learner mode before healing"
    );

    // Heal partition: leader MUST send a full snapshot whose membership
    // includes node 4 as a voter.
    let hook = HookGuard::register(dir.path().join("n4"));
    for n in nodes.values() {
        n.rpc.filter().unblock_all();
    }
    let target = nodes[&leader].meta.applied_index();
    wait_until("node 4 caught up via snapshot and promoted", || {
        nodes[&4].meta.applied_index() >= target && !nodes[&4].meta.is_learner_durability()
    })
    .await;
    let st = hook.stats();
    assert!(
        st.promotion_fsyncs >= 1 && st.raft_fsyncs >= 1 && st.meta_fsyncs >= 1,
        "snapshot-based promotion must flush and fsync meta + raft: {st:?}"
    );
    assert_meta_synced_before_raft(&hook.events(), "snapshot promotion");

    for (_, n) in nodes {
        n.meta.shutdown().await;
        n.rpc.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_orderly_shutdown_syncs_meta_before_raft() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        nodes.insert(id, start_node(dir.path(), id, 100_000).await);
    }
    let members: BTreeMap<u64, BasicNode> = nodes
        .iter()
        .map(|(&id, n)| {
            (
                id,
                BasicNode {
                    addr: n.rpc.local_addr().to_string(),
                },
            )
        })
        .collect();
    assert!(nodes[&1].meta.bootstrap(members).await.unwrap());
    let leader = wait_leader(&nodes).await;

    let n4 = start_node(dir.path(), 4, 100_000).await;
    let addr4 = n4.rpc.local_addr().to_string();
    nodes.insert(4, n4);
    nodes[&leader]
        .meta
        .add_node(NodeId(4), addr4, false)
        .await
        .unwrap();
    wait_until("node 4 in learner mode", || {
        nodes[&4].meta.is_learner_durability()
    })
    .await;

    let hook = HookGuard::register(dir.path().join("n4"));
    for i in 0..10u64 {
        nodes[&leader]
            .meta
            .propose(Command::SetSetting {
                name: format!("shutdown-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    let target = nodes[&leader].meta.applied_index();
    wait_until("node 4 applied", || {
        nodes[&4].meta.applied_index() >= target
    })
    .await;
    assert_eq!(hook.stats().raft_disk_writes, 0);
    assert_eq!(hook.stats().total_fsyncs(), 0);

    // Orderly shutdown on learner 4 must sync meta.sqlite BEFORE flushing
    // MemLog to raft.sqlite.
    hook.reset_stats();
    let n4 = nodes.remove(&4).unwrap();
    assert!(n4.meta.shutdown().await);
    n4.rpc.shutdown();
    let st = hook.stats();
    assert!(
        st.meta_fsyncs >= 1 && st.raft_disk_writes >= 1 && st.raft_fsyncs >= 1,
        "orderly learner shutdown must sync meta and flush/sync raft: {st:?}"
    );
    assert_meta_synced_before_raft(&hook.events(), "orderly learner shutdown");

    for (_, n) in nodes {
        n.meta.shutdown().await;
        n.rpc.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn voter_orderly_shutdown_syncs_meta_before_raft() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        let rpc = Rpc::bind(RpcConfig {
            node: NodeId(id),
            cluster: "test".into(),
            secret: b"secret".to_vec(),
            listen: "127.0.0.1:0".parse().unwrap(),
            connect_timeout: Duration::from_millis(500),
        })
        .await
        .unwrap();
        let mut cfg = MetaNodeConfig::new(NodeId(id), dir.path().join(format!("n{id}")), "test");
        cfg.heartbeat_ms = 50;
        cfg.election_min_ms = 200;
        cfg.election_max_ms = 400;
        cfg.propose_deadline = Duration::from_secs(5);
        cfg.checkpoint_interval = Duration::from_secs(3600);
        let meta = MetaNode::start(cfg, rpc.clone(), Arc::new(|_: &SmEvent| {}))
            .await
            .unwrap();
        nodes.insert(id, MiniNode { meta, rpc });
    }
    let members: BTreeMap<u64, BasicNode> = nodes
        .iter()
        .map(|(&id, n)| {
            (
                id,
                BasicNode {
                    addr: n.rpc.local_addr().to_string(),
                },
            )
        })
        .collect();
    assert!(nodes[&1].meta.bootstrap(members).await.unwrap());
    let leader = wait_leader(&nodes).await;
    let follower = (1..=3).find(|&id| id != leader).unwrap();
    assert!(!nodes[&follower].meta.is_learner_durability());

    let hook = HookGuard::register(dir.path().join(format!("n{follower}")));
    for i in 0..10u64 {
        nodes[&leader]
            .meta
            .propose(Command::SetSetting {
                name: format!("voter-shutdown-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    let target = nodes[&leader].meta.applied_index();
    wait_until("follower voter applied", || {
        nodes[&follower].meta.applied_index() >= target
    })
    .await;
    assert_eq!(
        hook.stats().checkpoint_fsyncs,
        0,
        "3600 s interval must not checkpoint before shutdown"
    );

    // Orderly voter shutdown must sync meta.sqlite BEFORE raft.sqlite.
    hook.reset_stats();
    let v = nodes.remove(&follower).unwrap();
    assert!(
        v.meta.shutdown().await,
        "voter shutdown flush must succeed cleanly"
    );
    v.rpc.shutdown();
    let st = hook.stats();
    assert!(
        st.meta_fsyncs >= 1 && st.raft_fsyncs >= 1 && st.sync_wal_fsyncs >= 2,
        "orderly voter shutdown must sync both meta.sqlite and raft.sqlite WALs: {st:?}"
    );
    assert_meta_synced_before_raft(&hook.events(), "orderly voter shutdown");

    for (_, n) in nodes {
        n.meta.shutdown().await;
        n.rpc.shutdown();
    }
}

/// Regression test for #1680: a non-voting learner that accumulates > 4,062
/// uncheckpointed WAL frames (> 16.7 MiB, multi-region `-shm`, below
/// `LEARNER_WAL_THRESHOLD = 64 MiB`) checkpoints and truncates `meta.sqlite-wal`
/// (and `raft.sqlite-wal`) to 0 bytes during orderly shutdown while preserving
/// the `meta.sqlite`-before-`raft.sqlite` fsync order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_orderly_shutdown_checkpoints_and_truncates_multi_region_wal() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        nodes.insert(id, start_node(dir.path(), id, 100_000).await);
    }
    let members: BTreeMap<u64, BasicNode> = nodes
        .iter()
        .map(|(&id, n)| {
            (
                id,
                BasicNode {
                    addr: n.rpc.local_addr().to_string(),
                },
            )
        })
        .collect();
    assert!(nodes[&1].meta.bootstrap(members).await.unwrap());
    let leader = wait_leader(&nodes).await;

    let n4 = start_node(dir.path(), 4, 100_000).await;
    let addr4 = n4.rpc.local_addr().to_string();
    nodes.insert(4, n4);
    nodes[&leader]
        .meta
        .add_node(NodeId(4), addr4, false)
        .await
        .unwrap();
    wait_until("node 4 in learner mode", || {
        nodes[&4].meta.is_learner_durability()
    })
    .await;

    let n4_dir = dir.path().join("n4");
    let meta_path = n4_dir.join("meta.sqlite");
    let meta_wal = n4_dir.join("meta.sqlite-wal");
    let meta_shm = n4_dir.join("meta.sqlite-shm");
    let raft_wal = n4_dir.join("raft.sqlite-wal");

    let hook = HookGuard::register(&n4_dir);
    let payload = "r".repeat(3600);
    let mut seq = 0u64;
    loop {
        let mut batch = Vec::with_capacity(32);
        for _ in 0..32 {
            seq += 1;
            batch.push(Command::SetRule {
                name: format!("wal-1680-{seq:06}"),
                spec: payload.clone(),
                expect_revision: None,
            });
        }
        nodes[&leader]
            .meta
            .propose(Command::Batch(batch))
            .await
            .unwrap();
        let target = nodes[&leader].meta.applied_index();
        wait_until("node 4 applied batch", || {
            nodes[&4].meta.applied_index() >= target
        })
        .await;
        let wal_len = std::fs::metadata(&meta_wal).map_or(0, |m| m.len());
        let shm_len = std::fs::metadata(&meta_shm).map_or(0, |m| m.len());
        if wal_len > 17 * 1024 * 1024 && shm_len >= 65_536 {
            break;
        }
    }
    let applied_before_stop = nodes[&4].meta.applied_index();
    assert_eq!(hook.stats().raft_disk_writes, 0);
    assert_eq!(
        hook.stats().total_fsyncs(),
        0,
        "learner below 64 MiB threshold must not run background checkpoints"
    );

    hook.reset_stats();
    let n4 = nodes.remove(&4).unwrap();
    assert!(n4.meta.shutdown().await);
    n4.rpc.shutdown();
    drop(n4);

    let st = hook.stats();
    assert!(
        st.meta_fsyncs >= 1 && st.raft_disk_writes >= 1 && st.raft_fsyncs >= 1,
        "orderly learner shutdown must sync meta and flush/sync raft: {st:?}"
    );
    assert_meta_synced_before_raft(&hook.events(), "multi-region WAL learner shutdown");
    assert_eq!(
        std::fs::metadata(&meta_wal).map_or(0, |m| m.len()),
        0,
        "orderly learner shutdown must truncate > 16.7 MiB meta.sqlite-wal to 0 bytes"
    );
    assert_eq!(
        std::fs::metadata(&raft_wal).map_or(0, |m| m.len()),
        0,
        "orderly learner shutdown must truncate raft.sqlite-wal to 0 bytes"
    );
    nest_meta::schema::check(&meta_path).unwrap();
    let applied = nest_raft::seed::applied_of(&meta_path)
        .unwrap()
        .expect("applied_of present");
    assert_eq!(applied.1, applied_before_stop);

    for (_, n) in nodes {
        n.meta.shutdown().await;
        n.rpc.shutdown();
    }
}

const LIVE_PROBE_DIR_ENV: &str = "NEST_TEST_LIVE_PROBE_DIR";

/// Helper subprocess: opens the live `MetaNode`'s `meta.sqlite` via
/// `schema::check` + `schema::open_existing` and `raft.sqlite` via
/// `LogStore::probe` while the parent `MetaNode` is running after
/// `sync_barrier()`.
#[test]
#[ignore]
fn cross_process_probe_live_node_helper() {
    let dir = std::path::PathBuf::from(
        std::env::var_os(LIVE_PROBE_DIR_ENV).expect("LIVE_PROBE_DIR_ENV set"),
    );
    let meta = dir.join("meta.sqlite");
    let raft = dir.join("raft.sqlite");
    nest_meta::schema::check(&meta).unwrap();
    let conn = nest_meta::schema::open_existing(&meta)
        .unwrap()
        .expect("meta.sqlite exists");
    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM rules WHERE name LIKE 'before-%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 10, "cross-process reader must see initial rows");
    drop(conn);
    assert_eq!(
        nest_raft::log_store::LogStore::probe(&raft, NodeId(1)).unwrap(),
        nest_raft::log_store::Found::Current
    );
}

/// Regression test for #1680 R2 [BLOCKER]:
/// Calling `sync_barrier()` on a live `MetaNode` must NEVER drop SQLite's
/// POSIX `fcntl` locks on `meta.sqlite` or `raft.sqlite` (persistent `sync_fd`
/// stays open for the connection's lifetime). A second process running
/// `schema::check`, `open_existing`, and `LogStore::probe` against the live
/// node's databases must NOT acquire `EXCLUSIVE`, must NOT unlink `-shm`/`-wal`,
/// and the live daemon must continue reading, writing 100+ rows, and running
/// `sync_barrier()` cleanly with ZERO lost rows even after an abrupt kill.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_meta_node_after_sync_barrier_preserves_locks_against_cross_process_opens() {
    use std::os::unix::fs::MetadataExt;
    use std::process::Command as ProcCommand;

    let dir = tempfile::tempdir().unwrap();
    let n1_dir = dir.path().join("n1");
    let rpc = Rpc::bind(RpcConfig {
        node: NodeId(1),
        cluster: "test".into(),
        secret: b"secret".to_vec(),
        listen: "127.0.0.1:0".parse().unwrap(),
        connect_timeout: Duration::from_millis(500),
    })
    .await
    .unwrap();
    let mut cfg = MetaNodeConfig::new(NodeId(1), n1_dir.clone(), "test");
    cfg.heartbeat_ms = 50;
    cfg.election_min_ms = 200;
    cfg.election_max_ms = 400;
    cfg.propose_deadline = Duration::from_secs(5);
    cfg.checkpoint_interval = Duration::from_secs(3600);
    let node = MetaNode::start(cfg, rpc.clone(), Arc::new(|_: &SmEvent| {}))
        .await
        .unwrap();
    assert!(
        node.bootstrap(BTreeMap::from([(
            1,
            BasicNode {
                addr: rpc.local_addr().to_string(),
            },
        )]))
        .await
        .unwrap()
    );
    wait_until("node 1 is leader", || node.leader() == Some(NodeId(1))).await;

    for i in 0..10u64 {
        node.propose(Command::SetRule {
            name: format!("before-{i:03}"),
            spec: "v0".into(),
            expect_revision: None,
        })
        .await
        .unwrap();
    }
    // Exercise `sync_db_and_wal` on BOTH `meta.sqlite` and `raft.sqlite`.
    node.sync_barrier().await.unwrap();

    let meta_shm = n1_dir.join("meta.sqlite-shm");
    let raft_shm = n1_dir.join("raft.sqlite-shm");
    let meta_shm_ino = std::fs::metadata(&meta_shm).unwrap().ino();
    let raft_shm_ino = std::fs::metadata(&raft_shm).unwrap().ino();

    // Run `check`, `open_existing`, and `LogStore::probe` from a SEPARATE process.
    let exe = std::env::current_exe().unwrap();
    let status = ProcCommand::new(exe)
        .args([
            "--exact",
            "cross_process_probe_live_node_helper",
            "--ignored",
            "--nocapture",
        ])
        .env(LIVE_PROBE_DIR_ENV, &n1_dir)
        .status()
        .unwrap();
    assert!(
        status.success(),
        "cross-process probe of live MetaNode failed: {status}"
    );

    // Neither -shm inode may have been unlinked/replaced!
    assert_eq!(
        std::fs::metadata(&meta_shm).unwrap().ino(),
        meta_shm_ino,
        "live meta.sqlite-shm inode was unlinked/replaced after sync_barrier"
    );
    assert_eq!(
        std::fs::metadata(&raft_shm).unwrap().ino(),
        raft_shm_ino,
        "live raft.sqlite-shm inode was unlinked/replaced after sync_barrier"
    );

    // Live daemon readers, 105 more acknowledged writes, and another sync_barrier
    // must all succeed without I/O error 522.
    {
        let r = node.open_reader().unwrap();
        let before: i64 = r
            .query_row(
                "SELECT count(*) FROM rules WHERE name LIKE 'before-%'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(before, 10);
    }
    for i in 0..105u64 {
        node.propose(Command::SetRule {
            name: format!("after-{i:03}"),
            spec: format!("v-{i}"),
            expect_revision: None,
        })
        .await
        .unwrap();
    }
    let last_applied = node.applied_index();
    node.sync_barrier().await.unwrap();

    // Snapshot the live files BEFORE orderly shutdown (dropping -shm as after
    // a hard kill) and verify all 115 rows survive in meta.sqlite AND all Raft
    // entries up to `last_applied` survive in raft.sqlite!
    let killed = tempfile::tempdir().unwrap();
    for name in [
        "meta.sqlite",
        "meta.sqlite-wal",
        "raft.sqlite",
        "raft.sqlite-wal",
    ] {
        let src = n1_dir.join(name);
        if src.exists() {
            std::fs::copy(&src, killed.path().join(name)).unwrap();
        }
    }
    node.shutdown().await;
    rpc.shutdown();

    let meta_conn = nest_meta::schema::open_existing(&killed.path().join("meta.sqlite"))
        .unwrap()
        .expect("killed meta.sqlite exists");
    let total_rules: i64 = meta_conn
        .query_row("SELECT count(*) FROM rules", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        total_rules, 115,
        "all 105 post-probe acknowledged rows must survive in meta.sqlite after kill"
    );
    drop(meta_conn);

    assert_eq!(
        nest_raft::log_store::LogStore::probe(&killed.path().join("raft.sqlite"), NodeId(1))
            .unwrap(),
        nest_raft::log_store::Found::Current
    );
    let reopened_log =
        nest_raft::log_store::LogStore::open(&killed.path().join("raft.sqlite"), NodeId(1))
            .unwrap();
    assert!(
        reopened_log.last_index().unwrap().unwrap_or(0) >= last_applied,
        "raft.sqlite must retain all acknowledged entries through {last_applied}"
    );
}
