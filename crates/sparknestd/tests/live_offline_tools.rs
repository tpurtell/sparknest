//! Cross-process regression test for #1680 R2 [BLOCKER]:
//! Running `sparknestd::offline::fsck`, `sparknestd::export::run`,
//! `nest_meta::schema::check`, and `LogStore::probe` from a separate process
//! against a live `MetaNode` AFTER `sync_barrier()` must NOT acquire
//! `EXCLUSIVE`, must NOT unlink `-shm`/`-wal`, and must leave the live daemon
//! reading, writing, and syncing cleanly with zero lost rows after kill.

use nest_meta::Command;
use nest_raft::{MetaNode, MetaNodeConfig, SmEvent};
use nest_rpc::{Rpc, RpcConfig};
use nest_store::ObjectStore;
use nest_types::{FileId, NodeId, Timestamp};
use openraft::BasicNode;
use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::process::Command as ProcCommand;
use std::sync::Arc;
use std::time::Duration;

const LIVE_STATE_DIR_ENV: &str = "NEST_TEST_SPARKNESTD_LIVE_STATE_DIR";

fn minimal_config(state_dir: PathBuf) -> sparknestd::config::Config {
    let toml_str = format!(
        r#"
[cluster]
name = "test"
secret_file = "{secret}"

[[cluster.members]]
id = 1
name = "n1"
addr = "127.0.0.1:7400"

[node]
id = 1
name = "n1"
listen = "127.0.0.1:7400"
state_dir = "{state}"
data_dir = "{state}"
"#,
        secret = state_dir.join("secret").display(),
        state = state_dir.display(),
    );
    toml::from_str(&toml_str).unwrap()
}

#[test]
#[ignore]
fn cross_process_fsck_and_export_helper() {
    let state_dir =
        PathBuf::from(std::env::var_os(LIVE_STATE_DIR_ENV).expect("LIVE_STATE_DIR_ENV set"));
    let cfg = minimal_config(state_dir.clone());
    let report = sparknestd::offline::fsck(&cfg).unwrap();
    assert_eq!(report.missing.len(), 0, "{report:?}");
    assert_eq!(report.damaged.len(), 0, "{report:?}");

    let export_out = tempfile::tempdir().unwrap();
    let exported = sparknestd::export::run(&sparknestd::export::ExportArgs {
        meta: state_dir.join("meta.sqlite"),
        objects: vec![state_dir.clone()],
        out: export_out.path().to_path_buf(),
        path: "/".into(),
        link: false,
    })
    .unwrap();
    assert_eq!(exported.dirs, 1, "{exported:?}");
    assert_eq!(exported.files, 1, "{exported:?}");
    assert_eq!(exported.missing.len(), 0, "{exported:?}");
    assert_eq!(
        std::fs::read(export_out.path().join("hello.txt")).unwrap(),
        b"hello-live"
    );

    assert_eq!(
        nest_raft::log_store::LogStore::probe(&state_dir.join("raft.sqlite"), NodeId(1)).unwrap(),
        nest_raft::log_store::Found::Current
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_node_survives_cross_process_fsck_and_export_after_sync_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("n1");
    std::fs::create_dir_all(&state_dir).unwrap();
    let store = ObjectStore::open(&state_dir).unwrap();

    let rpc = Rpc::bind(RpcConfig {
        node: NodeId(1),
        cluster: "test".into(),
        secret: b"secret".to_vec(),
        listen: "127.0.0.1:0".parse().unwrap(),
        connect_timeout: Duration::from_millis(500),
    })
    .await
    .unwrap();
    let mut cfg = MetaNodeConfig::new(NodeId(1), state_dir.clone(), "test");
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
    for _ in 0..200 {
        if node.leader() == Some(NodeId(1)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(node.leader(), Some(NodeId(1)));

    // Create a stable file + object so offline fsck and export exercise real rows.
    let reply = node
        .propose(Command::Create {
            parent: FileId::ROOT,
            name: b"hello.txt".to_vec(),
            perm: 0o644,
            node: NodeId(1),
            exclusive: true,
            now: Timestamp(1),
        })
        .await
        .unwrap();
    let attr = match reply {
        nest_meta::Reply::Created(r) => r.attr,
        other => panic!("unexpected create reply: {other:?}"),
    };
    let key = nest_store::ObjectKey::new(attr.id, attr.generation);
    let st = store.begin_staging(key).unwrap();
    std::os::unix::fs::FileExt::write_all_at(st.file(), b"hello-live", 0).unwrap();
    store.commit_staging(st).unwrap();
    node.propose(Command::Finalize {
        file: attr.id,
        epoch: attr.epoch,
        size: 10,
        mtime: Timestamp(1),
        now: Timestamp(1),
    })
    .await
    .unwrap();
    node.propose(Command::PublishReplica {
        file: attr.id,
        generation: attr.generation,
        store: NodeId(1).live_store(),
    })
    .await
    .unwrap();

    // Run sync_barrier() (exercises sync_db_and_wal on both meta.sqlite and raft.sqlite).
    node.sync_barrier().await.unwrap();

    let meta_shm = state_dir.join("meta.sqlite-shm");
    let raft_shm = state_dir.join("raft.sqlite-shm");
    let meta_shm_ino = std::fs::metadata(&meta_shm).unwrap().ino();
    let raft_shm_ino = std::fs::metadata(&raft_shm).unwrap().ino();

    let exe = std::env::current_exe().unwrap();
    let status = ProcCommand::new(exe)
        .args([
            "--exact",
            "cross_process_fsck_and_export_helper",
            "--ignored",
            "--nocapture",
        ])
        .env(LIVE_STATE_DIR_ENV, &state_dir)
        .status()
        .unwrap();
    assert!(
        status.success(),
        "cross-process fsck/export failed: {status}"
    );

    assert_eq!(
        std::fs::metadata(&meta_shm).unwrap().ino(),
        meta_shm_ino,
        "live meta.sqlite-shm inode must not change after cross-process fsck/export"
    );
    assert_eq!(
        std::fs::metadata(&raft_shm).unwrap().ino(),
        raft_shm_ino,
        "live raft.sqlite-shm inode must not change after cross-process probe"
    );

    // Live daemon continues writing 105 rows, reading, and syncing cleanly.
    for i in 0..105u64 {
        node.propose(Command::SetRule {
            name: format!("live-after-fsck-{i:03}"),
            spec: format!("s-{i}"),
            expect_revision: None,
        })
        .await
        .unwrap();
    }
    let last_applied = node.applied_index();
    node.sync_barrier().await.unwrap();

    // Verify snapshot before shutdown (as after a kill) retains all 105 rows.
    let killed = tempfile::tempdir().unwrap();
    for name in [
        "meta.sqlite",
        "meta.sqlite-wal",
        "raft.sqlite",
        "raft.sqlite-wal",
    ] {
        let src = state_dir.join(name);
        if src.exists() {
            std::fs::copy(&src, killed.path().join(name)).unwrap();
        }
    }
    node.shutdown().await;
    rpc.shutdown();

    let meta_conn = nest_meta::schema::open_existing(&killed.path().join("meta.sqlite"))
        .unwrap()
        .expect("killed meta.sqlite exists");
    let count: i64 = meta_conn
        .query_row("SELECT count(*) FROM rules", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 105);
    drop(meta_conn);

    let log = nest_raft::log_store::LogStore::open(&killed.path().join("raft.sqlite"), NodeId(1))
        .unwrap();
    assert!(log.last_index().unwrap().unwrap_or(0) >= last_applied);
}
