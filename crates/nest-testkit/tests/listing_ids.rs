use nest_meta::query;
use nest_store::ObjectKey;
use nest_testkit::TestCluster;
use nest_types::*;
use std::time::{Duration, Instant};

async fn ready(n: u64) -> TestCluster {
    let c = TestCluster::start(n).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=n).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c
}
fn format_1(dir: &std::path::Path) {
    let r = rusqlite::Connection::open(dir.join("raft.sqlite")).unwrap();
    r.execute("DELETE FROM state WHERE k = 'raft_format'", [])
        .unwrap();
    r.execute(
        "INSERT OR REPLACE INTO state (k, v) VALUES ('format', ?1)",
        [postcard::to_stdvec(&1u32).unwrap()],
    )
    .unwrap();
    let m = rusqlite::Connection::open(dir.join("meta.sqlite")).unwrap();
    m.execute("DELETE FROM sm_state WHERE k = 'raft_format'", [])
        .unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn refound_all_after_activation() {
    let mut c = ready(3).await;
    c.activate_listings().await;
    for i in 1..=3 {
        c.power_loss(i, None).await;
    }
    tokio::time::timeout(Duration::from_secs(60), c.restart_many(&[1, 2, 3]))
        .await
        .expect("restart timed out");
    c.wait_leader().await;
    c.converge().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn refound_with_an_absent_voter_after_activation() {
    let mut c = ready(3).await;
    c.activate_listings().await;
    c.stop(3).await;
    c.power_loss(1, None).await;
    c.power_loss(2, None).await;
    tokio::time::timeout(Duration::from_secs(60), c.restart_many(&[1, 2]))
        .await
        .expect("restart timed out");
    let leader = c.wait_leader().await;
    assert_eq!(
        c.node(leader)
            .meta
            .metrics()
            .membership_config
            .membership()
            .voter_ids()
            .count(),
        3
    );
    assert!(query::listing_ids_enabled(&c.node(leader).meta.open_reader().unwrap()).unwrap());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn upgrade_raft_after_activation() {
    let mut c = ready(3).await;
    c.activate_listings().await;
    for i in 1..=3 {
        c.stop(i).await;
    }
    for i in 1..=3 {
        format_1(&c.state_dir(i));
    }
    tokio::time::timeout(Duration::from_secs(60), c.restart_many(&[1, 2, 3]))
        .await
        .expect("restart timed out");
    c.wait_leader().await;
    c.converge().await;
}

/// Many lost copies on node 3 while a learner is unreachable (its address
/// accepts and never answers, as a switched-off host does not either).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_lost_with_one_host_off() {
    let mut c = ready(3).await;
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let leader = c.wait_leader().await;
    {
        c.node(leader)
            .meta
            .add_node(NodeId(9), l.local_addr().unwrap().to_string(), false)
            .await
            .unwrap();
    }
    let n = 30u64;
    let mut keys = vec![];
    for i in 0..n {
        let v = c.node(1).vfs.clone();
        let (a, fh, _) = v
            .create(
                FileId::ROOT,
                format!("f{i}").as_bytes(),
                0o644,
                nest_data::vfs::oflags::WRONLY,
            )
            .await
            .unwrap();
        v.write(fh, 0, b"0123456789".to_vec()).await.unwrap();
        v.release(fh, None).await;
        c.eventually("stable", Duration::from_secs(5), |c| {
            c.attr(1, a.id)
                .is_some_and(|x| x.gen_state == GenState::Stable)
        })
        .await;
        c.converge().await;
        c.node(3).vfs.replicate_here(a.id).await.unwrap();
        keys.push(ObjectKey::new(a.id, a.generation));
    }
    c.converge().await;
    for k in &keys {
        std::fs::remove_file(c.node(3).data.store().path(*k)).unwrap();
    }
    c.stop(3).await;
    let t = Instant::now();
    c.restart(3).await;
    let left = |c: &TestCluster| {
        let r = c.node(1).meta.open_reader().unwrap();
        query::store_inventory(&r, NodeId(3).live_store())
            .unwrap()
            .len()
    };
    c.eventually(
        "all lost copies retired without one timeout per copy",
        Duration::from_secs(5),
        |c| left(c) == 0,
    )
    .await;
    println!("{n} lost copies retired in {:?}", t.elapsed());
}

/// An eviction asks another holder for the bytes first (#1345). A copy
/// listed here again meanwhile is not the one it was asked to remove.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn eviction_spares_a_copy_listed_while_it_asks_another_holder() {
    use nest_meta::Command;
    let c = ready(2).await;
    c.activate_listings().await;
    let v = c.node(1).vfs.clone();
    let (a, fh, _) = v
        .create(FileId::ROOT, b"f", 0o644, nest_data::vfs::oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, b"0123456789".to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("stable", Duration::from_secs(5), |c| {
        c.attr(1, a.id)
            .is_some_and(|x| x.gen_state == GenState::Stable)
    })
    .await;
    c.converge().await;
    c.node(2).vfs.replicate_here(a.id).await.unwrap();
    c.converge().await;
    let (file, generation, store) = (a.id, a.generation, NodeId(1).live_store());
    let listed = || {
        let r = c.node(1).meta.open_reader().unwrap();
        query::listing(&r, file, generation, store).unwrap()
    };
    let before = listed().unwrap();
    // n2 answers n1 only after a second.
    let filter = c.node(2).rpc.filter().clone();
    filter.slow(NodeId(1), nest_rpc::service::DATA, Duration::from_secs(1));
    let evict = tokio::spawn(async move { v.evict_here(file).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let again = [
        Command::RetireListing {
            file,
            generation,
            store,
            allow_last: false,
            listing: before,
        },
        Command::PublishReplica {
            file,
            generation,
            store,
        },
    ];
    for cmd in again {
        c.node(1).meta.propose(cmd).await.unwrap();
    }
    assert!(!evict.is_finished(), "it did not ask n2");
    assert_eq!(evict.await.unwrap(), Err(NestError::Stale));
    assert!(listed().is_some_and(|l| l != before));
}

async fn cli(c: &TestCluster, id: u64, args: &[&str], success: bool) -> String {
    let out = tokio::process::Command::new(std::env::var_os("NEST_TEST_CLI").unwrap())
        .arg("--socket")
        .arg(c.node_config(id).api_socket())
        .args(args)
        .output()
        .await
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.success(), success, "{args:?}: {stdout} {stderr}");
    if success {
        stdout.into_owned()
    } else {
        stderr.into_owned()
    }
}

/// Supply a separately built 0.10.3 daemon. A stopped voter actually goes
/// back a version on its existing state and catches up by a v3 snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires NEST_TEST_CLI and NEST_OLD_DAEMON (0.10.3), without NEST_TEST_ACTIVATE_LISTINGS"]
async fn rolling_upgrade_and_step_back() {
    use std::fs;
    use tokio::process::Command;
    let bin = std::env::var_os("NEST_OLD_DAEMON").unwrap();
    let version = Command::new(&bin).arg("--version").output().await.unwrap();
    assert_eq!(
        String::from_utf8(version.stdout).unwrap().trim(),
        "sparknestd 0.10.3"
    );
    let mut c = ready(3).await;
    let leader = c.wait_leader().await;
    let voter = 1 + leader % 3;
    // Send the explicit admin command via a follower.
    let client = 1 + voter % 3;
    let activate = &["cluster", "activate-listings"];
    assert!(
        cli(&c, client, &["cluster", "ls"], true)
            .await
            .contains("listing IDs: inactive")
    );
    let mut cfg = c.node_config(voter);
    cfg.node.counters_listen = Some("127.0.0.1:0".parse().unwrap());
    assert!(cfg.node.mountpoint.is_none() && cfg.node.listen.ip().is_loopback());
    let path = cfg.node.state_dir.join("old.toml");
    fs::write(&cfg.cluster.secret_file, b"testkit-secret").unwrap();
    fs::write(&path, toml::to_string(&cfg).unwrap()).unwrap();
    c.stop(voter).await;
    let m = c.node(leader).meta.clone();
    let marker = c
        .node(leader)
        .vfs
        .mkdir(FileId::ROOT, b"before", 0o755)
        .await
        .unwrap();
    m.compact_now().await.unwrap();
    let mut old = Command::new(&bin)
        .arg("--config")
        .arg(path)
        .env("RUST_LOG", "sparknestd=info")
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    // The Raft follower can catch up before daemon startup is complete
    // and before the process installs its graceful shutdown handler.
    use tokio::io::AsyncBufReadExt;
    let mut log = tokio::io::BufReader::new(old.stdout.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(line) = log.next_line().await.unwrap() {
            if line.contains("sparknestd running") {
                return;
            }
        }
        panic!("old daemon exited during startup");
    })
    .await
    .unwrap();
    let db = cfg.node.state_dir.join("meta.sqlite");
    c.eventually("old daemon caught up", Duration::from_secs(15), |_| {
        nest_meta::open_read(&db)
            .and_then(|db| query::lookup(&db, FileId::ROOT, b"before"))
            .ok()
            == Some(Some(marker.id))
    })
    .await;
    assert!(old.try_wait().unwrap().is_none());
    let blocked = cli(&c, client, activate, false).await;
    println!("mixed activation refused: {blocked}");
    assert!(
        blocked.contains(&format!("node {voter} does not support")),
        "{blocked}"
    );
    assert!(!query::listing_ids_enabled(&m.open_reader().unwrap()).unwrap());
    let old_db = nest_meta::open_read(&db).unwrap();
    assert_eq!(
        old_db
            .query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        3
    );
    drop(old_db);
    println!(
        "0.10.3 ran on the upgraded voter's state, installed the v3 snapshot, blocked activation"
    );
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(old.id().unwrap() as i32),
        nix::sys::signal::Signal::SIGTERM,
    )
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(15), old.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    c.restart(voter).await;
    c.node(voter).meta.barrier().await.unwrap();
    assert!(!query::listing_ids_enabled(&m.open_reader().unwrap()).unwrap());
    cli(&c, client, activate, true).await;
    cli(&c, client, activate, true).await;
    c.converge().await;
    assert!(
        cli(&c, client, &["status"], true)
            .await
            .contains("listing IDs: active")
    );
    let status: serde_json::Value =
        serde_json::from_str(&cli(&c, client, &["--json", "cluster", "ls"], true).await).unwrap();
    assert_eq!(status["listing_ids_active"], true);
    assert_eq!(c.lookup(voter, FileId::ROOT, "before"), Some(marker.id));
    c.stop(voter).await;
    c.node(leader)
        .vfs
        .mkdir(FileId::ROOT, b"after", 0o755)
        .await
        .unwrap();
    m.compact_now().await.unwrap();
    c.restart(voter).await;
    c.node(voter).meta.barrier().await.unwrap();
    assert!(c.lookup(voter, FileId::ROOT, "after").is_some());
    assert!(query::listing_ids_enabled(&c.node(voter).meta.open_reader().unwrap()).unwrap());
    println!("upgraded voter installed a v4 snapshot");
    if let Some(out) = std::env::var_os("NEST_TEST_SNAPSHOT") {
        let snap = fs::read_dir(c.state_dir(leader).join("snapshots"))
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .find(|p| {
                p.extension().is_some_and(|e| e == "sqlite")
                    && nest_meta::open_read(p)
                        .and_then(|c| query::listing_ids_enabled(&c))
                        .unwrap_or(false)
            })
            .unwrap();
        fs::copy(snap, out).unwrap();
    }
}
