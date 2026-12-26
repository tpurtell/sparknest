//! Full outages and upgrades: the cluster re-founds itself (ADR-026).

use nest_data::vfs::oflags;
use nest_testkit::TestCluster;
use nest_types::*;
use std::time::Duration;

async fn ready(n: u64) -> TestCluster {
    let c = TestCluster::start(n).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=n).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c
}

async fn write_file(c: &TestCluster, node: u64, name: &str) -> FileId {
    let v = c.node(node).vfs.clone();
    let (a, fh, _) = v
        .create(FileId::ROOT, name.as_bytes(), 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, name.as_bytes().to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("stable", Duration::from_secs(5), |c| {
        c.attr(node, a.id)
            .is_some_and(|x| x.gen_state == GenState::Stable)
    })
    .await;
    a.id
}

async fn read_all(c: &TestCluster, node: u64, f: FileId) -> Vec<u8> {
    let v = c.node(node).vfs.clone();
    let (fh, _) = v.open(f, 0).await.unwrap();
    let b = v.read(fh, 0, 1 << 16).await.unwrap();
    v.release(fh, None).await;
    b
}

async fn stop_all(c: &mut TestCluster, ids: &[u64]) {
    for &i in ids {
        c.stop(i).await;
    }
}

/// Every host loses power; their disks rolled back to different points.
/// They find no running cluster, agree on the most advanced metadata as the
/// seed, re-found, and quarantine objects the seed does not know.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn full_outage_refounds_from_the_most_advanced_host() {
    let mut c = ready(3).await;
    let early = write_file(&c, 1, "early").await;
    stop_all(&mut c, &[1, 2, 3]).await;
    let d0: Vec<_> = (1..=3).map(|i| c.save_disk(i)).collect();
    c.restart_many(&[1, 2, 3]).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up())
    })
    .await;
    let middle = write_file(&c, 1, "middle").await;
    // Host 1's disk durably holds everything up to here.
    c.stop(1).await;
    let d1 = c.save_disk(1);
    c.restart(1).await;
    c.eventually("n1 serving", Duration::from_secs(8), |c| {
        c.node(1).data.caught_up()
    })
    .await;
    let late = write_file(&c, 2, "late").await;

    c.power_loss(1, Some(&d1)).await;
    c.power_loss(2, Some(&d0[1])).await;
    c.power_loss(3, Some(&d0[2])).await;
    // An object on host 2 whose metadata did not survive anywhere.
    let stray = nest_store::ObjectKey::new(FileId(7_000_001), Generation(1));
    let obj = c
        .state_dir(2)
        .join("objects")
        .join(format!("{:02x}", (stray.file.0 & 0xff) as u8));
    std::fs::create_dir_all(&obj).ok();
    let path = nest_store::ObjectStore::open(&c.state_dir(2))
        .unwrap()
        .path(stray);
    std::fs::write(&path, b"only copy").unwrap();

    c.restart_many(&[1, 2, 3]).await;
    let inc = c.node(1).meta.incarnation();
    assert!(inc.is_some(), "a new incarnation was founded");
    for i in 1..=3 {
        assert!(c.node(i).prior.dirty());
        assert_eq!(c.node(i).meta.incarnation(), inc, "n{i}");
    }
    c.wait_leader().await;
    c.converge().await;
    for i in 1..=3 {
        assert!(c.lookup(i, FileId::ROOT, "early").is_some(), "n{i}");
        assert!(c.lookup(i, FileId::ROOT, "middle").is_some(), "n{i}");
        assert!(
            c.lookup(i, FileId::ROOT, "late").is_none(),
            "n{i}: written after every durable point"
        );
    }
    assert_eq!(read_all(&c, 3, middle).await, b"middle");
    assert_eq!(read_all(&c, 2, early).await, b"early");
    let _ = late;
    // The stray object is kept, not deleted: /.lost+found/<run>/n2/unknown/.
    let lf = c.lookup(1, FileId::ROOT, ".lost+found").unwrap();
    let runs: Vec<_> = c
        .node(1)
        .vfs
        .readdir(lf, 0, 16)
        .unwrap()
        .into_iter()
        .filter(|(_, e)| e.name != b"." && e.name != b"..")
        .collect();
    assert_eq!(runs.len(), 1, "one fsck run collected something");
    let d = c.lookup(1, runs[0].1.id, "n2").unwrap();
    let d = c.lookup(1, d, "unknown").unwrap();
    let f = c
        .lookup(1, d, &format!("{:016x}.1", stray.file.0))
        .expect("stray quarantined");
    assert_eq!(read_all(&c, 1, f).await, b"only copy");
    // And the new cluster takes writes.
    write_file(&c, 3, "after").await;
}

/// Rewrite a stopped host's Raft state as an older build would have left it
/// (Raft format 1), as if this host now ran an upgraded binary.
fn make_format_1(dir: &std::path::Path) {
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

/// Everyone stops cleanly and comes back on a build with a new Raft
/// format: the cluster re-founds itself with nothing lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn upgrade_of_the_whole_cluster_is_lossless() {
    let mut c = ready(3).await;
    let files: Vec<FileId> = futures_join(&c, &["a", "b", "c", "d"]).await;
    stop_all(&mut c, &[1, 2, 3]).await;
    for i in 1..=3 {
        make_format_1(&c.state_dir(i));
    }
    c.restart_many(&[1, 2, 3]).await;
    assert!(c.node(1).meta.incarnation().is_some());
    c.wait_leader().await;
    c.converge().await;
    for (f, name) in files.iter().zip(["a", "b", "c", "d"]) {
        for i in 1..=3 {
            assert!(c.lookup(i, FileId::ROOT, name).is_some(), "n{i} {name}");
        }
        assert_eq!(read_all(&c, 2, *f).await, name.as_bytes());
    }
    write_file(&c, 2, "after").await;
}

async fn futures_join(c: &TestCluster, names: &[&str]) -> Vec<FileId> {
    let mut out = Vec::new();
    for (i, n) in names.iter().enumerate() {
        out.push(write_file(c, 1 + (i as u64 % 3), n).await);
    }
    out
}

/// One host comes back on the new build while the others are still down:
/// it does not re-found alone. When the others return (already current),
/// it sets its old state aside and joins them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lone_upgraded_host_waits_then_joins() {
    let mut c = ready(3).await;
    let f = write_file(&c, 1, "kept").await;
    stop_all(&mut c, &[1, 2, 3]).await;
    make_format_1(&c.state_dir(3));

    // Alone it cannot reach a majority: it keeps waiting.
    let pending = tokio::time::timeout(Duration::from_secs(3), c.start_detached(3)).await;
    assert!(pending.is_err(), "a minority must not re-found");

    c.restart_many(&[1, 2, 3]).await;
    assert_eq!(c.node(3).meta.incarnation(), c.node(1).meta.incarnation());
    c.converge().await;
    assert!(c.lookup(3, FileId::ROOT, "kept").is_some());
    assert_eq!(read_all(&c, 3, f).await, b"kept");
}

/// A host that was down during a re-found comes back (cleanly) on the old
/// incarnation: it must not mix Raft state with the new group. It sets its
/// state aside, joins afresh and receives the seeded state as a snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn host_absent_during_refound_joins_the_new_incarnation() {
    let mut c = ready(3).await;
    let f = write_file(&c, 1, "before").await;
    c.stop(3).await; // cleanly, and stays away
    c.power_loss(1, None).await;
    c.power_loss(2, None).await;
    c.restart_many(&[1, 2]).await;
    let inc = c.node(1).meta.incarnation();
    assert!(inc.is_some(), "two of three re-founded");
    write_file(&c, 2, "during").await;

    c.restart(3).await;
    assert_eq!(c.node(3).meta.incarnation(), inc);
    c.converge().await;
    assert!(c.lookup(3, FileId::ROOT, "before").is_some());
    assert!(c.lookup(3, FileId::ROOT, "during").is_some());
    assert_eq!(read_all(&c, 3, f).await, b"before");
}

/// Hosts 1 and 2 re-found the cluster while host 3 is off, cleanly stopped
/// with `owned` open for writing.
async fn refounded_without_3() -> (TestCluster, FileId) {
    let mut c = ready(3).await;
    // Host 3 is further applied than the new cluster will be for a while.
    for i in 0..20 {
        write_file(&c, 1, &format!("before{i}")).await;
    }
    let v = c.node(3).vfs.clone();
    let (a, fh, _) = v
        .create(FileId::ROOT, b"owned", 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, b"first".to_vec()).await.unwrap();
    c.converge().await;
    c.stop(3).await;
    c.power_loss(1, None).await;
    c.power_loss(2, None).await;
    c.restart_many(&[1, 2]).await;
    c.wait_leader().await;
    c.eventually("both serve", Duration::from_secs(8), |c| {
        (1..=2).all(|i| c.node(i).data.caught_up())
    })
    .await;
    (c, a.id)
}

/// Host 3 missed a re-found, and the new cluster at its start too. What is
/// written there meanwhile to a file it already owned, which needs no other
/// host, is kept when it ends to join (#1406).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_host_left_behind_keeps_what_was_written_there() {
    let (mut c, f) = refounded_without_3().await;
    stop_all(&mut c, &[1, 2]).await;
    c.restart(3).await;
    let v = c.node(3).vfs.clone();
    let (fh, _) = v.open(f, oflags::WRONLY).await.unwrap();
    v.write(fh, 5, b" second".to_vec()).await.unwrap();
    let left = c.node(3).left_behind();
    c.restart_many(&[1, 2]).await;
    tokio::time::timeout(Duration::from_secs(20), left)
        .await
        .expect("it notices the new cluster");
    drop(v);
    c.stop(3).await;
    c.restart(3).await;
    assert_eq!(c.node(3).meta.incarnation(), c.node(1).meta.incarnation());
    c.eventually("the file is stable", Duration::from_secs(20), |c| {
        c.attr(1, f)
            .is_some_and(|x| x.gen_state == GenState::Stable)
    })
    .await;
    c.converge().await;
    assert_eq!(read_all(&c, 1, f).await, b"first second");
}

/// Until its first election, host 3 asks the leader its saved vote names.
/// Even if that host now leads the new cluster, no lease or session may
/// be obtained there. Discovery must still be able to confirm its leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_host_left_behind_cannot_catch_up_from_another_cluster() {
    let (mut c, _) = refounded_without_3().await;
    for i in 1..=2 {
        c.node(i).rpc.filter().block(NodeId(3));
    }
    (c.tuning.election_min_ms, c.tuning.election_max_ms) = (4_000, 5_000);
    c.restart(3).await;
    assert_ne!(c.node(3).meta.incarnation(), c.node(1).meta.incarnation());
    for i in 1..=2 {
        c.node(i).rpc.filter().unblock_all();
    }

    tokio::time::timeout(Duration::from_secs(20), c.node(3).left_behind())
        .await
        .expect("it notices the new cluster");
    assert!(!c.node(3).data.caught_up());
    assert!(!c.node(3).data.lease_valid());
    assert!(c.node(3).data.session().is_none());
}

/// Host `cut` runs, cut off, while the others lose power and re-found the
/// cluster. What is written there meanwhile to a file it owns is kept when it
/// ends to join them.
async fn cut_off_during_a_refound(leader: bool) {
    let mut c = ready(3).await;
    let leads = c.wait_leader().await;
    let cut = if leader { leads } else { leads % 3 + 1 };
    let others: Vec<u64> = (1..=3).filter(|i| *i != cut).collect();
    let v = c.node(cut).vfs.clone();
    let (a, fh, _) = v
        .create(FileId::ROOT, b"open", 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, b"first".to_vec()).await.unwrap();
    c.converge().await;
    let left = tokio::spawn(c.node(cut).left_behind());
    tokio::time::sleep(Duration::from_secs(3)).await;
    for &i in &others {
        c.node(cut).rpc.filter().block(NodeId(i));
    }
    for &i in &others {
        c.power_loss(i, None).await;
    }
    c.restart_many(&others).await;
    v.write(fh, 5, b" second".to_vec()).await.unwrap();
    assert!(!left.is_finished(), "it cannot know yet");
    let names_itself = c.node(cut).meta.leader() == Some(NodeId(cut));
    assert_eq!(names_itself, leader);
    c.node(cut).rpc.filter().unblock_all();
    tokio::time::timeout(Duration::from_secs(20), left)
        .await
        .expect("it notices the new cluster")
        .unwrap();
    drop(v);
    c.stop(cut).await;
    c.restart(cut).await;
    assert_eq!(
        c.node(cut).meta.incarnation(),
        c.node(others[0]).meta.incarnation()
    );
    c.eventually("the file is stable", Duration::from_secs(20), |c| {
        c.attr(others[0], a.id)
            .is_some_and(|x| x.gen_state == GenState::Stable)
    })
    .await;
    c.converge().await;
    assert_eq!(read_all(&c, others[0], a.id).await, b"first second");
}

/// A host that is cut off and misses a re-found joins once it sees the others
/// again, also as the former leader, which goes on naming itself (#1406).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cut_off_host_is_left_behind() {
    cut_off_during_a_refound(false).await;
    cut_off_during_a_refound(true).await;
}

/// A host with an extra disk is cut off during a re-found, ends by itself and
/// joins (#1406). That disk holds the only copy of a file the new cluster
/// lists, which stays served, and one of a file whose metadata the others
/// lost, which is kept in `/.lost+found` on the same disk (#1412), although
/// the new cluster has given its id to another file. What is left of a
/// listed last copy that got truncated is kept there too (#1418).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_host_left_behind_keeps_the_files_on_its_extra_disk() {
    use nest_store::{ObjectKey, ObjectStore};
    let mut c = ready(3).await;
    let leads = c.wait_leader().await;
    let cut = leads % 3 + 1;
    let others: Vec<u64> = (1..=3).filter(|i| *i != cut).collect();
    c.eventually("the names of the hosts", Duration::from_secs(8), |c| {
        let nodes = c.node(cut).placer.nodes();
        nodes.is_ok_and(|n| n.len() == 3 && n.iter().all(|h| !h.name.starts_with("node")))
    })
    .await;
    let dir = c.state_dir(cut).parent().unwrap().join("extra");
    std::fs::create_dir_all(&dir).unwrap();
    let p = c.node(cut).placer.clone();
    let host = format!("n{cut}");
    let disk = p.add_disk(&host, dir.to_str().unwrap(), None).await;
    let disk = disk.unwrap();
    p.set_new_files(&host, &format!("{host} (D2)"))
        .await
        .unwrap();
    drop(p);
    let stores = |c: &TestCluster, on: u64, f: FileId| -> Vec<StoreId> {
        let r = c.node(on).meta.open_reader().unwrap();
        let copies = nest_meta::query::replicas(&r, f).unwrap();
        copies.iter().map(|r| r.store).collect()
    };
    let listed = write_file(&c, cut, "listed").await;
    let truncated = write_file(&c, cut, "truncated").await;
    c.converge().await;
    assert_eq!(stores(&c, cut, listed), [disk]);
    assert_eq!(stores(&c, cut, truncated), [disk]);
    // What the disks of the others keep of the metadata ends here.
    let mut kept = vec![];
    for &i in &others {
        c.stop(i).await;
        kept.push(c.save_disk(i));
        c.restart(i).await;
        c.eventually("serving again", Duration::from_secs(8), |c| {
            c.node(i).data.caught_up() && c.node(i).data.session().is_some()
        })
        .await;
    }
    let unlisted = write_file(&c, cut, "unlisted").await;
    c.converge().await;
    assert_eq!(stores(&c, cut, unlisted), [disk]);
    for &i in &others {
        c.node(cut).rpc.filter().block(NodeId(i));
    }
    for (&i, kept) in others.iter().zip(&kept) {
        c.power_loss(i, Some(kept)).await;
    }
    c.restart_many(&others).await;
    let one = others[0];
    c.eventually("the others serve", Duration::from_secs(8), |c| {
        others.iter().all(|&i| c.node(i).data.caught_up())
    })
    .await;
    assert!(c.lookup(one, FileId::ROOT, "unlisted").is_none());
    let mut again = None;
    for n in 0..64 {
        let name = format!("later{n}");
        if write_file(&c, one, &name).await == unlisted {
            again = Some(name);
            break;
        }
    }
    let again = again.expect("the new cluster gives the id out again");

    c.node(cut).rpc.filter().unblock_all();
    let ends = c.node(cut).run(std::future::pending());
    let ended = tokio::time::timeout(Duration::from_secs(20), ends).await;
    let why = ended.expect("it notices the new cluster").unwrap_err();
    assert!(why.to_string().contains("re-founded"), "{why:#}");
    c.stop(cut).await;
    let objects = ObjectStore::open(&dir).unwrap();
    let generation = c.attr(one, truncated).unwrap().generation;
    let object = objects.path(ObjectKey::new(truncated, generation));
    assert_eq!(std::fs::read(&object).unwrap(), b"truncated");
    std::fs::write(&object, b"trunc").unwrap();
    c.restart(cut).await;
    c.eventually("the host serves", Duration::from_secs(20), |c| {
        c.node(cut).data.caught_up() && c.node(cut).data.session().is_some()
    })
    .await;
    c.converge().await;
    assert_eq!(
        c.node(cut).meta.incarnation(),
        c.node(one).meta.incarnation()
    );

    let lost = c.lookup(one, FileId::ROOT, ".lost+found").unwrap();
    // Both under their old names, which its old metadata still knows.
    let runs = c.node(one).vfs.readdir(lost, 0, 64).unwrap();
    let kept = |name: &str| {
        let found: Vec<FileId> = runs
            .iter()
            .filter_map(|(_, run)| c.lookup(one, run.id, &host))
            .filter_map(|d| c.lookup(one, d, name))
            .collect();
        assert_eq!(found.len(), 1, "{name} is saved once");
        found[0]
    };
    let (saved, rest) = (kept("unlisted"), kept("truncated"));
    c.node(cut).data.reconcile().await.unwrap();
    assert!(stores(&c, one, truncated).is_empty());
    for f in [listed, saved, rest] {
        assert_eq!(stores(&c, one, f), [disk]);
        let a = c.attr(one, f).unwrap();
        assert!(objects.stat(ObjectKey::new(f, a.generation)).is_ok());
    }
    for i in 1..=3 {
        assert_eq!(read_all(&c, i, listed).await, b"listed", "n{i}");
        assert_eq!(read_all(&c, i, saved).await, b"unlisted", "n{i}");
        assert_eq!(read_all(&c, i, rest).await, b"trunc", "n{i}");
        assert_eq!(read_all(&c, i, unlisted).await, again.as_bytes(), "n{i}");
    }
}

/// A host in its own cluster does not take itself for left behind: alone,
/// while the others start one by one, while it cannot catch up, and through
/// changes of the leader and slow answers (#1406).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_healthy_host_is_not_left_behind() {
    use nest_rpc::service;
    // A re-founded cluster, and one that never was.
    for refounded in [true, false] {
        let mut c = ready(3).await;
        if refounded {
            for i in 1..=3 {
                c.power_loss(i, None).await;
            }
            c.restart_many(&[1, 2, 3]).await;
            c.wait_leader().await;
        }
        assert_eq!(c.node(3).meta.incarnation().is_some(), refounded);
        stop_all(&mut c, &[1, 2, 3]).await;
        c.restart(3).await;
        // As if its lease were never confirmed: it looks all the time.
        let watch = tokio::spawn(nest_testkit::sparknestd::recovery::left_behind(
            c.node_config(3),
            c.node(3).meta.clone(),
            || false,
        ));
        // Alone, then in a majority without host 2.
        tokio::time::sleep(Duration::from_secs(5)).await;
        c.restart(1).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        c.restart(2).await;
        // The leader changes; greetings come at once, late, or too late.
        for ms in [0, 800, 1500] {
            for i in [1, 2] {
                c.stop(i).await;
                tokio::time::sleep(Duration::from_millis(1500)).await;
                c.restart(i).await;
                for id in [1, 2] {
                    let by = Duration::from_millis(ms);
                    let filter = c.node(id).rpc.filter();
                    filter.slow(NodeId(3), service::HELLO, by);
                    filter.slow(NodeId(3), service::META, by);
                }
                c.wait_leader().await;
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        }
        assert!(!watch.is_finished(), "refounded {refounded}: it left");
        watch.abort();
        // One that has caught up stays as well.
        c.heal();
        c.stop(3).await;
        c.restart(3).await;
        let watch = tokio::spawn(c.node(3).left_behind());
        c.eventually("host 3 caught up", Duration::from_secs(20), |c| {
            c.node(3).data.caught_up()
        })
        .await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!watch.is_finished(), "refounded {refounded}: it left");
        watch.abort();
    }
}

/// Host 3 stays off after a power cut on every host while the others re-found
/// the cluster. After a second power cut it takes part, with an applied
/// position from the first cluster that is higher than any in the new one.
/// Its older metadata must not win (#1386).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_host_that_missed_a_refound_does_not_seed_the_next() {
    let mut c = ready(3).await;
    for i in 0..10 {
        write_file(&c, 1, &format!("before{i}")).await;
    }
    // Another election: the first cluster is in a higher term too.
    stop_all(&mut c, &[1, 2, 3]).await;
    c.restart_many(&[1, 2, 3]).await;
    let last = write_file(&c, 1, "last").await;
    c.converge().await;
    for i in 1..=3 {
        c.power_loss(i, None).await;
    }
    c.restart_many(&[1, 2]).await;
    let first = c.node(1).meta.incarnation();
    let new = write_file(&c, 2, "between the power cuts").await;
    c.converge().await;
    for i in 1..=2 {
        c.power_loss(i, None).await;
    }
    c.restart_many(&[1, 2, 3]).await;
    assert_ne!(c.node(1).meta.incarnation(), first, "re-founded again");
    c.wait_leader().await;
    c.converge().await;
    for i in 1..=3 {
        for name in ["before0", "last", "between the power cuts"] {
            assert!(c.lookup(i, FileId::ROOT, name).is_some(), "n{i} {name}");
        }
    }
    assert_eq!(read_all(&c, 3, new).await, b"between the power cuts");
    assert_eq!(read_all(&c, 3, last).await, b"last");
}

/// The leader is cut off and goes on naming itself while the others re-found
/// the cluster and lose power once more. In sight again, it is further
/// applied, but of the first cluster and without a majority: it neither
/// seeds the next one nor stops it (#1386).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_former_leader_does_not_bring_the_first_cluster_back() {
    let mut c = ready(3).await;
    for i in 0..10 {
        write_file(&c, 1, &format!("before{i}")).await;
    }
    c.converge().await;
    let leader = c.wait_leader().await;
    let others: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();
    for &i in &others {
        c.node(leader).rpc.filter().block(NodeId(i));
    }
    for &i in &others {
        c.power_loss(i, None).await;
    }
    c.restart_many(&others).await;
    write_file(&c, others[0], "between the power cuts").await;
    c.eventually("on both", Duration::from_secs(8), |c| {
        c.lookup(others[1], FileId::ROOT, "between the power cuts")
            .is_some()
    })
    .await;
    for &i in &others {
        c.power_loss(i, None).await;
    }
    c.node(leader).rpc.filter().unblock_all();
    assert_eq!(c.node(leader).meta.leader(), Some(NodeId(leader)));
    assert_eq!(c.node(leader).meta.incarnation(), None);
    c.restart_many(&others).await;
    assert_eq!(c.node(leader).meta.leader(), Some(NodeId(leader)));
    // Started again, it joins the cluster that runs.
    c.stop(leader).await;
    c.restart(leader).await;
    c.wait_leader().await;
    c.converge().await;
    for i in 1..=3 {
        for name in ["before0", "between the power cuts"] {
            assert!(c.lookup(i, FileId::ROOT, name).is_some(), "n{i} {name}");
        }
    }
}

/// Metadata of a newer release after a power cut on every host: refused
/// before the recovery touches anything (#1381). The newer release, or this
/// one once the metadata is one it knows, then recovers as usual.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn metadata_of_a_newer_release_is_refused_untouched() {
    let mut c = ready(3).await;
    let f = write_file(&c, 1, "kept").await;
    let schema = |c: &TestCluster, i, v: Option<i64>| -> i64 {
        let db = rusqlite::Connection::open(c.state_dir(i).join("meta.sqlite")).unwrap();
        if let Some(v) = v {
            db.pragma_update(None, "user_version", v).unwrap();
        }
        db.pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap()
    };
    let mut ours = 0;
    let files = |c: &TestCluster, i| {
        let mut l: Vec<_> = std::fs::read_dir(c.state_dir(i))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        l.sort();
        let marker = std::fs::read_to_string(c.state_dir(i).join("run.json")).unwrap();
        (l, marker)
    };
    let mut before = vec![];
    for i in 1..=3 {
        c.power_loss(i, None).await;
        ours = schema(&c, i, None);
        schema(&c, i, Some(99));
        before.push(files(&c, i));
    }
    for i in 1..=3 {
        let e = tokio::time::timeout(Duration::from_secs(5), c.try_restart(i))
            .await
            .expect("refused at once")
            .unwrap_err();
        assert!(format!("{e:#}").contains("metadata schema 99"), "{e:#}");
        assert_eq!(files(&c, i), before[i as usize - 1], "n{i}");
    }
    for i in 1..=3 {
        schema(&c, i, Some(ours));
    }
    c.restart_many(&[1, 2, 3]).await;
    assert!(c.node(1).prior.dirty());
    c.wait_leader().await;
    c.converge().await;
    assert_eq!(read_all(&c, 3, f).await, b"kept");
}

/// A learner never calls an election. Its saved leader can be the current
/// leader after a full outage, but in a different incarnation.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_offgrid_host_cannot_renew_across_a_refound() {
    let mut c = ready(3).await;
    c.add_offgrid(4).await;
    c.eventually("off-grid lease", Duration::from_secs(10), |c| {
        c.node(4).data.lease_valid()
    })
    .await;
    for i in 1..=3 {
        c.node(4).rpc.filter().block(NodeId(i));
    }
    for i in 1..=3 {
        c.power_loss(i, None).await;
    }
    c.restart_many(&[1, 2, 3]).await;
    let leader = c.wait_leader().await;
    c.eventually("old lease expired", Duration::from_secs(10), |c| {
        !c.node(4).data.lease_valid()
    })
    .await;
    assert_ne!(
        c.node(4).meta.incarnation(),
        c.node(leader).meta.incarnation()
    );
    c.node(4).rpc.filter().unblock_all();
    let rpc = &c.node(4).rpc;
    let t = Duration::from_secs(3);
    // Even an unchecked legacy discovery call is refused by the receiver.
    assert!(!nest_raft::node::leads(rpc, NodeId(leader), t).await);
    let read = rpc
        .call(
            NodeId(leader),
            nest_rpc::service::META,
            nest_raft::node::read_index_probe(),
            t,
        )
        .await;
    assert!(
        matches!(read, Err(nest_rpc::RpcError::Refused(_, ref e)) if e.contains("different cluster incarnation")),
        "{read:?}"
    );
    tokio::time::timeout(Duration::from_secs(12), c.node(4).left_behind())
        .await
        .expect("learner notices the re-found");
    assert!(!c.node(4).data.lease_valid());
}

/// Full power cut with off-grid learners (both dial-in NAT and LAN-addressed,
/// both listed and unlisted in fabric configs): the re-found reinstates them
/// automatically without `nest cluster add`, keeping their files and saving
/// unlisted objects to `/.lost+found` (#1422).
async fn outage_with_offgrid(list_in_configs: bool) {
    let mut c = ready(3).await;
    c.set_list_offgrid(list_in_configs);
    c.add_offgrid(4).await;
    c.add_offgrid_at(5).await;
    c.eventually("off-grid hosts serving", Duration::from_secs(10), |c| {
        [4, 5]
            .iter()
            .all(|&i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    let mut files = Vec::new();
    for i in 1..=5 {
        files.push((format!("on{i}"), write_file(&c, i, &format!("on{i}")).await));
    }
    c.converge().await;

    for i in 1..=5 {
        c.power_loss(i, None).await;
    }
    let stray = nest_store::ObjectKey::new(FileId(7_000_004), Generation(1));
    let store4 = nest_store::ObjectStore::open(&c.state_dir(4)).unwrap();
    std::fs::create_dir_all(store4.path(stray).parent().unwrap()).unwrap();
    std::fs::write(store4.path(stray), b"stray on offgrid").unwrap();

    tokio::time::timeout(Duration::from_secs(30), c.restart_many(&[1, 2, 3, 4, 5]))
        .await
        .expect("off-grid learners should rejoin after re-found without `nest cluster add`");
    let inc = c.node(1).meta.incarnation();
    assert!(inc.is_some(), "a new incarnation was founded");
    c.eventually("all five serve", Duration::from_secs(20), |c| {
        (1..=5).all(|i| {
            c.node(i).data.caught_up()
                && c.node(i).data.lease_valid()
                && c.node(i).data.session().is_some()
        })
    })
    .await;
    c.converge().await;

    for i in 1..=5 {
        assert_eq!(c.node(i).meta.incarnation(), inc, "n{i}");
    }
    let membership = c.node(1).placer.membership().unwrap();
    let nodes = membership["nodes"].as_array().unwrap();
    let node4 = nodes.iter().find(|n| n["id"] == 4).expect("n4 listed");
    let node5 = nodes.iter().find(|n| n["id"] == 5).expect("n5 listed");
    assert_eq!(node4["voter"], false);
    assert_eq!(node4["addr"], "");
    assert_eq!(node5["voter"], false);
    assert_eq!(node5["addr"], c.fabric_addr(5).to_string());

    // Wait for `peers::plan` to reconnect TCP lanes from NAT n4 to LAN n5.
    c.eventually("off-grid lanes reconnected", Duration::from_secs(10), |c| {
        c.node(4).vfs.lanes().unwrap().connected(NodeId(5)) >= 1
            && c.node(5).vfs.lanes().unwrap().connected(NodeId(4)) >= 1
    })
    .await;

    for (name, id) in &files {
        for i in 1..=5 {
            assert_eq!(read_all(&c, i, *id).await, name.as_bytes(), "n{i} {name}");
        }
    }
    // Stray object on the off-grid host is quarantined, not deleted.
    let lf = c.lookup(1, FileId::ROOT, ".lost+found").unwrap();
    let runs: Vec<_> = c
        .node(1)
        .vfs
        .readdir(lf, 0, 16)
        .unwrap()
        .into_iter()
        .filter(|(_, e)| e.name != b"." && e.name != b"..")
        .collect();
    let mut found_stray = 0;
    for (_, run) in &runs {
        let Some(d) = c
            .lookup(1, run.id, "n4")
            .and_then(|d| c.lookup(1, d, "unknown"))
        else {
            continue;
        };
        if let Some(f) = c.lookup(1, d, &format!("{:016x}.1", stray.file.0)) {
            assert_eq!(read_all(&c, 1, f).await, b"stray on offgrid");
            found_stray += 1;
        }
    }
    assert_eq!(found_stray, 1, "off-grid stray object quarantined");

    // Both off-grid hosts can write after recovery.
    let w4 = write_file(&c, 4, "after4").await;
    let w5 = write_file(&c, 5, "after5").await;
    c.converge().await;
    assert_eq!(read_all(&c, 2, w4).await, b"after4");
    assert_eq!(read_all(&c, 3, w5).await, b"after5");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn full_outage_reinstates_offgrid_learners_without_cluster_add() {
    outage_with_offgrid(false).await;
    outage_with_offgrid(true).await;
}

/// An off-grid host removed with `nest cluster remove` must stay outside:
/// on restart, after a re-found (even when listed in every config), and
/// after a second re-found following a re-found that had carried it (#1422).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn removed_offgrid_host_does_not_return_after_restart_or_refound() {
    let mut c = ready(3).await;
    c.set_list_offgrid(true);
    c.add_offgrid(4).await;
    c.add_offgrid_at(5).await;
    c.eventually("off-grid hosts serving", Duration::from_secs(10), |c| {
        [4, 5]
            .iter()
            .all(|&i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.converge().await;

    // Remove n4 while n4 is stopped: its local disk still thinks it belongs.
    c.stop(4).await;
    let leader = c.wait_leader().await;
    c.node(leader).meta.remove_node(NodeId(4)).await.unwrap();
    c.converge().await;

    // Restarting n4 before any outage does not let it catch up or join.
    let detached = tokio::time::timeout(Duration::from_secs(3), c.start_detached(4)).await;
    if let Ok(n) = detached {
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(!n.data.caught_up(), "removed host caught up on restart");
        assert!(!n.data.lease_valid(), "removed host obtained a lease");
        n.shutdown().await;
    }

    // Power cut #1: n5 is still a member and comes back; removed n4 stays out.
    for i in [1, 2, 3, 5] {
        c.power_loss(i, None).await;
    }
    tokio::time::timeout(Duration::from_secs(30), c.restart_many(&[1, 2, 3, 5]))
        .await
        .expect("retained learner n5 should rejoin after re-found #1");
    c.eventually("n5 returns after refound 1", Duration::from_secs(20), |c| {
        [1, 2, 3, 5]
            .iter()
            .all(|&i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    let member_ids = |c: &TestCluster| -> Vec<u64> {
        let mut ids: Vec<u64> = c
            .node(1)
            .meta
            .metrics()
            .membership_config
            .nodes()
            .map(|(id, _)| *id)
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(member_ids(&c), [1, 2, 3, 5]);
    // Starting removed n4 after the re-found must stay stuck outside membership.
    let rejoin4 = tokio::time::timeout(Duration::from_secs(4), c.start_detached(4)).await;
    assert!(
        rejoin4.is_err(),
        "removed n4 must not finish recovery or rejoin after a re-found"
    );
    assert_eq!(member_ids(&c), [1, 2, 3, 5]);

    // Remove n5 AFTER refound #1 (so refound_learners from #1 still sits in
    // sm_state), then trigger power cut #2: n5 must not be resurrected.
    c.stop(5).await;
    let leader = c.wait_leader().await;
    c.node(leader).meta.remove_node(NodeId(5)).await.unwrap();
    c.converge().await;
    for i in 1..=3 {
        c.power_loss(i, None).await;
    }
    c.restart_many(&[1, 2, 3]).await;
    c.eventually(
        "voters serve after refound 2",
        Duration::from_secs(20),
        |c| (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some()),
    )
    .await;
    assert_eq!(member_ids(&c), [1, 2, 3]);
    let rejoin5 = tokio::time::timeout(Duration::from_secs(4), c.start_detached(5)).await;
    assert!(
        rejoin5.is_err(),
        "n5 removed after refound #1 must not return after refound #2"
    );
    assert_eq!(member_ids(&c), [1, 2, 3]);
}

/// An off-grid host powered off before a power cut stays away while the
/// fabric re-founds and writes new metadata, then boots "days later": it
/// rejoins automatically as a learner, keeps its files intact, quarantines
/// any unlisted object, and does not overwrite newer cluster metadata (#1422).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn offgrid_host_offline_during_refound_rejoins_later() {
    let mut c = ready(3).await;
    c.add_offgrid(4).await;
    c.add_offgrid_at(5).await;
    c.eventually("off-grid hosts serving", Duration::from_secs(10), |c| {
        [4, 5]
            .iter()
            .all(|&i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    let on4 = write_file(&c, 4, "on4").await;
    let on5 = write_file(&c, 5, "on5").await;
    c.converge().await;

    // Both off-grid hosts are completely off during the outage and re-found.
    c.stop(4).await;
    c.stop(5).await;
    let stray = nest_store::ObjectKey::new(FileId(7_000_044), Generation(1));
    let store4 = nest_store::ObjectStore::open(&c.state_dir(4)).unwrap();
    std::fs::create_dir_all(store4.path(stray).parent().unwrap()).unwrap();
    std::fs::write(store4.path(stray), b"offline stray").unwrap();

    for i in 1..=3 {
        c.power_loss(i, None).await;
    }
    c.restart_many(&[1, 2, 3]).await;
    c.eventually(
        "fabric re-founded without off-grid",
        Duration::from_secs(20),
        |c| (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some()),
    )
    .await;
    let inc = c.node(1).meta.incarnation();
    assert!(inc.is_some());

    // The cluster runs and advances well past the old state while 4 and 5 are off.
    let mut later = Vec::new();
    for i in 0..15 {
        let name = format!("later{i}");
        later.push((name.clone(), write_file(&c, 1, &name).await));
    }
    c.converge().await;

    // Days later, 4 (NAT) and 5 (LAN) start up.
    tokio::time::timeout(Duration::from_secs(30), c.restart(4))
        .await
        .expect("offline NAT learner n4 should rejoin automatically");
    tokio::time::timeout(Duration::from_secs(30), c.restart(5))
        .await
        .expect("offline LAN learner n5 should rejoin automatically");
    c.eventually(
        "late off-grid hosts serving",
        Duration::from_secs(20),
        |c| {
            [4, 5].iter().all(|&i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        },
    )
    .await;
    c.converge().await;

    for i in [4, 5] {
        assert_eq!(c.node(i).meta.incarnation(), inc, "n{i}");
    }
    assert_eq!(read_all(&c, 1, on4).await, b"on4");
    assert_eq!(read_all(&c, 4, on4).await, b"on4");
    assert_eq!(read_all(&c, 2, on5).await, b"on5");
    assert_eq!(read_all(&c, 5, on5).await, b"on5");
    for (name, id) in &later {
        assert_eq!(read_all(&c, 4, *id).await, name.as_bytes(), "n4 {name}");
        assert_eq!(read_all(&c, 5, *id).await, name.as_bytes(), "n5 {name}");
    }
    let lf = c.lookup(1, FileId::ROOT, ".lost+found").unwrap();
    let runs = c.node(1).vfs.readdir(lf, 0, 16).unwrap();
    assert!(
        runs.iter().any(|(_, run)| {
            c.lookup(1, run.id, "n4")
                .and_then(|d| c.lookup(1, d, "unknown"))
                .and_then(|d| c.lookup(1, d, &format!("{:016x}.1", stray.file.0)))
                .is_some()
        }),
        "offline stray object quarantined"
    );
    let after = write_file(&c, 4, "back-days-later").await;
    c.converge().await;
    assert_eq!(read_all(&c, 3, after).await, b"back-days-later");
}

/// An off-grid host stays running while the fabric loses power and re-founds
/// (ADR-114 + ADR-116 + #1422): it cannot renew its old lease, notices the
/// new incarnation and exits; restarted, it rejoins automatically as a learner.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn offgrid_host_running_across_refound_ends_and_rejoins() {
    let mut c = ready(3).await;
    c.add_offgrid(4).await;
    c.eventually("n4 serving", Duration::from_secs(10), |c| {
        c.node(4).data.caught_up() && c.node(4).data.lease_valid()
    })
    .await;
    let on4 = write_file(&c, 4, "on4").await;
    c.converge().await;

    for i in 1..=3 {
        c.node(4).rpc.filter().block(NodeId(i));
    }
    for i in 1..=3 {
        c.power_loss(i, None).await;
    }
    c.restart_many(&[1, 2, 3]).await;
    c.wait_leader().await;
    c.eventually("n4 lease expired", Duration::from_secs(10), |c| {
        !c.node(4).data.lease_valid()
    })
    .await;

    c.node(4).rpc.filter().unblock_all();
    let err = tokio::time::timeout(
        Duration::from_secs(15),
        c.node(4).run(std::future::pending()),
    )
    .await
    .expect("n4 notices the re-found")
    .unwrap_err();
    assert!(err.to_string().contains("re-founded"), "{err:#}");
    assert!(!c.node(4).data.lease_valid());

    c.stop(4).await;
    tokio::time::timeout(Duration::from_secs(30), c.restart(4))
        .await
        .expect("running off-grid learner n4 should rejoin after restart");
    c.eventually(
        "n4 serving in new incarnation",
        Duration::from_secs(20),
        |c| {
            c.node(4).data.caught_up()
                && c.node(4).data.lease_valid()
                && c.node(4).data.session().is_some()
        },
    )
    .await;
    assert_eq!(c.node(4).meta.incarnation(), c.node(1).meta.incarnation());
    assert_eq!(read_all(&c, 2, on4).await, b"on4");
}

/// A dial-in NAT learner (`BasicNode.addr == ""`) whose unreachable address is
/// still listed in fabric configs (`voter = false`) connects inbound before the
/// fabric hosts' membership watcher runs `forget_peer(4)`. Using
/// `start_detached(4)` leaves the listed port closed so fabric voters can never
/// dial out to 4 (as behind real NAT). Without inbound connection adoption in
/// `nest-rpc`, replication to 4 stalls permanently with `UnknownPeer(4)` (#1422).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn listed_dial_in_nat_offgrid_survives_refound_and_leader_change() {
    let mut c = ready(3).await;
    c.set_list_offgrid(true);
    c.add_offgrid(4).await;
    c.eventually("n4 serving", Duration::from_secs(10), |c| {
        c.node(4).data.caught_up() && c.node(4).data.session().is_some()
    })
    .await;
    let on4 = write_file(&c, 4, "nat-on4").await;
    c.converge().await;

    for i in 1..=4 {
        c.power_loss(i, None).await;
    }
    // Start 4 on a fresh ephemeral port while 1..=3 still list 4's old (now
    // closed) port in node.toml: 1..=3 cannot dial 4, so 4 is reachable only
    // over the inbound connections it opens before `forget_peer(4)` runs.
    let n4_fut = c.start_detached(4);
    let ((), n4) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(c.restart_many(&[1, 2, 3]), n4_fut)
    })
    .await
    .expect("listed dial-in NAT learner should rejoin via adopted inbound connection");
    c.eventually("fabric voters serving", Duration::from_secs(15), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !(n4.data.caught_up() && n4.data.session().is_some()) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "listed NAT learner n4 failed to catch up after re-found"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Force leadership onto a different voter; it must also adopt n4's live
    // inbound connection to replicate new writes.
    let old_leader = c.wait_leader().await;
    c.stop(old_leader).await;
    let new_leader = c.wait_leader().await;
    assert_ne!(new_leader, old_leader);
    let after = write_file(&c, new_leader, "after-handoff").await;
    let target = c.node(new_leader).meta.applied_index();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while n4.meta.applied_index() < target {
        assert!(
            tokio::time::Instant::now() < deadline,
            "listed NAT learner n4 failed to replicate after leader handoff ({} < {target})",
            n4.meta.applied_index()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (fh, _) = n4.vfs.open(after, 0).await.unwrap();
    let got = n4.vfs.read(fh, 0, 1 << 16).await.unwrap();
    n4.vfs.release(fh, None).await;
    assert_eq!(got, b"after-handoff");
    assert_eq!(read_all(&c, new_leader, on4).await, b"nat-on4");
    n4.shutdown().await;
}
