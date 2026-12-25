//! A copy put in place is listed by a metadata commit whose answer may be
//! lost, and the copying may be abandoned at any point: a listed copy
//! always has its object, and nothing abandoned stays or blocks the next
//! try (ADR-103).

use nest_data::vfs::oflags;
use nest_rpc::service;
use nest_store::ObjectKey;
use nest_testkit::TestCluster;
use nest_types::*;
use std::sync::Arc;
use std::time::Duration;

/// Three voters and an off-grid node 4 with a second disk: copies from
/// its own store to that disk need no other host, only the commit does.
async fn with_disk() -> (TestCluster, StoreId) {
    let mut c = TestCluster::start(3).await;
    c.add_offgrid(4).await;
    c.eventually("serving", Duration::from_secs(10), |c| {
        (1..=4).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.eventually("names", Duration::from_secs(10), |c| {
        [1, 4].iter().all(|i| {
            c.node(*i)
                .placer
                .nodes()
                .is_ok_and(|h| h.iter().all(|h| !h.name.starts_with("node")))
        })
    })
    .await;
    let dir = c.state_dir(1).parent().unwrap().join("n4-disk");
    std::fs::create_dir_all(&dir).unwrap();
    // The host prepares the disk once it has seen it registered.
    let p = c.node(4).placer.clone();
    let disk = p.add_disk("n4", dir.to_str().unwrap(), None).await.unwrap();
    // What the tests write goes into its own store, never the disk.
    p.set_new_files("n4", "n4").await.unwrap();
    c.converge().await;
    (c, disk)
}

async fn file(c: &TestCluster, on: u64, name: &str, len: usize) -> FileId {
    let v = &c.node(on).vfs;
    let (a, fh, _) = v
        .create(FileId::ROOT, name.as_bytes(), 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, vec![5u8; len]).await.unwrap();
    v.release(fh, None).await;
    c.eventually("stable", Duration::from_secs(10), |c| {
        c.running().iter().all(|i| {
            c.attr(*i, a.id)
                .is_some_and(|x| x.gen_state == GenState::Stable)
        })
    })
    .await;
    a.id
}

fn listed(c: &TestCluster, f: FileId, on: StoreId) -> bool {
    let r = c.node(1).meta.open_reader().unwrap();
    let g = c.attr(1, f).unwrap().generation;
    nest_meta::query::has_live_replica(&r, f, g, on).unwrap()
}

fn object(c: &TestCluster, node: u64, f: FileId, store: StoreId) -> bool {
    let g = c.attr(node, f).unwrap().generation;
    let st = c.node(node).data.store_for(store).unwrap();
    st.exists(ObjectKey::new(f, g))
}

/// One file by itself and one in a group of its own.
async fn copy_both(
    c: &TestCluster,
    node: u64,
    f: [FileId; 2],
    size: u64,
    to: StoreId,
) -> [NestResult<u64>; 2] {
    let v = &c.node(node).vfs;
    let group = vec![(f[1], size, Arc::default())];
    let (one, mut many) = tokio::join!(
        v.replicate_into(f[0], to),
        v.replicate_together(group, to, 4, || false)
    );
    [one, many.remove(0).unwrap()]
}

/// The commit arrives, its answer and everything after it do not.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lost_answer_keeps_the_copies_the_commit_listed() {
    let (c, disk) = with_disk().await;
    let f = [
        file(&c, 4, "one", 4096).await,
        file(&c, 4, "two", 4096).await,
    ];
    for i in 1..=3 {
        c.node(4).rpc.filter().mute(NodeId(i));
        c.node(4).rpc.filter().mute_lan(NodeId(i));
    }
    let r = copy_both(&c, 4, f, 4096, disk).await;
    assert!(r.iter().all(|r| r.is_err()), "{r:?}");
    for f in f {
        assert!(listed(&c, f, disk), "the commit did arrive");
        assert!(object(&c, 4, f, disk), "a listed copy lost its object");
    }
    c.heal();
    c.converge().await;
    // And from now on it is a copy like any other.
    for f in f {
        let v = &c.node(4).vfs;
        assert!(v.evict_from(f, disk).await.unwrap());
        c.eventually("removed", Duration::from_secs(5), |c| {
            !object(c, 4, f, disk)
        })
        .await;
    }
    let r = copy_both(&c, 4, f, 4096, disk).await;
    assert_eq!(r, [Ok(4096), Ok(4096)]);
    for f in f {
        assert!(listed(&c, f, disk) && object(&c, 4, f, disk));
    }
}

/// No answer, and a look at the metadata finds nothing: the commit may
/// come after that look.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_commit_after_a_look_that_found_nothing_finds_its_copies() {
    let (c, disk) = with_disk().await;
    let late = [
        file(&c, 4, "one", 4096).await,
        file(&c, 4, "two", 4096).await,
    ];
    let never = [
        file(&c, 4, "three", 4096).await,
        file(&c, 4, "four", 4096).await,
    ];
    c.partition(&[4], &[1, 2, 3]);
    let (a, b) = tokio::join!(
        copy_both(&c, 4, late, 4096, disk),
        copy_both(&c, 4, never, 4096, disk)
    );
    assert!(a.iter().chain(&b).all(|r| r.is_err()), "{a:?} {b:?}");
    c.heal();
    c.eventually("n4 back", Duration::from_secs(10), |c| {
        c.node(4).data.lease_valid()
    })
    .await;
    c.converge().await;
    let ino = |f: FileId| {
        use std::os::unix::fs::MetadataExt;
        let g = c.attr(4, f).unwrap().generation;
        let st = c.node(4).data.store_for(disk).unwrap();
        let file = st.open_read(ObjectKey::new(f, g)).unwrap();
        file.metadata().unwrap().ino()
    };
    for f in late.iter().chain(&never) {
        assert!(!listed(&c, *f, disk));
        assert!(object(&c, 4, *f, disk), "deleted without a refusal");
    }
    // The commit comes now.
    let cmds = late
        .iter()
        .map(|f| nest_meta::Command::PublishReplica {
            file: *f,
            generation: c.attr(1, *f).unwrap().generation,
            store: disk,
        })
        .collect();
    let late_commit = nest_meta::Command::Batch(cmds);
    c.node(1).meta.propose(late_commit).await.unwrap();
    c.converge().await;
    for f in late {
        assert!(listed(&c, f, disk) && object(&c, 4, f, disk));
        let live = c.node(4).data.id().live_store();
        assert!(c.node(4).vfs.evict_from(f, live).await.unwrap());
        let (fh, _) = c.node(4).vfs.open(f, 0).await.unwrap();
        let b = c.node(4).vfs.read(fh, 0, 8192).await.unwrap();
        assert_eq!(b, vec![5u8; 4096]);
        c.node(4).vfs.release(fh, None).await;
    }
    // Or it never does: the next try publishes the object already there.
    let before = never.map(ino);
    let r = copy_both(&c, 4, never, 4096, disk).await;
    assert_eq!(r, [Ok(4096), Ok(4096)]);
    assert_eq!(never.map(ino), before, "copied a second time");
    assert!(never.iter().all(|f| listed(&c, *f, disk)));
}

/// What is never listed goes when the host starts, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_unanswered_copy_nothing_lists_goes_at_the_next_start() {
    let mut c = TestCluster::start(3).await;
    c.eventually("serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    let leader = c.wait_leader().await;
    let n = leader % 3 + 1;
    let f = file(&c, leader, "one", 4096).await;
    // The commit is not taken: the leader answers this host's metadata
    // requests too late. The data still comes.
    c.node(leader)
        .rpc
        .filter()
        .slow(NodeId(n), service::META, Duration::from_secs(60));
    let live = NodeId(n).live_store();
    assert!(c.node(n).vfs.replicate_into(f, live).await.is_err());
    assert!(object(&c, n, f, live) && !listed(&c, f, live));
    c.stop(n).await;
    c.heal();
    c.restart(n).await;
    c.eventually("swept", Duration::from_secs(10), |c| {
        c.node(n).data.caught_up() && !object(c, n, f, live)
    })
    .await;
    assert!(c.node(n).vfs.replicate_into(f, live).await.is_ok());
    assert!(object(&c, n, f, live) && listed(&c, f, live));
}

/// The file is rewritten while the commit is on its way: a clear refusal,
/// and the copy of the old content goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_refused_copy_is_deleted() {
    let (c, disk) = with_disk().await;
    let f = [
        file(&c, 4, "one", 4096).await,
        file(&c, 4, "two", 4096).await,
    ];
    let old = f.map(|f| ObjectKey::new(f, c.attr(4, f).unwrap().generation));
    let st = c.node(4).data.store_for(disk).unwrap();
    for i in 1..=3 {
        let by = Duration::from_secs(2);
        c.node(i).rpc.filter().slow(NodeId(4), service::META, by);
    }
    let rewrite = async {
        c.eventually("copied", Duration::from_secs(2), |_| {
            old.iter().all(|k| st.exists(*k))
        })
        .await;
        for f in f {
            let v = &c.node(1).vfs;
            let (fh, _) = v.open(f, oflags::WRONLY).await.unwrap();
            v.write(fh, 0, b"new".to_vec()).await.unwrap();
            v.release(fh, None).await;
        }
    };
    let (r, ()) = tokio::join!(copy_both(&c, 4, f, 4096, disk), rewrite);
    assert_eq!(r, [Err(NestError::Stale), Err(NestError::Stale)]);
    assert!(old.iter().all(|k| !st.exists(*k)));
}

/// A group dropped at any point, while copying, renaming or committing:
/// no object is left that nothing lists, no listed copy lacks its object,
/// and the files can be copied again at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_dropped_group_leaves_nothing_and_blocks_nothing() {
    let (c, disk) = with_disk().await;
    let mut files = Vec::new();
    for i in 0..24 {
        files.push(file(&c, 4, &format!("f{i}"), 4096).await);
    }
    let v = &c.node(4).vfs;
    let group = || {
        let g = files.iter().map(|f| (*f, 4096, Arc::default()));
        v.replicate_together(g.collect(), disk, 4, || false)
    };
    let st = c.node(4).data.store_for(disk).unwrap();
    let (mut dropped, mut done) = (0, 0);
    for i in 0..120 {
        match tokio::time::timeout(Duration::from_micros(300 * i), group()).await {
            Err(_) => dropped += 1,
            Ok(_) => done += 1,
        }
        // Finished by a thread already at it, or committed after all.
        tokio::time::sleep(Duration::from_millis(30)).await;
        c.converge().await;
        for f in &files {
            if listed(&c, *f, disk) {
                assert!(object(&c, 4, *f, disk), "listed without its object");
                v.evict_from(*f, disk).await.unwrap();
            }
        }
        c.eventually("evicted", Duration::from_secs(5), |c| {
            files.iter().all(|f| !listed(c, *f, disk))
        })
        .await;
    }
    assert!(dropped > 10, "{dropped} dropped, {done} done");
    let r = tokio::time::timeout(Duration::from_secs(20), group())
        .await
        .expect("a claim was left behind");
    assert!(r.iter().all(|r| *r == Some(Ok(4096))), "{r:?}");
    assert_eq!(st.scan().unwrap().len(), files.len());
    assert!(files.iter().all(|f| object(&c, 4, *f, disk)));
}
