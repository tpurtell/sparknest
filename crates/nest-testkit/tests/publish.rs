//! A copy put in place is listed by a metadata commit whose answer may be
//! lost, and the copying may be abandoned at any point: a listed copy
//! always has its object, and nothing abandoned stays or blocks the next
//! try (ADR-103).

use nest_data::fsck::{Action, FsckOptions, Issue, Orphans};
use nest_data::vfs::oflags;
use nest_place::import::{Entry, import_entries};
use nest_rpc::service;
use nest_store::ObjectKey;
use nest_testkit::TestCluster;
use nest_types::*;
use std::sync::Arc;
use std::time::Duration;

/// Every host is known by its name everywhere.
async fn names(c: &TestCluster) {
    c.eventually("names", Duration::from_secs(10), |c| {
        c.running().iter().all(|i| {
            c.node(*i)
                .placer
                .nodes()
                .is_ok_and(|h| h.iter().all(|h| !h.name.starts_with("node")))
        })
    })
    .await;
}

/// Three voters and an off-grid node 4 with a second disk: copies from
/// its own store to that disk need no other host, only the commit does.
async fn with_disk() -> (TestCluster, StoreId) {
    let mut c = TestCluster::start(3).await;
    c.add_offgrid(4).await;
    c.eventually("serving", Duration::from_secs(10), |c| {
        (1..=4).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    names(&c).await;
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
    // An eviction asks n4's other copy, and a group is tried only once:
    // both not before n4 may serve again.
    c.eventually("n4 back", Duration::from_secs(10), |c| {
        c.node(4).data.lease_valid()
    })
    .await;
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
    c.eventually("caught up", Duration::from_secs(10), |c| {
        c.node(n).data.caught_up()
    })
    .await;
    // Startup scan routes unlisted deletes through checkpoint-gated held
    // deletes (#1603 R2); once voter metadata is durable, the sweep completes.
    c.node(leader).vfs.sync_metadata().await.unwrap();
    c.eventually("swept", Duration::from_secs(10), |c| !object(c, n, f, live))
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
    // Hold node 4's metadata requests only until both generations change.
    // A fixed delay also stalls its lease renewals and can outlast the
    // deadline for a definite answer to the commit.
    let (resume, paused) = tokio::sync::watch::channel(());
    for i in 1..=3 {
        let paused = paused.clone();
        let prior = Arc::new(std::sync::Mutex::new(None::<Arc<dyn nest_rpc::Handler>>));
        let mut slot = prior.lock().unwrap();
        let inner = prior.clone();
        let wrapped = Arc::new(move |peer, body| {
            let next = inner.lock().unwrap().as_ref().unwrap().clone();
            let mut paused = paused.clone();
            Box::pin(async move {
                if peer == NodeId(4) {
                    let _ = paused.changed().await;
                }
                next.call(peer, body).await
            }) as futures::future::BoxFuture<'static, Result<bytes::Bytes, String>>
        });
        *slot = c.node(i).rpc.register(service::META, wrapped);
    }
    let rewrite = async {
        c.eventually("copied", Duration::from_secs(2), |_| {
            old.iter().all(|k| st.exists(*k))
        })
        .await;
        for f in f {
            let v = &c.node(1).vfs;
            // Truncate so node 1 takes ownership locally. A partial write
            // would need the sole holder (node 4) while its RPCs are held.
            let (fh, _) = v.open(f, oflags::WRONLY | oflags::TRUNC).await.unwrap();
            v.write(fh, 0, b"new".to_vec()).await.unwrap();
            v.release(fh, None).await;
        }
        drop(resume);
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

/// The next copy put in place in `st` stops between its rename and its
/// sync, until told to go on.
#[cfg(debug_assertions)]
fn pause(
    st: &nest_store::ObjectStore,
) -> (tokio::sync::oneshot::Receiver<()>, impl FnOnce() + use<>) {
    let (there, reached) = tokio::sync::oneshot::channel();
    let (go, wait) = std::sync::mpsc::channel::<()>();
    *st.after_rename.0.lock().unwrap() = Some(Box::new(move || {
        let _ = there.send(());
        let _ = wait.recv();
    }));
    (reached, move || go.send(()).unwrap())
}

/// `f` is a copy in `store` with its bytes in place, as read there.
fn intact(c: &TestCluster, node: u64, f: FileId, store: StoreId, content: &[u8]) {
    assert!(listed(c, f, store), "not listed");
    let g = c.attr(node, f).unwrap().generation;
    let st = c.node(node).data.store_for(store).unwrap();
    let there = std::fs::read(st.path(ObjectKey::new(f, g)));
    assert!(
        there.is_ok_and(|b| b == content),
        "listed without its bytes"
    );
}

fn fsck(orphans: Orphans) -> FsckOptions {
    FsckOptions {
        repair: true,
        orphans,
        deep: false,
        recheck: false,
        settle_owned: false,
        min_age: Duration::ZERO,
        host: "n4".into(),
        stamp: "run".into(),
    }
}

/// A sealed import of `src` as `/name`: into `archive`, or this host's own
/// stores.
async fn import(
    c: &TestCluster,
    node: u64,
    src: &std::path::Path,
    name: &str,
    archive: Option<&str>,
) -> nest_place::import::ImportProgress {
    let a = archive.map(|a| c.node(node).placer.archive_here(a).unwrap());
    let e = Entry {
        src: src.to_path_buf(),
        dst: format!("/{name}"),
        seal: true,
    };
    let p = Arc::default();
    let r = import_entries(&c.node(node).vfs, vec![e], false, false, a.as_ref(), &p).await;
    let mut p = p.lock().clone();
    p.errors.extend(r.err().map(|e| e.to_string()));
    p
}

async fn archive(c: &TestCluster, gateways: &[&str]) -> (StoreId, std::path::PathBuf) {
    let dir = c.state_dir(1).parent().unwrap().join("nas");
    std::fs::create_dir_all(&dir).unwrap();
    let gws: Vec<String> = gateways.iter().map(|g| g.to_string()).collect();
    let p = &c.node(1).placer;
    // A gateway that has not seen the store registered yet refuses; the
    // same store can be added again.
    for _ in 0..50 {
        let r = p.add_store("nas", dir.to_str().unwrap(), &gws).await;
        if r.unwrap().iter().all(|(_, r)| r.is_ok()) {
            break;
        }
        c.converge().await;
    }
    c.converge().await;
    let rows = c.node(1).data.with_reader(nest_meta::query::stores);
    let id = rows.unwrap().into_iter().find(|r| r.name == "nas").unwrap();
    (id.id, dir)
}

/// A group is given up while a thread is putting its copy in place, and an
/// adoption of the same file comes beside it: the thread ends its work
/// first, and takes away only what it brought.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_abandoned_copy_never_takes_an_adopted_one_along() {
    let (c, _) = with_disk().await;
    let f = file(&c, 1, "one", 4096).await;
    let live = NodeId(4).live_store();
    let src = c.state_dir(1).parent().unwrap().join("one");
    std::fs::write(&src, vec![5u8; 4096]).unwrap();
    let (reached, go) = pause(c.node(4).data.store());
    let v = c.node(4).vfs.clone();
    let group = tokio::spawn(async move {
        v.replicate_together(vec![(f, 4096, Arc::default())], live, 4, || false)
            .await
    });
    reached.await.unwrap();
    group.abort();
    assert!(group.await.unwrap_err().is_cancelled());
    let adopt = c.node(4).vfs.adopt_local(f, &src, 4096);
    tokio::pin!(adopt);
    let early = tokio::time::timeout(Duration::from_millis(500), &mut adopt).await;
    go();
    let r = match early {
        Ok(r) => r,
        Err(_) => adopt.await,
    };
    assert_eq!(r, Ok(true));
    // Whatever the thread still did is done.
    tokio::time::sleep(Duration::from_millis(300)).await;
    c.converge().await;
    intact(&c, 4, f, live, &[5u8; 4096]);
}

/// The same file into the same store by itself and in a group at once: one
/// copies it, the other finds it there.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_group_and_a_single_copy_of_one_file_do_not_collide() {
    let (c, disk) = with_disk().await;
    let v = &c.node(4).vfs;
    for (name, single_first) in [("one", true), ("two", false)] {
        let f = file(&c, 4, name, 4096).await;
        let (reached, go) = pause(&c.node(4).data.store_for(disk).unwrap());
        let single = async {
            if !single_first {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            v.replicate_into(f, disk).await
        };
        let group = async {
            if single_first {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            let g = vec![(f, 4096, Arc::default())];
            v.replicate_together(g, disk, 4, || false).await.remove(0)
        };
        let release = async {
            reached.await.unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
            go();
        };
        let (one, many, ()) = tokio::join!(single, group, release);
        let mut copied = [one.unwrap(), many.unwrap().unwrap()];
        copied.sort();
        assert_eq!(copied, [0, 4096], "{name}");
        intact(&c, 4, f, disk, &[5u8; 4096]);
    }
}

/// The sweep after a snapshot install comes while a copy is put in place,
/// then the group is given up and somebody else copies the file.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_sweep_leaves_copies_on_their_way_alone() {
    let (c, disk) = with_disk().await;
    let live = NodeId(4).live_store();
    // Copies into its own store come from n1, into the disk from itself.
    for (name, on, store) in [("one", 1, live), ("two", 4, disk)] {
        let f = file(&c, on, name, 4096).await;
        let d = &c.node(4).data;
        let (reached, go) = pause(&d.store_for(store).unwrap());
        let v = c.node(4).vfs.clone();
        let group = tokio::spawn(async move {
            v.replicate_together(vec![(f, 4096, Arc::default())], store, 4, || false)
                .await
        });
        reached.await.unwrap();
        let r = d.reconcile().await.unwrap();
        assert!(r.deleted.is_empty(), "{r:?}");
        assert!(object(&c, 4, f, store), "swept while being copied");
        group.abort();
        let _ = group.await;
        let single = c.node(4).vfs.replicate_into(f, store);
        tokio::pin!(single);
        let early = tokio::time::timeout(Duration::from_millis(500), &mut single).await;
        go();
        let r = match early {
            Ok(r) => r,
            Err(_) => single.await,
        };
        assert_eq!(r, Ok(4096));
        tokio::time::sleep(Duration::from_millis(300)).await;
        c.converge().await;
        intact(&c, 4, f, store, &[5u8; 4096]);
    }
}

/// No answer to the publishing: neither the sweep nor `nest fsck` deleting
/// orphans removes the copies, and the late commit finds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sweep_and_fsck_leave_unanswered_copies_alone() {
    let (c, disk) = with_disk().await;
    let live = NodeId(4).live_store();
    // Served while cut off from the voters: this host's own copies, and
    // on its own store one that is adopted.
    let (a, b) = (
        file(&c, 4, "one", 4096).await,
        file(&c, 1, "two", 4096).await,
    );
    let src = c.state_dir(1).parent().unwrap().join("two");
    std::fs::write(&src, vec![5u8; 4096]).unwrap();
    c.partition(&[4], &[1, 2, 3]);
    let v = &c.node(4).vfs;
    let (r1, r2) = tokio::join!(v.replicate_into(a, disk), v.adopt_local(b, &src, 4096));
    assert!(r1.is_err() && r2.is_err(), "{r1:?} {r2:?}");
    c.heal();
    c.eventually("n4 back", Duration::from_secs(10), |c| {
        c.node(4).data.lease_valid()
    })
    .await;
    let r = c.node(4).data.reconcile().await.unwrap();
    assert!(r.deleted.is_empty(), "{r:?}");
    let r = v.fsck(&fsck(Orphans::Delete)).await.unwrap();
    assert!(r.findings.is_empty(), "{:?}", r.findings);
    let late = [(a, disk), (b, live)];
    let cmds = late.map(|(f, store)| nest_meta::Command::PublishReplica {
        file: f,
        generation: c.attr(1, f).unwrap().generation,
        store,
    });
    let late_commit = nest_meta::Command::Batch(cmds.to_vec());
    c.node(1).meta.propose(late_commit).await.unwrap();
    c.converge().await;
    for (f, store) in late {
        intact(&c, 4, f, store, &[5u8; 4096]);
    }
}

/// `nest fsck` deleting orphans beside a copy that is being put in place.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fsck_leaves_a_copy_on_its_way_alone() {
    let (c, _) = with_disk().await;
    let live = NodeId(4).live_store();
    let f = file(&c, 1, "one", 4096).await;
    // A real orphan still goes.
    let stray = ObjectKey::new(FileId(9_999_999), Generation(3));
    std::fs::write(c.node(4).data.store().path(stray), b"stray").unwrap();
    let (reached, go) = pause(c.node(4).data.store());
    let v = &c.node(4).vfs;
    let check = async {
        reached.await.unwrap();
        let r = v.fsck(&fsck(Orphans::Delete)).await.unwrap();
        go();
        r
    };
    let (copied, r) = tokio::join!(v.replicate_into(f, live), check);
    assert_eq!(copied, Ok(4096));
    assert_eq!(r.findings.len(), 1, "{:?}", r.findings);
    assert!(matches!(r.findings[0].action, Action::Deleted));
    assert!(matches!(
        r.findings[0].issue,
        Issue::Orphan {
            file: 9_999_999,
            ..
        }
    ));
    intact(&c, 4, f, live, &[5u8; 4096]);
}

/// `nest fsck` moves an orphan into lost+found, and the answer to listing
/// it there is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_quarantined_object_is_where_a_lost_answer_listed_it() {
    let (c, _) = with_disk().await;
    let store = c.node(4).data.store().clone();
    let stray = ObjectKey::new(FileId(9_999_999), Generation(3));
    std::fs::write(store.path(stray), b"stray").unwrap();
    for i in 1..=3 {
        let by = Duration::from_millis(500);
        c.node(i).rpc.filter().slow(NodeId(4), service::META, by);
    }
    let cut = async {
        while store.exists(stray) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        for i in 1..=3 {
            c.node(4).rpc.filter().mute(NodeId(i));
            c.node(4).rpc.filter().mute_lan(NodeId(i));
        }
    };
    let opts = fsck(Orphans::Quarantine);
    let (r, ()) = tokio::join!(c.node(4).vfs.fsck(&opts), cut);
    let r = r.unwrap();
    assert!(
        matches!(r.findings[0].action, Action::Failed { .. }),
        "the answer was to be lost: {:?}",
        r.findings
    );
    c.heal();
    c.converge().await;
    let mut dir = FileId::ROOT;
    for name in [".lost+found", "run", "n4", "unknown"] {
        dir = c.lookup(1, dir, name).unwrap();
    }
    let f = c.lookup(1, dir, "000000000098967f.3").expect("listed");
    intact(&c, 4, f, NodeId(4).live_store(), b"stray");
}

/// The fsck of a host that recovers from a crash.
fn recovery() -> FsckOptions {
    FsckOptions {
        settle_owned: true,
        ..fsck(Orphans::Quarantine)
    }
}

/// An object on n4 that no metadata knows, an hour old.
fn stray(c: &TestCluster) -> (ObjectKey, std::path::PathBuf) {
    let key = ObjectKey::new(FileId(9_999_999), Generation(3));
    let path = c.node(4).data.store().path(key);
    std::fs::write(&path, b"stray").unwrap();
    dated(&path, -3600);
    (key, path)
}

fn dated(path: &std::path::Path, secs: i64) {
    let (now, by) = (
        std::time::SystemTime::now(),
        Duration::from_secs(secs.unsigned_abs()),
    );
    let at = if secs < 0 { now - by } else { now + by };
    let f = std::fs::File::options().write(true).open(path).unwrap();
    f.set_modified(at).unwrap();
}

/// A recovery fsck on n4 saves the stray object, and nothing is left over.
async fn saved(c: &TestCluster) {
    let r = c.node(4).vfs.fsck(&recovery()).await.unwrap();
    assert_eq!(r.unsaved(), [], "{:?}", r.findings);
    assert!(
        matches!(&r.findings[..], [f] if matches!(f.action, Action::Quarantined { .. })),
        "{:?}",
        r.findings
    );
    c.converge().await;
    let mut dir = FileId::ROOT;
    for name in [".lost+found", "run", "n4", "unknown"] {
        dir = c.lookup(1, dir, name).unwrap();
    }
    let f = c.lookup(1, dir, "000000000098967f.3").expect("listed");
    intact(c, 4, f, NodeId(4).live_store(), b"stray");
}

/// After metadata rollback, the next IDs may still hold unknown objects.
/// Either scan order starts by encountering another object or the source itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_recovery_skips_occupied_lost_found_ids() {
    let (c, _) = with_disk().await;
    let vfs = &c.node(4).vfs;
    let mut dir = FileId::ROOT;
    for name in [".lost+found", "run", "n4", "unknown"] {
        dir = vfs.mkdir(dir, name.as_bytes(), 0o700).await.unwrap().id;
    }
    c.converge().await;
    let store = c.node(4).data.store();
    let files = [(dir.0 + 1, b"first".as_slice()), (dir.0 + 2, b"second")];
    for (id, bytes) in files {
        let key = ObjectKey::new(FileId(id), Generation(1));
        std::fs::write(store.path(key), bytes).unwrap();
    }

    let report = vfs.fsck(&recovery()).await.unwrap();
    assert_eq!(report.unsaved(), [], "{:?}", report.findings);
    c.converge().await;
    for (id, bytes) in files {
        let f = c.lookup(1, dir, &format!("{id:016x}.1")).expect("listed");
        intact(&c, 4, f, NodeId(4).live_store(), bytes);
    }
    assert_eq!(store.scan().unwrap().len(), 2);
}

/// The clock was wrong when the object was written, or is wrong now.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_recovery_saves_an_object_dated_in_the_future() {
    let (c, _) = with_disk().await;
    dated(&stray(&c).1, 86_400);
    saved(&c).await;
}

/// An object that cannot be looked at for a while (here a link to itself is
/// in its place) is not taken for one that is dealt with.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_recovery_is_not_done_with_an_object_it_cannot_look_at() {
    let (c, _) = with_disk().await;
    let (key, path) = stray(&c);
    let away = c.state_dir(4).join("away");
    std::fs::rename(&path, &away).unwrap();
    std::os::unix::fs::symlink(&path, &path).unwrap();
    // `nest fsck` names it too, whatever its age.
    let plain = FsckOptions {
        min_age: Duration::from_secs(600),
        ..fsck(Orphans::Delete)
    };
    for opts in [recovery(), plain] {
        let r = c.node(4).vfs.fsck(&opts).await.unwrap();
        let left = r.unsaved();
        assert!(
            matches!(left[..], [(k, why)] if k == key && why.contains("cannot look at it")),
            "{:?}",
            r.findings
        );
    }
    std::fs::rename(&away, &path).unwrap();
    saved(&c).await;
}

/// The metadata cannot be asked about the object, once.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_recovery_is_not_done_with_an_object_it_cannot_look_up() {
    let (c, _) = with_disk().await;
    let (key, path) = stray(&c);
    for opts in [recovery(), fsck(Orphans::Delete)] {
        *c.node(4).data.failing_list.lock() = Some(key);
        let r = c.node(4).vfs.fsck(&opts).await.unwrap();
        let left = r.unsaved();
        assert!(
            matches!(left[..], [(k, why)] if k == key && why.contains("a read that fails")),
            "{:?}",
            r.findings
        );
        assert!(path.exists());
    }
    saved(&c).await;
}

/// Something on this host does not let go of the object.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_recovery_is_not_done_with_an_object_in_use() {
    let (c, _) = with_disk().await;
    let n = c.node(4);
    let (live, store) = (NodeId(4).live_store(), n.data.store().clone());
    let (key, _) = stray(&c);
    let used = n.data.try_claim(live, &store, key).unwrap();
    let r = n.vfs.fsck(&recovery()).await.unwrap();
    let left = r.unsaved();
    assert!(
        matches!(left[..], [(k, why)] if k == key && why.contains("is using it")),
        "{:?}",
        r.findings
    );
    drop(used);
    saved(&c).await;
}

/// Moved to its new place, but the answer to listing it there is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_recovery_is_not_done_with_an_object_that_may_be_listed_yet() {
    let (c, _) = with_disk().await;
    let n = c.node(4);
    let (key, path) = stray(&c);
    for i in 1..=3 {
        let by = Duration::from_millis(500);
        c.node(i).rpc.filter().slow(NodeId(4), service::META, by);
    }
    let cut = async {
        while path.exists() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        for i in 1..=3 {
            n.rpc.filter().mute(NodeId(i));
            n.rpc.filter().mute_lan(NodeId(i));
        }
    };
    let opts = recovery();
    let (r, ()) = tokio::join!(n.vfs.fsck(&opts), cut);
    assert_eq!(r.unwrap().unsaved().len(), 1);
    // The next look in the same run finds it where it was moved to.
    let r = n.vfs.fsck(&recovery()).await.unwrap();
    let left = r.unsaved();
    assert!(
        matches!(left[..], [(k, why)] if k != key && why.contains("no answer")),
        "{:?}",
        r.findings
    );
}

/// One object goes and one is listed while the recovery looks: neither
/// holds it up.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_recovery_is_done_with_what_is_gone_or_listed() {
    let (c, _) = with_disk().await;
    let n = c.node(4);
    let (live, store) = (NodeId(4).live_store(), n.data.store().clone());
    let f = file(&c, 1, "one", 4096).await;
    let copy = ObjectKey::new(f, c.attr(1, f).unwrap().generation);
    std::fs::write(store.path(copy), [5u8; 4096]).unwrap();
    let (key, path) = stray(&c);
    let used = [key, copy].map(|k| n.data.try_claim(live, &store, k).unwrap());
    let change = async {
        // The fsck has read both lists and waits for the claims.
        tokio::time::sleep(Duration::from_millis(500)).await;
        std::fs::remove_file(&path).unwrap();
        let list = nest_meta::Command::PublishReplica {
            file: f,
            generation: copy.generation,
            store: live,
        };
        n.meta.propose(list).await.unwrap();
        drop(used);
    };
    let opts = recovery();
    let (r, ()) = tokio::join!(n.vfs.fsck(&opts), change);
    let r = r.unwrap();
    assert_eq!(r.objects, 2, "it looked too late");
    assert!(r.findings.is_empty(), "{:?}", r.findings);
    intact(&c, 4, f, live, &[5u8; 4096]);
}

/// An import into an archive gets no answer, the retry cannot place its
/// file, and then the first commit comes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_failed_retry_leaves_the_archive_copy_of_a_late_commit() {
    let (c, _) = with_disk().await;
    let (nas, _) = archive(&c, &["n4"]).await;
    let f = file(&c, 1, "blob", 4096).await;
    let src = c.state_dir(1).parent().unwrap().join("blob");
    std::fs::write(&src, vec![5u8; 4096]).unwrap();
    // Neither linked nor, without `copy`, copied from another filesystem.
    let far = std::path::PathBuf::from(format!("/dev/shm/nest-publish-{}", std::process::id()));
    std::fs::write(&far, vec![5u8; 4096]).unwrap();
    c.partition(&[4], &[1, 2, 3]);
    let first = import(&c, 4, &src, "blob", Some("nas")).await;
    let retry = import(&c, 4, &far, "blob", Some("nas")).await;
    std::fs::remove_file(&far).unwrap();
    assert_eq!((first.adopted, retry.adopted), (0, 0));
    c.heal();
    c.eventually("n4 back", Duration::from_secs(10), |c| {
        c.node(4).data.lease_valid()
    })
    .await;
    let late = nest_meta::Command::PublishReplica {
        file: f,
        generation: c.attr(1, f).unwrap().generation,
        store: nas,
    };
    c.node(1).meta.propose(late).await.unwrap();
    c.converge().await;
    intact(&c, 4, f, nas, &[5u8; 4096]);
}

/// With one gateway, what an earlier run left in the archive is in nobody's
/// way: imports and copies go on by themselves.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn one_gateway_clears_its_own_leftovers() {
    let mut c = TestCluster::start(3).await;
    c.eventually("serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    names(&c).await;
    let (nas, dir) = archive(&c, &["n2"]).await;
    let f = [
        file(&c, 1, "one", 4096).await,
        file(&c, 1, "two", 4096).await,
    ];
    let src = dir.parent().unwrap().join("one");
    std::fs::write(&src, vec![5u8; 4096]).unwrap();
    for f in f {
        let g = c.attr(1, f).unwrap().generation;
        let st = c.node(2).data.store_for(nas).unwrap();
        std::fs::write(st.path(ObjectKey::new(f, g)), b"cut off").unwrap();
    }
    c.stop(2).await;
    c.restart(2).await;
    c.eventually("n2 back", Duration::from_secs(10), |c| {
        c.node(2).data.caught_up() && c.node(2).data.session().is_some()
    })
    .await;
    let p = import(&c, 2, &src, "one", Some("nas")).await;
    assert_eq!(p.adopted, 1, "{:?}", p.errors);
    assert_eq!(c.node(2).vfs.replicate_into(f[1], nas).await, Ok(4096));
    c.converge().await;
    for f in f {
        intact(&c, 2, f, nas, &[5u8; 4096]);
    }
}

/// Two gateways of one archive know nothing of each other's claims: what
/// one left or is putting there, the other never touches, and says so.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_gateway_leaves_another_gateways_objects_alone() {
    let (c, _) = with_disk().await;
    let (nas, dir) = archive(&c, &["n4", "n2"]).await;
    let f = file(&c, 4, "one", 4096).await;
    let src = dir.parent().unwrap().join("one");
    std::fs::write(&src, vec![5u8; 4096]).unwrap();
    let st = c.node(4).data.store_for(nas).unwrap();
    let path = st.path(ObjectKey::new(f, c.attr(4, f).unwrap().generation));
    let ino = || {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(&path).unwrap().ino()
    };
    let (reached, go) = pause(&st);
    let v = c.node(4).vfs.clone();
    let copy = tokio::spawn(async move { v.replicate_into(f, nas).await });
    reached.await.unwrap();
    let theirs = ino();
    let e = c.node(2).vfs.replicate_into(f, nas).await.unwrap_err();
    let p = import(&c, 2, &src, "one", Some("nas")).await;
    assert_eq!((p.adopted, p.errors.len()), (0, 1), "{:?}", p.errors);
    for e in [&e.to_string(), &p.errors[0]] {
        for part in ["archive nas", path.to_str().unwrap(), "by hand"] {
            assert!(e.contains(part), "{e}");
        }
    }
    assert_eq!(ino(), theirs, "replaced under the other gateway");
    // Given up by the first gateway, it stays for that one's next try.
    copy.abort();
    let _ = copy.await;
    go();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(ino(), theirs);
    assert_eq!(c.node(4).vfs.replicate_into(f, nas).await, Ok(4096));
    c.converge().await;
    assert_eq!(ino(), theirs);
    intact(&c, 2, f, nas, &[5u8; 4096]);
    assert_eq!(c.node(2).vfs.replicate_into(f, nas).await, Ok(0));
}

/// Restoring a backup: the file is listed, the answer to that is lost.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_restored_file_keeps_its_bytes_when_the_answer_is_lost() {
    let (c, _) = with_disk().await;
    archive(&c, &["n4"]).await;
    file(&c, 4, "one", 4096).await;
    let p = &c.node(4).placer;
    let sel = nest_place::spec::Selector::parse("/one", "/hub").unwrap();
    let job = p.backup_create(sel, "b".into(), "nas".into()).await;
    let job = job.unwrap();
    c.eventually("backed up", Duration::from_secs(20), |c| {
        c.node(4).placer.job(job).is_some_and(|j| j.finished)
    })
    .await;
    let id = p.backups().unwrap()[0].id;
    // As the restored copy is in place, before it is listed.
    let rpc = c.node(4).rpc.clone();
    let store = c.node(4).data.store().clone();
    *store.after_rename.0.lock().unwrap() = Some(Box::new(move || {
        for i in 1..=3 {
            rpc.filter().mute(NodeId(i));
            rpc.filter().mute_lan(NodeId(i));
        }
    }));
    let job = p.backup_restore(id, "/back".into()).await.unwrap();
    c.eventually("given up", Duration::from_secs(60), |c| {
        c.node(4).placer.job(job).is_some_and(|j| j.finished)
    })
    .await;
    c.heal();
    c.converge().await;
    let back = c.lookup(1, FileId::ROOT, "back").unwrap();
    let f = c.lookup(1, back, "one").expect("listed after all");
    intact(&c, 4, f, NodeId(4).live_store(), &[5u8; 4096]);
}

/// A copy is given up while a thread is about to delete what an earlier run
/// left at its key; the next try puts the same copy there and lists it.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn clearing_a_leftover_never_takes_the_next_copy_along() {
    let (c, disk) = with_disk().await;
    let f = file(&c, 4, "one", 4096).await;
    let st = c.node(4).data.store_for(disk).unwrap();
    let key = ObjectKey::new(f, c.attr(4, f).unwrap().generation);
    std::fs::write(st.path(key), b"cut off").unwrap();
    let (there, reached) = tokio::sync::oneshot::channel();
    let (go, wait) = std::sync::mpsc::channel::<()>();
    *st.before_delete.0.lock().unwrap() = Some(Box::new(move || {
        let _ = there.send(());
        let _ = wait.recv();
    }));
    let v = c.node(4).vfs.clone();
    let first = tokio::spawn(async move { v.replicate_into(f, disk).await });
    reached.await.unwrap();
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let next = c.node(4).vfs.replicate_into(f, disk);
    tokio::pin!(next);
    let early = tokio::time::timeout(Duration::from_millis(500), &mut next).await;
    go.send(()).unwrap();
    let r = match early {
        Ok(r) => r,
        Err(_) => next.await,
    };
    assert_eq!(r, Ok(4096));
    // Whatever the thread still did is done.
    tokio::time::sleep(Duration::from_millis(300)).await;
    c.converge().await;
    intact(&c, 4, f, disk, &[5u8; 4096]);
}

/// The primary is about to unlink a retired, already missing copy.
/// The second gateway can restore it, but never under the pending unlink.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_delayed_archive_unlink_never_takes_a_new_copy() {
    let (c, _) = with_disk().await;
    let (nas, _) = archive(&c, &["n2", "n4"]).await;
    let f = file(&c, 4, "one", 4096).await;
    let v = &c.node(4).vfs;
    assert_eq!(v.replicate_into(f, nas).await, Ok(4096));
    c.converge().await;
    let st = c.node(2).data.store_for(nas).unwrap();
    let key = ObjectKey::new(f, c.attr(2, f).unwrap().generation);
    assert!(st.delete(key).unwrap());
    let (there, reached) = tokio::sync::oneshot::channel();
    let (go, wait) = std::sync::mpsc::channel::<()>();
    *st.before_delete.0.lock().unwrap() = Some(Box::new(move || {
        let _ = there.send(());
        let _ = wait.recv();
    }));
    assert!(v.evict_from(f, nas).await.unwrap());
    tokio::time::timeout(Duration::from_secs(5), reached)
        .await
        .unwrap()
        .unwrap();
    let first = v.replicate_into(f, nas).await;
    go.send(()).unwrap();
    // The primary releases its claim only after the unlink.
    drop(c.node(2).data.claim(nas, &st, key).await);
    if first.is_err() {
        assert_eq!(v.replicate_into(f, nas).await, Ok(4096));
    }
    c.converge().await;
    intact(&c, 4, f, nas, &[5; 4096]);
}

/// A job's copy into an archive with two gateways is listed, the answer to
/// that is lost. Trying again would meet the claim this one left and report
/// "refused" for a copy that is there (#1356).
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_job_does_not_repeat_a_copy_whose_answer_is_lost() {
    let (c, _) = with_disk().await;
    let leader = c.wait_leader().await;
    let other = if leader == 2 { 3 } else { 2 };
    let (nas, _) = archive(&c, &["n4", &format!("n{other}")]).await;
    let f = file(&c, 4, "one", 4096).await;
    let (reached, go) = pause(&c.node(4).data.store_for(nas).unwrap());
    // The job takes the gateway it reaches.
    let filter = c.node(4).rpc.filter().clone();
    filter.block(NodeId(other));
    let p = &c.node(4).placer;
    let sel = nest_place::spec::Selector::parse("/one", "/hub").unwrap();
    let id = p.replicate(sel, vec!["nas".into()], 2).await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), reached)
        .await
        .expect("the copy goes through n4")
        .unwrap();
    for i in 1..=3 {
        filter.mute(NodeId(i));
        filter.mute_lan(NodeId(i));
    }
    go();
    c.eventually("job", Duration::from_secs(60), |c| {
        c.node(4).placer.job(id).is_some_and(|j| j.finished)
    })
    .await;
    let j = p.job(id).unwrap();
    let why = j.error.clone().expect("no answer, so not known as copied");
    eprintln!("reason: {why}");
    assert!(!why.contains("claim"), "tried again: {why}");
    assert!(!why.contains(nest_data::vfs::NO_SOURCE), "{why}");
    c.heal();
    c.converge().await;
    intact(&c, 4, f, nas, &[5u8; 4096]);
}

/// The writer has installed the old generation when the file changes.
/// Its refusal clears only that generation and releases the shared claim.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_refused_gateway_releases_its_claim() {
    let (c, _) = with_disk().await;
    let (nas, dir) = archive(&c, &["n2", "n4"]).await;
    let f = file(&c, 4, "one", 4096).await;
    let st = c.node(4).data.store_for(nas).unwrap();
    let old = ObjectKey::new(f, c.attr(4, f).unwrap().generation);
    let (reached, go) = pause(&st);
    let v = c.node(4).vfs.clone();
    let writer = tokio::spawn(async move { v.replicate_into(f, nas).await });
    reached.await.unwrap();
    let v = &c.node(4).vfs;
    let (fh, _) = v.open(f, oflags::WRONLY).await.unwrap();
    v.write(fh, 0, vec![7; 4096]).await.unwrap();
    v.release(fh, None).await;
    c.eventually("new generation", Duration::from_secs(5), |c| {
        c.attr(2, f)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation != old.generation)
    })
    .await;
    assert_eq!(c.node(2).vfs.replicate_into(f, nas).await, Ok(4096));
    go();
    assert_eq!(writer.await.unwrap(), Err(NestError::Stale));
    assert!(!st.exists(old));
    assert!(!std::fs::read_dir(dir).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".claim-")
    }));
    c.converge().await;
    intact(&c, 2, f, nas, &[7; 4096]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fsck_only_reports_old_gateway_claims() {
    use std::fs;
    let (c, _) = with_disk().await;
    let (_, dir) = archive(&c, &["n2", "n4"]).await;
    let old = dir.join(".claim-000000000000000a.b");
    let since = std::time::SystemTime::now() - Duration::from_secs(3700);
    fs::write(&old, b"held").unwrap();
    fs::File::open(&old).unwrap().set_modified(since).unwrap();
    let modified = old.metadata().unwrap().modified().unwrap();
    fs::write(dir.join(".claim-000000000000000a.c"), b"").unwrap();
    std::os::unix::fs::symlink(&old, dir.join(".claim-000000000000000a.d")).unwrap();
    let sub = dir.join("nested");
    fs::create_dir(&sub).unwrap();
    fs::hard_link(&old, sub.join(".claim-000000000000000a.e")).unwrap();

    for repair in [false, true] {
        let opts = FsckOptions {
            repair,
            deep: repair,
            ..fsck(Orphans::Delete)
        };
        let report = c.node(4).vfs.fsck(&opts).await.unwrap();
        assert_eq!(report.lost(), 0);
        assert_eq!(report.findings.len(), 1);
        let finding = &report.findings[0];
        assert!(matches!(finding.action, Action::Reported));
        assert!(
            matches!(&finding.issue, Issue::ArchiveClaim { path, age_secs, .. }
            if path == "nas/.claim-000000000000000a.b" && *age_secs >= 3600)
        );
        assert_eq!(fs::read(&old).unwrap(), b"held");
        assert_eq!(old.metadata().unwrap().modified().unwrap(), modified);
    }
    assert!(
        c.node(1)
            .vfs
            .fsck(&fsck(Orphans::Report))
            .await
            .unwrap()
            .findings
            .is_empty()
    );

    let v = &c.node(4).vfs;
    let mut opts = fsck(Orphans::Report);
    opts.settle_owned = true;
    assert!(v.fsck(&opts).await.unwrap().findings.is_empty());
    opts.settle_owned = false;
    for i in 0..4096 {
        fs::write(dir.join(format!("extra-{i}")), b"").unwrap();
    }
    let report = v.fsck(&opts).await.unwrap();
    assert!(
        report
            .findings
            .iter()
            .any(|f| matches!(f.issue, Issue::ArchiveScanIncomplete { .. })
                && matches!(f.action, Action::Reported))
    );
    fs::write(dir.join(nest_store::MARKER), "different archive").unwrap();
    assert!(v.fsck(&opts).await.unwrap().findings.is_empty());
    assert_eq!(fs::read(&old).unwrap(), b"held");
}

/// Failure to recheck a listing keeps the disk's object pending. On retry
/// the primary also holds an object with the same key. Save both.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn extra_disk_lookup_error_keeps_recovery_pending() {
    let (c, disk) = with_disk().await;
    let n = c.node(4);
    let key = ObjectKey::new(FileId(9_999_999), Generation(3));
    let path = n.data.store_for(disk).unwrap().path(key);
    std::fs::write(&path, b"other disk").unwrap();
    dated(&path, 86_400);
    *n.data.failing_list.lock() = Some(key);
    let report = n.vfs.fsck(&recovery()).await.unwrap();
    assert!(matches!(report.unsaved()[..], [(k, why)] if k == key &&
        why.contains(path.to_str().unwrap()) && why.contains("a read that fails")));
    assert_eq!(std::fs::read(&path).unwrap(), b"other disk");
    stray(&c);
    let report = n.vfs.fsck(&recovery()).await.unwrap();
    assert!(report.unsaved().is_empty());
    c.converge().await;
    let mut dir = FileId::ROOT;
    for name in [".lost+found", "run", "n4", "unknown"] {
        dir = c.lookup(1, dir, name).unwrap();
    }
    let tag = "000000000098967f.3";
    intact(
        &c,
        4,
        c.lookup(1, dir, tag).unwrap(),
        NodeId(4).live_store(),
        b"stray",
    );
    intact(
        &c,
        4,
        c.lookup(1, dir, &format!("{tag}.{tag}")).unwrap(),
        disk,
        b"other disk",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn recovery_refuses_an_unavailable_extra_disk() {
    let (c, id) = with_disk().await;
    let n = c.node(4);
    let disk = n.data.disk(id).unwrap();
    let root = disk.store.root();
    let away = root.with_extension("absent");
    std::fs::rename(root, &away).unwrap();
    let error = n.vfs.fsck(&recovery()).await.unwrap_err();
    for text in [
        "cannot open disk",
        root.to_str().unwrap(),
        "mount",
        "nest disk rm",
        "--forget-copies",
        "last copy",
    ] {
        assert!(error.to_string().contains(text), "{error}");
    }
    assert!(!root.exists());
    std::fs::rename(away, root).unwrap();
}
