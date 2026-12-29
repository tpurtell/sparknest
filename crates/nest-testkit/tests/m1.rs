//! Milestone 1 acceptance: replicated metadata and local replica lifecycle
//! on a seven-node in-process cluster.

use nest_data::vfs::oflags;
use nest_meta::{Command, Reply, query};
use nest_store::ObjectKey;
use nest_testkit::TestCluster;
use nest_types::*;
use std::time::Duration;

fn now() -> Timestamp {
    Timestamp::now()
}

fn mkdir(name: &str) -> Command {
    Command::Mkdir {
        parent: FileId::ROOT,
        name: name.into(),
        perm: 0o755,
        now: now(),
    }
}

async fn create_file(c: &TestCluster, on: u64, name: &str, content: &[u8]) -> FileAttr {
    let n = c.node(on);
    let r = n
        .meta
        .propose(Command::Create {
            parent: FileId::ROOT,
            name: name.into(),
            perm: 0o644,
            node: NodeId(on),
            exclusive: true,
            now: now(),
        })
        .await
        .unwrap();
    let Reply::Created(cr) = r else {
        panic!("{r:?}")
    };
    let key = ObjectKey::new(cr.attr.id, cr.attr.generation);
    n.data.wait_ready(key).await;
    std::fs::write(n.data.store().path(key), content).unwrap();
    let r = n
        .meta
        .propose(Command::Finalize {
            file: cr.attr.id,
            epoch: cr.attr.epoch,
            size: content.len() as u64,
            mtime: now(),
            now: now(),
        })
        .await
        .unwrap();
    let Reply::Attr(a) = r else { panic!("{r:?}") };
    a
}

/// Simulate a completed replication to `to`: place the bytes and publish.
async fn replicate(c: &TestCluster, a: &FileAttr, from: u64, to: u64) {
    let key = ObjectKey::new(a.id, a.generation);
    let bytes = std::fs::read(c.node(from).data.store().path(key)).unwrap();
    // As a transfer does: no check there removes it before it is listed.
    let store = c.node(to).data.store();
    let mine = NodeId(to).live_store();
    let _claim = c.node(to).data.claim(mine, store, key).await;
    let st = store.begin_staging(key).unwrap();
    std::os::unix::fs::FileExt::write_all_at(st.file(), &bytes, 0).unwrap();
    store.commit_staging(st).unwrap();
    c.node(to)
        .meta
        .propose(Command::PublishReplica {
            file: a.id,
            generation: a.generation,
            store: NodeId(to).live_store(),
        })
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seven_nodes_tolerate_any_three_down() {
    let mut c = TestCluster::start(7).await;
    let leader = c.wait_leader().await;
    // Take down the leader and two others, then three different ones.
    let rounds: Vec<Vec<u64>> = vec![vec![leader, leader % 7 + 1, (leader + 1) % 7 + 1], vec![]];
    let mut down = rounds[0].clone();
    down.sort();
    down.dedup();
    for id in &down {
        c.stop(*id).await;
    }
    let survivor = c.running()[0];
    c.node(survivor)
        .meta
        .propose(mkdir("round1"))
        .await
        .unwrap();
    for id in &down {
        c.restart(*id).await;
    }
    c.converge().await;
    for id in 1..=7 {
        assert!(c.lookup(id, FileId::ROOT, "round1").is_some(), "node {id}");
    }
    let others: Vec<u64> = (1..=7).filter(|i| !down.contains(i)).take(3).collect();
    for id in &others {
        c.stop(*id).await;
    }
    let survivor = c.running()[0];
    c.node(survivor)
        .meta
        .propose(mkdir("round2"))
        .await
        .unwrap();
    // A fourth failure loses quorum: writes must be refused, not faked.
    let fourth = c.running()[1];
    c.stop(fourth).await;
    let survivor = c.running()[0];
    // Let the leader notice it lost its quorum (lease > election timeout).
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        c.node(survivor).meta.propose(mkdir("no-quorum")).await,
        Err(NestError::NoQuorum)
    );
    // Reads of already-applied state keep working locally.
    assert!(c.lookup(survivor, FileId::ROOT, "round2").is_some());
    for id in others.iter().chain([fourth].iter()) {
        c.restart(*id).await;
    }
    c.converge().await;
    for id in 1..=7 {
        assert!(c.lookup(id, FileId::ROOT, "round2").is_some(), "node {id}");
        assert!(
            c.lookup(id, FileId::ROOT, "no-quorum").is_none(),
            "node {id}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn invalidation_deletes_stale_replicas_immediately() {
    let c = TestCluster::start(3).await;
    let a = create_file(&c, 2, "model.safetensors", b"weights-v1").await;
    replicate(&c, &a, 2, 3).await;
    let old = ObjectKey::new(a.id, a.generation);
    assert!(c.node(3).data.store().exists(old));

    // Node 2 (holding a copy) takes ownership for an in-place edit.
    let r = c
        .node(2)
        .meta
        .propose(Command::AcquireOwner {
            file: a.id,
            node: NodeId(2),
            expect_gen: a.generation,
            truncate: false,
            now: now(),
        })
        .await
        .unwrap();
    let Reply::Acquired { attr, from_gen } = r else {
        panic!("{r:?}")
    };
    assert_eq!(from_gen, Some(a.generation));
    let new = ObjectKey::new(a.id, attr.generation);

    // Node 3's copy is fenced immediately and held on disk until durable
    // metadata covers the rewrite (#1603), then deleted without any job or
    // reconcile pass.
    c.eventually(
        "stale replica fenced on node 3",
        Duration::from_secs(2),
        |c| !c.node(3).data.servable(old),
    )
    .await;
    // Node 2 prepared its working object with the exact old bytes.
    c.node(2).data.wait_ready(new).await;
    assert_eq!(
        std::fs::read(c.node(2).data.store().path(new)).unwrap(),
        b"weights-v1"
    );
    // Advance metadata durability so checkpoint-gated deletes release.
    c.node(2).vfs.sync_metadata().await.unwrap();
    c.eventually(
        "stale replica deleted on node 3",
        Duration::from_secs(2),
        |c| !c.node(3).data.store().exists(old),
    )
    .await;
    c.eventually(
        "old generation deleted on node 2 after durable metadata",
        Duration::from_secs(2),
        |c| !c.node(2).data.store().exists(old),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn unlink_while_open_elsewhere_keeps_data_until_close() {
    let c = TestCluster::start(3).await;
    // Wait for every node to hold a session.
    c.eventually("sessions open", Duration::from_secs(5), |c| {
        (1..=3).all(|i| c.node(i).data.session().is_some())
    })
    .await;
    let a = create_file(&c, 1, "shard-00001", b"tensor bytes").await;
    let key = ObjectKey::new(a.id, a.generation);
    c.converge().await;

    // Node 3 has the file open; node 2 removes the name.
    c.node(3).data.handle_opened(a.id);
    c.node(2)
        .meta
        .propose(Command::Unlink {
            parent: FileId::ROOT,
            name: "shard-00001".into(),
            now: now(),
        })
        .await
        .unwrap();
    c.converge().await;
    assert!(c.lookup(1, FileId::ROOT, "shard-00001").is_none());
    // Nodes without handles release promptly; node 3 still holds it.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        c.attr(1, a.id).is_some(),
        "file object must survive while open on node 3"
    );
    assert!(c.node(1).data.store().exists(key));

    c.node(3).data.handle_closed(a.id);
    c.eventually(
        "orphan metadata removed after last close",
        Duration::from_secs(3),
        |c| c.attr(1, a.id).is_none(),
    )
    .await;
    c.node(1).vfs.sync_metadata().await.unwrap();
    c.eventually(
        "orphan deleted after last close",
        Duration::from_secs(3),
        |c| c.attr(1, a.id).is_none() && !c.node(1).data.store().exists(key),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn restarted_node_reconciles_before_serving() {
    let mut c = TestCluster::start(3).await;
    let a = create_file(&c, 1, "cfg.json", b"{}").await;
    replicate(&c, &a, 1, 3).await;
    let old = ObjectKey::new(a.id, a.generation);
    c.converge().await;

    // Node 3 is down while the file is rewritten elsewhere.
    c.stop(3).await;
    c.node(1)
        .meta
        .propose(Command::AcquireOwner {
            file: a.id,
            node: NodeId(1),
            expect_gen: a.generation,
            truncate: true,
            now: now(),
        })
        .await
        .unwrap();
    // Junk left in node 3's store from some crashed operation.
    let junk = ObjectKey::new(FileId(999_999), Generation(1));
    let store3 = nest_store::ObjectStore::open(&c.state_dir(3)).unwrap();
    store3.create(junk).unwrap();
    assert!(store3.exists(old));
    drop(store3);

    c.restart(3).await;
    // Startup scan fenced junk and routed its unlink through checkpoint-gated
    // held deletes (#1603 R2); neither junk nor the stale copy is servable, and
    // both unlink once metadata durability catches up.
    assert!(!c.node(3).data.servable(junk));
    assert!(!c.node(3).data.servable(old));
    c.eventually("caught up", Duration::from_secs(3), |c| {
        c.node(3).data.caught_up()
    })
    .await;
    assert!(!c.node(3).data.servable(old));
    c.node(1).vfs.sync_metadata().await.unwrap();
    c.eventually(
        "junk and stale replica deleted",
        Duration::from_secs(3),
        |c| !c.node(3).data.store().exists(junk) && !c.node(3).data.store().exists(old),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wiped_node_rejoins_from_snapshot_and_reports_lost_replicas() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.snapshot_every = 50;
    let mut c = TestCluster::start_with(3, tuning).await;
    let a = create_file(&c, 1, "big.bin", b"0123456789").await;
    replicate(&c, &a, 1, 3).await;
    c.converge().await;
    c.stop(3).await;
    c.wipe(3);
    let leader = c.wait_leader().await;
    for i in 0..120 {
        c.node(leader)
            .meta
            .propose(mkdir(&format!("d{i}")))
            .await
            .unwrap();
    }
    c.node(leader)
        .meta
        .raft()
        .trigger()
        .snapshot()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let last = c.node(leader).meta.applied_index();
    c.node(leader)
        .meta
        .raft()
        .trigger()
        .purge_log(last)
        .await
        .unwrap();

    c.restart(3).await;
    c.converge().await;
    assert!(c.lookup(3, FileId::ROOT, "d119").is_some());
    // Metadata said node 3 held a copy; its disk is empty, so that copy is
    // retired rather than advertised.
    c.eventually("lost replica retired", Duration::from_secs(5), |c| {
        let r = c.node(1).meta.open_reader().unwrap();
        let stores: Vec<u64> = query::replicas(&r, a.id)
            .unwrap()
            .iter()
            .map(|r| r.store.0)
            .collect();
        stores == vec![1]
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn gap_before_applied_refuses_start_and_metadata_only_rejoin_preserves_objects() {
    let mut c = TestCluster::start(3).await;
    for id in 1..=3 {
        c.power_loss(id, None).await;
    }
    c.restart_many(&[1, 2, 3]).await;
    c.wait_leader().await;
    c.converge().await;
    let incarnation = c.node(1).meta.incarnation().unwrap();
    let a = create_file(&c, 1, "kept.bin", b"kept bytes").await;
    replicate(&c, &a, 1, 3).await;
    c.converge().await;
    let leader = c.wait_leader().await;
    for name in ["before", "gap", "after"] {
        c.node(leader).meta.propose(mkdir(name)).await.unwrap();
    }
    c.converge().await;
    let path = c
        .node(3)
        .data
        .store()
        .path(ObjectKey::new(a.id, a.generation));
    let dir = c.state_dir(3);
    c.stop(3).await;
    let db = rusqlite::Connection::open(dir.join("raft.sqlite")).unwrap();
    let tail: i64 = db
        .query_row("SELECT max(idx) FROM log", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        db.execute("DELETE FROM log WHERE idx=?1", [tail - 1])
            .unwrap(),
        1
    );
    drop(db);
    let err = c.try_restart(3).await.unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains(&format!(
            "node 3: Raft log gap: expected {}, got {tail}",
            tail - 1
        )) && message.contains("rejoin"),
        "{message}"
    );
    c.wait_leader().await;
    std::fs::write(dir.join(nest_data::HOLD_FILE), "hold during log recovery").unwrap();
    let aside = dir.join("gap");
    std::fs::create_dir(&aside).unwrap();
    for name in ["raft.sqlite", "raft.sqlite-wal", "raft.sqlite-shm"] {
        if dir.join(name).exists() {
            std::fs::rename(dir.join(name), aside.join(name)).unwrap();
        }
    }
    assert!(aside.join("raft.sqlite").exists());
    c.restart(3).await;
    c.converge().await;
    assert_eq!(c.node(3).meta.incarnation(), Some(incarnation));
    assert!(c.node(3).data.held());
    assert_eq!(c.lookup(3, FileId::ROOT, "kept.bin").unwrap(), a.id);
    assert_eq!(std::fs::read(path).unwrap(), b"kept bytes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wiped_host_catches_up_after_purge_beyond_one_replication_window() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.snapshot_every = 50;
    let mut c = TestCluster::start_with(3, tuning).await;
    c.converge().await;
    c.stop(3).await;
    c.wipe(3);
    let leader = c.wait_leader().await;
    for i in 0..1000 {
        c.node(leader)
            .meta
            .propose(mkdir(&format!("d{i}")))
            .await
            .unwrap();
    }
    let last = c.node(leader).meta.applied_index();
    let raft = c.node(leader).meta.raft().clone();
    // A trigger is dropped while an automatic snapshot is being built.
    let mut covered = false;
    for _ in 0..50 {
        raft.trigger().snapshot().await.unwrap();
        covered = raft
            .wait(Some(Duration::from_millis(500)))
            .metrics(
                |m| m.snapshot.is_some_and(|s| s.index >= last),
                "snapshot covers stopped node's backlog",
            )
            .await
            .is_ok();
        if covered {
            break;
        }
    }
    assert!(covered, "no snapshot covers {last}");
    c.node(leader)
        .meta
        .raft()
        .trigger()
        .purge_log(last)
        .await
        .unwrap();
    c.restart(3).await;
    raft.wait(Some(Duration::from_secs(10)))
        .metrics(
            |m| m.purged.is_some_and(|s| s.index >= last),
            "purge covers multiple 300-entry reads",
        )
        .await
        .unwrap();
    // Entries go on while it catches up.
    for i in 1000..1020 {
        let l = c.wait_leader().await;
        c.node(l)
            .meta
            .propose(mkdir(&format!("d{i}")))
            .await
            .unwrap();
    }
    let want = c.node(leader).meta.applied_index();
    tokio::time::timeout(Duration::from_secs(20), c.node(3).meta.wait_applied(want))
        .await
        .unwrap()
        .unwrap();
    for i in 0..1020 {
        assert!(
            c.lookup(3, FileId::ROOT, &format!("d{i}")).is_some(),
            "missing d{i}"
        );
    }
}

/// Stores listed as holding a live copy of `file`, as node 1 sees it.
fn listed(c: &TestCluster, file: FileId) -> Vec<u64> {
    let r = c.node(1).meta.open_reader().unwrap();
    query::replicas(&r, file)
        .unwrap()
        .iter()
        .map(|r| r.store.0)
        .collect()
}

/// `file` read as a program on `on` would.
async fn read(c: &TestCluster, on: u64, file: FileId) -> Vec<u8> {
    let v = &c.node(on).vfs;
    let (fh, _) = v.open(file, 0).await.unwrap();
    let b = v.read(fh, 0, 1 << 20).await.unwrap();
    v.release(fh, None).await;
    b.to_vec()
}

/// Node 3, wiped or not, is back and `file`'s copy there is not listed any
/// more (or a while has passed). Then the copy on node 1 is evicted, which
/// must be refused: it is the last one.
async fn real_copy_survives(c: &TestCluster, a: &FileAttr, name: &str) {
    let key = ObjectKey::new(a.id, a.generation);
    c.converge().await;
    assert!(c.node(3).data.wait_caught_up(Duration::from_secs(10)).await);
    for _ in 0..150 {
        if listed(c, a.id) == [1] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let before = listed(c, a.id);
    c.converge().await; // node 3 knows it, too
    let got = read(c, 3, a.id).await;
    let sel = nest_place::Selector::parse(&format!("/{name}"), "/hub").unwrap();
    c.eventually("n1 is known by name", Duration::from_secs(5), |c| {
        let hosts = c.node(1).placer.places();
        hosts.is_ok_and(|h| h.iter().any(|h| h.name == "n1"))
    })
    .await;
    let evicted = c.node(1).placer.evict(&sel, &["n1".into()]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let real: Vec<u64> = (1..=3)
        .filter(|i| {
            let p = c.node(*i).data.store().path(key);
            std::fs::read(p).is_ok_and(|b| b == b"0123456789")
        })
        .collect();
    let facts = format!(
        "listed {before:?}, read on n3 {:?}, evict {evicted:?}, now listed {:?}",
        String::from_utf8_lossy(&got),
        listed(c, a.id)
    );
    assert_eq!(real, [1], "hosts with the bytes; {facts}");
    assert_eq!(before, [1], "{facts}");
    assert_eq!(got, b"0123456789", "{facts}");
}

/// A wiped host that catches up from the log alone (no snapshot, so no
/// wholesale resync) must stop listing the copies it lost: the check for a
/// file's last copy counts listed ones, and an evict would remove the only
/// real one.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wiped_node_rejoining_by_log_replay_reports_lost_replicas() {
    let mut c = TestCluster::start(3).await;
    let a = create_file(&c, 1, "big.bin", b"0123456789").await;
    replicate(&c, &a, 1, 3).await;
    c.converge().await;
    c.stop(3).await;
    c.wipe(3);
    c.restart(3).await;
    real_copy_survives(&c, &a, "big.bin").await;
    assert!(c.node(3).meta.metrics().snapshot.is_none(), "by the log");
}

/// The same for a file the wiped host wrote itself: replaying that it was
/// granted ownership must not leave an empty object that passes for a copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wiped_node_rejoining_by_log_replay_has_no_empty_copies() {
    let mut c = TestCluster::start(3).await;
    let a = create_file(&c, 3, "own.bin", b"0123456789").await;
    replicate(&c, &a, 3, 1).await;
    c.converge().await;
    c.stop(3).await;
    c.wipe(3);
    c.restart(3).await;
    real_copy_survives(&c, &a, "own.bin").await;
    let key = ObjectKey::new(a.id, a.generation);
    assert!(!c.node(3).data.store().exists(key));
}

/// A snapshot is only as new as when it was made: copies listed after it
/// are in the log that follows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wiped_node_reports_replicas_listed_after_the_snapshot() {
    let mut c = TestCluster::start(3).await;
    let leader = c.wait_leader().await;
    c.node(leader).meta.compact_now().await.unwrap();
    let a = create_file(&c, 3, "late.bin", b"0123456789").await;
    replicate(&c, &a, 3, 1).await;
    c.converge().await;
    c.stop(3).await;
    c.wipe(3);
    c.restart(3).await;
    real_copy_survives(&c, &a, "late.bin").await;
    assert!(c.node(3).meta.metrics().snapshot.is_some(), "by a snapshot");
}

/// An empty object left by such a replay before goes at the next start; one
/// with some bytes stays for fsck, which keeps them if they are all there is.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn empty_copies_are_retired_and_partial_ones_kept() {
    let mut c = TestCluster::start(3).await;
    let a = create_file(&c, 1, "empty.bin", b"0123456789").await;
    replicate(&c, &a, 1, 3).await;
    let p = create_file(&c, 3, "partial.bin", b"0123456789").await;
    let z = create_file(&c, 3, "zero.bin", b"").await;
    c.converge().await;
    let (ka, kp) = (
        ObjectKey::new(a.id, a.generation),
        ObjectKey::new(p.id, p.generation),
    );
    let store = c.node(3).data.store().clone();
    c.stop(3).await;
    std::fs::write(store.path(ka), b"").unwrap();
    std::fs::write(store.path(kp), b"01234").unwrap();
    c.restart(3).await;
    real_copy_survives(&c, &a, "empty.bin").await;
    assert_eq!(std::fs::read(store.path(kp)).unwrap(), b"01234");
    assert_eq!(listed(&c, p.id), [3]);
    assert_eq!(listed(&c, z.id), [3], "an empty file's copy is empty");
}

/// Nothing that is only on its way is reported as lost: a file being
/// written (new, or a copy turned into the working object, whose sizes the
/// metadata does not know yet) and a copy still being made.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn reconcile_leaves_unfinished_objects_alone() {
    let mut c = TestCluster::start(3).await;
    let old = create_file(&c, 3, "edited.bin", b"0123456789").await;
    let coming = create_file(&c, 1, "coming.bin", b"0123456789").await;
    c.converge().await;
    // Written from the first moment on, while node 3 is catching up.
    c.stop(3).await;
    c.restart(3).await;
    c.eventually("session", Duration::from_secs(8), |c| {
        c.node(3).data.session().is_some()
    })
    .await;
    let v = &c.node(3).vfs;
    let (new, fh, _) = v
        .create(
            FileId::ROOT,
            b"new.bin",
            0o644,
            oflags::WRONLY | oflags::EXCL,
        )
        .await
        .unwrap();
    v.write(fh, 0, b"abc".to_vec()).await.unwrap();
    let (eh, _) = v.open(old.id, oflags::RDWR).await.unwrap();
    v.write(eh, 0, b"X".to_vec()).await.unwrap();
    v.setattr(old.id, None, Some(4), None, None, Some(eh))
        .await
        .unwrap();
    let kc = ObjectKey::new(coming.id, coming.generation);
    let st = c.node(3).data.store().begin_staging(kc).unwrap();
    for _ in 0..5 {
        let r = c.node(3).data.reconcile().await.unwrap();
        assert_eq!((r.missing, r.deleted), (vec![], vec![]));
        assert_eq!((r.recreated, r.rekeyed), (vec![], vec![]));
    }
    std::os::unix::fs::FileExt::write_all_at(st.file(), b"0123456789", 0).unwrap();
    c.node(3).data.store().commit_staging(st).unwrap();
    v.write(fh, 3, b"def".to_vec()).await.unwrap();
    v.release(fh, None).await;
    v.release(eh, None).await;
    c.eventually("both files settled", Duration::from_secs(5), |c| {
        [new.id, old.id].iter().all(|f| {
            c.attr(1, *f)
                .is_some_and(|a| a.gen_state == GenState::Stable)
        })
    })
    .await;
    assert_eq!(read(&c, 1, new.id).await, b"abcdef");
    assert_eq!(read(&c, 1, old.id).await, b"X123");
}

/// A host that crashed has its fsck in place of the first check. A snapshot
/// that reaches it later, while it runs, must be reconciled all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn crashed_node_reports_lost_replicas_after_a_later_snapshot() {
    let mut c = TestCluster::start(3).await;
    let a = create_file(&c, 1, "big.bin", b"0123456789").await;
    replicate(&c, &a, 1, 3).await;
    c.converge().await;
    c.power_loss(3, None).await;
    c.restart(3).await; // returns once its fsck is done and it is admitted
    assert!(c.node(3).recovery.is_some(), "a crash start");
    assert_eq!(listed(&c, a.id), [1, 3], "its copy was fine");

    c.partition(&[3], &[1, 2]);
    c.eventually("a leader without node 3", Duration::from_secs(8), |c| {
        c.node(1).meta.leader().is_some_and(|l| l != NodeId(3))
    })
    .await;
    let key = ObjectKey::new(a.id, a.generation);
    std::fs::remove_file(c.node(3).data.store().path(key)).unwrap();
    for i in 0..20 {
        let r = c.node(1).meta.propose(mkdir(&format!("d{i}"))).await;
        r.unwrap();
    }
    assert!(c.node(3).meta.metrics().snapshot.is_none());
    heal_by_snapshot(&c).await;
    real_copy_survives(&c, &a, "big.bin").await;
}

/// Node 3 misses some entries and gets a snapshot instead, installed when
/// this returns. What it does about the snapshot has only begun.
#[cfg(debug_assertions)]
async fn snapshot_to_3(c: &TestCluster, name: &str) {
    c.partition(&[3], &[1, 2]);
    c.eventually("a leader without node 3", Duration::from_secs(8), |c| {
        c.node(1).meta.leader().is_some_and(|l| l != NodeId(3))
    })
    .await;
    for i in 0..5 {
        let r = c.node(1).meta.propose(mkdir(&format!("{name}{i}"))).await;
        r.unwrap();
    }
    heal_by_snapshot(c).await;
}

/// Healing from a new leader that still has the log would skip the
/// snapshot and the replica check that the test is exercising.
async fn heal_by_snapshot(c: &TestCluster) {
    let mut at = u64::MAX;
    for n in [1, 2] {
        c.node(n).meta.compact_now().await.unwrap();
        at = at.min(c.node(n).meta.metrics().snapshot.unwrap().index());
    }
    // Make the snapshot's metadata durable across voters {1, 2} so node 3's
    // post-snapshot reconciliation can delete unlisted objects immediately.
    c.node(1).vfs.sync_metadata().await.unwrap();
    c.heal();
    c.eventually("the snapshot", Duration::from_secs(8), |c| {
        let s = c.node(3).meta.metrics().snapshot;
        s.is_some_and(|s| s.index() >= at)
    })
    .await;
}

/// Stops whoever runs the hook next: tells when that is, and waits to be let
/// go (or for the test to end).
#[cfg(debug_assertions)]
fn pause(
    hook: &nest_store::Hook,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (there, reached) = tokio::sync::oneshot::channel();
    let (go, wait) = std::sync::mpsc::channel::<()>();
    *hook.0.lock().unwrap() = Some(Box::new(move || {
        let _ = there.send(());
        // Other tasks may be queued behind this thread's.
        tokio::task::block_in_place(|| wait.recv()).ok();
    }));
    (reached, go)
}

/// Two checks find the same copy missing. One's retirement is slow; by the
/// time it is made, the copy may be back and must stay.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_slow_retirement_never_hits_a_restored_copy() {
    let c = TestCluster::start(3).await;
    let a = create_file(&c, 1, "big.bin", b"0123456789").await;
    replicate(&c, &a, 1, 3).await;
    c.converge().await;
    // The first check after the start is over: it lets object work in.
    write_and_remove(&c, 3, "warm").await.unwrap();
    let key = ObjectKey::new(a.id, a.generation);
    std::fs::remove_file(c.node(3).data.store().path(key)).unwrap();
    let (slow, go) = pause(&c.node(3).data.before_retire);
    snapshot_to_3(&c, "a").await;
    tokio::time::timeout(Duration::from_secs(5), slow)
        .await
        .unwrap()
        .unwrap();
    snapshot_to_3(&c, "b").await;
    // Without the claim the second check retires it now.
    for _ in 0..100 {
        if listed(&c, a.id) == [1] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    c.converge().await; // node 3 knows it, too
    let v = c.node(3).vfs.clone();
    let mut back = tokio::spawn(async move { v.replicate_here(a.id).await });
    let early = tokio::time::timeout(Duration::from_secs(1), &mut back).await;
    go.send(()).unwrap();
    let restored = match early {
        Ok(r) => r.unwrap(),
        Err(_) => back.await.unwrap(),
    };
    assert_eq!(restored, Ok(10));
    // The slow retirement and what it sets off are over.
    tokio::time::sleep(Duration::from_millis(500)).await;
    c.converge().await;
    assert_eq!(listed(&c, a.id), [1, 3]);
    let bytes = std::fs::read(c.node(3).data.store().path(key)).unwrap();
    assert_eq!(bytes, b"0123456789");
}

/// A second snapshot arrives while the first is still being checked, and a
/// file here is being replaced. The second check must not run next to the
/// writer: it would cut off what was just written.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn overlapping_checks_never_truncate_new_bytes() {
    second_check_waits_for_the_writer(false).await;
}

/// The same when the first check is the one after a start.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_snapshot_during_the_first_check_never_truncates_new_bytes() {
    second_check_waits_for_the_writer(true).await;
}

#[cfg(debug_assertions)]
async fn second_check_waits_for_the_writer(after_start: bool) {
    let mut c = TestCluster::start(3).await;
    let a = create_file(&c, 3, "edited.bin", b"0123456789").await;
    c.converge().await;
    if after_start {
        // Cut off, it cannot begin its first check before the snapshot.
        c.stop(3).await;
        c.partition(&[3], &[1, 2]);
        c.restart(3).await;
    } else {
        write_and_remove(&c, 3, "warm").await.unwrap();
    }
    let st = c.node(3).data.store().clone();
    // Pause the first check under its exclusive `work` lock so a second
    // snapshot and a writer overlap with it.
    let (first, go_first) = pause(&c.node(3).data.before_reconcile);
    snapshot_to_3(&c, "a").await;
    // A request sent while cut off may take 5 s to fail.
    tokio::time::timeout(Duration::from_secs(15), first)
        .await
        .unwrap()
        .unwrap();
    c.eventually("session", Duration::from_secs(15), |c| {
        c.node(3).data.session().is_some()
    })
    .await;
    let v = c.node(3).vfs.clone();
    let mut writer = tokio::spawn(async move {
        let flags = oflags::WRONLY | oflags::TRUNC;
        let (fh, _) = v.open(a.id, flags).await.unwrap();
        v.write(fh, 0, b"new".to_vec()).await.unwrap();
        v.release(fh, None).await;
    });
    c.eventually("ownership", Duration::from_secs(5), |c| {
        c.attr(3, a.id).is_some_and(|a| a.owner == Some(NodeId(3)))
    })
    .await;
    let (second, go_second) = pause(&st.after_rekey);
    snapshot_to_3(&c, "b").await;
    // Only without the lock does the second check get anywhere now.
    let _ = tokio::time::timeout(Duration::from_secs(1), second).await;
    go_first.send(()).unwrap();
    let early = tokio::time::timeout(Duration::from_secs(1), &mut writer).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = go_second.send(());
    match early {
        Ok(r) => r.unwrap(),
        Err(_) => writer.await.unwrap(),
    }
    c.eventually("settled", Duration::from_secs(5), |c| {
        c.attr(1, a.id)
            .is_some_and(|a| a.gen_state == GenState::Stable)
    })
    .await;
    // The second check is over.
    c.node(3).data.reconcile().await.unwrap();
    let now = c.attr(3, a.id).unwrap();
    let key = ObjectKey::new(a.id, now.generation);
    assert_eq!(std::fs::read(st.path(key)).unwrap(), b"new");
    assert_eq!(read(&c, 1, a.id).await, b"new");
}

/// Asked to prepare an object for a file that is long finished (as by a
/// replay of the log) while the metadata cannot be read: that is no reason to
/// make an empty copy. For a file being written it is done once it can be.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn unreadable_metadata_leaves_no_empty_copy() {
    use std::sync::atomic::Ordering::SeqCst;
    let c = TestCluster::start(3).await;
    write_and_remove(&c, 3, "warm").await.unwrap();
    let n = c.node(3);
    let st = n.data.store().clone();
    // Object work waits for a check that is stopped at something to delete.
    drop(
        st.create(ObjectKey::new(FileId(1 << 40), Generation(1)))
            .unwrap(),
    );
    let (reached, go) = pause(&st.before_delete);
    let d = n.data.clone();
    let check = tokio::spawn(async move { d.reconcile().await });
    reached.await.unwrap();
    let create = Command::Create {
        parent: FileId::ROOT,
        name: b"done".to_vec(),
        perm: 0o644,
        node: NodeId(3),
        exclusive: true,
        now: now(),
    };
    let Reply::Created(cr) = n.meta.propose(create).await.unwrap() else {
        panic!("not created")
    };
    let finalize = Command::Finalize {
        file: cr.attr.id,
        epoch: cr.attr.epoch,
        size: 10,
        mtime: now(),
        now: now(),
    };
    n.meta.propose(finalize).await.unwrap();
    n.data.failing_reads.store(2, SeqCst);
    go.send(()).unwrap();
    check.await.unwrap().unwrap();
    let key = ObjectKey::new(cr.attr.id, cr.attr.generation);
    c.eventually("both reads failed", Duration::from_secs(5), |c| {
        c.node(3).data.failing_reads.load(SeqCst) == 0
    })
    .await;
    // Tried again, now with an answer: there is nothing to prepare.
    let ready = tokio::time::timeout(Duration::from_secs(1), n.data.wait_ready(key));
    let ready = ready.await.is_ok();
    assert!(!st.exists(key), "an empty copy of a finished file");
    assert!(!ready, "ready without being written");

    n.data.failing_reads.store(1, SeqCst);
    write_and_remove(&c, 3, "next").await.unwrap();
}

/// Write and remove a file through node `on`; the object goes too.
async fn write_and_remove(c: &TestCluster, on: u64, name: &str) -> NestResult<()> {
    let v = &c.node(on).vfs;
    let flags = oflags::WRONLY | oflags::EXCL;
    let (a, fh, _) = v
        .create(FileId::ROOT, name.as_bytes(), 0o644, flags)
        .await?;
    v.write(fh, 0, b"abc".to_vec()).await?;
    v.release(fh, None).await;
    c.eventually("settled", Duration::from_secs(5), |c| {
        c.attr(on, a.id)
            .is_some_and(|a| a.gen_state == GenState::Stable)
    })
    .await;
    assert_eq!(read(c, on, a.id).await, b"abc");
    let key = ObjectKey::new(a.id, a.generation);
    v.unlink(FileId::ROOT, name.as_bytes()).await?;
    c.eventually("orphan metadata removed", Duration::from_secs(5), |c| {
        c.attr(on, a.id).is_none()
    })
    .await;
    v.sync_metadata().await?;
    c.eventually("object removed", Duration::from_secs(5), |c| {
        !c.node(on).data.store().exists(key)
    })
    .await;
    Ok(())
}

/// File work waits for the first check after a start, never for good: not
/// on a cluster of one, nor after a start without a majority, where writes
/// are refused rather than left hanging.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn file_work_goes_on_after_any_start() {
    let mut one = TestCluster::start(1).await;
    write_and_remove(&one, 1, "a").await.unwrap();
    one.stop(1).await;
    one.restart(1).await;
    write_and_remove(&one, 1, "b").await.unwrap();

    let mut c = TestCluster::start(3).await;
    for i in 1..=3 {
        c.stop(i).await;
    }
    c.restart(1).await;
    let began = std::time::Instant::now();
    let r = write_and_remove(&c, 1, "alone").await;
    assert!(r.is_err(), "no majority");
    assert!(began.elapsed() < Duration::from_secs(15));
    c.restart_many(&[2, 3]).await;
    c.wait_leader().await;
    write_and_remove(&c, 1, "together").await.unwrap();
}

#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fsck_timeout_keeps_the_claim_until_retirement_settles() {
    use nest_data::fsck::Action;
    let c = TestCluster::start(3).await;
    let a = create_file(&c, 1, "late.bin", b"0123456789").await;
    replicate(&c, &a, 1, 3).await;
    c.converge().await;
    write_and_remove(&c, 3, "warm").await.unwrap();
    let n = c.node(3);
    let key = ObjectKey::new(a.id, a.generation);
    let path = n.data.store().path(key);
    std::fs::remove_file(&path).unwrap();
    let (slow, go) = pause(&n.data.before_retire);
    let opts = repair_opts();
    let report = tokio::time::timeout(Duration::from_secs(10), n.vfs.fsck(&opts))
        .await
        .unwrap()
        .unwrap();
    slow.await.unwrap();
    assert_eq!(report.lost(), 0);
    assert!(
        report
            .findings
            .iter()
            .any(|f| matches!(f.action, Action::OutcomeUnknown { recovery: None }))
    );
    assert!(
        n.data
            .try_claim(NodeId(3).live_store(), n.data.store(), key)
            .is_none()
    );
    let v = n.vfs.clone();
    let mut restore = tokio::spawn(async move { v.replicate_here(a.id).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut restore)
            .await
            .is_err()
    );
    go.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), restore)
            .await
            .unwrap()
            .unwrap(),
        Ok(10)
    );
    c.converge().await;
    assert_eq!(listed(&c, a.id), [1, 3]);
    assert_eq!(std::fs::read(path).unwrap(), b"0123456789");
}

#[cfg(debug_assertions)]
fn repair_opts() -> nest_data::fsck::FsckOptions {
    use nest_data::fsck::{FsckOptions, Orphans};
    FsckOptions {
        repair: true,
        orphans: Orphans::Quarantine,
        deep: false,
        recheck: false,
        settle_owned: false,
        min_age: Duration::ZERO,
        host: "n3".into(),
        stamp: "late".into(),
    }
}

#[cfg(debug_assertions)]
fn saved_bytes(c: &TestCluster) -> Vec<u8> {
    let id =
        [".lost+found", "late", "n3", "only.bin"]
            .into_iter()
            .fold(FileId::ROOT, |parent, name| {
                c.lookup(3, parent, name)
                    .expect("salvaged before retirement")
            });
    let a = c.attr(3, id).unwrap();
    std::fs::read(
        c.node(3)
            .data
            .store()
            .path(ObjectKey::new(id, a.generation)),
    )
    .unwrap()
}

#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fsck_saves_last_bytes_before_a_late_retirement() {
    let c = TestCluster::start(3).await;
    let a = create_file(&c, 3, "only.bin", b"0123456789").await;
    write_and_remove(&c, 3, "warm").await.unwrap();
    let n = c.node(3);
    let key = ObjectKey::new(a.id, a.generation);
    let path = n.data.store().path(key);
    std::fs::write(&path, b"0123").unwrap();
    let (slow, go) = pause(&n.data.before_retire);
    let report = tokio::time::timeout(Duration::from_secs(10), n.vfs.fsck(&repair_opts()))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), slow)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.lost(), 0);
    assert!(report.findings.iter().any(|f| matches!(&f.action, nest_data::fsck::Action::OutcomeUnknown { recovery: Some(dir) } if dir == "/.lost+found/late")));
    assert_eq!(saved_bytes(&c), b"0123");
    go.send(()).unwrap();
    let claim = tokio::time::timeout(
        Duration::from_secs(10),
        n.data.claim(NodeId(3).live_store(), n.data.store(), key),
    )
    .await
    .unwrap();
    drop(claim);
    c.converge().await;
    assert!(listed(&c, a.id).is_empty());
    assert_eq!(saved_bytes(&c), b"0123");
}

#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fsck_salvage_failure_keeps_the_original() {
    let c = TestCluster::start(3).await;
    let a = create_file(&c, 3, "only.bin", b"0123456789").await;
    create_file(&c, 3, ".lost+found", b"occupied").await;
    write_and_remove(&c, 3, "warm").await.unwrap();
    let n = c.node(3);
    let path = n.data.store().path(ObjectKey::new(a.id, a.generation));
    std::fs::write(&path, b"0123").unwrap();
    let report = n.vfs.fsck(&repair_opts()).await.unwrap();
    assert!(
        report
            .findings
            .iter()
            .any(|f| matches!(f.action, nest_data::fsck::Action::Failed { .. }))
    );
    c.converge().await;
    assert_eq!(listed(&c, a.id), [3]);
    assert_eq!(std::fs::read(path).unwrap(), b"0123");
}

#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fsck_cancel_then_restart_keeps_last_bytes() {
    let mut c = TestCluster::start(3).await;
    let a = create_file(&c, 3, "only.bin", b"0123456789").await;
    write_and_remove(&c, 3, "warm").await.unwrap();
    let n = c.node(3);
    let key = ObjectKey::new(a.id, a.generation);
    std::fs::write(n.data.store().path(key), b"0123").unwrap();
    let (slow, go) = pause(&n.data.before_retire);
    let v = n.vfs.clone();
    let caller = tokio::spawn(async move { v.fsck(&repair_opts()).await });
    tokio::time::timeout(Duration::from_secs(10), slow)
        .await
        .unwrap()
        .unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert!(
        n.data
            .try_claim(NodeId(3).live_store(), n.data.store(), key)
            .is_none()
    );
    assert_eq!(saved_bytes(&c), b"0123");
    c.stop(3).await;
    go.send(()).unwrap();
    c.restart(3).await;
    c.converge().await;
    assert_eq!(saved_bytes(&c), b"0123");
}

#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn holder_check_salvages_partial_when_another_is_missing() {
    let c = TestCluster::start(3).await;
    let a = create_file(&c, 3, "only.bin", b"0123456789").await;
    replicate(&c, &a, 3, 1).await;
    c.converge().await;
    let key = ObjectKey::new(a.id, a.generation);
    std::fs::remove_file(c.node(1).data.store().path(key)).unwrap();
    std::fs::write(c.node(3).data.store().path(key), b"0123").unwrap();
    c.node(3).vfs.fsck(&repair_opts()).await.unwrap();
    assert_eq!(saved_bytes(&c), b"0123");
}

/// Model the restart window before retirement applies. Metadata still
/// lists the old copy, so a read must reject it without waiting for cleanup.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn stable_reads_skip_wrong_size_before_retirement() {
    let c = TestCluster::start(3).await;
    let bytes = b"0123456789";
    for (name, bad) in [
        ("empty", &b""[..]),
        ("short", b"01234"),
        ("long", b"0123456789x"),
    ] {
        let a = create_file(&c, 1, name, bytes).await;
        replicate(&c, &a, 1, 3).await;
        c.converge().await;
        let key = ObjectKey::new(a.id, a.generation);
        let data = &c.node(3).data;
        let path = data.store().path(key);
        std::fs::write(&path, bad).unwrap();
        assert_eq!(read(&c, 3, a.id).await, bytes);
        assert!(data.servable_local(key).is_none());
        assert_eq!(std::fs::read(path).unwrap(), bad);
        assert_eq!(listed(&c, a.id), [1, 3]);
    }
    let z = create_file(&c, 3, "zero", b"").await;
    c.converge().await;
    assert!(c.node(3).data.servable(ObjectKey::new(z.id, z.generation)));
}
