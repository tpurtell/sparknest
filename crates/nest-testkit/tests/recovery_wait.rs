//! Reads ride out a leader change or a short loss of metadata quorum
//! (ADR-056): they keep retrying for the cluster's read recovery wait, a
//! setting every host reads live, instead of failing with EIO at once.

use nest_data::vfs::oflags;
use nest_meta::Command;
use nest_testkit::TestCluster;
use nest_types::*;
use std::time::{Duration, Instant};

async fn ready(n: u64) -> TestCluster {
    ready_with(n, nest_testkit::fast_tuning()).await
}

/// Reads do not wait for a host that may be restarting.
async fn ready_failing_fast(n: u64) -> TestCluster {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.vfs.restart_wait = Duration::ZERO;
    ready_with(n, tuning).await
}

async fn ready_with(n: u64, tuning: sparknestd::Tuning) -> TestCluster {
    let c = TestCluster::start_with(n, tuning).await;
    c.eventually(
        "all nodes serving with sessions",
        Duration::from_secs(8),
        |c| (1..=n).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some()),
    )
    .await;
    c
}

async fn file(c: &TestCluster, node: u64, name: &str, content: &[u8]) -> FileId {
    let v = &c.node(node).vfs;
    let (a, fh, _) = v
        .create(FileId::ROOT, name.as_bytes(), 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, content.to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("file stable", Duration::from_secs(5), |c| {
        c.attr(node, a.id)
            .is_some_and(|a| a.gen_state == GenState::Stable)
    })
    .await;
    c.converge().await;
    a.id
}

async fn set_wait(c: &TestCluster, ms: Option<u64>) {
    c.node(1)
        .meta
        .propose(Command::SetSetting {
            name: Setting::ReadRecoveryWait.name().into(),
            value: ms,
        })
        .await
        .unwrap();
    c.converge().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_setting_reaches_every_host() {
    let c = ready(3).await;
    for i in 1..=3 {
        assert_eq!(
            c.node(i).vfs.setting(Setting::ReadRecoveryWait),
            Setting::ReadRecoveryWait.default_value()
        );
    }
    set_wait(&c, Some(1234)).await;
    c.eventually("every host sees 1234 ms", Duration::from_secs(5), |c| {
        (1..=3).all(|i| c.node(i).vfs.setting(Setting::ReadRecoveryWait) == 1234)
    })
    .await;
    set_wait(&c, None).await;
    c.eventually(
        "every host back on the default",
        Duration::from_secs(5),
        |c| {
            (1..=3).all(|i| {
                c.node(i).vfs.setting(Setting::ReadRecoveryWait)
                    == Setting::ReadRecoveryWait.default_value()
            })
        },
    )
    .await;
}

/// A host cut off from the others for less than the wait loses its read
/// lease, yet a read of its own copy completes once it is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_waits_out_a_short_loss_of_quorum() {
    let c = ready(3).await;
    set_wait(&c, Some(6_000)).await;
    let f = file(&c, 2, "weights", b"expert shard").await;
    let v2 = &c.node(2).vfs;
    let (fh, _) = v2.open(f, 0).await.unwrap();
    c.partition(&[2], &[1, 3]);
    c.eventually("node 2's lease lapsed", Duration::from_secs(5), |c| {
        !c.node(2).data.lease_valid()
    })
    .await;
    let heal_after = Duration::from_millis(1500);
    let t = Instant::now();
    let read = v2.read(fh, 0, 64);
    let heal = async {
        tokio::time::sleep(heal_after).await;
        c.heal();
    };
    let (r, ()) = tokio::join!(read, heal);
    assert_eq!(r.unwrap(), b"expert shard");
    assert!(t.elapsed() >= heal_after, "served while cut off");
    v2.release(fh, None).await;
}

/// The leader steps away mid-read: readers on other hosts carry on.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_waits_out_a_leader_change() {
    let mut c = ready(3).await;
    let leader = c.wait_leader().await;
    let reader = (1..=3).find(|i| *i != leader).unwrap();
    let f = file(&c, reader, "weights", b"still here").await;
    let v = c.node(reader).vfs.clone();
    let (fh, _) = v.open(f, 0).await.unwrap();
    c.stop(leader).await;
    // Reads during the election succeed (they wait for the new leader).
    for _ in 0..20 {
        assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"still here");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    v.release(fh, None).await;
}

/// Past the wait, the read fails (EIO at the mount) rather than hanging.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_fails_once_the_wait_is_spent() {
    let c = ready(3).await;
    set_wait(&c, Some(1_000)).await;
    let f = file(&c, 2, "weights", b"x").await;
    let v2 = &c.node(2).vfs;
    let (fh, _) = v2.open(f, 0).await.unwrap();
    c.partition(&[2], &[1, 3]);
    c.eventually("node 2's lease lapsed", Duration::from_secs(5), |c| {
        !c.node(2).data.lease_valid()
    })
    .await;
    let t = Instant::now();
    let r = v2.read(fh, 0, 64).await;
    let took = t.elapsed();
    assert!(matches!(r, Err(NestError::Unavailable(_))), "{r:?}");
    assert!(took >= Duration::from_millis(900), "gave up after {took:?}");
    assert!(took < Duration::from_secs(4), "waited {took:?}");
    c.heal();
    v2.release(fh, None).await;
}

/// Open on the reader before granting a rewrite to the only holder.
/// Return the handle once the reader has applied the grant.
async fn start_rewrite(c: &TestCluster, f: FileId, owner: u64, reader: u64) -> u64 {
    let r = c.node(reader);
    let (fh, _) = r.vfs.open(f, 0).await.unwrap();
    let grant = Command::AcquireOwner {
        file: f,
        node: NodeId(owner),
        expect_gen: c.attr(reader, f).unwrap().generation,
        truncate: false,
        now: Timestamp::now(),
    };
    r.meta.propose(grant).await.unwrap();
    fh
}

async fn read_as_a_rewrite_starts(
    c: &TestCluster,
    f: FileId,
    owner: u64,
    reader: u64,
) -> NestResult<Vec<u8>> {
    let fh = start_rewrite(c, f, owner, reader).await;
    let v = &c.node(reader).vfs;
    let got = v.read(fh, 0, 64).await;
    v.release(fh, None).await;
    got
}

/// Keep the worker of `owner` that would prepare a rewrite of `f` busy, with
/// deleting another file, until the sender is dropped.
#[cfg(debug_assertions)]
async fn hold_worker(c: &TestCluster, owner: u64, f: FileId) -> std::sync::mpsc::Sender<()> {
    let v = &c.node(owner).vfs;
    // before_delete is shared by all shards. A checkpoint can release old
    // deletes together, so drain earlier work and unlink only the matching spare.
    c.node(owner).data.drain_ops().await;
    let mut seq = 0u64;
    let (spare_id, spare_name) = loop {
        seq += 1;
        let name = format!("spare-{}-{seq}", f.0);
        let id = file(c, owner, &name, b"x").await;
        if id.0 % 8 == f.0 % 8 {
            break (id, name);
        }
    };
    let (busy, is_busy) = tokio::sync::oneshot::channel();
    let (hold, held) = std::sync::mpsc::channel();
    let store = c.node(owner).data.store();
    *store.before_delete.0.lock().unwrap() = Some(Box::new(move || {
        let _ = busy.send(());
        let _ = held.recv();
    }));
    v.unlink(FileId::ROOT, spare_name.as_bytes()).await.unwrap();
    c.eventually("spare deleted in metadata", Duration::from_secs(5), |c| {
        c.attr(owner, spare_id).is_none()
    })
    .await;
    v.sync_metadata().await.unwrap();
    is_busy.await.unwrap();
    hold
}

/// The owner of a file being rewritten moves its copy into place on a worker
/// of its own, so it may know of the rewrite before the new generation is
/// there. A read in between, on any host, waits for it, even where reads do
/// not wait for restarts.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_waits_for_the_owner_to_prepare_a_rewrite() {
    let c = ready_failing_fast(3).await;
    let owner = 1;
    let mut failed = Vec::new();
    for reader in [2, owner] {
        let f = file(&c, owner, "weights", b"old bytes").await;
        let hold = hold_worker(&c, owner, f).await;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(400)).await;
            drop(hold);
        });
        let r = read_as_a_rewrite_starts(&c, f, owner, reader).await;
        if r.as_deref() != Ok(b"old bytes") {
            failed.push((reader, r));
        }
        let v = &c.node(owner).vfs;
        v.unlink(FileId::ROOT, b"weights").await.unwrap();
        c.eventually("weights deleted in metadata", Duration::from_secs(5), |c| {
            c.attr(owner, f).is_none()
        })
        .await;
        c.node(owner).data.drain_ops().await;
    }
    assert!(failed.is_empty(), "(reader, result): {failed:?}");
}

/// If the owner never gets there, the read fails after one lease.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_a_rewrite_that_never_settles_fails_after_a_lease() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.lease = Duration::from_secs(2);
    let c = ready_with(3, tuning).await;
    let f = file(&c, 1, "weights", b"old bytes").await;
    let _hold = hold_worker(&c, 1, f).await;
    let t = Instant::now();
    let r = read_as_a_rewrite_starts(&c, f, 1, 2).await;
    let took = t.elapsed();
    assert_eq!(r, Err(NestError::Stale));
    assert!(
        took >= Duration::from_millis(1900),
        "gave up after {took:?}"
    );
    assert!(took < Duration::from_millis(2700), "waited {took:?}");
}

/// Nor does it get a second lease when the owner goes away and comes back
/// meanwhile.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_restart_does_not_extend_the_wait_for_a_rewrite() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.lease = Duration::from_secs(4);
    let c = ready_with(3, tuning).await;
    let owner = c.wait_leader().await % 3 + 1;
    let reader = (1..=3)
        .find(|n| *n != owner && Some(NodeId(*n)) != c.node(owner).meta.leader())
        .unwrap();
    let f = file(&c, owner, "weights", b"old bytes").await;
    let _hold = hold_worker(&c, owner, f).await;
    let t = Instant::now();
    let away = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        c.partition(&[reader], &[owner]);
        tokio::time::sleep(Duration::from_secs(2)).await;
        c.heal();
    };
    let read = read_as_a_rewrite_starts(&c, f, owner, reader);
    let (r, ()) = tokio::join!(async { (read.await, t.elapsed()) }, away);
    assert_eq!(r.0, Err(NestError::Stale));
    // A lease that began again after the restart would end after 6.5 s.
    assert!(
        r.1 >= Duration::from_millis(3900),
        "gave up after {:?}",
        r.1
    );
    assert!(r.1 < Duration::from_millis(5300), "waited {:?}", r.1);
}

/// Nor does such a read keep a daemon from ending.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_waiting_for_a_rewrite_ends_with_the_daemon() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.lease = Duration::from_secs(10);
    let c = ready_with(3, tuning).await;
    let f = file(&c, 1, "weights", b"old bytes").await;
    let _hold = hold_worker(&c, 1, f).await;
    let fh = start_rewrite(&c, f, 1, 2).await;
    let v = &c.node(2).vfs;
    // Only the read may count toward the wait, never opening the handle
    // or replicating the grant. Keep the same read alive across shutdown.
    let mut read = std::pin::pin!(v.read(fh, 0, 64));
    tokio::time::timeout(Duration::from_millis(700), &mut read)
        .await
        .expect_err("the read did not wait for the rewrite");
    v.end_waits();
    let got = tokio::time::timeout(Duration::from_millis(500), read)
        .await
        .expect("the read kept waiting after shutdown");
    assert_eq!(got, Err(NestError::Stale));
    v.release(fh, None).await;
}

/// The owner hears of the rewrite after the reader does.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_waits_for_an_owner_that_is_behind() {
    let mut tuning = nest_testkit::fast_tuning();
    (tuning.election_min_ms, tuning.election_max_ms) = (1000, 2000);
    let c = ready_with(3, tuning).await;
    let leader = c.wait_leader().await;
    let owner = leader % 3 + 1;
    let f = file(&c, owner, "weights", b"old bytes").await;
    let by = Duration::from_millis(300);
    let filter = c.node(owner).rpc.filter();
    filter.slow(NodeId(leader), nest_rpc::service::RAFT, by);
    let r = read_as_a_rewrite_starts(&c, f, owner, leader).await;
    assert_eq!(r.as_deref(), Ok(&b"old bytes"[..]));
}

/// A copy whose only source cannot serve right now (cut off, its lease
/// lapsed) keeps trying instead of skipping the file, and completes once
/// the source is back (ADR-067).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_copy_waits_out_a_source_that_cannot_serve() {
    let c = ready(3).await;
    set_wait(&c, Some(500)).await;
    let f = file(&c, 2, "shard", &[7u8; 64 << 10]).await;
    c.partition(&[2], &[1, 3]);
    c.eventually("node 2's lease lapsed", Duration::from_secs(5), |c| {
        !c.node(2).data.lease_valid()
    })
    .await;
    let v3 = c.node(3).vfs.clone();
    let t = Instant::now();
    let copy = v3.replicate_into(f, NodeId(3).live_store());
    let heal = async {
        tokio::time::sleep(Duration::from_millis(2_000)).await;
        c.heal();
    };
    let (r, ()) = tokio::join!(copy, heal);
    // Longer than the read recovery wait set above: copies wait longer.
    assert!(r.is_ok(), "{r:?}");
    assert!(t.elapsed() >= Duration::from_millis(2_000));
    c.converge().await;
    let (_, copies) = v3.copies(f).unwrap();
    assert!(copies.iter().any(|c| c.store == "n3"), "{copies:?}");
}

/// One CPU's FUSE ring has two slots, held until reply. Queue a listing
/// behind reads of the only copy on a stopped host, on that same budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_holder_does_not_starve_the_mount() {
    let mut c = ready_failing_fast(3).await;
    let reader = c.wait_leader().await;
    let offline = reader % 3 + 1;
    let healthy = offline % 3 + 1;
    let shard = file(&c, offline, "shard", b"remote").await;
    let other = file(&c, healthy, "other", b"healthy").await;
    let shared = file(&c, offline, "shared", b"two copies").await;
    c.node(healthy)
        .vfs
        .replicate_into(shared, NodeId(healthy).live_store())
        .await
        .unwrap();
    c.converge().await;

    let v = c.node(reader).vfs.clone();
    let (fh, _) = v.open(shard, 0).await.unwrap();
    let (good, _) = v.open(other, 0).await.unwrap();
    let (both, _) = v.open(shared, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    c.stop(offline).await;

    let slots = tokio::sync::Semaphore::new(2);
    let blocked = futures::future::join_all((0..32).map(|_| async {
        let _slot = slots.acquire().await.unwrap();
        assert!(matches!(
            v.read(fh, 0, 64).await,
            Err(NestError::Unavailable(_))
        ));
    }));
    let unrelated = async {
        let _slot = slots.acquire().await.unwrap();
        let list = v.readdir_plus(FileId::ROOT, 0, 32).unwrap();
        assert!(list.iter().any(|e| e.attr.id == shard));
        assert_eq!(v.lookup(FileId::ROOT, b"other").await.unwrap().id, other);
        assert_eq!(v.getattr(shard).await.unwrap().size, 6);
        assert_eq!(v.read(good, 0, 64).await.unwrap(), b"healthy");
        assert_eq!(v.read(both, 0, 64).await.unwrap(), b"two copies");
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(biased; blocked, unrelated);
    })
    .await
    .expect("offline reads held the reply slots");
    assert_eq!(v.read(fh, 6, 64).await.unwrap(), b"");

    // Also exercise the actual kernel path where the test host has FUSE.
    if let Some(dir) = c.mount(reader) {
        let joined = tokio::time::timeout(
            Duration::from_secs(2),
            tokio::task::spawn_blocking(move || {
                std::thread::scope(|scope| {
                    for _ in 0..32 {
                        scope.spawn(|| {
                            let error = std::fs::read(dir.join("shard")).unwrap_err();
                            assert_eq!(error.raw_os_error(), Some(libc::EIO));
                        });
                    }
                    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 3);
                    assert_eq!(std::fs::metadata(dir.join("shard")).unwrap().len(), 6);
                    assert_eq!(std::fs::read(dir.join("other")).unwrap(), b"healthy");
                });
            }),
        )
        .await;
        c.node(reader).unmount();
        joined.expect("FUSE mount stalled").unwrap();
    }

    c.restart(offline).await;
    c.eventually("holder serving", Duration::from_secs(8), |c| {
        c.node(offline).data.caught_up()
    })
    .await;
    tokio::time::sleep(c.tuning.lease).await;
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    for handle in [fh, good, both] {
        v.release(handle, None).await;
    }
}

/// A black hole looks connected. Once detected, exactly one read may
/// wait on the recheck. Other handles must not queue behind that probe.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_holder_gets_only_one_slow_recheck() {
    let c = ready_failing_fast(3).await;
    let healthy = c.wait_leader().await;
    let reader = healthy % 3 + 1;
    let quiet = reader % 3 + 1;
    let f = file(&c, quiet, "shard", b"remote").await;
    let other = file(&c, healthy, "other", b"healthy").await;
    let v = &c.node(reader).vfs;
    let (fh, _) = v.open(f, 0).await.unwrap();
    let (second, _) = v.open(f, 0).await.unwrap();
    let (good, _) = v.open(other, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    c.node(reader).rpc.filter().mute(NodeId(quiet));
    let lease = c.tuning.lease;
    let first = tokio::time::timeout(3 * lease, v.read(fh, 0, 64))
        .await
        .unwrap();
    assert!(matches!(first, Err(NestError::Unavailable(_))));
    let mut probe = std::pin::pin!(v.read(fh, 0, 64));
    assert!(futures::poll!(&mut probe).is_pending());
    tokio::time::timeout(lease / 2, async {
        let reads = futures::future::join_all((0..32).map(|_| v.read(second, 0, 64)));
        let (results, bytes) = tokio::join!(reads, v.read(good, 0, 64));
        assert!(
            results
                .iter()
                .all(|r| matches!(r, Err(NestError::Unavailable(_))))
        );
        assert_eq!(bytes.unwrap(), b"healthy");
    })
    .await
    .expect("other reads queued behind the probe");
    // The second wave in the same burst must skip the failed short
    // ping. The ordinary recheck is still pending.
    // Count DATA requests at the silent host: its incoming path still works.
    use std::sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    };
    let attempts = Arc::new(AtomicUsize::new(0));
    let count = attempts.clone();
    let prior = Arc::new(OnceLock::<Arc<dyn nest_rpc::Handler>>::new());
    let inner = prior.clone();
    let wrapped = Arc::new(move |peer, body| {
        if peer == NodeId(reader) {
            count.fetch_add(1, Ordering::Relaxed);
        }
        inner.get().unwrap().call(peer, body)
    });
    let old = c
        .node(quiet)
        .rpc
        .register(nest_rpc::service::DATA, wrapped)
        .unwrap();
    assert!(prior.set(old).is_ok());
    let burst = v.read(second, 0, 64).await;
    assert_eq!(attempts.load(Ordering::Relaxed), 0, "duplicate DATA probe");
    assert!(matches!(burst, Err(NestError::Unavailable(_))));
    tokio::time::sleep(Duration::from_millis(510)).await;
    // A fresh read can now discover recovery without waiting for the
    // older probe to complete.
    c.heal();
    let first = tokio::time::timeout(lease / 2, v.read(second, 0, 64))
        .await
        .expect("healed read waited for an older ping");
    assert_eq!(first.unwrap(), b"remote");
    // The old read can now find the healed peer on its quorum refresh.
    match probe.await {
        Ok(bytes) => assert_eq!(bytes, b"remote"),
        Err(e) => assert!(matches!(e, NestError::Unavailable(_)), "{e:?}"),
    }
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    for handle in [fh, second, good] {
        v.release(handle, None).await;
    }
}

/// A still-valid lease says nothing about contact with the leader now.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_read_waits_when_partitioned_before_lease_expiry() {
    let c = ready(3).await;
    let leader = c.wait_leader().await;
    let reader = leader % 3 + 1;
    let owner = reader % 3 + 1;
    let f = file(&c, owner, "remote", b"back").await;
    let v = &c.node(reader).vfs;
    let (fh, _) = v.open(f, 0).await.unwrap();
    c.partition(&[reader], &[leader, owner]);
    assert!(c.node(reader).data.lease_valid());
    let mut read = std::pin::pin!(v.read(fh, 0, 64));
    assert!(
        tokio::time::timeout(c.tuning.lease / 4, &mut read)
            .await
            .is_err()
    );
    c.heal();
    assert_eq!(read.await.unwrap(), b"back");
    v.release(fh, None).await;
}

/// A follower misses both a new replica and a truncate while cut off.
/// The former holder stays unreachable even when the leader returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn offline_refresh_finds_new_replicas_and_generations() {
    // A learner cannot trigger a new election during the fencing wait.
    let mut c = ready(3).await;
    let leader = c.wait_leader().await;
    let reader = 4;
    let owner = leader % 3 + 1;
    c.add_offgrid(reader).await;
    c.eventually("learner ready", Duration::from_secs(8), |c| {
        c.node(reader).data.caught_up()
    })
    .await;
    c.node(reader).vfs.swap_transports(None, None);
    let stable = file(&c, owner, "stable", b"copy").await;
    let changed = file(&c, owner, "changed", b"old").await;
    let writer = &c.node(leader).vfs;
    let v = &c.node(reader).vfs;
    let (a, _) = v.open(stable, 0).await.unwrap();
    let (b, _) = v.open(changed, 0).await.unwrap();
    c.partition(&[reader], &[1, 2, 3]);
    let mut reads = std::pin::pin!(async { tokio::join!(v.read(a, 0, 64), v.read(b, 0, 64)) });
    assert!(futures::poll!(&mut reads).is_pending());
    writer
        .replicate_into(stable, NodeId(leader).live_store())
        .await
        .unwrap();
    let (fh, _) = writer
        .open(changed, oflags::WRONLY | oflags::TRUNC)
        .await
        .unwrap();
    writer
        .write(fh, 0, b"new generation".to_vec())
        .await
        .unwrap();
    assert_eq!(v.read_order(stable).unwrap(), [NodeId(owner)]);
    assert_ne!(
        c.attr(reader, changed).unwrap().generation,
        c.attr(leader, changed).unwrap().generation
    );
    c.node(reader).rpc.filter().unblock(NodeId(leader));
    c.node(leader).rpc.filter().unblock(NodeId(reader));
    let (copy, new) = reads.await;
    assert_eq!(copy.unwrap(), b"copy");
    assert_eq!(new.unwrap(), b"new generation");
    c.heal();
    writer.release(fh, None).await;
    v.release(a, None).await;
    v.release(b, None).await;
}

/// Delay real served objects until after the reader has given up.
struct HeldSource {
    vfs: std::sync::Arc<nest_data::Vfs>,
    release: tokio::sync::watch::Receiver<bool>,
}

impl nest_fabric::ReadSource for HeldSource {
    fn open_now(&self, _: FileId, _: Generation) -> Option<NestResult<nest_fabric::ServeFile>> {
        None
    }

    fn open(
        &self,
        file: FileId,
        generation: Generation,
    ) -> futures::future::BoxFuture<'static, NestResult<nest_fabric::ServeFile>> {
        let mut release = self.release.clone();
        let v = self.vfs.clone();
        Box::pin(async move {
            release.wait_for(|&go| go).await.unwrap();
            nest_fabric::ReadSource::open(&*v, file, generation).await
        })
    }
}

/// Stalled transport reads must give up their FUSE replies before the
/// data timeout. Their late answers must still be consumed safely.
async fn stalled_bulk(mut c: TestCluster, rdma: bool) {
    use std::sync::{Arc, atomic::Ordering};
    let reader = c.wait_leader().await % 3 + 1;
    let holder = if rdma {
        reader % 3 + 1
    } else {
        c.add_offgrid(4).await;
        c.eventually("TCP lanes", Duration::from_secs(8), |c| {
            c.node(4).data.caught_up()
                && c.node(reader).vfs.lanes().unwrap().connected(NodeId(4)) > 0
        })
        .await;
        4
    };
    let f = file(&c, holder, "bulk", b"remote").await;
    let v = &c.node(reader).vfs;
    let (fh, _) = v.open(f, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 6).await.unwrap(), b"remote");
    let (go, release) = tokio::sync::watch::channel(false);
    let src: Arc<dyn nest_fabric::ReadSource> = Arc::new(HeldSource {
        vfs: c.node(holder).vfs.clone(),
        release,
    });
    let reads = || {
        if rdma {
            v.fabric().unwrap().stats.reads.load(Ordering::Relaxed)
        } else {
            v.lanes().unwrap().stats.reads.load(Ordering::Relaxed)
        }
    };
    let before = reads();
    assert!(before > 0);
    let (tx, rx) = tokio::sync::oneshot::channel();
    if rdma {
        c.node(holder)
            .fabric()
            .unwrap()
            .set_source(Arc::downgrade(&src));
        v.prepare_remote(fh, 0, 6)
            .unwrap()
            .start(Box::new(move |result| {
                tx.send(result.map(|_| ())).unwrap();
            }));
    } else {
        c.node(holder)
            .vfs
            .lanes()
            .unwrap()
            .set_source(Arc::downgrade(&src));
    }
    c.node(reader).rpc.filter().mute(NodeId(holder));
    tokio::time::timeout(Duration::from_secs(5), async {
        assert!(matches!(
            v.read(fh, 0, 6).await,
            Err(NestError::Unavailable(_))
        ));
        if rdma {
            assert!(matches!(rx.await.unwrap(), Err(NestError::Unavailable(_))));
        }
    })
    .await
    .expect("read waited for bulk timeout");
    c.heal();
    go.send(true).unwrap();
    c.eventually(
        "detached transport consumed late reply",
        Duration::from_secs(5),
        |_| reads() > before,
    )
    .await;
    tokio::time::sleep(c.tuning.lease).await;
    assert_eq!(v.read(fh, 0, 6).await.unwrap(), b"remote");
    v.release(fh, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stalled_lane_releases_the_reader() {
    stalled_bulk(ready_failing_fast(3).await, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn stalled_rdma_releases_both_async_and_callback_readers() {
    if nest_fabric::discover(&[]).is_empty() {
        return;
    }
    let mut tuning = nest_testkit::fast_tuning();
    tuning.fabric = Some(nest_fabric::FabricConfig {
        client_slots: 32,
        server_slots: 16,
        window: 16,
        ..Default::default()
    });
    tuning.vfs.restart_wait = Duration::ZERO;
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    stalled_bulk(c, true).await;
}

/// Even with no sole-copy reads, a recovered peer rejoins the rotation.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn replicated_reads_skip_then_restore_a_silent_first_choice() {
    let c = ready(3).await;
    let reader = c.wait_leader().await;
    let a = reader % 3 + 1;
    let b = a % 3 + 1;
    let both = file(&c, a, "both", b"replicated").await;
    c.node(b)
        .vfs
        .replicate_into(both, NodeId(b).live_store())
        .await
        .unwrap();
    c.converge().await;
    let v = &c.node(reader).vfs;
    let order = v.read_order(both).unwrap();
    let quiet = order[0];
    let f = file(&c, quiet.0, "sole", b"only").await;
    let (fh, _) = v.open(f, 0).await.unwrap();
    let (shared, _) = v.open(both, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"only");
    c.node(reader).rpc.filter().mute(quiet);
    assert!(matches!(
        v.read(fh, 0, 64).await,
        Err(NestError::Unavailable(_))
    ));
    assert_eq!(v.read_order(both).unwrap(), [order[1], quiet]);
    let lease = c.tuning.lease;
    let fast = || async {
        let bytes = tokio::time::timeout(lease / 2, v.read(shared, 0, 64))
            .await
            .expect("a probe delayed the healthy holder")
            .unwrap();
        assert_eq!(bytes, b"replicated");
    };
    fast().await;
    // One lease for the background ping, another for the backoff.
    tokio::time::sleep(3 * lease).await;
    c.heal();
    fast().await;
    c.eventually("replica returned to rotation", 2 * lease, |_| {
        v.read_order(both).unwrap() == order
    })
    .await;
    v.release(fh, None).await;
    v.release(shared, None).await;
}

/// A learner retains its TCP sockets while the switch stops delivering
/// frames. Concurrent reads outlive the lease, lose quorum, then recover
/// while the previous peer probe is still in backoff.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_remote_reads_recover_after_a_long_blackout() {
    let mut c = ready(3).await;
    c.add_offgrid(4).await;
    c.eventually("learner ready", Duration::from_secs(8), |c| {
        c.node(4).data.caught_up()
    })
    .await;
    let v = &c.node(4).vfs;
    v.swap_transports(None, None);
    let f = file(&c, 2, "remote", b"back").await;
    let (fh, _) = v.open(f, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"back");
    for host in 1..=3 {
        c.node(4).rpc.filter().mute(NodeId(host));
    }
    let reads = futures::future::join_all((0..8).map(|_| v.read(fh, 0, 64)));
    let heal = async {
        tokio::time::sleep(7 * c.tuning.lease / 2).await;
        assert!(!c.node(4).data.lease_valid());
        c.heal();
    };
    let (results, ()) = tokio::join!(reads, heal);
    for r in results {
        assert_eq!(r.unwrap(), b"back");
    }
    v.release(fh, None).await;
}

/// There is no healthy alternative to serve during a background probe.
/// Let the foreground read own the first check when both peers return.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn all_replicas_down_then_the_first_read_after_healing() {
    let c = ready(4).await;
    let reader = c.wait_leader().await % 4 + 1;
    let a = reader % 4 + 1;
    let b = a % 4 + 1;
    let both = file(&c, a, "both", b"replicated").await;
    c.node(b)
        .vfs
        .replicate_into(both, NodeId(b).live_store())
        .await
        .unwrap();
    let fa = file(&c, a, "a", b"a").await;
    let fb = file(&c, b, "b", b"b").await;
    let v = &c.node(reader).vfs;
    let (ha, _) = v.open(fa, 0).await.unwrap();
    let (hb, _) = v.open(fb, 0).await.unwrap();
    let (shared, _) = v.open(both, 0).await.unwrap();
    for (holder, fh) in [(a, ha), (b, hb)] {
        v.read(fh, 0, 1).await.unwrap();
        c.node(reader).rpc.filter().mute(NodeId(holder));
    }
    let (ra, rb) = tokio::join!(v.read(ha, 0, 1), v.read(hb, 0, 1));
    for r in [ra, rb] {
        assert!(matches!(r, Err(NestError::Unavailable(_))));
    }
    // Make DATA replies slower than a quorum barrier. A reader which
    // skips both probes while they are in flight will return EIO.
    for node in [a, b] {
        use std::sync::{Arc, OnceLock};
        let prior = Arc::new(OnceLock::<Arc<dyn nest_rpc::Handler>>::new());
        let inner = prior.clone();
        let wrapped = Arc::new(move |peer, body| {
            let next = inner.get().unwrap().clone();
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(150)).await;
                next.call(peer, body).await
            }) as futures::future::BoxFuture<'static, Result<bytes::Bytes, String>>
        });
        let original = c
            .node(node)
            .rpc
            .register(nest_rpc::service::DATA, wrapped)
            .unwrap();
        assert!(prior.set(original).is_ok());
    }
    c.heal();
    let first = v.read(shared, 0, 64).await;
    if first.is_err() {
        // Known since 0.10.3: a ping still under way when the hosts come
        // back fails this read. Then the next one has to be right.
        let next = v.read(shared, 0, 64).await;
        println!("the first read: {first:?}; the next one: {next:?}");
    }
    assert_eq!(first.unwrap(), b"replicated");
    for handle in [ha, hb, shared] {
        v.release(handle, None).await;
    }
}

/// Three hosts, one of which holds "shard" alone; reads wait for it until
/// `wait` after its last answer (ADR-099). Returns (cluster, reader, holder,
/// healthy host).
async fn sole_holder(wait: Duration) -> (TestCluster, u64, u64, u64) {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.vfs.restart_wait = wait;
    let c = ready_with(3, tuning).await;
    let reader = c.wait_leader().await;
    let holder = reader % 3 + 1;
    let healthy = holder % 3 + 1;
    file(&c, holder, "shard", b"remote").await;
    file(&c, healthy, "other", b"healthy").await;
    (c, reader, holder, healthy)
}

/// A restart takes seconds and must not fail the reads of files only the
/// restarting host holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn reads_wait_out_a_restart_of_the_only_holder() {
    let (mut c, reader, holder, _) = sole_holder(nest_data::vfs::RESTART_WAIT).await;
    let v = c.node(reader).vfs.clone();
    let shard = v.lookup(FileId::ROOT, b"shard").await.unwrap().id;
    let (fh, _) = v.open(shard, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    c.stop(holder).await;
    let reads: Vec<_> = (0..8)
        .map(|_| {
            let v = v.clone();
            tokio::spawn(async move { v.read(fh, 0, 64).await })
        })
        .collect();
    let mounted = c
        .mount(reader)
        .map(|dir| tokio::task::spawn_blocking(move || std::fs::read(dir.join("shard"))));
    tokio::time::sleep(Duration::from_secs(2)).await;
    c.restart(holder).await;
    for r in reads {
        assert_eq!(r.await.unwrap().unwrap(), b"remote");
    }
    if let Some(m) = mounted {
        assert_eq!(m.await.unwrap().unwrap(), b"remote");
    }
    c.node(reader).unmount();
    v.release(fh, None).await;
}

/// A host that stays off costs one wait, counted from its last answer: later
/// reads do not start it again, and after it they fail at once and leave the
/// mount alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_host_that_stays_off_is_waited_for_once() {
    let wait = nest_data::vfs::RESTART_WAIT;
    let (mut c, reader, holder, _) = sole_holder(wait).await;
    let v = c.node(reader).vfs.clone();
    let shard = v.lookup(FileId::ROOT, b"shard").await.unwrap().id;
    let (fh, _) = v.open(shard, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    let stopping = Instant::now();
    c.stop(holder).await;
    let stopped = Instant::now();
    let ends = futures::future::join_all([0u64, 1, 2, 3].map(|s| {
        let v = v.clone();
        async move {
            tokio::time::sleep(Duration::from_secs(s)).await;
            let r = v.read(fh, 0, 64).await;
            assert!(matches!(r, Err(NestError::Unavailable(_))), "{r:?}");
            Instant::now()
        }
    }))
    .await;
    let last = c.node(reader).rpc.last_answer(NodeId(holder)).unwrap();
    // The last answer is kept in whole milliseconds, rounded down.
    let earliest = stopping + wait - Duration::from_millis(1);
    for (i, end) in ends.iter().enumerate() {
        assert!(
            *end >= earliest,
            "read {i} gave up {:?} early, {:?} after the last answer, which came {:?} after \
             the stop began (or {:?} before it)",
            earliest - *end,
            end.saturating_duration_since(last),
            last.saturating_duration_since(stopping),
            stopping.saturating_duration_since(last)
        );
        let late = end.saturating_duration_since(stopped + wait);
        assert!(late < 2 * c.tuning.lease, "read {i} ended {late:?} late");
    }

    let Some(dir) = c.mount(reader) else { return };
    let done = tokio::task::spawn_blocking(move || {
        let start = Instant::now();
        std::thread::scope(|scope| {
            for _ in 0..64 {
                scope.spawn(|| {
                    let e = std::fs::read(dir.join("shard")).unwrap_err();
                    assert_eq!(e.raw_os_error(), Some(libc::EIO));
                });
            }
            assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 2);
            assert_eq!(std::fs::read(dir.join("other")).unwrap(), b"healthy");
        });
        start.elapsed()
    });
    let took = tokio::time::timeout(Duration::from_secs(30), done).await;
    c.node(reader).unmount();
    let took = took.expect("mount stalled").unwrap();
    assert!(took < Duration::from_secs(2), "{took:?}");
}

/// Reads waiting for a restarting host keep neither a killed process nor a
/// daemon that shuts down.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_waiting_read_ends_with_its_process_and_with_the_daemon() {
    let (mut c, reader, holder, _) = sole_holder(Duration::from_secs(60)).await;
    let Some(dir) = c.mount(reader) else { return };
    // The holder must have answered this host once.
    let v = c.node(reader).vfs.clone();
    let shard = v.lookup(FileId::ROOT, b"shard").await.unwrap().id;
    let (fh, _) = v.open(shard, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    v.release(fh, None).await;
    c.stop(holder).await;
    let cat = |d: &std::path::Path| {
        std::process::Command::new("cat")
            .arg(d.join("shard"))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap()
    };
    let ended = async |mut p: std::process::Child, within: Duration| {
        let start = Instant::now();
        loop {
            if p.try_wait().unwrap().is_some() {
                return;
            }
            assert!(start.elapsed() < within, "cat still there");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let mut killed = cat(&dir);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        killed.try_wait().unwrap().is_none(),
        "the read did not wait"
    );
    killed.kill().unwrap();
    ended(killed, Duration::from_secs(3)).await;

    let waiting = cat(&dir);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let start = Instant::now();
    c.stop(reader).await;
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
    ended(waiting, Duration::from_secs(3)).await;
}

/// Three hosts with a long lease, so that a ping nobody answers hangs for
/// seconds. The one that will fall silent is not the leader and never stands
/// for it: only the reader stops hearing it, so the others could elect it,
/// and then the reader learns of no new copy. Returns (cluster, reader,
/// holder, healthy host).
async fn slow_pings(wait: Duration) -> (TestCluster, u64, u64, u64) {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.vfs.restart_wait = wait;
    tuning.lease = Duration::from_secs(2);
    let c = ready_with(3, tuning).await;
    let healthy = c.wait_leader().await;
    let reader = healthy % 3 + 1;
    let holder = reader % 3 + 1;
    c.node(holder).meta.raft().runtime_config().elect(false);
    (c, reader, holder, healthy)
}

/// Whoever joins the wait late, and whatever ping hangs by then, waiting
/// reads end when the wait does.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn waiting_reads_end_on_time_while_a_ping_hangs() {
    let wait = Duration::from_secs(8);
    let (c, reader, holder, _) = slow_pings(wait).await;
    let f = file(&c, holder, "shard", b"remote").await;
    let v = &c.node(reader).vfs;
    let (fh, _) = v.open(f, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    c.node(reader).rpc.filter().mute(NodeId(holder));
    let silent = Instant::now();
    // From when the first read has found the holder down (5 s) until the
    // wait is nearly over.
    let joins = std::iter::once(0).chain((5200..7980).step_by(20));
    let late = futures::future::join_all(joins.map(|ms| async move {
        tokio::time::sleep(Duration::from_millis(ms)).await;
        let r = v.read(fh, 0, 64).await;
        assert!(matches!(r, Err(NestError::Unavailable(_))), "{r:?}");
        // A read may ping once itself before it joins the others.
        let own = Duration::from_millis(ms) + c.tuning.lease;
        (ms, silent.elapsed().saturating_sub(wait.max(own)))
    }))
    .await;
    let worst = late.iter().max_by_key(|(_, l)| *l).unwrap();
    assert!(worst.1 < Duration::from_millis(500), "late: {late:?}");
}

/// A daemon that ends does not wait for the ping either.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn waiting_reads_end_with_the_daemon_while_a_ping_hangs() {
    let (c, reader, holder, _) = slow_pings(Duration::from_secs(60)).await;
    let f = file(&c, holder, "shard", b"remote").await;
    let v = c.node(reader).vfs.clone();
    let (fh, _) = v.open(f, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    c.node(reader).rpc.filter().mute(NodeId(holder));
    let read = tokio::spawn({
        let v = v.clone();
        async move { v.read(fh, 0, 64).await }
    });
    // Found down after 5 s; the next ping then hangs for 2 s.
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert!(!read.is_finished());
    v.end_waits();
    let r = tokio::time::timeout(Duration::from_millis(400), read)
        .await
        .expect("the read waited for the ping");
    assert!(matches!(r.unwrap(), Err(NestError::Unavailable(_))));
}

/// A copy made during the last ping before the wait, or during the wait,
/// ends it. The reader has lost the quorum too, so that this ping, sent once
/// the quorum is back, takes a whole lease; one of the files gets its copy
/// every 200 ms meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_new_copy_ends_the_wait() {
    let (c, reader, holder, healthy) = slow_pings(Duration::from_secs(25)).await;
    set_wait(&c, Some(20_000)).await;
    let v = &c.node(reader).vfs;
    let mut files = Vec::new();
    for i in 0..24u64 {
        let f = file(&c, holder, &format!("shard{i}"), b"remote").await;
        let fh = v.open(f, 0).await.unwrap().0;
        assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
        files.push((Duration::from_millis(5000 + 200 * i), f, fh));
    }
    let filter = c.node(reader).rpc.filter();
    filter.mute(NodeId(holder));
    filter.mute(NodeId(healthy));
    let start = Instant::now();
    let copier = &c.node(healthy).vfs;
    let reads = futures::future::join_all(files.iter().map(|&(at, f, fh)| async move {
        let copy = async {
            tokio::time::sleep(at).await;
            copier
                .replicate_into(f, NodeId(healthy).live_store())
                .await
                .unwrap();
        };
        let read = async { (v.read(fh, 0, 64).await, start.elapsed()) };
        let ((r, end), ()) = tokio::join!(read, copy);
        (at, r.map(|b| b == b"remote"), end)
    }));
    let quorum = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        filter.unmute(NodeId(healthy));
    };
    let (took, ()) = tokio::join!(reads, quorum);
    for (at, r, end) in &took {
        assert!(
            matches!(r, Ok(true)) && *end < *at + Duration::from_secs(5),
            "copy at {at:?}: {took:?}"
        );
    }
}

/// Once the daemon ends, a copy that turns up in the same moment does not
/// send waiting reads back to work.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn waiting_reads_end_with_the_daemon_though_a_copy_appears() {
    let (c, reader, holder, healthy) = slow_pings(Duration::from_secs(60)).await;
    let f = file(&c, holder, "shard", b"remote").await;
    let v = &c.node(reader).vfs;
    let (fh, _) = v.open(f, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    c.node(reader).rpc.filter().mute(NodeId(holder));
    // They join the wait one by one, so that their looks around, one every
    // 100 ms, are spread over that time.
    let joins = std::iter::once(0).chain((5200..6000).step_by(13));
    let reads = futures::future::join_all(joins.map(|ms| async move {
        tokio::time::sleep(Duration::from_millis(ms)).await;
        v.read(fh, 0, 64).await
    }));
    let end = async {
        tokio::time::sleep(Duration::from_millis(6500)).await;
        c.node(healthy)
            .vfs
            .replicate_into(f, NodeId(healthy).live_store())
            .await
            .unwrap();
        while v.copies(f).unwrap().1.len() < 2 {
            tokio::task::yield_now().await;
        }
        v.end_waits();
    };
    let (got, ()) = tokio::join!(reads, end);
    // Whoever looked before the end may have read the copy.
    let ended = got.iter().filter(|r| r.is_err()).count();
    assert!(ended > got.len() / 2, "{ended} of {}", got.len());
}

/// With a two-second lease the third failed retry leaves eight seconds
/// on the timer. The open TCP socket tells us nothing about healing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn first_read_after_healing_during_eight_second_backoff() {
    let (c, reader, holder, _) = slow_pings(Duration::ZERO).await;
    let f = file(&c, holder, "shard", b"remote").await;
    let v = &c.node(reader).vfs;
    let (fh, _) = v.open(f, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    let rpc = &c.node(reader).rpc;
    rpc.filter().mute(NodeId(holder));
    let lease = c.tuning.lease;
    for delay in [Duration::ZERO, Duration::ZERO, lease, 2 * lease] {
        tokio::time::sleep(delay).await;
        let t = Instant::now();
        let r = v.read(fh, 0, 64).await;
        println!("silent after {delay:?}: {:?} {r:?}", t.elapsed());
        assert!(matches!(r, Err(NestError::Unavailable(_))));
        assert!(t.elapsed() >= lease && rpc.connected(NodeId(holder)));
    }
    c.heal();
    let t = Instant::now();
    let r = v.read(fh, 0, 64).await;
    println!("first read after healing: {:?} {r:?}", t.elapsed());
    assert_eq!(r.unwrap(), b"remote");
    assert!(t.elapsed() < lease);
    v.release(fh, None).await;
}

/// Measure both unrestricted VFS requests and a burst queued entirely on
/// one CPU's ADR-106 budget. The semaphore models admission, not kernel I/O.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "latency measurement, run with --ignored --nocapture"]
async fn healthy_read_behind_256_silent_reads() {
    let (c, reader, holder, healthy) = slow_pings(Duration::ZERO).await;
    let f = file(&c, holder, "shard", b"remote").await;
    let other = file(&c, healthy, "other", b"healthy").await;
    let v = &c.node(reader).vfs;
    let (fh, _) = v.open(f, 0).await.unwrap();
    let (good, _) = v.open(other, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    assert_eq!(v.read(good, 0, 64).await.unwrap(), b"healthy");
    let rpc = &c.node(reader).rpc;
    rpc.filter().mute(NodeId(holder));
    assert!(matches!(
        v.read(fh, 0, 64).await,
        Err(NestError::Unavailable(_))
    ));
    for depth in [257, 18] {
        // Distinct bursts: the first must not pay for the second.
        if depth == 18 {
            tokio::time::sleep(Duration::from_millis(550)).await;
        }
        let slots = tokio::sync::Semaphore::new(depth);
        let blocked = futures::future::join_all((0..256).map(|_| async {
            let _slot = slots.acquire().await.unwrap();
            assert!(matches!(
                v.read(fh, 0, 64).await,
                Err(NestError::Unavailable(_))
            ));
        }));
        let mut blocked = std::pin::pin!(blocked);
        assert!(futures::poll!(&mut blocked).is_pending());
        assert!(rpc.connected(NodeId(holder)));
        let unrelated = async {
            let start = Instant::now();
            let _slot = slots.acquire().await.unwrap();
            let queued = start.elapsed();
            assert_eq!(v.read(good, 0, 64).await.unwrap(), b"healthy");
            let took = start.elapsed();
            println!("depth {depth} healthy read: {took:?}, queued {queued:?}");
            assert!(took < Duration::from_millis(300));
        };
        tokio::join!(unrelated, blocked);
        assert!(rpc.connected(NodeId(holder)));
    }
    c.heal();
    v.release(fh, None).await;
    v.release(good, None).await;
}
