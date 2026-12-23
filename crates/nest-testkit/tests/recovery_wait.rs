//! Reads ride out a leader change or a short loss of metadata quorum
//! (ADR-056): they keep retrying for the cluster's read recovery wait, a
//! setting every host reads live, instead of failing with EIO at once.

use nest_data::vfs::oflags;
use nest_meta::Command;
use nest_testkit::TestCluster;
use nest_types::*;
use std::time::{Duration, Instant};

async fn ready(n: u64) -> TestCluster {
    let c = TestCluster::start(n).await;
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
    let mut c = ready(3).await;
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
    let c = ready(3).await;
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
    assert!(matches!(probe.await, Err(NestError::Unavailable(_))));
    c.heal();
    tokio::time::sleep(lease).await;
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), b"remote");
    for handle in [fh, second, good] {
        v.release(handle, None).await;
    }
}
