//! Milestone 3: the multi-node data plane (over TCP), exercised through each
//! node's Vfs exactly as the FUSE frontend drives it.

use nest_data::vfs::oflags;
use nest_meta::{Command, query};
use nest_store::ObjectKey;
use nest_testkit::TestCluster;
use nest_types::*;
use std::sync::Arc;
use std::time::Duration;

const RW: i32 = oflags::RDWR;
const RO: i32 = 0;

async fn ready(n: u64) -> TestCluster {
    ready_with(n, nest_testkit::fast_tuning()).await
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

async fn read_all(c: &TestCluster, node: u64, file: FileId) -> Vec<u8> {
    let v = &c.node(node).vfs;
    let (fh, _) = v.open(file, RO).await.unwrap();
    let mut out = Vec::new();
    loop {
        let b = v.read(fh, out.len() as u64, 1 << 20).await.unwrap();
        if b.is_empty() {
            break;
        }
        out.extend_from_slice(&b);
    }
    v.release(fh, None).await;
    out
}

async fn wait_stable(c: &TestCluster, file: FileId) {
    c.eventually("file stable", Duration::from_secs(5), |c| {
        c.attr(1, file)
            .is_some_and(|a| a.gen_state == GenState::Stable)
    })
    .await;
    c.converge().await;
}

/// Create `name` on `node` with `content` and let it settle.
async fn file(c: &TestCluster, node: u64, name: &str, content: &[u8]) -> FileId {
    let v = &c.node(node).vfs;
    let (a, fh, _) = v
        .create(
            FileId::ROOT,
            name.as_bytes(),
            0o644,
            oflags::WRONLY | oflags::EXCL,
        )
        .await
        .unwrap();
    v.write(fh, 0, content.to_vec()).await.unwrap();
    v.release(fh, None).await;
    wait_stable(c, a.id).await;
    a.id
}

/// Copy the current generation to `to` and publish it (stand-in for M5's
/// replication engine).
async fn replicate(c: &TestCluster, f: FileId, from: u64, to: u64) {
    let a = c.attr(from, f).unwrap();
    let key = ObjectKey::new(f, a.generation);
    let bytes = std::fs::read(c.node(from).data.store().path(key)).unwrap();
    let st = c.node(to).data.store().begin_staging(key).unwrap();
    std::os::unix::fs::FileExt::write_all_at(st.file(), &bytes, 0).unwrap();
    c.node(to).data.store().commit_staging(st).unwrap();
    c.node(to)
        .meta
        .propose(Command::PublishReplica {
            file: f,
            generation: a.generation,
            store: NodeId(to).live_store(),
        })
        .await
        .unwrap();
    c.converge().await;
}

fn stores(c: &TestCluster, node: u64, f: FileId) -> Vec<u64> {
    let r = c.node(node).meta.open_reader().unwrap();
    query::replicas(&r, f)
        .unwrap()
        .iter()
        .map(|r| r.store.0)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn remote_reads_see_writes_before_close() {
    let c = ready(3).await;
    let v1 = &c.node(1).vfs;
    let (a, fh, _) = v1
        .create(FileId::ROOT, b"log", 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v1.write(fh, 0, b"hello".to_vec()).await.unwrap();
    c.converge().await;
    // Node 2 has no copy: it reads through the owner, and sees the live size.
    assert_eq!(read_all(&c, 2, a.id).await, b"hello");
    assert_eq!(c.node(2).vfs.getattr(a.id).await.unwrap().size, 5);
    v1.write(fh, 5, b" world".to_vec()).await.unwrap();
    assert_eq!(read_all(&c, 2, a.id).await, b"hello world");
    v1.release(fh, None).await;
    wait_stable(&c, a.id).await;
    assert_eq!(read_all(&c, 3, a.id).await, b"hello world");
    assert_eq!(c.node(3).vfs.getattr(a.id).await.unwrap().size, 11);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn writers_without_a_copy_write_through_the_holder() {
    let c = ready(3).await;
    let f = file(&c, 1, "model.bin", b"0123456789").await;
    let v2 = &c.node(2).vfs;
    let (fh, _) = v2.open(f, RW).await.unwrap();
    v2.write(fh, 3, b"abc".to_vec()).await.unwrap();
    // Node 1 held the content, so node 1 owns the new generation.
    assert_eq!(c.attr(2, f).unwrap().owner, Some(NodeId(1)));
    assert_eq!(read_all(&c, 3, f).await, b"012abc6789");
    v2.release(fh, None).await;
    wait_stable(&c, f).await;
    assert_eq!(stores(&c, 3, f), vec![1]);
    assert_eq!(read_all(&c, 2, f).await, b"012abc6789");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn truncating_open_takes_ownership_locally() {
    let c = ready(3).await;
    let f = file(&c, 1, "cfg", b"old contents").await;
    let old = ObjectKey::new(f, c.attr(1, f).unwrap().generation);
    let v2 = &c.node(2).vfs;
    let (fh, _) = v2.open(f, oflags::WRONLY | oflags::TRUNC).await.unwrap();
    assert_eq!(c.attr(2, f).unwrap().owner, Some(NodeId(2)));
    v2.write(fh, 0, b"new".to_vec()).await.unwrap();
    v2.release(fh, None).await;
    wait_stable(&c, f).await;
    assert_eq!(stores(&c, 1, f), vec![2]);
    assert_eq!(read_all(&c, 1, f).await, b"new");
    assert!(!c.node(1).data.servable(old));
    v2.sync_metadata().await.unwrap();
    c.eventually("old copy deleted on node 1", Duration::from_secs(2), |c| {
        !c.node(1).data.store().exists(old)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn revocation_never_serves_stale_bytes() {
    let c = Arc::new(ready(3).await);
    let f = file(&c, 1, "weights", &[b'1'; 4096]).await;
    replicate(&c, f, 1, 2).await;
    assert_eq!(stores(&c, 3, f), vec![1, 2]);

    // Readers on every node hammer the file while node 2 rewrites it.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut readers = Vec::new();
    for n in 1..=3u64 {
        let (c, stop) = (c.clone(), stop.clone());
        readers.push(tokio::spawn(async move {
            let mut seen = Vec::new();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let b = read_all(&c, n, f).await;
                seen.push(b[0]);
            }
            seen
        }));
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let v2 = &c.node(2).vfs;
    let (fh, _) = v2.open(f, RW).await.unwrap();
    v2.write(fh, 0, vec![b'2'; 4096]).await.unwrap();
    // Once the write has returned, no node may read the old bytes.
    for n in 1..=3 {
        assert_eq!(read_all(&c, n, f).await, vec![b'2'; 4096], "node {n}");
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for r in readers {
        let seen = r.await.unwrap();
        // Each reader moves from old to new exactly once, never back.
        let first_new = seen.iter().position(|b| *b == b'2').unwrap_or(seen.len());
        assert!(
            seen[first_new..].iter().all(|b| *b == b'2'),
            "a reader went back to stale bytes"
        );
    }
    v2.release(fh, None).await;
    wait_stable(&c, f).await;
    assert_eq!(stores(&c, 1, f), vec![2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn unlink_while_a_remote_reader_holds_it_open() {
    let c = ready(3).await;
    let f = file(&c, 1, "shard", b"tensor data").await;
    let v2 = &c.node(2).vfs;
    let (fh, _) = v2.open(f, RO).await.unwrap();
    assert_eq!(v2.read(fh, 0, 6).await.unwrap(), b"tensor");
    c.node(3).vfs.unlink(FileId::ROOT, b"shard").await.unwrap();
    c.converge().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    // The name is gone everywhere, but node 2 keeps reading from node 1.
    assert!(c.lookup(1, FileId::ROOT, "shard").is_none());
    assert_eq!(v2.read(fh, 7, 4).await.unwrap(), b"data");
    v2.release(fh, None).await;
    c.eventually("deleted after last close", Duration::from_secs(3), |c| {
        c.attr(1, f).is_none()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn partitioned_owner_fails_closed() {
    let c = ready(3).await;
    let v1 = &c.node(1).vfs;
    let (a, fh, _) = v1
        .create(FileId::ROOT, b"live", 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v1.write(fh, 0, b"in progress".to_vec()).await.unwrap();
    c.converge().await;
    c.partition(&[1], &[2, 3]);
    let v2 = &c.node(2).vfs;
    let (rfh, _) = v2.open(a.id, RO).await.unwrap();
    let r = v2.read(rfh, 0, 64).await;
    assert!(matches!(r, Err(NestError::Unavailable(_))), "{r:?}");
    c.heal();
    assert_eq!(v2.read(rfh, 0, 64).await.unwrap(), b"in progress");
    v2.release(rfh, None).await;
    v1.release(fh, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fence_waits_out_an_unreachable_holders_lease() {
    let c = ready(3).await;
    let f = file(&c, 1, "weights", &[b'1'; 1024]).await;
    replicate(&c, f, 1, 2).await;
    // Node 1 holds a copy and is cut off: it cannot acknowledge the fence.
    c.partition(&[1], &[2, 3]);
    let v2 = &c.node(2).vfs;
    let (fh, _) = v2.open(f, RW).await.unwrap();
    let t = std::time::Instant::now();
    v2.write(fh, 0, vec![b'2'; 1024]).await.unwrap();
    let waited = t.elapsed();
    let lease = c.tuning.lease;
    assert!(
        waited >= lease,
        "write returned after {waited:?}, before node 1's lease ({lease:?}) could lapse"
    );
    // Node 1's lease has lapsed: it refuses to serve its stale copy.
    let v1 = &c.node(1).vfs;
    let (rfh, _) = v1.open(f, RO).await.unwrap();
    let r = v1.read(rfh, 0, 16).await;
    assert!(
        r.is_err(),
        "partitioned node served {:?}",
        r.map(|b| String::from_utf8_lossy(&b).into_owned())
    );
    c.heal();
    c.eventually("node 1 serving again", Duration::from_secs(5), |c| {
        c.node(1).data.lease_valid()
    })
    .await;
    assert_eq!(v1.read(rfh, 0, 4).await.unwrap(), b"2222");
    v1.release(rfh, None).await;
    v2.release(fh, None).await;
}

/// Objects kept open for serving are closed when evicted here and swept
/// when idle: an open file keeps its disk space after deletion, which once
/// filled raptor's disk during a spread import.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn served_objects_are_not_held_open() {
    use nest_fabric::ReadSource;
    let c = ready(2).await;
    let f = file(&c, 1, "blob", &vec![7u8; 1 << 20]).await;
    let a = c.attr(1, f).unwrap();
    replicate(&c, f, 1, 2).await;
    let v1 = &c.node(1).vfs;
    // Served to another host: kept open for the next request.
    let sf = ReadSource::open(&**v1, f, a.generation).await.unwrap();
    drop(sf);
    assert_eq!(v1.serving_open(), 1);
    // Evicted here: closed at once.
    assert!(v1.evict_from(f, NodeId(1).live_store()).await.unwrap());
    assert_eq!(v1.serving_open(), 0);
    // Evicted by another host, or the file deleted: closed as soon as the
    // change applies here, not at the next sweep (ADR-057).
    let sf = ReadSource::open(&**v1, f, a.generation).await;
    assert!(sf.is_err(), "served an evicted copy");
    let h = file(&c, 1, "held", &vec![3u8; 1 << 20]).await;
    let ha = c.attr(1, h).unwrap();
    replicate(&c, h, 1, 2).await;
    drop(ReadSource::open(&**v1, h, ha.generation).await.unwrap());
    assert_eq!(v1.serving_open(), 1);
    let v2 = &c.node(2).vfs;
    assert!(v2.evict_from(h, NodeId(1).live_store()).await.unwrap());
    c.eventually(
        "evicted from elsewhere: closed",
        Duration::from_secs(1),
        |c| c.node(1).vfs.serving_open() == 0,
    )
    .await;
    let d = file(&c, 1, "doomed", b"bye").await;
    let da = c.attr(1, d).unwrap();
    drop(ReadSource::open(&**v1, d, da.generation).await.unwrap());
    assert_eq!(v1.serving_open(), 1);
    v2.unlink(FileId::ROOT, b"doomed").await.unwrap();
    c.eventually("deleted: closed", Duration::from_secs(1), |c| {
        c.node(1).vfs.serving_open() == 0
    })
    .await;
    // Anything else idle is closed within a few seconds.
    let g = file(&c, 1, "other", b"x").await;
    let b = c.attr(1, g).unwrap();
    drop(ReadSource::open(&**v1, g, b.generation).await.unwrap());
    assert_eq!(v1.serving_open(), 1);
    c.eventually("idle served objects closed", Duration::from_secs(6), |c| {
        c.node(1).vfs.serving_open() == 0
    })
    .await;
}

/// The leader can commit the grant with the third node while the sole
/// holder is still behind. The data connection stays fast throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn remote_append_waits_for_owner_to_apply_grant() {
    append_during_lag(Lag::Brief).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn remote_append_gets_a_final_attempt_after_the_deadline() {
    append_during_lag(Lag::CallerPaused).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn remote_append_stops_after_one_lease() {
    append_during_lag(Lag::Persistent).await;
}

enum Lag {
    Brief,
    CallerPaused,
    Persistent,
}

/// Release even the requests already in flight. Removing a slow filter
/// only affects new requests, leaving the grant asleep past the lease.
fn pause_raft(c: &TestCluster, leader: u64, owner: u64) -> tokio::sync::watch::Sender<()> {
    let (resume, paused) = tokio::sync::watch::channel(());
    let prior = Arc::new(std::sync::Mutex::new(None::<Arc<dyn nest_rpc::Handler>>));
    let mut slot = prior.lock().unwrap();
    let inner = prior.clone();
    let wrapped = Arc::new(move |peer, body| {
        let next = inner.lock().unwrap().as_ref().unwrap().clone();
        let mut paused = paused.clone();
        Box::pin(async move {
            if peer == NodeId(leader) {
                let _ = paused.changed().await;
            }
            next.call(peer, body).await
        }) as futures::future::BoxFuture<'static, Result<bytes::Bytes, String>>
    });
    *slot = c.node(owner).rpc.register(nest_rpc::service::RAFT, wrapped);
    resume
}

async fn append_during_lag(lag: Lag) {
    let persistent = matches!(lag, Lag::Persistent);
    let mut tuning = nest_testkit::fast_tuning();
    tuning.election_min_ms = 2500;
    tuning.election_max_ms = 3000;
    let c = ready_with(3, tuning).await;
    let leader = c.wait_leader().await;
    let owner = leader % 3 + 1;
    let f = file(&c, owner, "log", b"start").await;
    let v = &c.node(leader).vfs;
    let (fh, _) = v.open(f, oflags::WRONLY | oflags::APPEND).await.unwrap();
    let resume = pause_raft(&c, leader, owner);
    let lease = c.tuning.lease;
    let started = std::time::Instant::now();
    let write = v.write(fh, 0, b"!".to_vec());
    tokio::pin!(write);
    tokio::select! {
        result = &mut write => panic!("write finished before grant observed: {result:?}"),
        () = c.eventually("grant committed", lease, |c| {
            c.attr(leader, f).unwrap().owner == Some(NodeId(owner))
        }) => {}
    }
    assert_eq!(c.attr(owner, f).unwrap().gen_state, GenState::Stable);
    if persistent {
        let result = tokio::time::timeout(lease * 2, write)
            .await
            .expect("unbounded retries");
        assert!(matches!(result, Err(NestError::Busy(_))), "{result:?}");
        assert!(started.elapsed() >= lease);
        assert_eq!(c.attr(owner, f).unwrap().gen_state, GenState::Stable);
        drop(resume);
    } else {
        // Leave Raft behind long enough to exhaust eight immediate attempts.
        tokio::select! {
            result = &mut write => panic!("write finished during lag: {result:?}"),
            () = tokio::time::sleep(Duration::from_millis(300)) => {}
        }
        drop(resume);
        if matches!(lag, Lag::CallerPaused) {
            // Do not poll the append while the owner catches up. Resume
            // after a full lease, as if a slow refresh spent the budget.
            c.converge().await;
            assert_eq!(c.attr(owner, f).unwrap().owner, Some(NodeId(owner)));
            tokio::time::sleep(lease).await;
        }
        assert_eq!(write.await.unwrap(), 1);
    }
    v.release(fh, None).await;
    c.converge().await;
    let expected: &[u8] = if persistent { b"start" } else { b"start!" };
    assert_eq!(read_all(&c, owner, f).await, expected);
}

/// A timeout is ambiguous. The owner here still executes the request
/// after the caller has given up, so retrying would duplicate the suffix.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn remote_append_timeout_is_final() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.vfs.rpc_timeout = Duration::from_secs(1);
    let c = ready_with(3, tuning).await;
    let f = file(&c, 1, "log", b"start").await;
    let v = &c.node(2).vfs;
    let (fh, _) = v.open(f, oflags::WRONLY | oflags::APPEND).await.unwrap();
    v.write(fh, 0, b".".to_vec()).await.unwrap();
    let filter = c.node(1).rpc.filter();
    filter.slow(
        NodeId(2),
        nest_rpc::service::DATA,
        Duration::from_millis(1400),
    );
    assert!(matches!(
        v.write(fh, 0, b"!".to_vec()).await,
        Err(NestError::Unavailable(_))
    ));
    filter.unblock_all();
    // Keep the epoch open for the delayed handler.
    let key = ObjectKey::new(f, c.attr(1, f).unwrap().generation);
    c.eventually("delayed append landed", Duration::from_secs(3), |c| {
        c.node(1)
            .data
            .store()
            .stat(key)
            .is_ok_and(|(len, _)| len == 7)
    })
    .await;
    v.release(fh, None).await;
    wait_stable(&c, f).await;
    assert_eq!(read_all(&c, 1, f).await, b"start.!");
}

/// Remote writes without RDMA (this cluster has no fabric and fabric hosts
/// keep no lanes to each other): over the control connection, each applied
/// once, with appends from two remote hosts landing whole at the end the
/// owner chooses (ADR-057).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn remote_writes_and_appends_from_two_hosts() {
    let c = ready(3).await;
    let f = file(&c, 1, "log", b"start\n").await;
    // Hosts 2 and 3 append; host 1, which holds the content, owns it.
    let rec = 1000usize;
    let mut tasks = Vec::new();
    let mut handles = Vec::new();
    for node in [2u64, 3] {
        let v = c.node(node).vfs.clone();
        let (fh, _) = v.open(f, oflags::WRONLY | oflags::APPEND).await.unwrap();
        handles.push((node, fh));
        // A first record from each host before the concurrent appends.
        let first: Vec<u8> = [node as u8, 255]
            .iter()
            .copied()
            .cycle()
            .take(rec)
            .collect();
        v.write(fh, 0, first).await.unwrap();
        for t in 0..4u8 {
            let v = v.clone();
            tasks.push(tokio::spawn(async move {
                for i in 0..10u8 {
                    let tag = [node as u8, t * 10 + i];
                    let r: Vec<u8> = tag.iter().copied().cycle().take(rec).collect();
                    assert_eq!(v.write(fh, 0, r).await.unwrap() as usize, rec);
                }
            }));
        }
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(c.attr(2, f).unwrap().owner, Some(NodeId(1)));
    // A positioned write from host 3 over the head.
    let (fh, _) = c.node(3).vfs.open(f, oflags::WRONLY).await.unwrap();
    c.node(3).vfs.write(fh, 0, b"START".to_vec()).await.unwrap();
    c.node(3).vfs.release(fh, None).await;
    for (node, fh) in handles {
        c.node(node).vfs.release(fh, None).await;
    }
    wait_stable(&c, f).await;
    let got = read_all(&c, 2, f).await;
    assert_eq!(&got[..6], b"START\n");
    let body = &got[6..];
    assert_eq!(body.len(), 82 * rec, "lost or duplicated appends");
    let mut seen: Vec<(u8, u8)> = body
        .chunks(rec)
        .map(|r| {
            assert!(r.chunks(2).all(|p| p == &r[..2]), "appends overlapped");
            (r[0], r[1])
        })
        .collect();
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 82);
    assert_eq!(read_all(&c, 3, f).await, got);
}

/// Concurrent first writes from several hosts to a STABLE file: whichever
/// grant lands first, the others route to its owner (a grant between a
/// writer's two metadata reads used to fail it with "no reachable node
/// holds this file").
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_first_writes_from_several_hosts() {
    let c = ready(3).await;
    for round in 0..20u8 {
        let name = format!("race{round}");
        let f = file(&c, 1, &name, b"x").await;
        let mut handles = Vec::new();
        for node in [2u64, 3] {
            let v = c.node(node).vfs.clone();
            let (fh, _) = v.open(f, oflags::WRONLY | oflags::APPEND).await.unwrap();
            handles.push((v, fh));
        }
        let mut tasks = Vec::new();
        for (v, fh) in &handles {
            for t in 0..4u8 {
                let (v, fh) = (v.clone(), *fh);
                tasks.push(tokio::spawn(async move {
                    v.write(fh, 0, vec![t + 1; 64]).await.map(|_| ())
                }));
            }
        }
        for t in tasks {
            t.await.unwrap().unwrap();
        }
        for (v, fh) in handles {
            v.release(fh, None).await;
        }
        wait_stable(&c, f).await;
        assert_eq!(read_all(&c, 1, f).await.len(), 1 + 8 * 64, "round {round}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn holder_check_eviction_requires_readable_survivor() {
    let c = ready(3).await;
    let f = file(&c, 1, "keep", b"complete").await;
    let key = ObjectKey::new(f, c.attr(1, f).unwrap().generation);
    replicate(&c, f, 1, 2).await;
    let v = &c.node(1).vfs;
    let source = NodeId(1).live_store();
    let path = c.node(2).data.store().path(key);
    std::fs::write(&path, b"short").unwrap();
    assert!(v.evict_here(f).await.is_err());
    std::fs::remove_file(path).unwrap();
    assert!(v.evict_generation(f, key.generation, source).await.is_err());
    assert_eq!(read_all(&c, 1, f).await, b"complete");
    replicate(&c, f, 1, 3).await;
    v.evict_generation(f, key.generation, source).await.unwrap();
    c.converge().await;
    assert_eq!(read_all(&c, 3, f).await, b"complete");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn holder_check_skips_missing_owner() {
    let c = ready(3).await;
    let f = file(&c, 1, "edit", b"complete").await;
    replicate(&c, f, 1, 2).await;
    let v = &c.node(3).vfs;
    let first = v.read_order(f).unwrap()[0];
    let key = ObjectKey::new(f, c.attr(1, f).unwrap().generation);
    std::fs::remove_file(c.node(first.0).data.store().path(key)).unwrap();
    let (fh, _) = v.open(f, RW).await.unwrap();
    v.write(fh, 0, b"C".to_vec()).await.unwrap();
    v.release(fh, None).await;
    wait_stable(&c, f).await;
    assert_eq!(read_all(&c, 3, f).await, b"Complete");
}

type DataReply = futures::future::BoxFuture<'static, Result<bytes::Bytes, String>>;

// Simulate the 0.10.2 DATA decoder while retaining the real old requests.
fn legacy_data(c: &TestCluster, node: u64) {
    let rpc = &c.node(node).rpc;
    let old = Arc::new(std::sync::OnceLock::<Arc<dyn nest_rpc::Handler>>::new());
    let next = old.clone();
    let handler = rpc
        .register(
            nest_rpc::service::DATA,
            Arc::new(move |peer: NodeId, body: bytes::Bytes| -> DataReply {
                if body.first() == Some(&9) {
                    Box::pin(async { Err("encoding error: unknown variant".into()) })
                } else {
                    next.get().unwrap().call(peer, body)
                }
            }),
        )
        .unwrap();
    assert!(old.set(handler).is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn holder_check_legacy_writer_and_strict_eviction() {
    let c = ready(3).await;
    let f = file(&c, 1, "legacy", b"complete").await;
    let g = file(&c, 2, "keep", b"keep").await;
    replicate(&c, g, 2, 1).await;
    legacy_data(&c, 1);
    let v = &c.node(2).vfs;
    assert!(v.evict_here(g).await.is_err());
    let (fh, _) = v.open(f, RW).await.unwrap();
    v.write(fh, 0, b"C".to_vec()).await.unwrap();
    v.release(fh, None).await;
    wait_stable(&c, f).await;
    assert_eq!(read_all(&c, 2, f).await, b"Complete");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn holder_check_offline_is_not_retried_for_every_file() {
    let c = ready(3).await;
    let f = file(&c, 1, "offline", b"keep").await;
    replicate(&c, f, 1, 3).await;
    // Keep the socket up, but blackhole DATA so each uncached request
    // would take the full three-second RPC timeout.
    let rpc = &c.node(3).rpc;
    let original = rpc
        .register(
            nest_rpc::service::DATA,
            Arc::new(|_: NodeId, _: bytes::Bytes| -> DataReply {
                Box::pin(std::future::pending())
            }),
        )
        .unwrap();
    let v = &c.node(1).vfs;
    let start = std::time::Instant::now();
    for _ in 0..8 {
        assert!(v.evict_here(f).await.is_err());
    }
    let elapsed = start.elapsed();
    rpc.register(nest_rpc::service::DATA, original);
    eprintln!("eight refusals took {elapsed:?}");
    assert!(elapsed < Duration::from_secs(7), "{elapsed:?}");
    assert_eq!(read_all(&c, 1, f).await, b"keep");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn holder_check_offload_reports_legacy_gateway_refusal() {
    let c = ready(3).await;
    let p = &c.node(1).placer;
    c.eventually("names", Duration::from_secs(8), |_| {
        p.nodes()
            .is_ok_and(|nodes| nodes.iter().any(|h| h.name == "n1"))
    })
    .await;
    let path = c.state_dir(1).join("archive");
    std::fs::create_dir_all(&path).unwrap();
    p.add_store("scratch", path.to_str().unwrap(), &["n1".into()])
        .await
        .unwrap();
    let f = file(&c, 2, "offload", b"complete").await;
    legacy_data(&c, 1);
    let sel = nest_place::Selector::parse("/offload", "/hub").unwrap();
    let id = p.offload(sel, "scratch".into(), 1).await.unwrap();
    c.eventually("offload", Duration::from_secs(15), |_| {
        p.job(id).is_some_and(|j| j.finished)
    })
    .await;
    let error = p.job(id).unwrap().error.unwrap();
    assert!(
        error.contains("refused 1 eviction") && error.contains("scratch"),
        "{error}"
    );
    assert!(
        c.node(2)
            .data
            .store()
            .exists(ObjectKey::new(f, c.attr(2, f).unwrap().generation))
    );

    // n1 can still serve Read through the archive after its listed
    // primary disappears. A writer must not grant that primary ownership.
    replicate(&c, f, 2, 1).await;
    let key = ObjectKey::new(f, c.attr(2, f).unwrap().generation);
    std::fs::remove_file(c.node(1).data.store().path(key)).unwrap();
    std::fs::remove_file(c.node(2).data.store().path(key)).unwrap();
    let v = &c.node(3).vfs;
    let (fh, _) = v.open(f, RW).await.unwrap();
    v.write(fh, 0, b"C".to_vec()).await.unwrap();
    v.release(fh, None).await;
    wait_stable(&c, f).await;
    assert_eq!(read_all(&c, 3, f).await, b"Complete");
}
