//! Large reads done by the kernel's worker threads (ADR-107), between
//! fabric instances in one process over this machine's NIC. A staging slot
//! must stay out of the pool until the read into it has really ended,
//! whatever becomes of the reader or of this host. Pipes stand in for a
//! slow disk: a read of one ends when the test says so, in the pieces it
//! says. Skips without RoCE.

use futures::FutureExt;
use futures::future::BoxFuture;
use nest_fabric::{Fabric, FabricConfig, ReadSource, ServeFile, Tier};
use nest_rpc::{Rpc, RpcConfig};
use nest_types::{FileId, Generation, NestError, NodeId};
use std::fs::File;
use std::io::Write;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

const MIB: usize = 1 << 20;
const G: Generation = Generation(1);
/// The regular file of `byte(i)`; the others are what each test opens.
const DATA: FileId = FileId(0);

fn byte(i: u64) -> u8 {
    (i.wrapping_mul(2654435761) >> 13) as u8
}

struct Files(Vec<Arc<File>>);

impl ReadSource for Files {
    fn open_now(&self, f: FileId, _: Generation) -> Option<Result<ServeFile, NestError>> {
        Some(Ok(ServeFile {
            file: self.0[f.0 as usize].clone(),
            guard: Box::new(()),
        }))
    }
    fn open(&self, f: FileId, g: Generation) -> BoxFuture<'static, Result<ServeFile, NestError>> {
        let r = self.open_now(f, g).expect("always open");
        async move { r }.boxed()
    }
}

fn data(dir: &tempfile::TempDir, len: usize) -> Arc<File> {
    let p = dir.path().join("data");
    std::fs::write(&p, (0..len as u64).map(byte).collect::<Vec<u8>>()).unwrap();
    Arc::new(File::open(p).unwrap())
}

/// The end to serve from, and the end that feeds it.
fn pipe() -> (Arc<File>, File) {
    let (r, w): (OwnedFd, OwnedFd) = nix::unistd::pipe().unwrap();
    (Arc::new(r.into()), w.into())
}

/// Few large staging slots, so that one kept or lost shows.
fn cfg(slots: u32) -> FabricConfig {
    FabricConfig {
        chunk: MIB,
        client_slots: 16,
        server_slots: slots,
        small_tiers: vec![Tier {
            size: 4 << 10,
            landing: 64,
            staging: 64,
        }],
        ..FabricConfig::default()
    }
}

async fn node(id: u64, cfg: FabricConfig) -> Option<(Rpc, Arc<Fabric>)> {
    let rpc = Rpc::bind(RpcConfig {
        node: NodeId(id),
        cluster: "workers-test".into(),
        secret: b"s".to_vec(),
        listen: "127.0.0.1:0".parse().unwrap(),
        connect_timeout: Duration::from_secs(2),
    })
    .await
    .unwrap();
    Some((rpc.clone(), Fabric::start(NodeId(id), cfg, rpc).unwrap()?))
}

/// Node 1, serving, and as many readers, from node 2 on.
async fn hosts(slots: u32, readers: u64) -> Option<Vec<(Rpc, Arc<Fabric>)>> {
    let mut v = vec![node(1, cfg(slots)).await?];
    for id in 2..2 + readers {
        let (rpc, f) = node(id, cfg(slots)).await?;
        rpc.set_peer(NodeId(1), v[0].0.local_addr());
        v[0].0.set_peer(NodeId(id), rpc.local_addr());
        v.push((rpc, f));
    }
    Some(v)
}

type Reading = tokio::task::JoinHandle<Result<Vec<u8>, NestError>>;

fn read(f: &Arc<Fabric>, file: FileId, off: usize, len: usize) -> Reading {
    let f = f.clone();
    tokio::spawn(async move {
        let b = f.read(NodeId(1), file, G, off as u64, len).await?;
        Ok(b.as_slice().to_vec())
    })
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let t = Instant::now();
    while !done() {
        assert!(t.elapsed() < Duration::from_secs(20), "never: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn by_workers(f: &Fabric) -> u64 {
    f.stats.served_by_workers.load(Ordering::Relaxed)
}

/// Every slot is back, and holds what the file says: `n` reads at once.
async fn slots_work(f: &Arc<Fabric>, n: usize) {
    let all: Vec<_> = (0..n).map(|i| read(f, DATA, i * 4096, MIB)).collect();
    for (i, r) in all.into_iter().enumerate() {
        let b = tokio::time::timeout(Duration::from_secs(25), r)
            .await
            .expect("a staging slot was lost")
            .unwrap()
            .unwrap();
        let want = |k: usize| byte((i * 4096 + k) as u64);
        assert!(b.len() == MIB && b.iter().enumerate().all(|(k, v)| *v == want(k)));
    }
}

/// A large read arriving in pieces is read on to its end, on the workers
/// too; one that meets the end of the file is as long as what was there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn short_reads_go_on_to_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let Some(h) = hosts(4, 1).await else { return };
    let ((a, mut feed_a), (b, mut feed_b)) = (pipe(), pipe());
    let src: Arc<dyn ReadSource> = Arc::new(Files(vec![data(&dir, 4 * MIB), a, b]));
    h[0].1.set_source(Arc::downgrade(&src));
    let served = |n| h[0].1.serving().iter().map(|s| s.requests).sum::<u64>() >= n;
    let ra = read(&h[1].1, FileId(1), 0, MIB);
    until("the first read is taken", || served(1)).await;
    let rb = read(&h[1].1, FileId(2), 0, MIB);
    until("the second goes to a worker", || by_workers(&h[0].1) == 1).await;
    let bytes: Vec<u8> = (0..MIB as u64).map(byte).collect();
    let (whole, part) = (bytes.clone(), bytes[..300_000].to_vec());
    // Odd pieces, with pauses: many short completions for one read.
    let feed = tokio::task::spawn_blocking(move || {
        for (x, y) in whole.chunks(50_001).zip(part.chunks(17_001)) {
            feed_a.write_all(x).unwrap();
            feed_b.write_all(y).unwrap();
            std::thread::sleep(Duration::from_millis(1));
        }
        let done = whole.chunks(50_001).zip(part.chunks(17_001)).count();
        feed_a
            .write_all(&whole[(done * 50_001).min(MIB)..])
            .unwrap();
        feed_b
            .write_all(&part[(done * 17_001).min(part.len())..])
            .unwrap();
        // Both ends close here: end of file.
    });
    assert!(ra.await.unwrap().unwrap() == bytes, "whole read");
    assert!(rb.await.unwrap().unwrap() == bytes[..300_000], "cut read");
    feed.await.unwrap();
    slots_work(&h[1].1, 16).await;
}

/// Reads that fail on the workers reach the reader as errors, and give
/// their slots back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_reads_answer_and_free_their_slots() {
    let dir = tempfile::tempdir().unwrap();
    let Some(h) = hosts(2, 1).await else { return };
    // Open for writing only: every read fails.
    let broken = Arc::new(File::create(dir.path().join("broken")).unwrap());
    let src: Arc<dyn ReadSource> = Arc::new(Files(vec![data(&dir, 4 * MIB), broken]));
    h[0].1.set_source(Arc::downgrade(&src));
    let bad: Vec<_> = (0..16).map(|_| read(&h[1].1, FileId(1), 0, MIB)).collect();
    for r in bad {
        assert!(matches!(r.await.unwrap(), Err(NestError::Io(_))));
    }
    assert!(by_workers(&h[0].1) > 0);
    slots_work(&h[1].1, 16).await;
}

/// A reader's connection dies while its reads are still running here. Their
/// slots are not given to anybody else until the reads have ended, and are
/// then good again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_reader_does_not_free_slots_still_read_into() {
    let dir = tempfile::tempdir().unwrap();
    let Some(h) = hosts(2, 2).await else { return };
    let ((a, mut feed_a), (b, mut feed_b)) = (pipe(), pipe());
    let src: Arc<dyn ReadSource> = Arc::new(Files(vec![data(&dir, 4 * MIB), a, b]));
    h[0].1.set_source(Arc::downgrade(&src));
    // Both slots are being read into; the reader goes away.
    let lost = [
        read(&h[1].1, FileId(1), 0, MIB),
        read(&h[1].1, FileId(2), 0, MIB),
    ];
    until("one of them on a worker", || by_workers(&h[0].1) >= 1).await;
    h[1].1.drop_link(NodeId(1));
    lost.iter().for_each(|r| r.abort());
    // On this host too, as when it notices.
    h[0].1.drop_link(NodeId(2));
    let mut other = read(&h[2].1, DATA, 0, MIB);
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut other)
            .await
            .is_err(),
        "a slot was handed out while a read into it was running"
    );
    // The late bytes land in the slots of the reads they belong to.
    tokio::task::spawn_blocking(move || {
        feed_a.write_all(&vec![0xee; MIB]).unwrap();
        feed_b.write_all(&vec![0xee; MIB]).unwrap();
    })
    .await
    .unwrap();
    let got = other.await.unwrap().unwrap();
    assert!(got.iter().enumerate().all(|(k, v)| *v == byte(k as u64)));
    slots_work(&h[2].1, 16).await;
}

/// This host stops serving while reads are running: the fabric goes without
/// waiting for them, and a new one serves the same file. (What the reads
/// use stays in memory until the process ends; that their slots are not
/// reused is tested in the engine,
/// `slots_of_running_reads_stay_out_of_the_pool`.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopping_does_not_wait_for_running_reads() {
    let dir = tempfile::tempdir().unwrap();
    let file = data(&dir, 64 * MIB);
    for round in 0..6 {
        let Some(mut h) = hosts(8, 1).await else {
            return;
        };
        let (held, feed) = pipe();
        let src: Arc<dyn ReadSource> = Arc::new(Files(vec![file.clone(), held]));
        h[0].1.set_source(Arc::downgrade(&src));
        // One that cannot end, and disk reads (not in the page cache) in
        // whatever state the stop finds them.
        let _ = nix::fcntl::posix_fadvise(
            &*file,
            0,
            0,
            nix::fcntl::PosixFadviseAdvice::POSIX_FADV_DONTNEED,
        );
        let mut reads = vec![read(&h[1].1, FileId(1), 0, MIB)];
        reads.extend((0..15).map(|i| read(&h[1].1, DATA, i * 4 * MIB, MIB)));
        until("reads on the workers", || by_workers(&h[0].1) > 0).await;
        tokio::time::sleep(Duration::from_micros(300 * round)).await;
        let (rpc, server) = h.remove(0);
        let gone = Arc::downgrade(&server);
        server.shutdown();
        drop((rpc, server, src));
        h[0].1.drop_link(NodeId(1));
        until("the fabric is gone", || gone.strong_count() == 0).await;
        reads.iter().for_each(|r| r.abort());
        drop(feed);
    }
    // The file was never touched, and a new pair serves it.
    let Some(h) = hosts(2, 1).await else { return };
    let src: Arc<dyn ReadSource> = Arc::new(Files(vec![file]));
    h[0].1.set_source(Arc::downgrade(&src));
    slots_work(&h[1].1, 16).await;
}
