//! The limit on the kernel's worker threads (ADR-108), counted. Alone in
//! its program, so that every worker of the process belongs to it. Skips
//! without RoCE.

use futures::FutureExt;
use futures::future::BoxFuture;
use nest_fabric::{Fabric, FabricConfig, ReadSource, ServeFile};
use nest_rpc::{Rpc, RpcConfig};
use nest_types::{FileId, Generation, NestError, NodeId};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

struct One(Arc<std::fs::File>);

impl ReadSource for One {
    fn open_now(&self, _: FileId, _: Generation) -> Option<Result<ServeFile, NestError>> {
        Some(Ok(ServeFile {
            file: self.0.clone(),
            guard: Box::new(()),
        }))
    }
    fn open(&self, f: FileId, g: Generation) -> BoxFuture<'static, Result<ServeFile, NestError>> {
        let r = self.open_now(f, g).expect("always open");
        async move { r }.boxed()
    }
}

/// Worker threads of this process matching `prefix` (`"iou-wrk"` for all, or
/// `"iou-wrk-<tid>"` for one submitting thread). Idle ones stay for seconds,
/// so all that were made for the ops just done are still there.
fn workers(prefix: &str) -> usize {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .flatten()
        .filter(|t| {
            std::fs::read_to_string(t.path().join("comm"))
                .is_ok_and(|c| c.trim_end().starts_with(prefix))
        })
        .count()
}

/// `n` reads of `len` bytes at once.
fn reads(f: &Arc<Fabric>, file: u64, len: usize, n: u64) -> Vec<tokio::task::JoinHandle<()>> {
    (0..n)
        .map(|i| {
            let f = f.clone();
            tokio::spawn(async move {
                let at = (i % 64) << 20;
                let b = f.read(NodeId(1), FileId(file), Generation(1), at, len);
                assert_eq!(b.await.unwrap().len(), len);
            })
        })
        .collect()
}

async fn node(id: u64, serve_workers: u32) -> Option<(Rpc, Arc<Fabric>)> {
    let rpc = Rpc::bind(RpcConfig {
        node: NodeId(id),
        cluster: "worker-limit-test".into(),
        secret: b"s".to_vec(),
        listen: "127.0.0.1:0".parse().unwrap(),
        connect_timeout: Duration::from_secs(2),
    })
    .await
    .unwrap();
    let cfg = FabricConfig {
        serve_workers,
        ..FabricConfig::default()
    };
    Some((rpc.clone(), Fabric::start(NodeId(id), cfg, rpc).unwrap()?))
}

/// Drive bounded `io_uring` workers via concurrent `IORING_OP_FSYNC` on a
/// ring configured with `register_iowq_max_workers([limit, limit])` (Linux 7.0
/// completes small tmpfs/memfd reads inline via `IOCB_NOWAIT`, whereas `fsync`
/// always routes through bounded `io-wq` workers). Returns the number of
/// `iou-wrk` threads created for the submitting thread.
fn bounded_fsync_workers(limit: u32) -> usize {
    std::thread::spawn(move || {
        let dir = tempfile::tempdir().unwrap();
        let files: Vec<std::fs::File> = (0..64)
            .map(|i| {
                let mut f = std::fs::File::create(dir.path().join(format!("f-{i}"))).unwrap();
                f.write_all(&[0x5au8; 4096]).unwrap();
                f
            })
            .collect();

        let mut ring = io_uring::IoUring::new(128).unwrap();
        ring.submitter()
            .register_iowq_max_workers(&mut [limit, limit])
            .unwrap();
        for (i, f) in files.iter().enumerate() {
            let sqe = io_uring::opcode::Fsync::new(io_uring::types::Fd(f.as_raw_fd()))
                .build()
                .user_data(i as u64);
            // SAFETY: `files` remain open until every CQE has been reaped below.
            unsafe {
                ring.submission().push(&sqe).unwrap();
            }
        }
        ring.submit_and_wait(files.len()).unwrap();
        let mut completed = 0usize;
        for cqe in ring.completion() {
            assert_eq!(cqe.result(), 0, "fsync failed");
            completed += 1;
        }
        assert_eq!(completed, files.len());
        // SAFETY: `SYS_gettid` takes no pointer arguments and always returns
        // the calling thread's kernel TID.
        let tid = unsafe { libc::syscall(libc::SYS_gettid) };
        let exact = format!("iou-wrk-{tid}");
        let count = workers(&exact);
        drop(ring);
        count
    })
    .join()
    .unwrap()
}

/// The kernel has two kinds of worker, each with a limit of its own:
/// "unbounded" ones do the large `IOSQE_ASYNC` reads `Fabric` sends them (and
/// are unlimited unless told otherwise), and "bounded" ones do blocking ops
/// such as `fsync` (and blocking reads that cannot complete `IOCB_NOWAIT`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_kind_of_worker_is_limited() {
    const LIMIT: usize = 3;
    let Some((rpc1, server)) = node(1, LIMIT as u32).await else {
        return;
    };
    let (rpc2, reader) = node(2, LIMIT as u32).await.unwrap();
    rpc2.set_peer(NodeId(1), rpc1.local_addr());
    rpc1.set_peer(NodeId(2), rpc2.local_addr());
    let mut f = tempfile::tempfile().unwrap();
    f.write_all(&vec![7u8; 64 << 20]).unwrap();
    let src: Arc<dyn ReadSource> = Arc::new(One(Arc::new(f)));
    server.set_source(Arc::downgrade(&src));
    let sent = || server.stats.served_by_workers.load(Ordering::Relaxed);

    // Large ones only: unbounded kind on Fabric's ServeRing.
    for r in reads(&reader, 0, 1 << 20, 256) {
        r.await.unwrap();
    }
    let large = workers("iou-wrk");
    assert!(sent() > 64);
    assert!((1..=LIMIT).contains(&large), "{large} workers");

    // Small reads stay off `IOSQE_ASYNC` workers.
    let before = sent();
    for r in reads(&reader, 0, 4 << 10, 256) {
        r.await.unwrap();
    }
    assert_eq!(
        sent() - before,
        0,
        "small reads are not sent to IOSQE_ASYNC workers"
    );

    // Bounded kind exercised via concurrent `fsync` SQEs under the same limit.
    let bounded = bounded_fsync_workers(LIMIT as u32);
    assert!(
        (1..=LIMIT).contains(&bounded),
        "{bounded} bounded fsync workers (limit {LIMIT})"
    );
    eprintln!("{large} unbounded workers for large reads, {bounded} bounded workers for fsync");
}
