//! The limit on the kernel's worker threads (ADR-107), counted. Alone in
//! its program, so that every worker of the process belongs to it. Skips
//! without RoCE.

use futures::FutureExt;
use futures::future::BoxFuture;
use nest_fabric::{Fabric, FabricConfig, ReadSource, ServeFile};
use nest_rpc::{Rpc, RpcConfig};
use nest_types::{FileId, Generation, NestError, NodeId};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// File 0 is on disk, file 1 on tmpfs.
struct Two([Arc<std::fs::File>; 2]);

impl ReadSource for Two {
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

/// Worker threads of this process. Idle ones stay for seconds, so all that
/// were made for the reads just done are still there.
fn workers() -> usize {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .flatten()
        .filter(|t| {
            std::fs::read_to_string(t.path().join("comm")).is_ok_and(|c| c.starts_with("iou-wrk"))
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

/// The kernel has two kinds of worker, each with a limit of its own:
/// "unbounded" ones do the large reads we send them (and are unlimited
/// unless told otherwise), "bounded" ones the small reads that would block.
/// tmpfs cannot say whether a read would, so all of its go there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_kind_of_worker_is_limited() {
    const LIMIT: usize = 3;
    let Some((rpc1, server)) = node(1, LIMIT as u32).await else {
        return;
    };
    let (rpc2, reader) = node(2, LIMIT as u32).await.unwrap();
    rpc2.set_peer(NodeId(1), rpc1.local_addr());
    rpc1.set_peer(NodeId(2), rpc2.local_addr());
    let memory = nix::sys::memfd::memfd_create(c"nest", nix::sys::memfd::MFdFlags::empty());
    let files = [tempfile::tempfile().unwrap(), memory.unwrap().into()].map(|mut f| {
        std::io::Write::write_all(&mut f, &vec![7u8; 64 << 20]).unwrap();
        Arc::new(f)
    });
    let src: Arc<dyn ReadSource> = Arc::new(Two(files));
    server.set_source(Arc::downgrade(&src));
    let sent = || server.stats.served_by_workers.load(Ordering::Relaxed);

    // Large ones only: one kind.
    for r in reads(&reader, 0, 1 << 20, 256) {
        r.await.unwrap();
    }
    let large = workers();
    assert!(sent() > 64);
    assert!((1..=LIMIT).contains(&large), "{large} workers");

    // Both kinds of read at once: the other kind comes on top.
    let before = sent();
    let mut all = reads(&reader, 0, 1 << 20, 256);
    all.extend(reads(&reader, 1, 4 << 10, 1024));
    for r in all {
        r.await.unwrap();
    }
    let both = workers();
    assert!(
        sent() - before <= 256,
        "small reads are not sent to workers"
    );
    assert!(
        (LIMIT + 1..=2 * LIMIT).contains(&both),
        "{both} workers for both kinds, {large} for large reads"
    );
    eprintln!("{large} workers for large reads, {both} for both kinds");
}
