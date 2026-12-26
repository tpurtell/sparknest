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

/// The kernel has two kinds of worker, each with a limit of its own, and
/// takes a read of a regular file for the kind that is unlimited unless
/// told otherwise. Idle workers stay for seconds, so all that were made
/// are still there to count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_more_workers_than_configured() {
    const LIMIT: usize = 3;
    let Some((rpc1, server)) = node(1, LIMIT as u32).await else {
        return;
    };
    let (rpc2, reader) = node(2, LIMIT as u32).await.unwrap();
    rpc2.set_peer(NodeId(1), rpc1.local_addr());
    rpc1.set_peer(NodeId(2), rpc2.local_addr());
    let mut f = tempfile::tempfile().unwrap();
    std::io::Write::write_all(&mut f, &vec![7u8; 64 << 20]).unwrap();
    let src: Arc<dyn ReadSource> = Arc::new(One(Arc::new(f)));
    server.set_source(Arc::downgrade(&src));
    let reads: Vec<_> = (0..256u64)
        .map(|i| {
            let r = reader.clone();
            tokio::spawn(async move {
                r.read(NodeId(1), FileId(1), Generation(1), (i % 64) << 20, 1 << 20)
                    .await
                    .unwrap()
                    .len()
            })
        })
        .collect();
    for r in reads {
        assert_eq!(r.await.unwrap(), 1 << 20);
    }
    let workers = std::fs::read_dir("/proc/self/task")
        .unwrap()
        .flatten()
        .filter(|t| {
            std::fs::read_to_string(t.path().join("comm")).is_ok_and(|c| c.starts_with("iou-wrk"))
        })
        .count();
    assert!(server.stats.served_by_workers.load(Ordering::Relaxed) > 64);
    assert!((1..=LIMIT).contains(&workers), "{workers} workers");
}
