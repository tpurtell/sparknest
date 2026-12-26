//! One host serving files to several readers, in one process over this
//! host's NIC (#1367, ADR-108): rates and latencies per reader, and the
//! load of the serving host's completion thread.
//!
//!   serve_bench DIR READER... [mib=N] [from=KIB] [workers=N] [warm]
//!
//! DIR holds the files f0, f1, … of at least `mib` MiB (default 2048).
//! READER is DEPTHxKIB: reader r keeps DEPTH reads of KIB in flight on
//! f(r), in order, or at random places with an `r` behind it (`1x4r`).
//! All start together and stop when the first in-order reader is through
//! (with none: after 2 s). The files' pages are dropped first unless
//! `warm`, which reads them in instead, and always afterwards. `from` and
//! `workers` are `serve_workers_from` and `serve_workers`; from=0 keeps
//! every read on the completion thread, as before ADR-108.
//!
//! The kernel's workers ignore a CPU affinity mask (taskset): to hold the
//! bench to some CPUs, run it in a cgroup with a cpuset (a container).

use futures::FutureExt;
use futures::future::BoxFuture;
use nest_fabric::{Fabric, FabricConfig, ReadSource, ServeFile};
use nest_rpc::{Rpc, RpcConfig};
use nest_types::{FileId, Generation, NestError, NodeId};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

struct Files(Vec<Arc<std::fs::File>>);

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

#[derive(Clone, Copy)]
struct Reader {
    depth: usize,
    size: usize,
    random: bool,
}

fn reader(s: &str) -> Option<Reader> {
    let (depth, size) = s.split_once('x')?;
    Some(Reader {
        depth: depth.parse().ok()?,
        size: size.trim_end_matches('r').parse::<usize>().ok()? << 10,
        random: size.ends_with('r'),
    })
}

async fn node(id: u64, cfg: FabricConfig) -> (Rpc, Arc<Fabric>) {
    let rpc = Rpc::bind(RpcConfig {
        node: NodeId(id),
        cluster: "serve-bench".into(),
        secret: b"s".to_vec(),
        listen: "127.0.0.1:0".parse().unwrap(),
        connect_timeout: Duration::from_secs(2),
    })
    .await
    .unwrap();
    let f = Fabric::start(NodeId(id), cfg, rpc.clone())
        .unwrap()
        .expect("no RoCE rail on this host");
    (rpc, f)
}

fn drop_pages(f: &std::fs::File) {
    let _ = nix::fcntl::posix_fadvise(f, 0, 0, nix::fcntl::PosixFadviseAdvice::POSIX_FADV_DONTNEED);
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let dir = args.first().expect("DIR READER...").clone();
    let readers: Vec<Reader> = args[1..].iter().filter_map(|a| reader(a)).collect();
    let set = |k: &str| {
        args.iter()
            .find_map(|a| a.strip_prefix(k)?.strip_prefix('=')?.parse::<u64>().ok())
    };
    let warm = args.iter().any(|a| a == "warm");
    let bytes = set("mib").unwrap_or(2048) << 20;
    let mut cfg = FabricConfig::default();
    if let Some(kib) = set("from") {
        cfg.serve_workers_from = if kib == 0 {
            usize::MAX
        } else {
            (kib as usize) << 10
        };
    }
    if let Some(n) = set("workers") {
        cfg.serve_workers = n as u32;
    }
    let files: Vec<_> = (0..readers.len())
        .map(|i| Arc::new(std::fs::File::open(format!("{dir}/f{i}")).unwrap()))
        .collect();
    for f in &files {
        if warm {
            use std::os::unix::fs::FileExt;
            let mut b = vec![0u8; 8 << 20];
            for at in (0..bytes).step_by(b.len()) {
                let n = b.len().min((bytes - at) as usize);
                f.read_exact_at(&mut b[..n], at).unwrap();
            }
        } else {
            drop_pages(f);
        }
    }
    let src: Arc<dyn ReadSource> = Arc::new(Files(files.clone()));
    let (rpc1, server) = node(1, cfg).await;
    server.set_source(Arc::downgrade(&src));
    let mut clients = Vec::new();
    for r in 0..readers.len() as u64 {
        let (rpc, f) = node(2 + r, FabricConfig::default()).await;
        rpc.set_peer(NodeId(1), rpc1.local_addr());
        rpc1.set_peer(NodeId(2 + r), rpc.local_addr());
        // Links up (and one page read).
        f.read(NodeId(1), FileId(r), Generation(1), 0, 4096)
            .await
            .unwrap();
        clients.push((rpc, f));
    }
    let load = || {
        server.serving().iter().fold((0, 0, 0), |a, s| {
            (a.0 + s.busy_ns, a.1 + s.requests, a.2 + s.wait_ns)
        })
    };
    let slot0 = server.stats.serve_slot_wait_ns.load(Ordering::Relaxed);
    let l0 = load();
    let stop = Arc::new(AtomicBool::new(false));
    let t = Instant::now();
    let mut tasks = Vec::new();
    for (r, spec) in readers.iter().copied().enumerate() {
        let next = Arc::new(AtomicU64::new(0));
        let count = bytes / spec.size as u64;
        for _ in 0..spec.depth {
            let (f, next, stop) = (clients[r].1.clone(), next.clone(), stop.clone());
            tasks.push((
                r,
                tokio::spawn(async move {
                    let mut took = Vec::new();
                    while !stop.load(Ordering::Relaxed) {
                        let mut i = next.fetch_add(1, Ordering::Relaxed);
                        if spec.random {
                            i = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) % count;
                        } else if i >= count {
                            stop.store(true, Ordering::Relaxed);
                            break;
                        }
                        let t = Instant::now();
                        let b = f
                            .read(
                                NodeId(1),
                                FileId(r as u64),
                                Generation(1),
                                i * spec.size as u64,
                                spec.size,
                            )
                            .await
                            .unwrap();
                        assert_eq!(b.len(), spec.size);
                        took.push(t.elapsed().as_nanos() as u64);
                    }
                    took
                }),
            ));
        }
    }
    if readers.iter().all(|r| r.random) {
        tokio::time::sleep(Duration::from_secs(2)).await;
        stop.store(true, Ordering::Relaxed);
    }
    let mut took = vec![Vec::new(); readers.len()];
    for (r, x) in tasks {
        took[r].extend(x.await.unwrap());
    }
    let ns = t.elapsed().as_nanos() as f64;
    let l1 = load();
    let slot = server.stats.serve_slot_wait_ns.load(Ordering::Relaxed) - slot0;
    let total: f64 = took
        .iter()
        .zip(&readers)
        .map(|(v, s)| (v.len() * s.size) as f64 / ns)
        .sum();
    let n = (l1.1 - l0.1).max(1) as f64;
    println!(
        "{total:6.2} GB/s in {:.2} s; thread {:3.0}% busy; per read: {:.3} ms before it is taken, {:.3} ms for a slot",
        ns / 1e9,
        (l1.0 - l0.0) as f64 / ns * 100.0,
        (l1.2 - l0.2) as f64 / n / 1e6,
        slot as f64 / n / 1e6,
    );
    for (v, s) in took.iter_mut().zip(&readers) {
        v.sort_unstable();
        let q = |p: f64| {
            v.get((v.len() as f64 * p) as usize)
                .map_or(0.0, |x| *x as f64 / 1e3)
        };
        println!(
            "    {:>3} x {:>4} KiB{}: {:6.2} GB/s, {:>8.0}/s, p50 {:7.0} us, p99 {:7.0} us",
            s.depth,
            s.size >> 10,
            if s.random { " random" } else { "" },
            (v.len() * s.size) as f64 / ns,
            v.len() as f64 / ns * 1e9,
            q(0.5),
            q(0.99)
        );
    }
    server.shutdown();
    clients.iter().for_each(|(_, f)| f.shutdown());
    files.iter().for_each(|f| drop_pages(f));
}
