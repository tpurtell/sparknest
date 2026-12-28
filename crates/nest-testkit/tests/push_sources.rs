//! Where a push load reads from when a host with a copy is off (ADR-101). Every rank here also refuses a byte it
//! already has, as CuteAFD's host arenas do.

use nest_data::vfs::oflags;
use nest_push::client::{Coordinator, JoinArgs, Rank};
use nest_push::plan::{Dim, Entry, Pattern, Steps};
use nest_push::proto::{Event, Forecast, RankSpec};
use nest_push::slot;
use nest_testkit::TestCluster;
use nest_types::{FileId, GenState, NodeId};
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const RUN: usize = 4096;
const SLOTS: u32 = 16;
const SLOT_BYTES: u32 = 64 << 10;

/// Three fabric hosts, by what each does in a test. The source is never
/// the metadata leader, so cutting it off starts no election.
struct Roles {
    hub: u64,
    rank: u64,
    source: u64,
}

/// A cluster of three fabric hosts and off-grid host 4.
async fn ready() -> (TestCluster, Roles) {
    let mut c = TestCluster::start(3).await;
    let serving = |n: u64| {
        move |c: &TestCluster| {
            (1..=n).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
        }
    };
    c.eventually("serving", Duration::from_secs(15), serving(3))
        .await;
    c.add_offgrid(4).await;
    c.eventually("off-grid host serving", Duration::from_secs(15), serving(4))
        .await;
    c.eventually("names registered", Duration::from_secs(15), |c| {
        c.node(1)
            .placer
            .nodes()
            .is_ok_and(|n| n.len() == 4 && n.iter().all(|h| !h.name.starts_with("node")))
    })
    .await;
    let hub = c.wait_leader().await;
    let mut rest = (1..=3).filter(|i| *i != hub);
    let roles = Roles {
        hub,
        rank: rest.next().unwrap(),
        source: rest.next().unwrap(),
    };
    (c, roles)
}

fn pattern(len: usize, seed: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i.wrapping_mul(2654435761).wrapping_add(seed * 977) >> 11) as u8)
        .collect()
}

/// A sealed file written on `on`, then copied to `also`.
async fn sealed(c: &TestCluster, on: u64, also: &[u64], name: &str, data: &[u8]) -> FileId {
    let v = &c.node(on).vfs;
    let (a, fh, _) = v
        .create(FileId::ROOT, name.as_bytes(), 0o644, oflags::WRONLY)
        .await
        .unwrap();
    let mut off = 0;
    for chunk in data.chunks(1 << 20) {
        v.write(fh, off, chunk.to_vec()).await.unwrap();
        off += chunk.len() as u64;
    }
    v.release(fh, None).await;
    c.eventually("stable", Duration::from_secs(5), |c| {
        c.attr(on, a.id).unwrap().gen_state == GenState::Stable
    })
    .await;
    v.seal(a.id, true).await.unwrap();
    c.converge().await;
    if !also.is_empty() {
        let p = c.node(on).placer.clone();
        let sel = nest_place::Selector::parse(&format!("/{name}"), "/hub").unwrap();
        let to = also.iter().map(|n| format!("n{n}")).collect();
        let job = p.replicate(sel, to, 4).await.unwrap();
        c.eventually("copied", Duration::from_secs(20), |_| {
            p.job(job).is_some_and(|j| j.finished)
        })
        .await;
        let j = p.job(job).unwrap();
        assert!(
            j.error.is_none() && j.hosts.values().all(|h| h.failed.is_empty()),
            "{j:?}"
        );
    }
    c.eventually("every host sees every copy", Duration::from_secs(10), |c| {
        c.running().iter().all(|n| {
            let r = c.node(*n).meta.open_reader().unwrap();
            nest_meta::query::replicas(&r, a.id).unwrap().len() == 1 + also.len()
        })
    })
    .await;
    a.id
}

fn memfd(len: usize) -> OwnedFd {
    let fd = nix::sys::memfd::memfd_create(c"push-ring", nix::sys::memfd::MFdFlags::MFD_CLOEXEC)
        .unwrap();
    nix::unistd::ftruncate(&fd, len as i64).unwrap();
    fd
}

/// An engine rank that takes `pause` over each slot and counts them.
fn consume(
    r: Rank,
    ring: OwnedFd,
    arena: usize,
    pause: Duration,
    seen: &AtomicU64,
) -> Result<Vec<u8>, String> {
    use std::os::unix::fs::FileExt;
    let file = std::fs::File::from(ring);
    let (mut out, mut have) = (vec![0u8; arena], vec![false; arena]);
    loop {
        match r.next().map_err(|e| e.to_string())? {
            Some(Event::Filled { slot: i, .. }) => {
                let mut buf = vec![0u8; SLOT_BYTES as usize];
                file.read_exact_at(&mut buf, i as u64 * SLOT_BYTES as u64)
                    .unwrap();
                let p = slot::parse(&buf, arena as u64).map_err(|e| e.to_string())?;
                let mut at = 0usize;
                for (dst, n) in slot::Fragments::new(&buf, p) {
                    let to = dst as usize..dst as usize + n as usize;
                    if have[to.clone()].iter().any(|h| *h) {
                        return Err(format!("overlapping delivery at {dst}+{n}"));
                    }
                    have[to.clone()].fill(true);
                    out[to].copy_from_slice(&buf[at..at + n as usize]);
                    at += n as usize;
                }
                std::thread::sleep(pause);
                r.release(i).map_err(|e| e.to_string())?;
                seen.fetch_add(1, Ordering::SeqCst);
            }
            Some(Event::Progress { .. }) => {}
            Some(Event::Done) => {
                return if have.iter().all(|h| *h) {
                    Ok(out)
                } else {
                    Err("Done with bytes missing".into())
                };
            }
            Some(Event::Failed { reason, .. }) => return Err(reason),
            Some(other) => return Err(format!("unexpected {other:?}")),
            None => return Err("socket closed".into()),
        }
    }
}

type Loaded = Result<(Forecast, Vec<Vec<u8>>), String>;

/// How the engine's coordinator waits: how long before it says Start, and
/// how long it accepts silence on its socket.
#[derive(Clone, Copy)]
struct Engine {
    start_after: Duration,
    silence: Duration,
}

/// Push `files` (name, length) into one rank per host of `ranks`, each
/// rank taking every N-th run; run on a thread, slots counted in `seen`.
fn push(
    c: &TestCluster,
    hub: u64,
    ranks: &[u64],
    files: &[(&str, usize)],
    pause: Duration,
    seen: &Arc<AtomicU64>,
) -> tokio::task::JoinHandle<Loaded> {
    let engine = Engine {
        start_after: Duration::ZERO,
        silence: Duration::from_secs(90),
    };
    push_as(engine, c, hub, ranks, files, pause, seen)
}

fn push_as(
    engine: Engine,
    c: &TestCluster,
    hub: u64,
    ranks: &[u64],
    files: &[(&str, usize)],
    pause: Duration,
    seen: &Arc<AtomicU64>,
) -> tokio::task::JoinHandle<Loaded> {
    let n = ranks.len();
    let rows: Vec<usize> = files.iter().map(|(_, l)| l / (n * RUN)).collect();
    let arena = rows.iter().sum::<usize>() * RUN;
    let sock = c.push_socket(hub);
    let specs: Vec<RankSpec> = ranks
        .iter()
        .enumerate()
        .map(|(r, h)| RankSpec {
            rank: r as u32,
            host: format!("n{h}"),
            arena_bytes: arena as u64,
        })
        .collect();
    let socks: Vec<String> = ranks.iter().map(|h| c.push_socket(*h)).collect();
    let names: Vec<String> = files.iter().map(|(f, _)| format!("/{f}")).collect();
    let patterns = rows
        .iter()
        .map(|rows| Pattern {
            run: RUN as u32,
            dims: vec![Dim {
                steps: Steps::Count(*rows as u32),
                src_stride: (n * RUN) as u64,
                dst_stride: RUN as u64,
            }],
        })
        .collect();
    let mut entries = Vec::new();
    let mut base = 0;
    for (f, rows) in rows.iter().enumerate() {
        for r in 0..n {
            entries.push(Entry {
                file: f as u32,
                pattern: f as u32,
                src_base: (r * RUN) as u64,
                dst_base: base as u64,
                rank: r as u32,
            });
        }
        base += rows * RUN;
    }
    let seen = seen.clone();
    tokio::task::spawn_blocking(move || {
        let wait = Some(Duration::from_secs(90));
        let g = Coordinator::create(&sock, specs, names, Some(engine.silence))
            .map_err(|e| format!("create: {e}"))?;
        g.patterns(patterns).unwrap();
        g.entries(entries).unwrap();
        let (group, token) = (g.group, g.token);
        let ranks: Vec<_> = socks
            .into_iter()
            .enumerate()
            .map(|(r, sock)| {
                let seen = seen.clone();
                std::thread::spawn(move || {
                    let ring = memfd((SLOTS * SLOT_BYTES) as usize);
                    let args = JoinArgs {
                        group,
                        token,
                        rank: r as u32,
                        ring_fd: ring.as_raw_fd(),
                        slots: SLOTS,
                        slot_bytes: SLOT_BYTES,
                    };
                    let k = Rank::join(&sock, args, wait).map_err(|e| e.to_string())?;
                    consume(k, ring, arena, pause, &seen)
                })
            })
            .collect();
        std::thread::sleep(engine.start_after);
        let forecast = g.start().map_err(|e| format!("start: {e}"))?;
        let out = ranks
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Result<Vec<_>, _>>()?;
        Ok((forecast, out))
    })
}

/// What rank `r` of `n` should hold.
fn share(files: &[&[u8]], n: usize, r: usize) -> Vec<u8> {
    files
        .iter()
        .flat_map(|d| {
            (0..d.len() / (n * RUN)).flat_map(move |k| {
                let at = (k * n + r) * RUN;
                d[at..at + RUN].iter().copied()
            })
        })
        .collect()
}

fn stores(f: &Forecast) -> Vec<String> {
    let mut s: Vec<String> = f.streams.iter().map(|s| s.store.clone()).collect();
    s.sort();
    s
}

/// Two hosts hold both files and one is off: everything streams from the
/// other, although the metadata still lists both copies.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_push_leaves_out_a_holder_that_is_off() {
    let (c, h) = ready().await;
    let (a, b) = (pattern(2 << 20, 1), pattern(2 << 20, 2));
    sealed(&c, h.source, &[h.rank], "a.bin", &a).await;
    sealed(&c, h.source, &[h.rank], "b.bin", &b).await;
    c.partition(&[h.source], &[h.hub, h.rank, 4]);
    let files = [("a.bin", a.len()), ("b.bin", b.len())];
    let got = push(
        &c,
        h.hub,
        &[h.rank],
        &files,
        Duration::ZERO,
        &Default::default(),
    )
    .await
    .unwrap();
    let (forecast, out) = got.unwrap();
    assert_eq!(stores(&forecast), vec![format!("n{}", h.rank)]);
    assert!(out[0] == share(&[&a, &b], 1, 0));
}

/// The only fabric copy is on a host that is off: the off-grid copy is
/// read, although a fabric copy would come first.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_push_reads_the_offgrid_copy_when_the_fabric_one_is_off() {
    let (c, h) = ready().await;
    let a = pattern(2 << 20, 3);
    sealed(&c, h.source, &[4], "a.bin", &a).await;
    let files = [("a.bin", a.len())];
    let run = |c: &TestCluster| {
        push(
            c,
            h.hub,
            &[h.rank],
            &files,
            Duration::ZERO,
            &Default::default(),
        )
    };
    let (forecast, out) = run(&c).await.unwrap().unwrap();
    assert_eq!(stores(&forecast), vec![format!("n{}", h.source)]);
    assert!(out[0] == a);
    c.partition(&[h.source], &[h.hub, h.rank, 4]);
    let (forecast, out) = run(&c).await.unwrap().unwrap();
    assert_eq!(stores(&forecast), vec!["n4"]);
    assert!(out[0] == a);
}

/// The source takes `by` to answer each request of the hub, as a loaded
/// host may; the off-grid copy is at hand.
async fn from_a_slow_source(by: Duration, also: &[u64]) -> Vec<String> {
    let (c, h) = ready().await;
    let a = pattern(2 << 20, 9);
    sealed(&c, h.source, also, "a.bin", &a).await;
    c.node(h.source)
        .rpc
        .filter()
        .slow(NodeId(h.hub), nest_rpc::service::DATA, by);
    let got = push(
        &c,
        h.hub,
        &[h.rank],
        &[("a.bin", a.len())],
        Duration::ZERO,
        &Default::default(),
    )
    .await
    .unwrap();
    let (forecast, out) = got.unwrap();
    assert!(out[0] == a);
    stores(&forecast)
}

/// A host that answers after seconds is slow, not off: it is waited for,
/// and still comes before a copy that is farther away.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_slow_holder_is_not_taken_for_one_that_is_off() {
    let from = from_a_slow_source(Duration::from_secs(4), &[4]).await;
    assert_ne!(from, vec!["n4"]);
}

/// A loaded host may accept a connection and then not finish the handshake
/// in time, over and over: it is still not off.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_holder_slow_to_set_up_a_connection_is_not_off() {
    let (c, h) = ready().await;
    // Not the leader: only this pair's connection matters.
    let hub = h.rank;
    let a = pattern(2 << 20, 11);
    sealed(&c, h.source, &[4], "a.bin", &a).await;
    let source = NodeId(h.source);
    let accept = c.node(h.source).rpc.filter().clone();
    accept.delay_accept(Some(Duration::from_secs(1)));
    c.node(hub).rpc.filter().cut(source);
    c.eventually("connection gone", Duration::from_secs(10), |c| {
        !c.node(hub).rpc.connected(source)
    })
    .await;
    c.node(hub).rpc.filter().uncut(source);
    let load = push(
        &c,
        hub,
        &[hub],
        &[("a.bin", a.len())],
        Duration::ZERO,
        &Default::default(),
    );
    tokio::time::sleep(Duration::from_secs(4)).await;
    accept.delay_accept(None);
    let (forecast, out) = load.await.unwrap().unwrap();
    assert!(out[0] == a);
    assert_eq!(stores(&forecast), vec![format!("n{}", h.source)]);
}

/// The only holder takes longer than the first limit: it is asked again,
/// not refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_only_holder_is_asked_again_before_a_refusal() {
    from_a_slow_source(Duration::from_secs(12), &[]).await;
}

/// No host with a copy answers: refused at Start, naming the file and the
/// holder, well before any stall limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_push_with_no_living_copy_is_refused_by_name() {
    let (c, h) = ready().await;
    let a = pattern(1 << 20, 4);
    sealed(&c, h.source, &[], "a.bin", &a).await;
    c.partition(&[h.source], &[h.hub, h.rank, 4]);
    let t = Instant::now();
    let files = [("a.bin", a.len())];
    let got = push(
        &c,
        h.hub,
        &[h.rank],
        &files,
        Duration::ZERO,
        &Default::default(),
    )
    .await
    .unwrap();
    let e = got.unwrap_err();
    assert!(
        e.contains("/a.bin: no host with a copy answers") && e.contains(&format!("n{}", h.source)),
        "{e}"
    );
    assert!(t.elapsed() < Duration::from_secs(15), "{:?}", t.elapsed());
}

/// Planning has limits of its own: a group opened long before its Start,
/// whose only holder answers the second time it is asked, is neither
/// stalled for the hub nor silent for its engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn slow_planning_is_no_stall_and_no_silence() {
    let (c, h) = ready().await;
    let a = pattern(2 << 20, 12);
    sealed(&c, h.source, &[], "a.bin", &a).await;
    let by = Duration::from_secs(14);
    let filter = c.node(h.source).rpc.filter().clone();
    filter.slow(NodeId(h.hub), nest_rpc::service::DATA, by);
    let engine = Engine {
        // Past the 30 s after which a silent stream counts as stalled.
        start_after: Duration::from_secs(32),
        // Less than planning takes here (10 s, then 14 s).
        silence: Duration::from_secs(12),
    };
    let load = push_as(
        engine,
        &c,
        h.hub,
        &[h.rank],
        &[("a.bin", a.len())],
        Duration::ZERO,
        &Default::default(),
    );
    let (_, out) = load.await.unwrap().unwrap();
    assert!(out[0] == a);
}

/// A source that goes away during the load ends it, soon and by name: the
/// engine starts again, and the next plan leaves that host out.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_source_lost_during_the_load_fails_it_by_name() {
    let (c, h) = ready().await;
    let a = pattern(16 << 20, 13);
    sealed(&c, h.source, &[4], "a.bin", &a).await;
    let seen: Arc<AtomicU64> = Default::default();
    let files = [("a.bin", a.len())];
    let slow = Duration::from_millis(30);
    let load = push(&c, h.hub, &[h.rank], &files, slow, &seen);
    c.eventually("slots landed", Duration::from_secs(10), |_| {
        seen.load(Ordering::SeqCst) >= 8
    })
    .await;
    let t = std::time::Instant::now();
    c.partition(&[h.source], &[h.hub, h.rank, 4]);
    let e = load.await.unwrap().unwrap_err();
    assert!(t.elapsed() < Duration::from_secs(10), "{:?}", t.elapsed());
    assert!(e.contains(&format!("source n{}", h.source)), "{e}");
    let again = push(&c, h.hub, &[h.rank], &files, Duration::ZERO, &seen);
    let (_, out) = again.await.unwrap().unwrap();
    assert!(out[0] == a);
}

/// A host that answers only when asked again, for a file nobody else has,
/// is a source for the others too, before a copy that is farther away.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_holder_that_answers_late_serves_every_file_it_has() {
    let (c, h) = ready().await;
    let (a, b) = (pattern(2 << 20, 14), pattern(2 << 20, 15));
    sealed(&c, h.source, &[4], "a.bin", &a).await;
    sealed(&c, h.source, &[], "b.bin", &b).await;
    let by = Duration::from_secs(12);
    let filter = c.node(h.source).rpc.filter().clone();
    filter.slow(NodeId(h.hub), nest_rpc::service::DATA, by);
    let files = [("a.bin", a.len()), ("b.bin", b.len())];
    let load = push(
        &c,
        h.hub,
        &[h.rank],
        &files,
        Duration::ZERO,
        &Default::default(),
    );
    let (forecast, out) = load.await.unwrap().unwrap();
    assert_eq!(stores(&forecast), vec![format!("n{}", h.source)]);
    assert!(out[0] == share(&[&a, &b], 1, 0));
}

/// Nothing before the streaming may hang: a step of planning that does not
/// come back ends the load in time, on the hub and for the ranks, although
/// the engine is told all the while that it is being prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn planning_that_hangs_ends_the_load() {
    let (c, h) = ready().await;
    let a = pattern(2 << 20, 16);
    sealed(&c, h.source, &[], "a.bin", &a).await;
    let files = [("a.bin", a.len())];
    let (none, hangs) = (Duration::ZERO, Duration::from_secs(12));
    // Files are ordered only with a lookahead.
    let ahead = nest_types::Setting::PushReorderLookahead;
    let set = nest_meta::Command::SetSetting {
        name: ahead.name().into(),
        value: Some(8),
    };
    c.node(h.hub).meta.propose(set).await.unwrap();
    c.eventually("the lookahead applies", Duration::from_secs(5), |c| {
        c.node(h.hub).vfs.setting(ahead) == 8
    })
    .await;
    let hub = c.node(h.hub).push.clone();
    let load = || {
        push(
            &c,
            h.hub,
            &[h.rank],
            &files,
            Duration::ZERO,
            &Default::default(),
        )
    };
    for (resolve, reorder) in [(hangs, none), (none, hangs)] {
        hub.slow_plans(Some(nest_data::push::SlowPlans {
            resolve,
            reorder,
            limit: Duration::from_secs(2),
        }));
        let t = std::time::Instant::now();
        let e = load().await.unwrap().unwrap_err();
        assert!(t.elapsed() < Duration::from_secs(8), "{:?}", t.elapsed());
        assert!(e.contains("not planned in time"), "{e}");
        c.eventually(
            "the group is gone everywhere",
            Duration::from_secs(5),
            |c| {
                c.running()
                    .iter()
                    .all(|n| c.node(*n).push.groups().is_empty())
            },
        )
        .await;
    }
    hub.slow_plans(None);
    let (_, out) = load().await.unwrap().unwrap();
    assert!(out[0] == a);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_failed_posted_write_ends_the_load_by_source_name() {
    let (c, h) = ready().await;
    // Exhaust the rank's credits while there is still more to pack.
    // SourceDone cannot report this failure before the 30 s credit timeout.
    let a = pattern(8 << 20, 17);
    sealed(&c, h.source, &[], "a.bin", &a).await;
    let source = &c.node(h.source).push;
    let before = source.stats().rpc_slots;
    source.fail_push_lane();
    let files = [("a.bin", a.len())];
    let load = push(
        &c,
        h.hub,
        &[h.rank],
        &files,
        Duration::ZERO,
        &Default::default(),
    );
    let e = tokio::time::timeout(Duration::from_secs(10), load)
        .await
        .expect("the source must send End before waiting for more credit")
        .unwrap()
        .unwrap_err();
    assert!(e.contains(&format!("source n{}", h.source)), "{e}");
    assert!(e.contains(&format!("rank 0 (n{})", h.rank)), "{e}");
    assert!(e.contains("RDMA"), "{e}");
    assert_eq!(source.stats().rpc_slots, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lane_failed_mid_load_ends_the_group() {
    let (c, h) = ready().await;
    let a = pattern(8 << 20, 18);
    sealed(&c, h.source, &[], "a.bin", &a).await;
    let files = [("a.bin", a.len())];
    let seen: Arc<AtomicU64> = Default::default();
    let load = push(
        &c,
        h.hub,
        &[h.rank],
        &files,
        Duration::from_millis(10),
        &seen,
    );
    c.eventually("slots landed", Duration::from_secs(10), |_| {
        seen.load(Ordering::SeqCst) >= 8
    })
    .await;
    c.node(h.source).push.fail_push_lane();
    let e = tokio::time::timeout(Duration::from_secs(10), load)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(e.contains(&format!("source n{}", h.source)), "{e}");
    assert!(e.contains("RDMA"), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_rejected_push_post_delivers_the_slot_once_by_rpc() {
    let (c, h) = ready().await;
    let a = pattern(32 << 10, 19);
    sealed(&c, h.source, &[], "a.bin", &a).await;
    let source = &c.node(h.source).push;
    let before = source.stats().rpc_slots;
    source.reject_push_posts();
    let files = [("a.bin", a.len())];
    let (_, out) = push(
        &c,
        h.hub,
        &[h.rank],
        &files,
        Duration::ZERO,
        &Default::default(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(source.stats().rpc_slots, before + 1);
    assert!(out[0] == a);
}

/// The source's own copy breaks off halfway (a bad disk): the source takes
/// the rest from another copy, and the load does not notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_source_with_a_broken_copy_reads_another() {
    let (c, h) = ready().await;
    let a = pattern(40 << 20, 7);
    let id = sealed(&c, h.source, &[4], "a.bin", &a).await;
    let generation = c.attr(h.source, id).unwrap().generation;
    let object = c
        .data_dir(h.source)
        .join("objects")
        .join(format!("{:02x}", id.0 & 0xff))
        .join(format!("{:016x}.{:x}", id.0, generation.0));
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&object, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&object)
        .unwrap()
        .set_len(a.len() as u64 / 2)
        .unwrap();
    let (forecast, out) = push(
        &c,
        h.hub,
        &[h.rank],
        &[("a.bin", a.len())],
        Duration::ZERO,
        &Default::default(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(stores(&forecast), vec![format!("n{}", h.source)]);
    assert!(out[0] == a);
}

/// What a source holds when every reused buffer is out, and no more: eight
/// reads of 16 MiB (each aligned outward) and its slots.
const READS: u64 = 8 * ((16 << 20) + (8 << 10));
const PACKED: u64 = (32 + 32 + 3) * SLOT_BYTES as u64;

/// The source's buffers go round many times, for ranks on its own host and
/// on another, over files whose last read is a short one: every byte is the
/// right one, the memory keeps to its bound and is free at the end
/// (ADR-119).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_sources_buffers_go_round_within_their_bound() {
    let (c, h) = ready().await;
    let lens = [(100 << 20) + 5 * RUN, 3 * RUN, (17 << 20) + 777, 40 << 20];
    let data: Vec<Vec<u8>> = lens
        .iter()
        .enumerate()
        .map(|(i, l)| pattern(*l, i + 30))
        .collect();
    let names = ["a.bin", "b.bin", "c.bin", "d.bin"];
    for (n, d) in names.iter().zip(&data) {
        sealed(&c, h.source, &[], n, d).await;
    }
    let files: Vec<(&str, usize)> = names.iter().copied().zip(lens).collect();
    let ranks = [h.source, h.source, h.rank];
    let source = &c.node(h.source).push;
    let load = push(
        &c,
        h.hub,
        &ranks,
        &files,
        Duration::ZERO,
        &Default::default(),
    );
    let mut most = 0;
    while !load.is_finished() {
        most = most.max(source.buffer_bytes());
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let (_, out) = load.await.unwrap().unwrap();
    let all: Vec<&[u8]> = data.iter().map(|d| &d[..]).collect();
    for (r, got) in out.iter().enumerate() {
        assert!(*got == share(&all, ranks.len(), r), "rank {r}");
    }
    assert!(most > 0 && most <= READS + PACKED, "{most} bytes at once");
    c.eventually("the buffers are free", Duration::from_secs(5), |c| {
        c.node(h.source).push.buffer_bytes() == 0
    })
    .await;
}

/// The engine goes away in the middle of a load: the source gives its
/// buffers back, and the next load of the same files is whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cancelled_push_frees_the_sources_buffers() {
    let (c, h) = ready().await;
    let a = pattern(200 << 20, 41);
    sealed(&c, h.source, &[], "a.bin", &a).await;
    let (hub, at) = (c.push_socket(h.hub), c.push_socket(h.source));
    let (host, arena) = (format!("n{}", h.source), a.len() as u64);
    tokio::task::spawn_blocking(move || {
        let wait = Some(Duration::from_secs(20));
        let spec = RankSpec {
            rank: 0,
            host,
            arena_bytes: arena,
        };
        let g = Coordinator::create(&hub, vec![spec], vec!["/a.bin".into()], wait).unwrap();
        g.patterns(vec![Pattern {
            run: RUN as u32,
            dims: vec![Dim {
                steps: Steps::Count((arena as usize / RUN) as u32),
                src_stride: RUN as u64,
                dst_stride: RUN as u64,
            }],
        }])
        .unwrap();
        g.entries(vec![Entry {
            file: 0,
            pattern: 0,
            src_base: 0,
            dst_base: 0,
            rank: 0,
        }])
        .unwrap();
        let (group, token) = (g.group, g.token);
        let rank = std::thread::spawn(move || {
            let ring = memfd((SLOTS * SLOT_BYTES) as usize);
            let args = JoinArgs {
                group,
                token,
                rank: 0,
                ring_fd: ring.as_raw_fd(),
                slots: SLOTS,
                slot_bytes: SLOT_BYTES,
            };
            let k = Rank::join(&at, args, wait).unwrap();
            // Takes some slots and never releases one: the source is
            // stopped with its reads and slots full.
            let mut filled = 0;
            while filled < SLOTS {
                if let Some(Event::Filled { .. }) = k.next().unwrap() {
                    filled += 1;
                }
            }
            (k, ring)
        });
        g.start().unwrap();
        let stopped = rank.join().unwrap();
        drop(g);
        drop(stopped);
    })
    .await
    .unwrap();
    c.eventually("the buffers are free", Duration::from_secs(10), |c| {
        c.node(h.source).push.buffer_bytes() == 0
    })
    .await;
    let (_, out) = push(
        &c,
        h.hub,
        &[h.source],
        &[("a.bin", a.len())],
        Duration::ZERO,
        &Default::default(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(out[0] == a);
}

/// A rank that never releases a slot: the source waits for a credit that
/// does not come. The load's record shows that wait while it lasts, not
/// only once it is over (it never is: the engine then leaves).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_wait_for_a_credit_that_never_comes_shows_in_the_record() {
    let (c, h) = ready().await;
    let a = pattern(64 << 20, 47);
    sealed(&c, h.source, &[], "a.bin", &a).await;
    let (hub, at) = (c.push_socket(h.hub), c.push_socket(h.source));
    let (host, arena) = (format!("n{}", h.source), a.len() as u64);
    let (stuck, is_stuck) = std::sync::mpsc::channel::<()>();
    let (go, leave) = std::sync::mpsc::channel::<()>();
    let engine = tokio::task::spawn_blocking(move || {
        let wait = Some(Duration::from_secs(20));
        let spec = RankSpec {
            rank: 0,
            host,
            arena_bytes: arena,
        };
        let g = Coordinator::create(&hub, vec![spec], vec!["/a.bin".into()], wait).unwrap();
        g.patterns(vec![Pattern {
            run: RUN as u32,
            dims: vec![Dim {
                steps: Steps::Count((arena as usize / RUN) as u32),
                src_stride: RUN as u64,
                dst_stride: RUN as u64,
            }],
        }])
        .unwrap();
        g.entries(vec![Entry {
            file: 0,
            pattern: 0,
            src_base: 0,
            dst_base: 0,
            rank: 0,
        }])
        .unwrap();
        let (group, token) = (g.group, g.token);
        let rank = std::thread::spawn(move || {
            let ring = memfd((SLOTS * SLOT_BYTES) as usize);
            let args = JoinArgs {
                group,
                token,
                rank: 0,
                ring_fd: ring.as_raw_fd(),
                slots: SLOTS,
                slot_bytes: SLOT_BYTES,
            };
            let k = Rank::join(&at, args, wait).unwrap();
            let mut filled = 0;
            while filled < SLOTS {
                if let Some(Event::Filled { .. }) = k.next().unwrap() {
                    filled += 1;
                }
            }
            (k, ring)
        });
        g.start().unwrap();
        let stopped = rank.join().unwrap();
        stuck.send(()).unwrap();
        let _ = leave.recv_timeout(Duration::from_secs(20));
        drop(g);
        drop(stopped);
    });
    tokio::task::spawn_blocking(move || is_stuck.recv_timeout(Duration::from_secs(20)).unwrap())
        .await
        .unwrap();
    // Every ring slot is full and none comes back. The source sets its 32
    // slots aside and then only waits; its reports go on every 250 ms.
    c.eventually(
        "the wait in progress is reported",
        Duration::from_secs(10),
        |c| {
            let recs = c.node(h.hub).push.history(None);
            let t = recs.last().expect("a record").source_times[0];
            t.credit_wait_us >= 1_000_000
        },
    )
    .await;
    let recs = c.node(h.hub).push.history(None);
    let rec = recs.last().unwrap();
    assert_eq!(rec.outcome, nest_data::push_record::Outcome::Running);
    go.send(()).unwrap();
    engine.await.unwrap();
    c.eventually("the buffers are free", Duration::from_secs(10), |c| {
        c.node(h.source).push.buffer_bytes() == 0
    })
    .await;
    // The record keeps the wait as last reported while the load ran.
    let recs = c.node(h.hub).push.history(None);
    assert!(recs.last().unwrap().source_times[0].credit_wait_us >= 1_000_000);
}

/// A hub slow to take a source's times (they are for the record only)
/// holds up neither the load nor its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_hub_slow_to_take_the_times_does_not_hold_up_the_load() {
    let (c, h) = ready().await;
    let a = pattern(48 << 20, 53);
    sealed(&c, h.source, &[], "a.bin", &a).await;
    // Longer than the 30 s after which a silent group fails.
    c.node(h.hub).push.delay_times(Duration::from_secs(40));
    let t0 = std::time::Instant::now();
    let (_, out) = push(
        &c,
        h.hub,
        &[h.source],
        &[("a.bin", a.len())],
        Duration::ZERO,
        &Default::default(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(out[0] == a);
    let took = t0.elapsed();
    assert!(took < Duration::from_secs(10), "the load took {took:?}");
    let recs = c.node(h.hub).push.history(None);
    let rec = recs.last().unwrap();
    assert_eq!(rec.outcome, nest_data::push_record::Outcome::Done);
    // Its times never arrived; what it sent did.
    assert_eq!(rec.source_times[0], Default::default());
    assert!(rec.rdma_slots[0] + rec.rpc_slots[0] + rec.local_slots[0] > 0);
}

/// The source's only copy breaks off inside a read while the load runs,
/// after reads that filled the buffers: the load fails, the rank gets no
/// old bytes in their place, and the buffers are given back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_that_breaks_off_fails_the_load_and_frees_the_buffers() {
    let (c, h) = ready().await;
    let a = pattern(160 << 20, 43);
    let id = sealed(&c, h.source, &[], "a.bin", &a).await;
    let generation = c.attr(h.source, id).unwrap().generation;
    let object = c
        .data_dir(h.source)
        .join("objects")
        .join(format!("{:02x}", id.0 & 0xff))
        .join(format!("{:016x}.{:x}", id.0, generation.0));
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&object, std::fs::Permissions::from_mode(0o644)).unwrap();
    let cut = std::fs::OpenOptions::new()
        .write(true)
        .open(&object)
        .unwrap();
    let seen: Arc<AtomicU64> = Default::default();
    let files = [("a.bin", a.len())];
    // Slow enough that the tenth read, the last, starts after the cut.
    let pause = Duration::from_millis(2);
    let load = push(&c, h.hub, &[h.source], &files, pause, &seen);
    c.eventually("slots landed", Duration::from_secs(10), |_| {
        seen.load(Ordering::SeqCst) >= 4
    })
    .await;
    assert!(c.node(h.source).push.buffer_bytes() > 0);
    cut.set_len((150 << 20) + 123).unwrap();
    let e = load.await.unwrap().unwrap_err();
    // It broke off in a read, not at the open; the rest of the text depends
    // on whether the filesystem reads directly.
    assert!(e.contains("reading: "), "{e}");
    c.eventually("the buffers are free", Duration::from_secs(10), |c| {
        c.node(h.source).push.buffer_bytes() == 0
    })
    .await;
}
