//! Push loads (ADR-063) end to end: a coordinator opens a group on its
//! host, ranks on other hosts join with memfd rings, and every rank's
//! arena ends up holding exactly the bytes its plan names.

use nest_data::vfs::oflags;
use nest_push::client::{Coordinator, JoinArgs, Rank};
use nest_push::plan::{Dim, Entry, Pattern, Steps};
use nest_push::proto::{Event, RankSpec};
use nest_push::slot;
use nest_testkit::TestCluster;
use nest_types::{FileId, GenState, NodeId};
use std::os::fd::{AsRawFd, OwnedFd};
use std::time::Duration;

async fn ready(n: u64) -> TestCluster {
    let c = TestCluster::start(n).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=n).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.eventually("names registered", Duration::from_secs(8), |c| {
        c.node(1)
            .placer
            .nodes()
            .map(|n| n.iter().all(|h| !h.name.starts_with("node")))
            .unwrap_or(false)
    })
    .await;
    c
}

/// A sealed file of `data` written on node `on`.
async fn sealed(c: &TestCluster, on: u64, name: &str, data: Vec<u8>) -> FileId {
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
    a.id
}

fn memfd(len: usize) -> OwnedFd {
    let fd = nix::sys::memfd::memfd_create(c"push-ring", nix::sys::memfd::MFdFlags::MFD_CLOEXEC)
        .unwrap();
    nix::unistd::ftruncate(&fd, len as i64).unwrap();
    fd
}

fn first_filled(rank: &Rank) {
    loop {
        match rank.next().unwrap() {
            Some(Event::Progress { .. }) => {}
            event => {
                assert!(matches!(event, Some(Event::Filled { .. })), "{event:?}");
                return;
            }
        }
    }
}

/// What an engine rank does: copy each filled slot's fragments into its
/// arena, release the slot, until Done. Returns the arena.
fn run_rank(
    r: Rank,
    ring: OwnedFd,
    slots: u32,
    slot_bytes: u32,
    arena: usize,
) -> Result<Vec<u8>, String> {
    run_rank_late(r, ring, slots, slot_bytes, arena, Duration::ZERO)
}

/// `run_rank`, copying each payload only `copy_after` its table was read.
fn run_rank_late(
    r: Rank,
    ring: OwnedFd,
    slots: u32,
    slot_bytes: u32,
    arena: usize,
    copy_after: Duration,
) -> Result<Vec<u8>, String> {
    let file = std::fs::File::from(ring);
    let mut out = vec![0u8; arena];
    loop {
        match r.next().map_err(|e| e.to_string())? {
            Some(Event::Filled { slot: i, len }) => {
                assert!(i < slots && len == slot_bytes);
                let mut buf = vec![0u8; slot_bytes as usize];
                use std::os::unix::fs::FileExt;
                file.read_exact_at(&mut buf, i as u64 * slot_bytes as u64)
                    .unwrap();
                let p = slot::parse(&buf, arena as u64).map_err(|e| e.to_string())?;
                let frags: Vec<(u64, u32)> = slot::Fragments::new(&buf, p).collect();
                if !copy_after.is_zero() {
                    // As an engine whose device copies the payload later.
                    std::thread::sleep(copy_after);
                    file.read_exact_at(&mut buf, i as u64 * slot_bytes as u64)
                        .unwrap();
                }
                let mut at = 0usize;
                for (dst, n) in frags {
                    out[dst as usize..dst as usize + n as usize]
                        .copy_from_slice(&buf[at..at + n as usize]);
                    at += n as usize;
                }
                r.release(i).map_err(|e| e.to_string())?;
            }
            Some(Event::Progress { .. }) => {}
            Some(Event::Done) => return Ok(out),
            Some(Event::Failed { reason, .. }) => return Err(reason),
            Some(other) => return Err(format!("unexpected {other:?}")),
            None => return Err("socket closed".into()),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn ranks_receive_exactly_their_strided_shares() {
    strided_shares(false).await;
}

/// With TCP lanes between the hosts (the standby lanes fabric pairs keep),
/// slots that cannot go by RDMA travel on them, off the control connection
/// (ADR-067).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn slots_without_rdma_travel_on_tcp_lanes() {
    strided_shares(true).await;
}

async fn strided_shares(lanes: bool) {
    let c = if lanes {
        let c = TestCluster::start_with_standby(3, nest_testkit::fast_tuning()).await;
        c.eventually("serving", Duration::from_secs(8), |c| {
            (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
        })
        .await;
        c.eventually("lanes take messages", Duration::from_secs(10), |c| {
            [(2, 1), (2, 3), (3, 1)].iter().all(|(a, b)| {
                c.node(*a)
                    .vfs
                    .lanes()
                    .is_some_and(|l| l.takes_messages(NodeId(*b)))
            })
        })
        .await;
        c.eventually("names registered", Duration::from_secs(8), |c| {
            c.node(1)
                .placer
                .nodes()
                .map(|n| n.iter().all(|h| !h.name.starts_with("node")))
                .unwrap_or(false)
        })
        .await;
        c
    } else {
        ready(3).await
    };
    let messages = |c: &TestCluster| -> u64 {
        (1..=3)
            .filter_map(|i| c.node(i).vfs.lanes())
            .map(|l| l.stats.messages.load(std::sync::atomic::Ordering::Relaxed))
            .sum()
    };
    let before = messages(&c);
    // Two files: one on node 2, one on node 3 (each written there).
    let (rows, units, unit) = (64u32, 6u32, 1024u32);
    let row = (units * unit) as usize;
    let len = rows as usize * row;
    let a: Vec<u8> = (0..len).map(|i| (i * 7 % 251) as u8).collect();
    let b: Vec<u8> = (0..len).map(|i| (i * 13 % 241) as u8).collect();
    sealed(&c, 2, "a.bin", a.clone()).await;
    sealed(&c, 3, "b.bin", b.clone()).await;

    // Rank 0 (on node 1) takes units {0,2,4} of every row, rank 1 (on
    // node 3) units {1,3,5}, packed; of both files, one after the other
    // in the arena.
    let owned: [Vec<u32>; 2] = [vec![0, 2, 4], vec![1, 3, 5]];
    let share = rows as u64 * 3 * unit as u64;
    let patterns: Vec<Pattern> = owned
        .iter()
        .map(|sel| Pattern {
            run: unit,
            dims: vec![
                Dim {
                    steps: Steps::Count(rows),
                    src_stride: row as u64,
                    dst_stride: sel.len() as u64 * unit as u64,
                },
                Dim {
                    steps: Steps::Indices(sel.clone()),
                    src_stride: unit as u64,
                    dst_stride: unit as u64,
                },
            ],
        })
        .collect();
    let mut entries = Vec::new();
    for f in 0..2u32 {
        for r in 0..2u32 {
            entries.push(Entry {
                file: f,
                pattern: r,
                src_base: 0,
                dst_base: f as u64 * share,
                rank: r,
            });
        }
    }
    let arena = 2 * share;
    let (slots, slot_bytes) = (4u32, 64u32 << 10);
    let hub = c.push_socket(1);
    let rank_sockets = [c.push_socket(1), c.push_socket(3)];

    let res = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(20));
        let g = Coordinator::create(
            &hub,
            vec![
                RankSpec {
                    rank: 0,
                    host: "n1".into(),
                    arena_bytes: arena,
                },
                RankSpec {
                    rank: 1,
                    host: "n3".into(),
                    arena_bytes: arena,
                },
            ],
            vec!["/a.bin".into(), "/b.bin".into()],
            t,
        )
        .map_err(|e| format!("create: {e}"))?;
        g.patterns(patterns).unwrap();
        g.entries(entries).unwrap();
        let (group, token) = (g.group, g.token);
        // Ranks join from their own hosts while Start waits for them.
        let ranks: Vec<_> = (0..2u32)
            .map(|r| {
                let sock = rank_sockets[r as usize].clone();
                std::thread::spawn(move || {
                    // Join only once the hub has told this host to expect it.
                    let ring = memfd(slots as usize * slot_bytes as usize);
                    let mut tries = 0;
                    let rank = loop {
                        match Rank::join(
                            &sock,
                            JoinArgs {
                                group,
                                token,
                                rank: r,
                                ring_fd: ring.as_raw_fd(),
                                slots,
                                slot_bytes,
                            },
                            Some(Duration::from_secs(20)),
                        ) {
                            Ok(k) => break k,
                            Err(e) if tries < 100 => {
                                let _ = e;
                                tries += 1;
                                std::thread::sleep(Duration::from_millis(50));
                            }
                            Err(e) => return Err(format!("join: {e}")),
                        }
                    };
                    run_rank(rank, ring, slots, slot_bytes, arena as usize)
                })
            })
            .collect();
        let forecast = g.start();
        let results: Vec<Result<Vec<u8>, String>> =
            ranks.into_iter().map(|h| h.join().unwrap()).collect();
        let forecast = forecast.map_err(|e| {
            format!(
                "start: {e}; ranks: {:?}",
                results.iter().map(|r| r.as_ref().err()).collect::<Vec<_>>()
            )
        })?;
        let arenas: Vec<Vec<u8>> = results
            .into_iter()
            .enumerate()
            .map(|(i, r)| r.map_err(|e| format!("rank {i}: {e}")))
            .collect::<Result<_, _>>()?;
        // The coordinator hears Done after every rank has everything.
        let mut done = false;
        while let Some(e) = g.next().map_err(|e| e.to_string())? {
            match e {
                Event::Done => {
                    done = true;
                    break;
                }
                Event::Progress { .. } => {}
                other => return Err(format!("coordinator got {other:?}")),
            }
        }
        assert!(done);
        Ok::<_, String>((forecast, arenas))
    })
    .await
    .unwrap();
    let (forecast, arenas) = res.unwrap();
    // The hub kept a record of the load: who sent whom how much, over time.
    let recs = c.node(1).push.history(None);
    let rec = recs.last().expect("a record");
    assert_eq!(rec.outcome, nest_data::push_record::Outcome::Done);
    let full = c.node(1).push.history(Some(rec.group));
    let full = full.iter().find(|r| r.group == rec.group).unwrap();
    let totals = full.totals();
    let mut sources = full.sources.clone();
    sources.sort();
    assert_eq!(sources, vec!["n2", "n3"]);
    assert_eq!(full.ranks, vec!["n1", "n3"]);
    let sum: u64 = totals.iter().flatten().sum();
    assert_eq!(sum, 2 * arena, "{totals:?}");
    for r in 0..2 {
        assert_eq!(totals.iter().map(|row| row[r]).sum::<u64>(), arena);
    }
    assert!(full.source_done_ms.iter().all(|d| d.is_some()));
    assert!(full.rank_done_ms.iter().all(|d| d.is_some()));
    assert_eq!((full.reorder_lookahead, full.reorder_ms), (0, None));
    assert_eq!(forecast.rank_bytes, vec![arena, arena]);
    // Each file was streamed by the host holding it.
    let mut stores: Vec<_> = forecast.streams.iter().map(|s| s.store.clone()).collect();
    stores.sort();
    assert_eq!(stores, vec!["n2", "n3"]);
    for (r, got) in arenas.iter().enumerate() {
        let mut want = Vec::new();
        for f in [&a, &b] {
            for rr in 0..rows as usize {
                for u in &owned[r] {
                    let at = rr * row + *u as usize * unit as usize;
                    want.extend_from_slice(&f[at..at + unit as usize]);
                }
            }
        }
        assert_eq!(got.len(), want.len());
        assert!(got == &want, "rank {r}'s arena differs from its share");
    }
    // Every slot to a rank on another host went on a lane (node 3's own
    // slots to its own rank go straight in).
    let sent = messages(&c) - before;
    if lanes {
        assert!(sent > 0, "no slot travelled on a lane");
    } else {
        assert_eq!(sent, 0);
    }
    // Node 3 holds b.bin and rank 1: those slots count as local, not as a
    // fallback.
    let i3 = full.sources.iter().position(|s| s == "n3").unwrap();
    assert!(full.local_slots[i3] > 0, "{:?}", full.local_slots);
    let i2 = full.sources.iter().position(|s| s == "n2").unwrap();
    assert_eq!(full.local_slots[i2], 0, "n2 holds no rank");
    // Each source said where its time went: it copied, and its waits and
    // copies together took no longer than the load.
    for i in [i2, i3] {
        let t = full.source_times[i];
        assert!(t.copy_us > 0, "{t:?}");
        let all = t.read_wait_us + t.copy_us + t.credit_wait_us + t.send_wait_us;
        assert!(
            all / 1000 <= full.elapsed_ms + 1,
            "{t:?} in {}",
            full.elapsed_ms
        );
    }
    // Another host lists the hub's loads: the times reach it beside the
    // records, and its API shows them in the load.
    let listed = c.node(2).placer.push_loads(None).await.unwrap();
    let listed = listed.iter().find(|r| r.group == rec.group).unwrap();
    assert_eq!(listed.source_times, full.source_times);
    let json = listed.json();
    assert_eq!(
        json["source_times"][i2]["copy_us"],
        full.source_times[i2].copy_us
    );
    assert_eq!(json["rdma_slots"].as_array().unwrap().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_bad_plan_is_refused_before_anything_moves() {
    let c = ready(2).await;
    sealed(&c, 2, "w.bin", vec![1u8; 4096]).await;
    let hub = c.push_socket(1);
    let r = tokio::task::spawn_blocking(move || {
        let g = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n1".into(),
                arena_bytes: 1024,
            }],
            vec!["/w.bin".into()],
            Some(Duration::from_secs(10)),
        )
        .unwrap();
        g.patterns(vec![Pattern {
            run: 2048,
            dims: vec![],
        }])
        .unwrap();
        // 2 KiB into a 1 KiB arena.
        g.entries(vec![Entry {
            file: 0,
            pattern: 0,
            src_base: 0,
            dst_base: 0,
            rank: 0,
        }])
        .unwrap();
        g.start().map(|_| ()).map_err(|e| e.to_string())
    })
    .await
    .unwrap();
    let e = r.unwrap_err();
    assert!(e.contains("arena"), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_unsealed_file_is_refused() {
    let c = ready(1).await;
    let v = &c.node(1).vfs;
    let (_, fh, _) = v
        .create(FileId::ROOT, b"open.bin", 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, vec![1u8; 4096]).await.unwrap();
    v.release(fh, None).await;
    let hub = c.push_socket(1);
    let r = tokio::task::spawn_blocking(move || {
        let g = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n1".into(),
                arena_bytes: 4096,
            }],
            vec!["/open.bin".into()],
            Some(Duration::from_secs(10)),
        )
        .unwrap();
        g.patterns(vec![Pattern {
            run: 4096,
            dims: vec![],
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
        g.start().map(|_| ()).map_err(|e| e.to_string())
    })
    .await
    .unwrap();
    assert!(r.unwrap_err().contains("not sealed"));
}

/// Sealed files of `data`, written on node `on`, waiting once for them all.
async fn sealed_many(c: &TestCluster, on: u64, files: &[(String, Vec<u8>)]) {
    let v = &c.node(on).vfs;
    let mut ids = Vec::new();
    for (name, data) in files {
        let (a, fh, _) = v
            .create(FileId::ROOT, name.as_bytes(), 0o644, oflags::WRONLY)
            .await
            .unwrap();
        v.write(fh, 0, data.clone()).await.unwrap();
        v.release(fh, None).await;
        ids.push(a.id);
    }
    c.eventually("all stable", Duration::from_secs(30), |c| {
        ids.iter()
            .all(|&id| c.attr(on, id).unwrap().gen_state == GenState::Stable)
    })
    .await;
    for id in ids {
        v.seal(id, true).await.unwrap();
    }
}

/// CuteAFD issue 240 / #1485: one rank's manifest of 1600 snapshot paths
/// made a 248 KB `Create`, over the 128 KiB push message limit. The client
/// sends it in `Files` batches after an empty `Create`, and the load commits
/// byte-exact.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_manifest_over_the_create_limit_commits_in_files_batches() {
    let c = ready(3).await;
    let (count, each) = (1600usize, 64usize);
    let files: Vec<(String, Vec<u8>)> = (0..count)
        .map(|i| {
            let name = format!(
                "shared-layer-{:03}-experts-{:03}-{:04}-{}",
                i / 32,
                i % 32 * 8,
                i,
                "x".repeat(118)
            );
            let data = (0..each).map(|j| (i * 7 + j * 13) as u8).collect();
            (name, data)
        })
        .collect();
    sealed_many(&c, 2, &files).await;
    let paths: Vec<String> = files.iter().map(|(n, _)| format!("/{n}")).collect();
    let arena = count * each;
    let ranks = vec![RankSpec {
        rank: 0,
        host: "n3".into(),
        arena_bytes: arena as u64,
    }];
    let create = nest_push::proto::encode(&nest_push::proto::Request::Create {
        version: nest_push::proto::VERSION,
        ranks: ranks.clone(),
        files: paths.clone(),
    });
    assert!(
        create.len() > 240_000 && create.len() > nest_push::proto::MAX_MSG,
        "{}",
        create.len()
    );
    let (hub, sock) = (c.push_socket(1), c.push_socket(3));
    let (slots, slot_bytes) = (8u32, 64u32 << 10);
    let out = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(30));
        let g = Coordinator::create(&hub, ranks, paths, t).unwrap();
        g.patterns(vec![Pattern {
            run: each as u32,
            dims: vec![],
        }])
        .unwrap();
        g.entries(
            (0..count as u32)
                .map(|i| Entry {
                    file: i,
                    pattern: 0,
                    src_base: 0,
                    dst_base: i as u64 * each as u64,
                    rank: 0,
                })
                .collect(),
        )
        .unwrap();
        let ring = memfd(slots as usize * slot_bytes as usize);
        let rank = Rank::join(
            &sock,
            JoinArgs {
                group: g.group,
                token: g.token,
                rank: 0,
                ring_fd: ring.as_raw_fd(),
                slots,
                slot_bytes,
            },
            t,
        )
        .unwrap();
        let rank = std::thread::spawn(move || run_rank(rank, ring, slots, slot_bytes, arena));
        let forecast = g.start().unwrap();
        assert_eq!(forecast.rank_bytes, vec![arena as u64]);
        let out = rank.join().unwrap().expect("rank");
        loop {
            match g.next().unwrap() {
                Some(Event::Done) => break,
                Some(Event::Progress { .. }) => {}
                other => panic!("coordinator got {other:?}"),
            }
        }
        out
    })
    .await
    .unwrap();
    let want: Vec<u8> = files.into_iter().flat_map(|(_, d)| d).collect();
    assert!(
        out == want,
        "the arena differs from the files in manifest order"
    );
    assert_eq!(
        c.node(2).vfs.serving_open(),
        0,
        "push_open must not pin descriptors in serve_files"
    );
}

/// `Files` appends after `Create`'s paths with contiguous file ids (0..),
/// and a small manifest fitting in `Create` continues to commit unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn files_continue_from_create_and_small_manifests_work_unchanged() {
    let c = ready(2).await;
    let a = vec![0x11u8; 4096];
    let b = vec![0x22u8; 4096];
    let d = vec![0x33u8; 4096];
    sealed(&c, 2, "part0.bin", a.clone()).await;
    sealed(&c, 2, "part1.bin", b.clone()).await;
    sealed(&c, 2, "part2.bin", d.clone()).await;
    let (hub, sock) = (c.push_socket(1), c.push_socket(1));
    let out = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(20));
        let arena = 3 * 4096usize;
        // Part 0 goes in Create; parts 1 and 2 follow in two Files batches.
        let mut g = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n1".into(),
                arena_bytes: arena as u64,
            }],
            vec!["/part0.bin".into()],
            t,
        )
        .unwrap();
        g.files(vec!["/part1.bin".into()]).unwrap();
        g.files(vec!["/part2.bin".into()]).unwrap();
        g.patterns(vec![Pattern {
            run: 4096,
            dims: vec![],
        }])
        .unwrap();
        g.entries(
            (0..3u32)
                .map(|i| Entry {
                    file: i,
                    pattern: 0,
                    src_base: 0,
                    dst_base: i as u64 * 4096,
                    rank: 0,
                })
                .collect(),
        )
        .unwrap();
        let (slots, slot_bytes) = (4u32, 64u32 << 10);
        let ring = memfd(slots as usize * slot_bytes as usize);
        let rank = Rank::join(
            &sock,
            JoinArgs {
                group: g.group,
                token: g.token,
                rank: 0,
                ring_fd: ring.as_raw_fd(),
                slots,
                slot_bytes,
            },
            t,
        )
        .unwrap();
        let rank = std::thread::spawn(move || run_rank(rank, ring, slots, slot_bytes, arena));
        let forecast = g.start().unwrap();
        assert_eq!(forecast.rank_bytes, vec![arena as u64]);
        let out = rank.join().unwrap().expect("rank");
        loop {
            match g.next().unwrap() {
                Some(Event::Done) => break,
                Some(Event::Progress { .. }) => {}
                other => panic!("coordinator got {other:?}"),
            }
        }
        out
    })
    .await
    .unwrap();
    let want: Vec<u8> = [a, b, d].concat();
    assert_eq!(out, want);
}

/// `Files` after `Start` is refused both after `Planned` and when pipelined
/// immediately after `Start` before `Planned` arrives: the plan was checked
/// against the manifest as it stood.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn files_are_refused_once_the_group_started() {
    let c = ready(2).await;
    let len = 1usize << 20;
    sealed(&c, 2, "started.bin", vec![3u8; len]).await;
    sealed(&c, 2, "late.bin", vec![4u8; 4096]).await;
    let (hub, sock) = (c.push_socket(1), c.push_socket(1));
    let (r_after, r_pipelined) = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(10));
        let (slots, slot_bytes) = (2u32, 64u32 << 10);

        // Case 1: Files sent after start() has returned Planned.
        let r_after = {
            let (mut g, group, token) = one_rank_group(&hub, len as u64, "/started.bin");
            let ring = memfd(slots as usize * slot_bytes as usize);
            // Joined but never releasing: the group cannot finish under us.
            let _rank = Rank::join(
                &sock,
                JoinArgs {
                    group,
                    token,
                    rank: 0,
                    ring_fd: ring.as_raw_fd(),
                    slots,
                    slot_bytes,
                },
                t,
            )
            .unwrap();
            g.start().unwrap();
            g.files(vec!["/late.bin".into()]).unwrap();
            loop {
                match g.next().unwrap() {
                    Some(Event::Progress { .. }) => continue,
                    other => break other,
                }
            }
        };

        // Case 2: Files pipelined right after Start, before Planned returns.
        let r_pipelined = {
            let conn = nest_push::client::Conn::connect_timeout(&hub, t).unwrap();
            conn.request(
                &nest_push::proto::Request::Create {
                    version: nest_push::proto::VERSION,
                    ranks: vec![RankSpec {
                        rank: 0,
                        host: "n1".into(),
                        arena_bytes: len as u64,
                    }],
                    files: vec!["/started.bin".into()],
                },
                None,
            )
            .unwrap();
            let (group, token) = match conn.event().unwrap() {
                Some(Event::Created { group, token }) => (group, token),
                other => panic!("expected Created, got {other:?}"),
            };
            conn.request(
                &nest_push::proto::Request::Patterns(vec![Pattern {
                    run: len as u32,
                    dims: vec![],
                }]),
                None,
            )
            .unwrap();
            conn.request(
                &nest_push::proto::Request::Entries(vec![Entry {
                    file: 0,
                    pattern: 0,
                    src_base: 0,
                    dst_base: 0,
                    rank: 0,
                }]),
                None,
            )
            .unwrap();
            let ring = memfd(slots as usize * slot_bytes as usize);
            let _rank = Rank::join(
                &sock,
                JoinArgs {
                    group,
                    token,
                    rank: 0,
                    ring_fd: ring.as_raw_fd(),
                    slots,
                    slot_bytes,
                },
                t,
            )
            .unwrap();
            // Send Start and immediately pipeline Files without waiting for Planned.
            conn.request(&nest_push::proto::Request::Start, None)
                .unwrap();
            conn.request(
                &nest_push::proto::Request::Files(vec!["/late.bin".into()]),
                None,
            )
            .unwrap();
            loop {
                match conn.event().unwrap() {
                    Some(Event::Progress { .. }) | Some(Event::Planned(_)) => continue,
                    other => break other,
                }
            }
        };

        (r_after, r_pipelined)
    })
    .await
    .unwrap();
    assert!(
        matches!(&r_after, Some(Event::Refused(why)) if why.contains("already started")),
        "after Planned: {r_after:?}"
    );
    assert!(
        matches!(&r_pipelined, Some(Event::Refused(why)) if why.contains("already started")),
        "pipelined after Start: {r_pipelined:?}"
    );
}

/// Out-of-order `Files` (before `Create`, or on a rank socket) are refused;
/// malformed requests or coordinator disconnects mid-manifest clean up the
/// group on both hub and rank hosts.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn unexpected_and_malformed_files_requests_are_rejected_and_cleaned_up() {
    let c = ready(2).await;
    let hub = c.push_socket(1);
    let rank_sock = c.push_socket(2);
    let (pre_create, on_rank, malformed_ev) = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(10));

        // 1. Files before Create on a fresh connection.
        let conn = nest_push::client::Conn::connect_timeout(&hub, t).unwrap();
        conn.request(
            &nest_push::proto::Request::Files(vec!["/a.bin".into()]),
            None,
        )
        .unwrap();
        let pre_create = conn.event().unwrap();
        drop(conn);

        // 2. Files sent on a joined Rank socket (owns_rank, not owns_group).
        let coord = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n2".into(),
                arena_bytes: 4096,
            }],
            vec![],
            t,
        )
        .unwrap();
        let ring = memfd(2 * (64 << 10));
        let rank_conn = nest_push::client::Conn::connect_timeout(&rank_sock, t).unwrap();
        rank_conn
            .request(
                &nest_push::proto::Request::Join {
                    version: nest_push::proto::VERSION,
                    group: coord.group,
                    token: coord.token,
                    rank: 0,
                    slots: 2,
                    slot_bytes: 64 << 10,
                },
                Some(ring.as_raw_fd()),
            )
            .unwrap();
        assert_eq!(rank_conn.event().unwrap(), Some(Event::Joined));
        rank_conn
            .request(
                &nest_push::proto::Request::Files(vec!["/a.bin".into()]),
                None,
            )
            .unwrap();
        let on_rank = rank_conn.event().unwrap();
        drop(rank_conn);
        drop(coord);

        // 3. Partial Files followed by a malformed/undecodable frame fails and
        //    cleans up the group.
        let bad = nest_push::client::Conn::connect_timeout(&hub, t).unwrap();
        bad.request(
            &nest_push::proto::Request::Create {
                version: nest_push::proto::VERSION,
                ranks: vec![RankSpec {
                    rank: 0,
                    host: "n2".into(),
                    arena_bytes: 4096,
                }],
                files: vec![],
            },
            None,
        )
        .unwrap();
        assert!(matches!(bad.event().unwrap(), Some(Event::Created { .. })));
        bad.request(
            &nest_push::proto::Request::Files(vec!["/partial.bin".into()]),
            None,
        )
        .unwrap();
        // Unknown Request enum variant discriminant (99).
        bad.send(&[99u8], None).unwrap();
        let malformed_ev = bad.event().unwrap();
        drop(bad);

        // 4. Coordinator aborts mid-manifest (disconnects after Create + Files).
        let mut aborted = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n2".into(),
                arena_bytes: 4096,
            }],
            vec![],
            t,
        )
        .unwrap();
        aborted.files(vec!["/aborted.bin".into()]).unwrap();
        drop(aborted);

        (pre_create, on_rank, malformed_ev)
    })
    .await
    .unwrap();

    assert!(
        matches!(&pre_create, Some(Event::Refused(why)) if why.contains("no group")),
        "pre-Create: {pre_create:?}"
    );
    assert!(
        matches!(&on_rank, Some(Event::Refused(why)) if why.contains("no group")),
        "on Rank socket: {on_rank:?}"
    );
    assert!(
        matches!(&malformed_ev, Some(Event::Failed { reason, .. }) if reason.contains("bad push request")),
        "malformed frame: {malformed_ev:?}"
    );
    c.eventually(
        "all aborted/malformed groups cleaned up",
        Duration::from_secs(10),
        |c| c.node(1).push.groups().is_empty() && c.node(2).push.groups().is_empty(),
    )
    .await;
}

/// One rank, one file; returns (coordinator, group, token).
fn one_rank_group(hub: &str, arena: u64, path: &str) -> (Coordinator, u64, u64) {
    let g = Coordinator::create(
        hub,
        vec![RankSpec {
            rank: 0,
            host: "n1".into(),
            arena_bytes: arena,
        }],
        vec![path.into()],
        Some(Duration::from_secs(20)),
    )
    .unwrap();
    g.patterns(vec![Pattern {
        run: arena as u32,
        dims: vec![],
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
    (g, group, token)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_rank_that_leaves_fails_the_group() {
    let c = ready(2).await;
    let len = 1usize << 20;
    sealed(&c, 2, "w.bin", vec![5u8; len]).await;
    let (hub, sock) = (c.push_socket(1), c.push_socket(1));
    let r = tokio::task::spawn_blocking(move || {
        let (g, group, token) = one_rank_group(&hub, len as u64, "/w.bin");
        let (slots, slot_bytes) = (2u32, 64u32 << 10);
        let joiner = std::thread::spawn(move || {
            let ring = memfd(slots as usize * slot_bytes as usize);
            let rank = loop {
                if let Ok(k) = Rank::join(
                    &sock,
                    JoinArgs {
                        group,
                        token,
                        rank: 0,
                        ring_fd: ring.as_raw_fd(),
                        slots,
                        slot_bytes,
                    },
                    Some(Duration::from_secs(10)),
                ) {
                    break k;
                }
                std::thread::sleep(Duration::from_millis(20));
            };
            // Take one slot and leave without releasing it.
            first_filled(&rank);
            drop(rank);
        });
        g.start().unwrap();
        joiner.join().unwrap();
        loop {
            match g.next().unwrap() {
                Some(Event::Progress { .. }) => continue,
                other => return other,
            }
        }
    })
    .await
    .unwrap();
    assert!(
        matches!(&r, Some(Event::Failed { reason, .. }) if reason.contains("closed")),
        "{r:?}"
    );
}

/// A rank leaving fails the group on every host: a rank on another host
/// hears at once, not after its own timeout (group 4132356212719644: the
/// hub's own rank left, the hub forgot the group without telling the
/// other hosts, and their ranks and sources ran on for minutes).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_rank_that_leaves_ends_the_group_on_every_host() {
    let c = ready(3).await;
    let len = 1usize << 20;
    sealed(&c, 3, "w.bin", vec![5u8; 2 * len]).await;
    let (hub, s1, s2) = (c.push_socket(1), c.push_socket(1), c.push_socket(2));
    let r = tokio::task::spawn_blocking(move || {
        let g = Coordinator::create(
            &hub,
            (0..2)
                .map(|r| RankSpec {
                    rank: r,
                    host: format!("n{}", r + 1),
                    arena_bytes: len as u64,
                })
                .collect(),
            vec!["/w.bin".into()],
            Some(Duration::from_secs(20)),
        )
        .unwrap();
        g.patterns(vec![Pattern {
            run: len as u32,
            dims: vec![],
        }])
        .unwrap();
        g.entries(
            (0..2)
                .map(|r| Entry {
                    file: 0,
                    pattern: 0,
                    // Rank 0's bytes first: the source streams in file
                    // order, so rank 0 gets a slot before rank 1's ring
                    // (never released) blocks it.
                    src_base: r as u64 * len as u64,
                    dst_base: 0,
                    rank: r,
                })
                .collect(),
        )
        .unwrap();
        let (group, token) = (g.group, g.token);
        let (slots, slot_bytes) = (2u32, 64u32 << 10);
        let join = move |sock: String, rank: u32| {
            std::thread::spawn(move || {
                let ring = memfd(slots as usize * slot_bytes as usize);
                let k = loop {
                    if let Ok(k) = Rank::join(
                        &sock,
                        JoinArgs {
                            group,
                            token,
                            rank,
                            ring_fd: ring.as_raw_fd(),
                            slots,
                            slot_bytes,
                        },
                        Some(Duration::from_secs(10)),
                    ) {
                        break k;
                    }
                    std::thread::sleep(Duration::from_millis(20));
                };
                (k, ring)
            })
        };
        let (j0, j1) = (join(s1, 0), join(s2, 1));
        g.start().unwrap();
        let (leave, _ring0) = j0.join().unwrap();
        let (stay, _ring1) = j1.join().unwrap();
        // Rank 0 (on the hub's host) takes one slot and leaves; rank 1 (on
        // n2) never releases, and the coordinator stays.
        first_filled(&leave);
        drop(leave);
        let t = std::time::Instant::now();
        let ev = loop {
            match stay.next() {
                Ok(Some(Event::Filled { .. } | Event::Progress { .. })) => continue,
                Ok(other) => break Ok(other),
                Err(e) => break Err(e.to_string()),
            }
        };
        drop(g);
        (ev, t.elapsed())
    })
    .await
    .unwrap();
    assert!(
        matches!(&r.0, Ok(Some(Event::Failed { reason, .. })) if reason.contains("rank 0 closed")),
        "{r:?}"
    );
    assert!(r.1 < Duration::from_secs(5), "{r:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_coordinator_that_leaves_cancels_the_ranks() {
    let c = ready(2).await;
    let len = 1usize << 20;
    sealed(&c, 2, "w.bin", vec![5u8; len]).await;
    let (hub, sock) = (c.push_socket(1), c.push_socket(1));
    let r = tokio::task::spawn_blocking(move || {
        let (g, group, token) = one_rank_group(&hub, len as u64, "/w.bin");
        let (slots, slot_bytes) = (2u32, 64u32 << 10);
        let ring = memfd(slots as usize * slot_bytes as usize);
        let (fd, s2) = (ring.as_raw_fd(), sock.clone());
        let starter = std::thread::spawn(move || {
            g.start().unwrap();
            // The coordinator goes away once loading has begun.
            std::thread::sleep(Duration::from_millis(100));
            drop(g);
        });
        let rank = loop {
            if let Ok(k) = Rank::join(
                &s2,
                JoinArgs {
                    group,
                    token,
                    rank: 0,
                    ring_fd: fd,
                    slots,
                    slot_bytes,
                },
                Some(Duration::from_secs(10)),
            ) {
                break k;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        starter.join().unwrap();
        // Never release: the load cannot finish; the rank hears it failed.
        loop {
            match rank.next().unwrap() {
                Some(Event::Filled { .. } | Event::Progress { .. }) => continue,
                other => return other,
            }
        }
    })
    .await
    .unwrap();
    assert!(
        matches!(&r, Some(Event::Failed { reason, .. }) if reason.contains("coordinator")),
        "{r:?}"
    );
}

/// Over the real RDMA fabric (skips without RoCE): every slot travels as a
/// WRITE_WITH_IMM into the rank's registered ring, none by RPC.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn over_rdma_slots_land_by_nic_writes() {
    over_rdma(64, &[(0, 0, 0)]).await;
}

/// A write that landed but whose completion was lost (the lane failed
/// first) is sent again by RPC: the duplicate is dropped, the load
/// completes with every byte right.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_landed_slot_sent_again_by_rpc_is_dropped() {
    over_rdma(64, &[(5, 0, 0)]).await;
}

/// The same with the rank hosts' landings handed on late: the copy by RPC
/// fills the grant first, the engine releases the slot, and it is granted
/// again before the landing of the first fill is looked at (ADR-100). That
/// landing must not count as the new grant's, whose own bytes would then be
/// dropped; compared by bytes, copied some time after `Filled` as a device
/// does.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_late_landing_is_not_taken_for_the_slots_next_grant() {
    let rounds = [(3, 0), (6, 0), (12, 0), (6, 1), (12, 1)];
    let rounds = rounds.map(|(landings, copy)| (100, landings, copy));
    over_rdma(256, &rounds.repeat(3)).await;
}

/// The source, played by the test, sends old copies of a slot at the worst
/// moments: once the slot is granted again, and while the engine reads its
/// next fill. Neither the ring's bytes nor the count may change.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_old_copy_never_writes_over_the_slots_next_fill() {
    use futures::FutureExt;
    use std::os::unix::fs::FileExt;
    use v082::PushMsg;
    const SLOT: usize = 64 << 10;
    let payload = SLOT - slot::FOOTER - slot::FRAG;
    let c = ready(2).await;
    let data: Vec<u8> = (0..3 * payload).map(|i| (i / payload) as u8 + 1).collect();
    sealed(&c, 2, "f.bin", data.clone()).await;
    let (tx, mut told) = tokio::sync::mpsc::unbounded_channel();
    c.node(2).rpc.register(
        nest_rpc::service::PUSH,
        std::sync::Arc::new(move |_, body: bytes::Bytes| {
            let tx = tx.clone();
            async move {
                let m = nest_rpc::decode::<PushMsg>(&body).map_err(|e| e.to_string())?;
                let _ = tx.send(m);
                nest_rpc::encode(&Ok::<(), String>(()))
                    .map(bytes::Bytes::from)
                    .map_err(|e| e.to_string())
            }
            .boxed()
        }),
    );
    let ring = memfd(SLOT);
    let file = std::fs::File::from(ring.try_clone().unwrap());
    let sock = c.push_socket(1);
    let (filled_tx, mut filled) = tokio::sync::mpsc::unbounded_channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let len = data.len() as u64;
    let engine = std::thread::spawn(move || {
        let (g, group, token) = one_rank_group(&sock, len, "/f.bin");
        let join = JoinArgs {
            group,
            token,
            rank: 0,
            ring_fd: ring.as_raw_fd(),
            slots: 1,
            slot_bytes: SLOT as u32,
        };
        let rank = Rank::join(&sock, join, Some(Duration::from_secs(20))).unwrap();
        g.start().unwrap();
        loop {
            match rank.next().unwrap() {
                Some(Event::Filled { slot, .. }) => {
                    filled_tx.send(()).unwrap();
                    released.recv().unwrap();
                    rank.release(slot).unwrap();
                }
                Some(Event::Progress { .. }) => {}
                Some(Event::Done) => return g,
                other => panic!("rank got {other:?}"),
            }
        }
    });
    let send = async |m: PushMsg| -> Result<(), String> {
        let body = nest_rpc::encode(&m).unwrap().into();
        let to = (NodeId(1), nest_rpc::service::PUSH);
        let r = c.node(2).rpc.call(to.0, to.1, body, Duration::from_secs(5));
        nest_rpc::decode(&r.await.map_err(|e| e.to_string())?).unwrap()
    };
    // The nth slot's image: its own bytes, or others for the same place.
    let image = |n: usize, byte: Option<u8>| {
        let at = n * payload;
        let own = &data[at..at + payload];
        let mut p = slot::Packer::new(vec![0; SLOT]);
        let sent = byte.map_or(own.to_vec(), |b| vec![b; payload]);
        assert_eq!(p.push(at as u64, &sent), payload);
        p.finish().0
    };
    let in_ring = || {
        let mut b = vec![0; SLOT];
        file.read_exact_at(&mut b, 0).unwrap();
        b
    };
    let wait = Duration::from_secs(10);
    let (mut group, mut me, mut seqs) = (0, None, Vec::new());
    let slot_msg = |group, source, seq, bytes| PushMsg::Slot {
        group,
        rank: 0,
        source,
        slot: 0,
        seq,
        bytes,
    };
    for n in 0..3 {
        // The slot's next grant.
        let seq = loop {
            match tokio::time::timeout(wait, told.recv()).await.unwrap() {
                Some(PushMsg::Stream {
                    group: g, source, ..
                }) => (group, me) = (g, Some(source)),
                Some(PushMsg::Credit { grants, .. }) => {
                    assert_eq!((grants.len(), grants[0].slot), (1, 0));
                    break grants[0].seq;
                }
                Some(_) => {}
                None => panic!("no more messages"),
            }
        };
        while me.is_none() {
            if let Some(PushMsg::Stream {
                group: g, source, ..
            }) = tokio::time::timeout(wait, told.recv()).await.unwrap()
            {
                (group, me) = (g, Some(source));
            }
        }
        let source = me.unwrap();
        // Granted again, not filled yet: every earlier fill comes again.
        let before = in_ring();
        for (old, s) in seqs.iter().enumerate() {
            let again = slot_msg(group, source, *s, image(old, Some(0xEE)));
            assert_eq!(send(again).await, Ok(()), "a repeat is dropped");
        }
        assert!(in_ring() == before, "a repeat was written into a new grant");
        assert!(filled.try_recv().is_err(), "a repeat was counted");
        // The real fill, and the repeats while the engine still reads it.
        seqs.push(seq);
        let own = image(n, None);
        assert_eq!(
            send(slot_msg(group, source, seq, own.clone())).await,
            Ok(())
        );
        tokio::time::timeout(wait, filled.recv())
            .await
            .unwrap()
            .unwrap();
        for (old, s) in seqs.iter().enumerate() {
            let again = slot_msg(group, source, *s, image(old, Some(0xEE)));
            assert_eq!(send(again).await, Ok(()), "a repeat is dropped");
        }
        assert!(in_ring() == own, "a repeat was written over a fill in use");
        assert!(filled.try_recv().is_err(), "a repeat was counted");
        release.send(()).unwrap();
    }
    let source = me.unwrap();
    let done = PushMsg::SourceDone {
        group,
        source,
        slots: vec![3],
        failed: vec![],
    };
    // From the source to the hub, which here is the rank's host too.
    assert_eq!(send(done).await, Ok(()));
    let g = tokio::task::spawn_blocking(move || engine.join().unwrap())
        .await
        .unwrap();
    drop(g);
}

/// Loads of one file, one after another: (writes whose ack is lost, ms by
/// which landings are late, ms before a rank copies a filled slot).
async fn over_rdma(mib: usize, rounds: &[(u64, u64, u64)]) {
    if nest_fabric::discover(&[]).is_empty() {
        return;
    }
    let mut t = nest_testkit::fast_tuning();
    t.fabric = Some(nest_fabric::FabricConfig {
        devices: vec![],
        ..nest_fabric::FabricConfig::default()
    });
    let c = TestCluster::start_with(3, t).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.eventually("names registered", Duration::from_secs(8), |c| {
        c.node(1)
            .placer
            .nodes()
            .map(|n| n.iter().all(|h| !h.name.starts_with("node")))
            .unwrap_or(false)
    })
    .await;
    let mib: usize = std::env::var("NEST_PUSH_MIB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(mib);
    let len = mib << 20;
    let data: Vec<u8> = (0..len)
        .map(|i| (i.wrapping_mul(2654435761) >> 11) as u8)
        .collect();
    sealed(&c, 2, "big.bin", data.clone()).await;
    for round in rounds {
        load_over_rdma(&c, &data, *round).await;
    }
}

async fn load_over_rdma(c: &TestCluster, data: &[u8], round: (u64, u64, u64)) {
    let (lost_acks, landings, copy_after) = round;
    let copy_after = Duration::from_millis(copy_after);
    let len = data.len();
    c.node(2).push.lose_rdma_acks(lost_acks);
    for n in [1, 3] {
        c.node(n)
            .push
            .delay_landings(Duration::from_millis(landings));
    }
    // Rank 0 on node 3 takes even 4 KiB runs, rank 1 on node 1 odd ones.
    let run = 4096u32;
    let rows = (len / (2 * run as usize)) as u32;
    let pat = Pattern {
        run,
        dims: vec![Dim {
            steps: Steps::Count(rows),
            src_stride: 2 * run as u64,
            dst_stride: run as u64,
        }],
    };
    let share = rows as u64 * run as u64;
    let (slots, slot_bytes) = (32u32, 1u32 << 20);
    let (hub, socks) = (c.push_socket(1), [c.push_socket(3), c.push_socket(1)]);
    let before = c
        .node(2)
        .vfs
        .fabric()
        .unwrap()
        .stats
        .push_writes
        .load(std::sync::atomic::Ordering::Relaxed);
    let rpc_before = c.node(2).push.stats().rpc_slots;
    let t0 = std::time::Instant::now();
    let arenas = tokio::task::spawn_blocking(move || {
        let g = Coordinator::create(
            &hub,
            vec![
                RankSpec {
                    rank: 0,
                    host: "n3".into(),
                    arena_bytes: share,
                },
                RankSpec {
                    rank: 1,
                    host: "n1".into(),
                    arena_bytes: share,
                },
            ],
            vec!["/big.bin".into()],
            Some(Duration::from_secs(30)),
        )
        .unwrap();
        g.patterns(vec![pat]).unwrap();
        g.entries(vec![
            Entry {
                file: 0,
                pattern: 0,
                src_base: 0,
                dst_base: 0,
                rank: 0,
            },
            Entry {
                file: 0,
                pattern: 0,
                src_base: run as u64,
                dst_base: 0,
                rank: 1,
            },
        ])
        .unwrap();
        let (group, token) = (g.group, g.token);
        let ranks: Vec<_> = (0..2u32)
            .map(|r| {
                let sock = socks[r as usize].clone();
                std::thread::spawn(move || {
                    let ring = memfd(slots as usize * slot_bytes as usize);
                    let rank = loop {
                        if let Ok(k) = Rank::join(
                            &sock,
                            JoinArgs {
                                group,
                                token,
                                rank: r,
                                ring_fd: ring.as_raw_fd(),
                                slots,
                                slot_bytes,
                            },
                            Some(Duration::from_secs(30)),
                        ) {
                            break k;
                        }
                        std::thread::sleep(Duration::from_millis(20));
                    };
                    run_rank_late(rank, ring, slots, slot_bytes, share as usize, copy_after)
                })
            })
            .collect();
        g.start().unwrap();
        let out: Vec<Vec<u8>> = ranks
            .into_iter()
            .map(|h| h.join().unwrap().expect("rank"))
            .collect();
        loop {
            match g.next().unwrap() {
                Some(Event::Done) => break,
                Some(Event::Progress { .. }) => {}
                other => panic!("coordinator got {other:?}"),
            }
        }
        out
    })
    .await
    .unwrap();
    let dt = t0.elapsed();
    let f2 = c.node(2).vfs.fabric().unwrap();
    let writes = f2
        .stats
        .push_writes
        .load(std::sync::atomic::Ordering::Relaxed)
        - before;
    for (r, got) in arenas.iter().enumerate() {
        for (k, got) in got.chunks(run as usize).enumerate() {
            let at = (2 * k + r) * run as usize;
            assert!(got == &data[at..at + run as usize], "rank {r}, run {k}");
        }
    }
    // Both ranks are remote from the source (node 2): every slot went by
    // RDMA, none fell back to RPC but those whose ack was lost.
    let rpc = c.node(2).push.stats().rpc_slots - rpc_before;
    assert!(
        writes > 0 && rpc == lost_acks,
        "{writes} RDMA writes, {rpc} by RPC"
    );
    eprintln!(
        "push over RDMA: {} MiB to 2 ranks in {dt:?} ({:.2} GB/s), {writes} NIC writes",
        (2 * share) >> 20,
        (2 * share) as f64 / dt.as_secs_f64() / 1e9
    );
}

/// The engine's order (ADR-063): Create, the plan, every rank's Join
/// returning, and only then Start. Rank hosts expect their ranks from
/// Create on, so a Join before Start is taken; the load completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn ranks_may_join_before_start() {
    let c = ready(3).await;
    let len = 4 << 20;
    let data: Vec<u8> = (0..len).map(|i| (i * 11 % 239) as u8).collect();
    sealed(&c, 2, "early.bin", data.clone()).await;
    let half = (len / 2) as u64;
    let (hub, socks) = (c.push_socket(1), [c.push_socket(3), c.push_socket(1)]);
    let (slots, slot_bytes) = (8u32, 256u32 << 10);
    let arenas = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(20));
        let g = Coordinator::create(
            &hub,
            vec![
                RankSpec {
                    rank: 0,
                    host: "n3".into(),
                    arena_bytes: half,
                },
                RankSpec {
                    rank: 1,
                    host: "n1".into(),
                    arena_bytes: half,
                },
            ],
            vec!["/early.bin".into()],
            t,
        )
        .unwrap();
        g.patterns(vec![Pattern {
            run: half as u32,
            dims: vec![],
        }])
        .unwrap();
        g.entries(
            (0..2u32)
                .map(|r| Entry {
                    file: 0,
                    pattern: 0,
                    src_base: r as u64 * half,
                    dst_base: 0,
                    rank: r,
                })
                .collect(),
        )
        .unwrap();
        // Every Join returns before Start is sent: no retrying.
        let joined: Vec<_> = (0..2u32)
            .map(|r| {
                let ring = memfd(slots as usize * slot_bytes as usize);
                let rank = Rank::join(
                    &socks[r as usize],
                    JoinArgs {
                        group: g.group,
                        token: g.token,
                        rank: r,
                        ring_fd: ring.as_raw_fd(),
                        slots,
                        slot_bytes,
                    },
                    t,
                )
                .unwrap_or_else(|e| panic!("rank {r} joining before Start: {e}"));
                (rank, ring)
            })
            .collect();
        let ranks: Vec<_> = joined
            .into_iter()
            .map(|(rank, ring)| {
                std::thread::spawn(move || run_rank(rank, ring, slots, slot_bytes, half as usize))
            })
            .collect();
        g.start().unwrap();
        let out: Vec<Vec<u8>> = ranks
            .into_iter()
            .map(|h| h.join().unwrap().expect("rank"))
            .collect();
        loop {
            match g.next().unwrap() {
                Some(Event::Done) => break,
                Some(Event::Progress { .. }) => {}
                other => panic!("coordinator got {other:?}"),
            }
        }
        out
    })
    .await
    .unwrap();
    assert!(arenas[0] == data[..len / 2]);
    assert!(arenas[1] == data[len / 2..]);
}

/// CuteAFD's first production load: a rank that stops releasing ring
/// slots stalls every source; when the coordinator gives up, the load's
/// reason names that rank, its full ring and when it last released.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_rank_that_stops_releasing_is_named() {
    let c = ready(3).await;
    let len = 8 << 20;
    let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    sealed(&c, 2, "stall.bin", data).await;
    let (hub, sock) = (c.push_socket(1), c.push_socket(3));
    let (slots, slot_bytes) = (4u32, 256u32 << 10);
    let reason = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(20));
        let g = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n3".into(),
                arena_bytes: len as u64,
            }],
            vec!["/stall.bin".into()],
            t,
        )
        .unwrap();
        g.patterns(vec![Pattern {
            run: len as u32,
            dims: vec![],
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
        let ring = memfd(slots as usize * slot_bytes as usize);
        let rank = Rank::join(
            &sock,
            JoinArgs {
                group: g.group,
                token: g.token,
                rank: 0,
                ring_fd: ring.as_raw_fd(),
                slots,
                slot_bytes,
            },
            t,
        )
        .unwrap();
        // Releases the first two slots, then stops releasing.
        let stuck = std::thread::spawn(move || {
            let mut released = 0;
            while let Ok(Some(e)) = rank.next() {
                if let Event::Filled { slot, .. } = e
                    && released < 2
                {
                    rank.release(slot).unwrap();
                    released += 1;
                }
            }
        });
        g.start().unwrap();
        // The rank host reports its ring within its sweep (5 s); then the
        // coordinator gives up, as the engine's timeout did.
        std::thread::sleep(Duration::from_secs(12));
        let group = g.group;
        drop(g);
        let _ = stuck.join();
        group
    })
    .await
    .unwrap();
    c.eventually("the load ended", Duration::from_secs(5), |c| {
        c.node(1)
            .push
            .history(None)
            .iter()
            .any(|r| r.group == reason && r.outcome != nest_data::push_record::Outcome::Running)
    })
    .await;
    let rec = c
        .node(1)
        .push
        .history(None)
        .into_iter()
        .find(|r| r.group == reason)
        .unwrap();
    let why = rec.reason.clone().unwrap_or_default();
    assert!(
        why.contains("rank 0 (n3) stopped releasing")
            && why.contains("of 4 slots filled and held")
            && why.contains("last release"),
        "{why}"
    );
    let ring = rec.rings[0].clone().expect("the rank's ring in the record");
    assert_eq!(
        (ring.slots, ring.free, ring.released),
        (4, 0, 2),
        "{ring:?}"
    );
}

/// The production stall (group 4092384301547520): a source with a small
/// share finishes first, yet rank hosts kept granting it ring slots it
/// would never fill, until every slot was held by it and the others
/// starved. A finished source must give its grants back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_finished_source_gives_back_its_ring_slots() {
    let c = ready(3).await;
    // n2 holds a small file, n3 a large one; one rank on n1 reads both.
    let small: Vec<u8> = (0..(1usize << 20)).map(|i| (i % 241) as u8).collect();
    let large: Vec<u8> = (0..(24usize << 20)).map(|i| (i % 239) as u8).collect();
    sealed(&c, 2, "small.bin", small.clone()).await;
    sealed(&c, 3, "large.bin", large.clone()).await;
    let total = (small.len() + large.len()) as u64;
    let (hub, sock) = (c.push_socket(1), c.push_socket(1));
    // A ring far smaller than the load, as in production (128 of 1 MiB).
    let (slots, slot_bytes) = (8u32, 128u32 << 10);
    let (sl, ll) = (small.len() as u64, large.len() as u64);
    let out = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(30));
        let g = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n1".into(),
                arena_bytes: total,
            }],
            vec!["/small.bin".into(), "/large.bin".into()],
            t,
        )
        .unwrap();
        g.patterns(vec![
            Pattern {
                run: sl as u32,
                dims: vec![],
            },
            Pattern {
                run: ll as u32,
                dims: vec![],
            },
        ])
        .unwrap();
        g.entries(vec![
            Entry {
                file: 0,
                pattern: 0,
                src_base: 0,
                dst_base: 0,
                rank: 0,
            },
            Entry {
                file: 1,
                pattern: 1,
                src_base: 0,
                dst_base: sl,
                rank: 0,
            },
        ])
        .unwrap();
        let ring = memfd(slots as usize * slot_bytes as usize);
        let rank = Rank::join(
            &sock,
            JoinArgs {
                group: g.group,
                token: g.token,
                rank: 0,
                ring_fd: ring.as_raw_fd(),
                slots,
                slot_bytes,
            },
            t,
        )
        .unwrap();
        let h = std::thread::spawn(move || run_rank(rank, ring, slots, slot_bytes, total as usize));
        g.start().unwrap();
        let arena = h.join().unwrap().expect("the load completes");
        loop {
            match g.next().unwrap() {
                Some(Event::Done) => break,
                Some(Event::Progress { .. }) => {}
                other => panic!("coordinator got {other:?}"),
            }
        }
        arena
    })
    .await
    .unwrap();
    assert!(out[..small.len()] == small[..]);
    assert!(out[small.len()..] == large[..]);
}

/// One group for the whole load (ADR-063 amendment): two ranks on the
/// hub's host, which is also a source, beside ranks on other hosts. Each
/// rank gets exactly its share.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_ranks_on_the_hub_which_is_also_a_source() {
    let c = ready(3).await;
    let (rows, units, unit) = (64u32, 4u32, 1024u32);
    let row = (units * unit) as usize;
    let len = rows as usize * row;
    let a: Vec<u8> = (0..len).map(|i| (i * 7 % 251) as u8).collect();
    let b: Vec<u8> = (0..len).map(|i| (i * 13 % 241) as u8).collect();
    sealed(&c, 1, "a.bin", a.clone()).await;
    sealed(&c, 2, "b.bin", b.clone()).await;

    // Rank r takes unit r of every row of both files; ranks 0 and 1 are on
    // node 1 (the hub, holding a.bin), rank 2 on node 2, rank 3 on node 3.
    let hosts = [1u64, 1, 2, 3];
    let share = rows as u64 * unit as u64;
    let patterns: Vec<Pattern> = (0..units)
        .map(|_| Pattern {
            run: unit,
            dims: vec![Dim {
                steps: Steps::Count(rows),
                src_stride: row as u64,
                dst_stride: unit as u64,
            }],
        })
        .collect();
    let mut entries = Vec::new();
    for f in 0..2u32 {
        for r in 0..units {
            entries.push(Entry {
                file: f,
                pattern: r,
                src_base: (r * unit) as u64,
                dst_base: f as u64 * share,
                rank: r,
            });
        }
    }
    let arena = 2 * share;
    let (slots, slot_bytes) = (4u32, 16u32 << 10);
    let hub = c.push_socket(1);
    let sockets: Vec<_> = hosts.iter().map(|h| c.push_socket(*h)).collect();

    let arenas = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(20));
        let specs = hosts
            .iter()
            .enumerate()
            .map(|(r, h)| RankSpec {
                rank: r as u32,
                host: format!("n{h}"),
                arena_bytes: arena,
            })
            .collect();
        let g = Coordinator::create(&hub, specs, vec!["/a.bin".into(), "/b.bin".into()], t)
            .map_err(|e| format!("create: {e}"))?;
        g.patterns(patterns).unwrap();
        g.entries(entries).unwrap();
        let (group, token) = (g.group, g.token);
        // Ranks join before Start, as the engine does.
        let joined: Vec<_> = (0..units)
            .map(|r| {
                let ring = memfd(slots as usize * slot_bytes as usize);
                let k = Rank::join(
                    &sockets[r as usize],
                    JoinArgs {
                        group,
                        token,
                        rank: r,
                        ring_fd: ring.as_raw_fd(),
                        slots,
                        slot_bytes,
                    },
                    t,
                )
                .map_err(|e| format!("join {r}: {e}"))?;
                Ok((k, ring))
            })
            .collect::<Result<_, String>>()?;
        let ranks: Vec<_> = joined
            .into_iter()
            .map(|(k, ring)| {
                std::thread::spawn(move || run_rank(k, ring, slots, slot_bytes, arena as usize))
            })
            .collect();
        g.start().map_err(|e| format!("start: {e}"))?;
        let arenas = ranks
            .into_iter()
            .enumerate()
            .map(|(i, h)| h.join().unwrap().map_err(|e| format!("rank {i}: {e}")))
            .collect::<Result<Vec<_>, _>>()?;
        loop {
            match g.next().map_err(|e| e.to_string())? {
                Some(Event::Done) => break,
                Some(Event::Progress { .. }) => {}
                other => return Err(format!("coordinator got {other:?}")),
            }
        }
        Ok::<_, String>(arenas)
    })
    .await
    .unwrap()
    .unwrap();
    for (r, got) in arenas.iter().enumerate() {
        let mut want = Vec::new();
        for f in [&a, &b] {
            for rr in 0..rows as usize {
                let at = rr * row + r * unit as usize;
                want.extend_from_slice(&f[at..at + unit as usize]);
            }
        }
        assert!(got == &want, "rank {r}'s arena differs from its share");
    }
    let rec = c.node(1).push.history(None);
    let rec = rec.last().unwrap();
    let full = c.node(1).push.history(Some(rec.group));
    let full = full.iter().find(|x| x.group == rec.group).unwrap();
    assert_eq!(full.ranks, vec!["n1", "n1", "n2", "n3"]);
    let i1 = full.sources.iter().position(|s| s == "n1").unwrap();
    assert!(full.local_slots[i1] > 0, "{:?}", full.local_slots);
}

/// Two ranks on one host must not deadlock on that host's incast budget
/// (group 120235912134667). Each file's first half is rank 0's and its
/// second half rank 1's, both on node 1; sources stream in file order, so
/// every source fills rank 0's grants first and then blocks on rank 1.
/// With a budget of a few slots, rank 0's grants held at sources blocked
/// on rank 1 used it all, and rank 1 never got a grant. Each owing source's
/// floor grant, outside the budget, keeps the load moving.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_ranks_on_one_host_share_its_budget_without_deadlock() {
    let c = ready(3).await;
    let half = 8usize << 20;
    let files: Vec<Vec<u8>> = (0..4)
        .map(|f| {
            (0..2 * half)
                .map(|i| ((i * 7 + f * 31) % 251) as u8)
                .collect()
        })
        .collect();
    for (f, data) in files.iter().enumerate() {
        sealed(&c, 2 + (f as u64 % 2), &format!("f{f}.bin"), data.clone()).await;
    }
    // Three slots of budget on node 1, for two ranks fed by two sources,
    // through the cluster setting (read at Join).
    let slot_bytes = 1u32 << 20;
    c.node(1)
        .meta
        .propose(nest_meta::Command::SetSetting {
            name: nest_types::Setting::PushIncastMib.name().into(),
            value: Some(3),
        })
        .await
        .unwrap();
    c.converge().await;
    c.eventually("the budget applies", Duration::from_secs(5), |c| {
        c.node(1).vfs.setting(nest_types::Setting::PushIncastMib) == 3
    })
    .await;
    let patterns = vec![Pattern {
        run: half as u32,
        dims: vec![],
    }];
    let mut entries = Vec::new();
    for f in 0..4u32 {
        for r in 0..2u32 {
            entries.push(Entry {
                file: f,
                pattern: 0,
                src_base: r as u64 * half as u64,
                dst_base: f as u64 * half as u64,
                rank: r,
            });
        }
    }
    let arena = 4 * half as u64;
    let slots = 32u32;
    let hub = c.push_socket(1);
    let sock = c.push_socket(1);
    let arenas = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(20));
        let specs = (0..2u32)
            .map(|r| RankSpec {
                rank: r,
                host: "n1".into(),
                arena_bytes: arena,
            })
            .collect();
        let names = (0..4).map(|f| format!("/f{f}.bin")).collect();
        let g = Coordinator::create(&hub, specs, names, t).map_err(|e| format!("create: {e}"))?;
        g.patterns(patterns).unwrap();
        g.entries(entries).unwrap();
        let (group, token) = (g.group, g.token);
        let ranks: Vec<_> = (0..2u32)
            .map(|r| {
                let ring = memfd(slots as usize * slot_bytes as usize);
                let k = Rank::join(
                    &sock,
                    JoinArgs {
                        group,
                        token,
                        rank: r,
                        ring_fd: ring.as_raw_fd(),
                        slots,
                        slot_bytes,
                    },
                    t,
                )
                .map_err(|e| format!("join {r}: {e}"))?;
                Ok(std::thread::spawn(move || {
                    run_rank(k, ring, slots, slot_bytes, arena as usize)
                }))
            })
            .collect::<Result<_, String>>()?;
        g.start().map_err(|e| format!("start: {e}"))?;
        let arenas = ranks
            .into_iter()
            .enumerate()
            .map(|(i, h): (usize, std::thread::JoinHandle<_>)| {
                h.join().unwrap().map_err(|e| format!("rank {i}: {e}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok::<_, String>(arenas)
    })
    .await
    .unwrap()
    .unwrap();
    for (r, got) in arenas.iter().enumerate() {
        for (f, data) in files.iter().enumerate() {
            let want = &data[r * half..(r + 1) * half];
            assert!(&got[f * half..(f + 1) * half] == want, "rank {r}, file {f}");
        }
    }
}

/// One rank per host can deadlock too (group 120235912134669). Grants of a
/// rank go round robin to every source owing it, needed yet or not. Node
/// 1's file opens with a long stretch for rank 1 (the coordinator's dense
/// tensors) and nodes 2 and 3 open with stretches for rank 0 (experts):
/// each grant of rank 0 handed to node 1 stays there unfilled, so within a
/// few cycles all of rank 0's budget is parked at node 1, and all of rank
/// 1's at nodes 2 and 3. Each owing source's floor grant, outside the
/// budget, keeps every source moving.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn grants_parked_at_busy_sources_do_not_deadlock_one_rank_per_host() {
    let c = ready(3).await;
    let stretch = 16usize << 20;
    let files: Vec<Vec<u8>> = (0..3)
        .map(|f| {
            (0..2 * stretch)
                .map(|i| ((i * 13 + f * 17) % 251) as u8)
                .collect()
        })
        .collect();
    for (f, data) in files.iter().enumerate() {
        sealed(&c, 1 + f as u64, &format!("p{f}.bin"), data.clone()).await;
    }
    c.node(1)
        .meta
        .propose(nest_meta::Command::SetSetting {
            name: nest_types::Setting::PushIncastMib.name().into(),
            value: Some(3),
        })
        .await
        .unwrap();
    c.converge().await;
    c.eventually("the budget applies", Duration::from_secs(5), |c| {
        (1..=3).all(|i| c.node(i).vfs.setting(nest_types::Setting::PushIncastMib) == 3)
    })
    .await;
    let patterns = vec![Pattern {
        run: stretch as u32,
        dims: vec![],
    }];
    // File 0 (node 1): rank 1 first, then rank 0. Files 1 and 2: rank 0
    // first, then rank 1. Arena: file f's stretch for a rank at f·stretch.
    let mut entries = Vec::new();
    for f in 0..3u32 {
        for r in 0..2u32 {
            let first = if f == 0 { 1 } else { 0 };
            let half = if r == first { 0 } else { 1 };
            entries.push(Entry {
                file: f,
                pattern: 0,
                src_base: half * stretch as u64,
                dst_base: f as u64 * stretch as u64,
                rank: r,
            });
        }
    }
    let expect = entries.clone();
    let arena = 3 * stretch as u64;
    let (slots, slot_bytes) = (32u32, 1u32 << 20);
    let hub = c.push_socket(1);
    let socks = [c.push_socket(2), c.push_socket(3)];
    let got = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(20));
        let specs = (0..2u32)
            .map(|r| RankSpec {
                rank: r,
                host: format!("n{}", r + 2),
                arena_bytes: arena,
            })
            .collect();
        let names = (0..3).map(|f| format!("/p{f}.bin")).collect();
        let g = Coordinator::create(&hub, specs, names, t).map_err(|e| format!("create: {e}"))?;
        g.patterns(patterns).unwrap();
        g.entries(entries).unwrap();
        let (group, token) = (g.group, g.token);
        let ranks: Vec<_> = (0..2u32)
            .map(|r| {
                let ring = memfd(slots as usize * slot_bytes as usize);
                let k = Rank::join(
                    &socks[r as usize],
                    JoinArgs {
                        group,
                        token,
                        rank: r,
                        ring_fd: ring.as_raw_fd(),
                        slots,
                        slot_bytes,
                    },
                    t,
                )
                .map_err(|e| format!("join {r}: {e}"))?;
                Ok(std::thread::spawn(move || {
                    run_rank(k, ring, slots, slot_bytes, arena as usize)
                }))
            })
            .collect::<Result<_, String>>()?;
        g.start().map_err(|e| format!("start: {e}"))?;
        ranks
            .into_iter()
            .enumerate()
            .map(|(i, h): (usize, std::thread::JoinHandle<_>)| {
                h.join().unwrap().map_err(|e| format!("rank {i}: {e}"))
            })
            .collect::<Result<Vec<_>, _>>()
    })
    .await
    .unwrap()
    .unwrap();
    for e in &expect {
        let (s, d) = (e.src_base as usize, e.dst_base as usize);
        assert!(
            got[e.rank as usize][d..d + stretch] == files[e.file as usize][s..s + stretch],
            "rank {}, file {}",
            e.rank,
            e.file
        );
    }
}

/// An archive is a source of its own (ADR-063): a file only in an archive
/// streams from its gateway beside that host's own store, as another
/// disk of the same host, and the record names the archive.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_archive_only_file_streams_from_its_gateway() {
    let c = ready(2).await;
    let p = c.node(1).placer.clone();
    let scratch = c.state_dir(1).join("scratch-disk");
    std::fs::create_dir_all(&scratch).unwrap();
    let r = p
        .add_store("scratch", scratch.to_str().unwrap(), &["n1".into()])
        .await
        .unwrap();
    assert!(r.iter().all(|(_, r)| r.is_ok()), "{r:?}");
    let len = 3usize << 20;
    let a: Vec<u8> = (0..len).map(|i| (i * 7 % 251) as u8).collect();
    let b: Vec<u8> = (0..len).map(|i| (i * 13 % 241) as u8).collect();
    sealed(&c, 1, "live.bin", a.clone()).await;
    let fb = sealed(&c, 2, "archived.bin", b.clone()).await;
    let sel = nest_place::Selector::parse("/archived.bin", "/hub").unwrap();
    let job = p.offload(sel, "scratch".into(), 2).await.unwrap();
    c.eventually("offloaded", Duration::from_secs(20), |c| {
        c.node(1).placer.job(job).is_some_and(|j| j.finished)
    })
    .await;
    assert!(p.job(job).unwrap().error.is_none());
    c.converge().await;
    let only_archive = |c: &TestCluster| {
        let r = c.node(1).meta.open_reader().unwrap();
        nest_meta::query::replicas(&r, fb)
            .unwrap()
            .iter()
            .all(|r| r.store.0 >= 1 << 20)
    };
    c.eventually(
        "only the archive holds it",
        Duration::from_secs(5),
        only_archive,
    )
    .await;

    let arena = 2 * len as u64;
    let (hub, sock) = (c.push_socket(1), c.push_socket(2));
    let got = tokio::task::spawn_blocking(move || {
        let g = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n2".into(),
                arena_bytes: arena,
            }],
            vec!["/live.bin".into(), "/archived.bin".into()],
            Some(Duration::from_secs(20)),
        )
        .map_err(|e| format!("create: {e}"))?;
        g.patterns(vec![Pattern {
            run: len as u32,
            dims: vec![],
        }])
        .unwrap();
        g.entries(
            (0..2u32)
                .map(|f| Entry {
                    file: f,
                    pattern: 0,
                    src_base: 0,
                    dst_base: f as u64 * len as u64,
                    rank: 0,
                })
                .collect(),
        )
        .unwrap();
        let (group, token) = (g.group, g.token);
        let (slots, slot_bytes) = (4u32, 64u32 << 10);
        let joiner = std::thread::spawn(move || {
            let ring = memfd(slots as usize * slot_bytes as usize);
            let rank = loop {
                if let Ok(k) = Rank::join(
                    &sock,
                    JoinArgs {
                        group,
                        token,
                        rank: 0,
                        ring_fd: ring.as_raw_fd(),
                        slots,
                        slot_bytes,
                    },
                    Some(Duration::from_secs(20)),
                ) {
                    break k;
                }
                std::thread::sleep(Duration::from_millis(20));
            };
            run_rank(rank, ring, slots, slot_bytes, arena as usize)
        });
        let forecast = g.start().map_err(|e| format!("start: {e}"))?;
        let out = joiner.join().unwrap()?;
        Ok::<_, String>((forecast, out))
    })
    .await
    .unwrap();
    let (forecast, out) = got.unwrap();
    let mut stores: Vec<_> = forecast.streams.iter().map(|s| s.store.clone()).collect();
    stores.sort();
    assert_eq!(stores, vec!["n1", "scratch"]);
    assert!(out[..len] == a[..], "the live file's bytes");
    assert!(out[len..] == b[..], "the archived file's bytes");
    let rec = c.node(1).push.history(None);
    let rec = rec.last().unwrap();
    let mut sources = rec.sources.clone();
    sources.sort();
    assert_eq!(sources, vec!["n1", "scratch"]);
}

/// An off-grid host (ADR-047) is a source when nothing nearer holds a
/// file: its slots travel over the connections it opened, and a fabric
/// host's copy of another file is still read from the fabric host.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_offgrid_host_sources_what_only_it_holds() {
    let mut c = ready(2).await;
    c.add_offgrid(3).await;
    c.eventually("off-grid host serving", Duration::from_secs(8), |c| {
        c.node(3).data.caught_up() && c.node(3).data.session().is_some()
    })
    .await;
    c.eventually("off-grid host named", Duration::from_secs(8), |c| {
        c.node(1)
            .placer
            .nodes()
            .is_ok_and(|v| v.iter().any(|h| h.name == "n3"))
    })
    .await;
    let len = 2usize << 20;
    let a: Vec<u8> = (0..len).map(|i| (i * 7 % 251) as u8).collect();
    let b: Vec<u8> = (0..len).map(|i| (i * 13 % 241) as u8).collect();
    sealed(&c, 1, "here.bin", a.clone()).await;
    sealed(&c, 3, "away.bin", b.clone()).await;
    c.converge().await;

    let arena = 2 * len as u64;
    let (hub, sock) = (c.push_socket(1), c.push_socket(2));
    let got = tokio::task::spawn_blocking(move || {
        let g = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n2".into(),
                arena_bytes: arena,
            }],
            vec!["/here.bin".into(), "/away.bin".into()],
            Some(Duration::from_secs(20)),
        )
        .map_err(|e| format!("create: {e}"))?;
        g.patterns(vec![Pattern {
            run: len as u32,
            dims: vec![],
        }])
        .unwrap();
        g.entries(
            (0..2u32)
                .map(|f| Entry {
                    file: f,
                    pattern: 0,
                    src_base: 0,
                    dst_base: f as u64 * len as u64,
                    rank: 0,
                })
                .collect(),
        )
        .unwrap();
        let (group, token) = (g.group, g.token);
        let (slots, slot_bytes) = (4u32, 64u32 << 10);
        let joiner = std::thread::spawn(move || {
            let ring = memfd(slots as usize * slot_bytes as usize);
            // Create already waited for Expect. Retrying a failed handshake
            // can hide the original error and strand an already joined rank.
            let rank = Rank::join(
                &sock,
                JoinArgs {
                    group,
                    token,
                    rank: 0,
                    ring_fd: ring.as_raw_fd(),
                    slots,
                    slot_bytes,
                },
                Some(Duration::from_secs(20)),
            )
            .map_err(|e| format!("join: {e}"))?;
            run_rank(rank, ring, slots, slot_bytes, arena as usize)
        });
        let forecast = g.start().map_err(|e| format!("start: {e}"))?;
        let out = joiner.join().unwrap()?;
        Ok::<_, String>((forecast, out))
    })
    .await
    .unwrap();
    let (forecast, out) = got.unwrap();
    let mut stores: Vec<_> = forecast.streams.iter().map(|s| s.store.clone()).collect();
    stores.sort();
    assert_eq!(stores, vec!["n1", "n3"]);
    assert!(out[..len] == a[..], "the fabric host's file");
    assert!(out[len..] == b[..], "the off-grid host's file");
}

/// A source's last RDMA writes may land after the hub has told the rank
/// host that source finished (its send completions come back before the
/// rank host's completion thread has handed the landings on). Those grants
/// are still owed: they are filled, not taken back (GLM Flash on
/// 2026-11-03: "a slot without a credit", and the load stalled).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn landings_after_their_source_finished_still_count() {
    if nest_fabric::discover(&[]).is_empty() {
        return;
    }
    let mut t = nest_testkit::fast_tuning();
    t.fabric = Some(nest_fabric::FabricConfig {
        devices: vec![],
        ..nest_fabric::FabricConfig::default()
    });
    let c = TestCluster::start_with(3, t).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.eventually("names registered", Duration::from_secs(8), |c| {
        c.node(1)
            .placer
            .nodes()
            .map(|n| n.iter().all(|h| !h.name.starts_with("node")))
            .unwrap_or(false)
    })
    .await;
    // n2 holds a small file and finishes first; n3 a large one, still
    // streaming when n2's last landings are handed on.
    let small: Vec<u8> = (0..(4usize << 20)).map(|i| (i % 241) as u8).collect();
    let large: Vec<u8> = (0..(48usize << 20)).map(|i| (i % 239) as u8).collect();
    sealed(&c, 2, "small.bin", small.clone()).await;
    sealed(&c, 3, "large.bin", large.clone()).await;
    // The rank on n1, the hub: its landings wait, so the hub's word that
    // n2 finished always comes first.
    c.node(1).push.delay_landings(Duration::from_millis(50));
    let total = (small.len() + large.len()) as u64;
    let (hub, sock) = (c.push_socket(1), c.push_socket(1));
    let (slots, slot_bytes) = (32u32, 128u32 << 10);
    let (sl, ll) = (small.len() as u64, large.len() as u64);
    let out = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(30));
        let g = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n1".into(),
                arena_bytes: total,
            }],
            vec!["/small.bin".into(), "/large.bin".into()],
            t,
        )
        .unwrap();
        g.patterns(vec![
            Pattern {
                run: sl as u32,
                dims: vec![],
            },
            Pattern {
                run: ll as u32,
                dims: vec![],
            },
        ])
        .unwrap();
        g.entries(vec![
            Entry {
                file: 0,
                pattern: 0,
                src_base: 0,
                dst_base: 0,
                rank: 0,
            },
            Entry {
                file: 1,
                pattern: 1,
                src_base: 0,
                dst_base: sl,
                rank: 0,
            },
        ])
        .unwrap();
        let ring = memfd(slots as usize * slot_bytes as usize);
        let rank = Rank::join(
            &sock,
            JoinArgs {
                group: g.group,
                token: g.token,
                rank: 0,
                ring_fd: ring.as_raw_fd(),
                slots,
                slot_bytes,
            },
            t,
        )
        .unwrap();
        let h = std::thread::spawn(move || run_rank(rank, ring, slots, slot_bytes, total as usize));
        g.start().unwrap();
        let arena = h.join().unwrap().expect("the load completes");
        loop {
            match g.next().unwrap() {
                Some(Event::Done) => break,
                Some(Event::Progress { .. }) => {}
                other => panic!("coordinator got {other:?}"),
            }
        }
        arena
    })
    .await
    .unwrap();
    assert!(out[..small.len()] == small[..]);
    assert!(out[small.len()..] == large[..]);
    // Every slot went by RDMA: none fell back to RPC.
    assert_eq!(
        c.node(2).push.stats().rpc_slots + c.node(3).push.stats().rpc_slots,
        0
    );
}

/// With `push-reorder-lookahead` set, each source picks from its next files
/// the one feeding the rank furthest behind (ADR-083). The plan lists eight
/// files, each for one rank, rank 0's first: in plan order both sources
/// feed rank 0 first. Reordered, every rank still receives exactly its
/// bytes, each file from the source holding it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn reordered_files_still_land_exactly() {
    let c = ready(3).await;
    c.node(1)
        .meta
        .propose(nest_meta::Command::SetSetting {
            name: nest_types::Setting::PushReorderLookahead.name().into(),
            value: Some(8),
        })
        .await
        .unwrap();
    c.converge().await;
    c.eventually("the lookahead applies", Duration::from_secs(5), |c| {
        c.node(1)
            .vfs
            .setting(nest_types::Setting::PushReorderLookahead)
            == 8
    })
    .await;
    let len = 4usize << 20;
    let files: Vec<Vec<u8>> = (0..8)
        .map(|f| (0..len).map(|i| ((i * 7 + f * 31) % 251) as u8).collect())
        .collect();
    for (f, data) in files.iter().enumerate() {
        sealed(&c, 2 + (f as u64 % 2), &format!("r{f}.bin"), data.clone()).await;
    }
    // Files 0..3 feed rank 0, 4..7 rank 1, whole.
    let patterns = vec![Pattern {
        run: len as u32,
        dims: vec![],
    }];
    let entries: Vec<Entry> = (0..8u32)
        .map(|f| Entry {
            file: f,
            pattern: 0,
            src_base: 0,
            dst_base: (f % 4) as u64 * len as u64,
            rank: f / 4,
        })
        .collect();
    let arena = 4 * len as u64;
    let (slots, slot_bytes) = (16u32, 1u32 << 20);
    let hub = c.push_socket(1);
    let socks = [c.push_socket(1), c.push_socket(3)];
    let arenas = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(20));
        let specs = (0..2u32)
            .map(|r| RankSpec {
                rank: r,
                host: if r == 0 { "n1" } else { "n3" }.into(),
                arena_bytes: arena,
            })
            .collect();
        let names = (0..8).map(|f| format!("/r{f}.bin")).collect();
        let g = Coordinator::create(&hub, specs, names, t).map_err(|e| format!("create: {e}"))?;
        g.patterns(patterns).unwrap();
        g.entries(entries).unwrap();
        let (group, token) = (g.group, g.token);
        let ranks: Vec<_> = (0..2u32)
            .map(|r| {
                let ring = memfd(slots as usize * slot_bytes as usize);
                let k = Rank::join(
                    &socks[r as usize],
                    JoinArgs {
                        group,
                        token,
                        rank: r,
                        ring_fd: ring.as_raw_fd(),
                        slots,
                        slot_bytes,
                    },
                    t,
                )
                .map_err(|e| format!("join {r}: {e}"))?;
                Ok(std::thread::spawn(move || {
                    run_rank(k, ring, slots, slot_bytes, arena as usize)
                }))
            })
            .collect::<Result<_, String>>()?;
        g.start().map_err(|e| format!("start: {e}"))?;
        let arenas = ranks
            .into_iter()
            .enumerate()
            .map(|(i, h): (usize, std::thread::JoinHandle<_>)| {
                h.join().unwrap().map_err(|e| format!("rank {i}: {e}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok::<_, String>(arenas)
    })
    .await
    .unwrap()
    .unwrap();
    for (r, got) in arenas.iter().enumerate() {
        for k in 0..4 {
            let f = r * 4 + k;
            assert!(
                got[k * len..(k + 1) * len] == files[f][..],
                "rank {r}, file {f}"
            );
        }
    }
    // The load's record says how it was ordered.
    let recs = c.node(1).push.history(None);
    let rec = recs.last().expect("a record");
    assert_eq!(rec.reorder_lookahead, 8);
    assert!(rec.reorder_ms.is_some());
}

/// One rank slow to release must not stop a source's other ranks
/// (ADR-085). Node 2's file interleaves rank 0 (node 3, an engine that
/// releases a slot every 30 ms) and rank 1 (node 1, fast). A source waited
/// on rank 0's credit at every full slot of it, so rank 1 moved at rank
/// 0's pace; now it sets rank 0's slots aside and packs on, and rank 1
/// finishes while rank 0 is still far from done.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_slow_rank_does_not_pace_the_others() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    let c = ready(3).await;
    let (rows, unit) = (192u32, 16u32 << 10);
    let row = 2 * unit as usize;
    let len = rows as usize * row;
    let data: Vec<u8> = (0..len).map(|i| (i * 11 % 251) as u8).collect();
    sealed(&c, 2, "mix.bin", data.clone()).await;
    let share = rows as u64 * unit as u64;
    let patterns: Vec<Pattern> = (0..2)
        .map(|_| Pattern {
            run: unit,
            dims: vec![Dim {
                steps: Steps::Count(rows),
                src_stride: row as u64,
                dst_stride: unit as u64,
            }],
        })
        .collect();
    let entries: Vec<Entry> = (0..2u32)
        .map(|r| Entry {
            file: 0,
            pattern: r,
            src_base: (r * unit) as u64,
            dst_base: 0,
            rank: r,
        })
        .collect();
    let slot_bytes = 64u32 << 10;
    let hosts = [3u64, 1];
    let hub = c.push_socket(1);
    let sockets: Vec<_> = hosts.iter().map(|h| c.push_socket(*h)).collect();
    let slow_released = Arc::new(AtomicU64::new(0));
    let (released, at_fast_done) = (slow_released.clone(), Arc::new(AtomicU64::new(u64::MAX)));
    let seen = at_fast_done.clone();
    let arenas = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(30));
        let specs = hosts
            .iter()
            .enumerate()
            .map(|(r, h)| RankSpec {
                rank: r as u32,
                host: format!("n{h}"),
                arena_bytes: share,
            })
            .collect();
        let g = Coordinator::create(&hub, specs, vec!["/mix.bin".into()], t)
            .map_err(|e| format!("create: {e}"))?;
        g.patterns(patterns).unwrap();
        g.entries(entries).unwrap();
        let (group, token) = (g.group, g.token);
        let mut handles = Vec::new();
        for (r, slots) in [(0u32, 4u32), (1, 16)] {
            let ring = memfd(slots as usize * slot_bytes as usize);
            let k = Rank::join(
                &sockets[r as usize],
                JoinArgs {
                    group,
                    token,
                    rank: r,
                    ring_fd: ring.as_raw_fd(),
                    slots,
                    slot_bytes,
                },
                t,
            )
            .map_err(|e| format!("join {r}: {e}"))?;
            let (released, seen) = (released.clone(), seen.clone());
            handles.push(std::thread::spawn(move || {
                // As run_rank; rank 0 takes 30 ms per slot, and rank 1
                // notes how far rank 0 was at its last slot (its Done
                // waits for every source to finish, so rank 0's too).
                let file = std::fs::File::from(ring);
                let mut out = vec![0u8; share as usize];
                loop {
                    match k.next().map_err(|e| e.to_string())? {
                        Some(Event::Filled { slot: i, .. }) => {
                            let mut buf = vec![0u8; slot_bytes as usize];
                            use std::os::unix::fs::FileExt;
                            file.read_exact_at(&mut buf, i as u64 * slot_bytes as u64)
                                .unwrap();
                            let p = slot::parse(&buf, share).map_err(|e| e.to_string())?;
                            let mut at = 0usize;
                            for (dst, n) in slot::Fragments::new(&buf, p) {
                                out[dst as usize..dst as usize + n as usize]
                                    .copy_from_slice(&buf[at..at + n as usize]);
                                at += n as usize;
                            }
                            if r == 0 {
                                std::thread::sleep(Duration::from_millis(30));
                            }
                            k.release(i).map_err(|e| e.to_string())?;
                            if r == 0 {
                                released.fetch_add(1, Ordering::SeqCst);
                            } else {
                                seen.store(released.load(Ordering::SeqCst), Ordering::SeqCst);
                            }
                        }
                        Some(Event::Progress { .. }) => {}
                        Some(Event::Done) => return Ok(out),
                        Some(Event::Failed { reason, .. }) => return Err(reason),
                        Some(other) => return Err(format!("unexpected {other:?}")),
                        None => return Err("socket closed".into()),
                    }
                }
            }));
        }
        g.start().map_err(|e| format!("start: {e}"))?;
        handles
            .into_iter()
            .enumerate()
            .map(|(i, h)| h.join().unwrap().map_err(|e| format!("rank {i}: {e}")))
            .collect::<Result<Vec<_>, _>>()
    })
    .await
    .unwrap()
    .unwrap();
    for (r, got) in arenas.iter().enumerate() {
        let mut want = Vec::new();
        for rr in 0..rows as usize {
            let at = rr * row + r * unit as usize;
            want.extend_from_slice(&data[at..at + unit as usize]);
        }
        assert!(got == &want, "rank {r}'s arena differs from its share");
    }
    // Rank 0 is 49 slots; paced by it, rank 1's last slot would come
    // only once rank 0 had released nearly all of them.
    let slow_at = at_fast_done.load(Ordering::SeqCst);
    let total = slow_released.load(Ordering::SeqCst);
    assert!(
        slow_at + 20 < total,
        "rank 1's last slot came when the slow rank had released {slow_at} of {total}"
    );
}

/// One source sends rank 0's full slots first, then spends over the engine's
/// 30-second idle deadline feeding rank 1. Rank 0 still waits for the source's
/// last partial slot and Done, but group progress must keep its socket live.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn group_progress_keeps_an_early_rank_alive_past_its_idle_deadline() {
    let c = ready(3).await;
    let slot_bytes = 64u32 << 10;
    let payload = slot_bytes as usize - slot::FOOTER - slot::FRAG;
    let early = 2 * payload + 1;
    let late = 100 * payload;
    sealed(&c, 2, "early-late.bin", vec![9; early + late]).await;
    let (hub, sockets) = (c.push_socket(1), [c.push_socket(3), c.push_socket(1)]);
    let elapsed = tokio::task::spawn_blocking(move || {
        let timeout = Some(Duration::from_secs(30));
        let g = Coordinator::create(
            &hub,
            vec![
                RankSpec {
                    rank: 0,
                    host: "n3".into(),
                    arena_bytes: early as u64,
                },
                RankSpec {
                    rank: 1,
                    host: "n1".into(),
                    arena_bytes: late as u64,
                },
            ],
            vec!["/early-late.bin".into()],
            timeout,
        )
        .unwrap();
        g.patterns(vec![
            Pattern {
                run: early as u32,
                dims: vec![],
            },
            Pattern {
                run: late as u32,
                dims: vec![],
            },
        ])
        .unwrap();
        g.entries(vec![
            Entry {
                file: 0,
                pattern: 0,
                src_base: 0,
                dst_base: 0,
                rank: 0,
            },
            Entry {
                file: 0,
                pattern: 1,
                src_base: early as u64,
                dst_base: 0,
                rank: 1,
            },
        ])
        .unwrap();
        let mut handles = Vec::new();
        for (rank, arena) in [(0, early), (1, late)] {
            let ring = memfd(slot_bytes as usize);
            let k = Rank::join(
                &sockets[rank as usize],
                JoinArgs {
                    group: g.group,
                    token: g.token,
                    rank,
                    ring_fd: ring.as_raw_fd(),
                    slots: 1,
                    slot_bytes,
                },
                timeout,
            )
            .unwrap();
            handles.push(std::thread::spawn(move || {
                if rank == 0 {
                    return run_rank(k, ring, 1, slot_bytes, arena);
                }
                // One slow consumer paces the source without a large test file.
                loop {
                    match k.next().map_err(|e| e.to_string())? {
                        Some(Event::Filled { slot, .. }) => {
                            std::thread::sleep(Duration::from_millis(400));
                            k.release(slot).map_err(|e| e.to_string())?;
                        }
                        Some(Event::Progress { .. }) => {}
                        Some(Event::Done) => return Ok(Vec::new()),
                        other => return Err(format!("slow rank: {other:?}")),
                    }
                }
            }));
        }
        let start = std::time::Instant::now();
        g.start().unwrap();
        let early_result = handles.remove(0).join().unwrap();
        let late_result = handles.remove(0).join().unwrap();
        assert_eq!(early_result.unwrap(), vec![9; early]);
        late_result.unwrap();
        loop {
            match g.next().unwrap() {
                Some(Event::Progress { .. }) => {}
                Some(Event::Done) => break,
                other => panic!("group: {other:?}"),
            }
        }
        start.elapsed()
    })
    .await
    .unwrap();
    assert!(elapsed > Duration::from_secs(30), "{elapsed:?}");
}

/// The Step-5 shape: one source (n4) feeds early ranks on two other hosts
/// (n2, n3) first, then the hub's own two ranks (n1) for longer than the
/// early ranks' idle deadline. Each early rank must hear the group's
/// progress, from its hub, while it waits for its Done.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn waiting_remote_ranks_hear_progress_while_the_hubs_ranks_are_fed() {
    let c = ready(4).await;
    let slot_bytes = 64u32 << 10;
    let payload = slot_bytes as usize - slot::FOOTER - slot::FRAG;
    let early = 2 * payload + 1;
    let late = 40 * payload;
    // Plan order: both early shares, then both late ones.
    let ranks = [
        (0, "n2", early),
        (1, "n3", early),
        (2, "n1", late),
        (3, "n1", late),
    ];
    let size: usize = ranks.iter().map(|r| r.2).sum();
    sealed(&c, 4, "hub-late.bin", vec![5; size]).await;
    let hub = c.push_socket(1);
    let sockets: Vec<_> = [2, 3, 1, 1].iter().map(|n| c.push_socket(*n)).collect();
    let deadline = Duration::from_secs(8);
    let elapsed = tokio::task::spawn_blocking(move || {
        let g = Coordinator::create(
            &hub,
            ranks
                .iter()
                .map(|&(rank, host, arena)| RankSpec {
                    rank,
                    host: host.into(),
                    arena_bytes: arena as u64,
                })
                .collect(),
            vec!["/hub-late.bin".into()],
            Some(Duration::from_secs(30)),
        )
        .unwrap();
        g.patterns(
            ranks
                .iter()
                .map(|r| Pattern {
                    run: r.2 as u32,
                    dims: vec![],
                })
                .collect(),
        )
        .unwrap();
        let mut at = 0u64;
        g.entries(
            ranks
                .iter()
                .map(|&(rank, _, arena)| {
                    let e = Entry {
                        file: 0,
                        pattern: rank,
                        src_base: at,
                        dst_base: 0,
                        rank,
                    };
                    at += arena as u64;
                    e
                })
                .collect(),
        )
        .unwrap();
        let mut handles = Vec::new();
        for &(rank, _, arena) in &ranks {
            let ring = memfd(slot_bytes as usize);
            let k = Rank::join(
                &sockets[rank as usize],
                JoinArgs {
                    group: g.group,
                    token: g.token,
                    rank,
                    ring_fd: ring.as_raw_fd(),
                    slots: 1,
                    slot_bytes,
                },
                Some(if rank < 2 {
                    deadline
                } else {
                    Duration::from_secs(30)
                }),
            )
            .unwrap();
            handles.push(std::thread::spawn(
                move || -> Result<(usize, u32), String> {
                    let file = std::fs::File::from(ring);
                    let mut out = vec![0u8; arena];
                    let mut progress = 0u32;
                    loop {
                        match k.next().map_err(|e| format!("rank {rank}: {e}"))? {
                            Some(Event::Filled { slot: i, .. }) => {
                                let mut buf = vec![0u8; slot_bytes as usize];
                                use std::os::unix::fs::FileExt;
                                file.read_exact_at(&mut buf, i as u64 * slot_bytes as u64)
                                    .unwrap();
                                let p =
                                    slot::parse(&buf, arena as u64).map_err(|e| e.to_string())?;
                                let mut at = 0usize;
                                for (dst, n) in slot::Fragments::new(&buf, p) {
                                    out[dst as usize..dst as usize + n as usize]
                                        .copy_from_slice(&buf[at..at + n as usize]);
                                    at += n as usize;
                                }
                                // The hub's ranks are slow consumers: they pace
                                // the source past the early ranks' deadline.
                                if rank >= 2 {
                                    std::thread::sleep(Duration::from_millis(400));
                                }
                                k.release(i).map_err(|e| e.to_string())?;
                            }
                            Some(Event::Progress { .. }) => progress += 1,
                            Some(Event::Done) => {
                                assert!(out.iter().all(|b| *b == 5), "rank {rank}'s arena");
                                return Ok((out.len(), progress));
                            }
                            other => return Err(format!("rank {rank}: {other:?}")),
                        }
                    }
                },
            ));
        }
        let start = std::time::Instant::now();
        g.start().unwrap();
        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        for (r, res) in results.iter().enumerate() {
            let (len, progress) = res.as_ref().unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(*len, ranks[r].2);
            if r < 2 {
                assert!(*progress > 0, "early rank {r} heard no group progress");
            }
        }
        loop {
            match g.next().unwrap() {
                Some(Event::Progress { .. }) => {}
                Some(Event::Done) => break,
                other => panic!("group: {other:?}"),
            }
        }
        start.elapsed()
    })
    .await
    .unwrap();
    // The early ranks waited longer than their idle deadline.
    assert!(elapsed > 2 * deadline, "{elapsed:?}");
}

// Wire types copied verbatim from v0.8.2:crates/nest-data/src/push.rs.
// Keep this decoder frozen: it must really lack GroupProgress.
#[allow(dead_code)]
mod v082 {
    use super::*;
    use nest_data::push::RingState;
    use nest_types::{Generation, StoreId};
    use serde::{Deserialize, Serialize};

    #[derive(Clone, Debug, Serialize, Deserialize)]
    pub(crate) enum PushMsg {
        /// Hub → rank host: rank `rank` of `group` will join here.
        Expect {
            group: u64,
            token: u64,
            hub: NodeId,
            rank: u32,
            arena: u64,
        },
        /// Rank host → hub: the rank joined; its ring's slots are this big.
        Joined {
            group: u64,
            rank: u32,
            slot_bytes: u32,
        },
        /// Hub → rank host: the sources that will send this rank slots.
        Sources {
            group: u64,
            rank: u32,
            sources: Vec<Src>,
        },
        /// Hub → source host: stream these files from store `source.store`.
        Stream {
            group: u64,
            hub: NodeId,
            source: Src,
            patterns: Vec<Pattern>,
            files: Vec<SourceFile>,
            /// Per rank: its host and slot size.
            ranks: Vec<(NodeId, u32)>,
        },
        /// Rank host → source host: these ring slots of `rank` may be filled
        /// by the stream reading `store`, each by RDMA into its target when it
        /// has one, else by `Slot`.
        Credit {
            group: u64,
            store: StoreId,
            rank: u32,
            grants: Vec<Grant>,
        },
        /// Source → rank host: a packed slot (`slot_bytes` long) for ring slot
        /// `slot` of `rank`.
        Slot {
            group: u64,
            rank: u32,
            source: Src,
            slot: u32,
            /// The grant this fills (`Grant::seq`).
            seq: u64,
            #[serde(with = "serde_bytes")]
            bytes: Vec<u8>,
        },
        /// Source → hub: finished. `slots` sent per rank; files it could not
        /// read, by plan index.
        SourceDone {
            group: u64,
            source: Src,
            slots: Vec<u64>,
            failed: Vec<(u32, String)>,
        },
        /// Rank host → hub: payload bytes delivered so far (progress), and
        /// whether that rank has everything.
        Delivered {
            group: u64,
            rank: u32,
            bytes: u64,
            complete: bool,
        },
        /// Source → hub, every `push_record::TICK` and once at the end: payload
        /// bytes sent to each rank so far, and slots by RDMA and by RPC (for the
        /// load's record).
        Sent {
            group: u64,
            source: Src,
            bytes: Vec<u64>,
            rdma: u64,
            /// By a fallback: a TCP lane or the control connection.
            rpc: u64,
            /// To a rank on this host: no network.
            local: u64,
        },
        /// Hub → rank host: everything for `rank` is `slots` slots in all.
        RankDone { group: u64, rank: u32, slots: u64 },
        /// Any → any: the group ended (cancelled or failed).
        End { group: u64, reason: String },
        /// Rank host → hub, every few seconds while a rank is live: its ring
        /// (free slots, granted ones, slots filled and released) and when the
        /// engine last released a slot, so a stall names its cause.
        RankState {
            group: u64,
            rank: u32,
            ring: RingState,
        },
        /// Hub → rank host: `source` finished, having sent `rank` `slots` slots
        /// in all. Its grants come back once that many have landed: its last
        /// RDMA writes may land after this arrives.
        Owed {
            group: u64,
            rank: u32,
            source: Src,
            slots: u64,
        },
        /// Source → rank host: whether `source` has data for `rank` within its
        /// next `WANT_AHEAD` of reads (only sources that do get the budget's
        /// grants; one never heard from does), with grants it hands back
        /// unused, as (slot, seq). `seq` orders one source's messages.
        Want {
            group: u64,
            rank: u32,
            source: Src,
            seq: u64,
            want: bool,
            returned: Vec<(u32, u64)>,
        },
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    pub(crate) struct Src {
        pub store: StoreId,
        pub host: NodeId,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    pub(crate) struct Grant {
        pub slot: u32,
        /// Which grant of the rank this is: a ring slot is granted again once
        /// filled, so a late duplicate of an earlier fill is told apart.
        pub seq: u64,
        /// Where to RDMA-write it (the ring is registered with the rank
        /// host's fabric).
        target: Option<nest_fabric::push::PushTarget>,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    pub(crate) struct SourceFile {
        pub index: u32,
        pub file: FileId,
        pub generation: Generation,
        pub entries: Vec<Entry>,
    }
}

/// `connected` also says no for the moment another task holds the entry.
async fn still_connected(rpc: &nest_rpc::Rpc, peer: NodeId) -> bool {
    for _ in 0..50 {
        if rpc.connected(peer) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    false
}

/// Old hosts reject the appended variant as a normal RPC handler error.
/// Their real old decoder still accepts every message needed by the load.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_old_rank_decoder_rejects_progress_without_losing_the_load() {
    use futures::FutureExt;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let c = ready(3).await;
    let slot_bytes = 64u32 << 10;
    let payload = slot_bytes as usize - slot::FOOTER - slot::FRAG;
    let len = 32 * payload;
    sealed(&c, 2, "old-rank.bin", vec![17; len]).await;
    let rejected = Arc::new(AtomicUsize::new(0));
    let after_rejection = Arc::new(AtomicUsize::new(0));
    let rpc = c.node(3).rpc.clone();
    let old = rpc
        .register(
            nest_rpc::service::PUSH,
            Arc::new(|_, _| async { Err("unreachable placeholder".into()) }.boxed()),
        )
        .unwrap();
    let (rejects, accepted, rank_rpc) = (rejected.clone(), after_rejection.clone(), rpc.clone());
    rpc.register(
        nest_rpc::service::PUSH,
        Arc::new(move |peer, body: bytes::Bytes| {
            let (old, rejects, accepted, rpc) = (
                old.clone(),
                rejects.clone(),
                accepted.clone(),
                rank_rpc.clone(),
            );
            async move {
                match nest_rpc::decode::<v082::PushMsg>(&body) {
                    Ok(_) => {
                        if rejects.load(Ordering::SeqCst) != 0 {
                            assert!(
                                still_connected(&rpc, NodeId(1)).await,
                                "hub connection closed after rejection"
                            );
                            accepted.fetch_add(1, Ordering::SeqCst);
                        }
                        old.call(peer, body).await
                    }
                    Err(error) => {
                        assert!(
                            still_connected(&rpc, peer).await,
                            "decoding failure closed the connection"
                        );
                        rejects.fetch_add(1, Ordering::SeqCst);
                        Err(error.to_string())
                    }
                }
            }
            .boxed()
        }),
    );
    let (hub, sock) = (c.push_socket(1), c.push_socket(3));
    let group = tokio::task::spawn_blocking(move || {
        let t = Some(Duration::from_secs(30));
        let g = Coordinator::create(
            &hub,
            vec![RankSpec {
                rank: 0,
                host: "n3".into(),
                arena_bytes: len as u64,
            }],
            vec!["/old-rank.bin".into()],
            t,
        )
        .unwrap();
        g.patterns(vec![Pattern {
            run: len as u32,
            dims: vec![],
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
        let ring = memfd(slot_bytes as usize);
        let k = Rank::join(
            &sock,
            JoinArgs {
                group: g.group,
                token: g.token,
                rank: 0,
                ring_fd: ring.as_raw_fd(),
                slots: 1,
                slot_bytes,
            },
            t,
        )
        .unwrap();
        let rank = std::thread::spawn(move || {
            loop {
                match k.next().unwrap() {
                    Some(Event::Filled { slot, .. }) => {
                        std::thread::sleep(Duration::from_millis(400));
                        k.release(slot).unwrap();
                    }
                    Some(Event::Done) => return,
                    event => panic!("old rank: {event:?}"),
                }
            }
        });
        g.start().unwrap();
        loop {
            match g.next().unwrap() {
                Some(Event::Progress { .. }) => {}
                Some(Event::Done) => break,
                event => panic!("old group: {event:?}"),
            }
        }
        rank.join().unwrap();
        g.group
    })
    .await
    .unwrap();
    assert_eq!(
        rejected.load(Ordering::SeqCst),
        1,
        "old host must be excluded after its first rejection"
    );
    assert!(
        after_rejection.load(Ordering::SeqCst) > 0,
        "no normal RPC after the rejected variant"
    );
    assert!(c.node(1).rpc.connected(NodeId(3)));
    assert!(
        c.node(1)
            .push
            .history(Some(group))
            .iter()
            .any(|r| r.outcome == nest_data::push_record::Outcome::Done)
    );
}

/// Periodic ring-state reports are not progress, nor are duplicate byte
/// reports: a consumer holding its only slot must still fail after 30 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_genuinely_stalled_group_still_times_out() {
    let c = ready(2).await;
    let len = 8usize << 20;
    sealed(&c, 2, "stalled.bin", vec![6; len]).await;
    let (hub, sock) = (c.push_socket(1), c.push_socket(1));
    let elapsed = tokio::task::spawn_blocking(move || {
        let (g, group, token) = one_rank_group(&hub, len as u64, "/stalled.bin");
        let slot_bytes = 64u32 << 10;
        let ring = memfd(slot_bytes as usize);
        let k = Rank::join(
            &sock,
            JoinArgs {
                group,
                token,
                rank: 0,
                ring_fd: ring.as_raw_fd(),
                slots: 1,
                slot_bytes,
            },
            Some(Duration::from_secs(45)),
        )
        .unwrap();
        g.start().unwrap();
        first_filled(&k);
        let start = std::time::Instant::now();
        loop {
            match k.next().unwrap() {
                Some(Event::Progress { .. }) => {}
                Some(Event::Failed { reason, .. }) => {
                    assert!(
                        reason.contains("30") || reason.contains("no credit"),
                        "{reason}"
                    );
                    break;
                }
                event => panic!("stalled rank: {event:?}"),
            }
        }
        let elapsed = start.elapsed();
        drop(g);
        elapsed
    })
    .await
    .unwrap();
    assert!(elapsed >= Duration::from_secs(29), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(42), "{elapsed:?}");
}
