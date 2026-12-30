//! Partial power-loss recovery when intact voters return to a leaderless
//! running minority of their own incarnation (#1433, ADR-124, Review #5388).

use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use nest_data::vfs::oflags;
use nest_rpc::{Handler, Rpc, RpcConfig, service};
use nest_testkit::TestCluster;
use nest_types::*;
use serde::Serialize;
use sparknestd::recovery::{self, Hello, Info, Local, LogPos, Outcome, Phase, Plan, RejoinState};
use sparknestd::runstate::RunState;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

async fn stop_running(c: &mut TestCluster) {
    for id in c.running() {
        c.stop(id).await;
    }
}

async fn ready(n: u64) -> TestCluster {
    ready_with(n, nest_testkit::fast_tuning()).await
}

async fn ready_with(n: u64, tuning: sparknestd::Tuning) -> TestCluster {
    let c = TestCluster::start_with(n, tuning).await;
    c.eventually("serving", Duration::from_secs(15), |c| {
        (1..=n).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c
}

async fn write_file(c: &TestCluster, node: u64, name: &str) -> FileId {
    let v = c.node(node).vfs.clone();
    let (a, fh, _) = v
        .create(FileId::ROOT, name.as_bytes(), 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, name.as_bytes().to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("stable", Duration::from_secs(8), |c| {
        c.attr(node, a.id)
            .is_some_and(|x| x.gen_state == GenState::Stable)
    })
    .await;
    a.id
}

async fn read_all(c: &TestCluster, node: u64, f: FileId) -> Vec<u8> {
    let v = c.node(node).vfs.clone();
    let (fh, _) = v.open(f, 0).await.unwrap();
    let b = v.read(fh, 0, 1 << 16).await.unwrap();
    v.release(fh, None).await;
    b
}

/// Cut power to `cut` simultaneously without allowing graceful leadership
/// handoff to `running` during `TestCluster::power_loss`.
async fn cut_power(
    c: &mut TestCluster,
    cut: &[u64],
    running: &[u64],
    durable: &[Option<&std::path::Path>],
) {
    c.partition(cut, running);
    for (&i, d) in cut.iter().zip(durable.iter()) {
        c.power_loss(i, *d).await;
    }
    c.heal();
}

/// Wait until every running survivor has lost its leader and read lease,
/// matching a delayed (e.g. 60 s) outage where survivors are in
/// `Phase::Running { leader: None }`.
async fn wait_leaderless(c: &TestCluster, running: &[u64]) {
    c.eventually(
        "running survivors have no leader and no valid lease",
        Duration::from_secs(10),
        |c| {
            running
                .iter()
                .all(|&i| c.node(i).meta.leader().is_none() && !c.node(i).data.lease_valid())
        },
    )
    .await;
}

/// Wait until every voter in `nodes` reports the expected adaptive durable
/// Raft log mode (`synchronous=FULL` + persisted `durable_log` flag).
async fn wait_durable_log(c: &TestCluster, nodes: &[u64], want: bool) {
    c.eventually(
        if want {
            "active voters entered durable Raft log mode"
        } else {
            "healthy voters relaxed back to ADR-026 synchronous=NORMAL"
        },
        Duration::from_secs(12),
        |c| {
            nodes
                .iter()
                .all(|&i| c.node(i).meta.is_durable_log() == want)
        },
    )
    .await;
}

/// Wire layout of pre-#1433 (`0.11.4`) `HELLO Info`, ending right before the
/// trailing `rejoin_state` field so #1433 peers decode `RejoinState::Unknown`.
#[derive(Clone, Serialize)]
struct LegacyInfo0114 {
    version: String,
    raft_format: u32,
    phase: Phase,
    incarnation: Option<String>,
    accepted: Option<Plan>,
    committed: bool,
    seed: Option<recovery::SeedInfo>,
    refounds: Option<u64>,
    carries_learners: bool,
}

#[derive(Serialize)]
enum LegacyHelloResp {
    Info(Box<LegacyInfo0114>),
    #[allow(dead_code)]
    Ok,
    Refused(String),
}

struct LegacyHelloHandler {
    info: LegacyInfo0114,
    delay: Duration,
}

impl Handler for LegacyHelloHandler {
    fn call(&self, _peer: NodeId, body: Bytes) -> BoxFuture<'static, Result<Bytes, String>> {
        let info = self.info.clone();
        let delay = self.delay;
        async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            // Variant 0 = HelloReq::Info; refuse all others (e.g. Leads).
            let resp = if body.first() == Some(&0) {
                LegacyHelloResp::Info(Box::new(info))
            } else {
                LegacyHelloResp::Refused("legacy test handler".into())
            };
            nest_rpc::encode(&resp)
                .map(Bytes::from)
                .map_err(|e| e.to_string())
        }
        .boxed()
    }
}

/// Wrapper over a real `Hello` handler that forwards `Info` (0) and `Propose`
/// (1) untouched so the peer persists its durable `RejoinFence` and replies
/// `Ok`, while dropping `Commit` (2) on the wire (#1433 / Review #5388).
struct DropCommitHandler {
    inner: Arc<dyn Handler>,
    dropped: Arc<AtomicBool>,
}

impl Handler for DropCommitHandler {
    fn call(&self, peer: NodeId, body: Bytes) -> BoxFuture<'static, Result<Bytes, String>> {
        if body.first() == Some(&2) {
            self.dropped.store(true, Ordering::Release);
            return async { Err("simulated lost Commit(P)".to_string()) }.boxed();
        }
        self.inner.call(peer, body)
    }
}

/// Static `HELLO Info` handler used to advertise an isolated seed carrying a
/// committed re-found plan on its real address.
struct StaticHelloInfoHandler {
    info: Info,
}

#[derive(Serialize)]
enum RawHelloResp {
    Info(Box<Info>),
    #[allow(dead_code)]
    Ok,
    Refused(String),
}

impl Handler for StaticHelloInfoHandler {
    fn call(&self, _peer: NodeId, body: Bytes) -> BoxFuture<'static, Result<Bytes, String>> {
        let info = self.info.clone();
        async move {
            let resp = if body.first() == Some(&0) {
                RawHelloResp::Info(Box::new(info))
            } else {
                RawHelloResp::Refused("isolated founding seed".into())
            };
            nest_rpc::encode(&resp)
                .map(Bytes::from)
                .map_err(|e| e.to_string())
        }
        .boxed()
    }
}

/// Exact #1433 repro: 7 voters, 2 off, leader + 1 other lose power long enough
/// that the 3 running survivors lose leadership and read leases (`leader: None`).
/// Covers adaptive `durable_log` activation on degraded clusters and automatic
/// relaxation back to ADR-026 `synchronous=NORMAL` once all 7 stay healthy,
/// both immediate and delayed outages, recovery fsck on dirty returnees, and
/// clean rejoin of both off voters.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seven_voters_leader_and_one_other_power_loss_rejoins_without_refound() {
    let mut c = ready(7).await;
    let initial_inc = c.node(1).meta.incarnation();
    let f_before = write_file(&c, 1, "before-cut").await;
    c.converge().await;

    // Healthy 7/7 cluster keeps ADR-026 relaxed durability (`synchronous=NORMAL`).
    assert!(
        (1..=7).all(|i| !c.node(i).meta.is_durable_log()),
        "healthy 7-voter cluster must stay in ADR-026 synchronous=NORMAL mode"
    );

    for (round, delay) in [Duration::ZERO, Duration::from_secs(1)]
        .into_iter()
        .enumerate()
    {
        let leader = c.wait_leader().await;
        let non_leaders: Vec<u64> = (1..=7).filter(|&i| i != leader).collect();
        let off = [non_leaders[0], non_leaders[1]];
        let cut = [leader, non_leaders[2]];
        let running: Vec<u64> = non_leaders[3..].to_vec();
        let five: Vec<u64> = running.iter().chain(cut.iter()).copied().collect();
        assert_eq!(running.len(), 3);

        for i in off {
            c.stop(i).await;
        }
        // Leader automatically activates durable Raft log mode on the 5 up voters.
        wait_durable_log(&c, &five, true).await;

        let tag_five = format!("while-five-{round}");
        let f_five = write_file(&c, leader, &tag_five).await;
        c.converge().await;

        cut_power(&mut c, &cut, &running, &[None, None]).await;
        wait_leaderless(&c, &running).await;
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }

        // Plant a stray object on a crashed host to confirm recovery fsck runs.
        let stray = nest_store::ObjectKey::new(FileId(7_100_000 + round as u64), Generation(1));
        let store = nest_store::ObjectStore::open(&c.state_dir(cut[0])).unwrap();
        let stray_path = store.path(stray);
        std::fs::create_dir_all(stray_path.parent().unwrap()).unwrap();
        std::fs::write(&stray_path, b"stray").unwrap();

        tokio::time::timeout(Duration::from_secs(12), c.restart_many(&cut))
            .await
            .expect(
                "5 of 7 voters must recover promptly without getting stuck waiting to re-found",
            );

        c.eventually("five voters serve", Duration::from_secs(15), |c| {
            five.iter().all(|&i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        })
        .await;
        for &i in &five {
            assert_eq!(
                c.node(i).meta.incarnation(),
                initial_inc,
                "round {round}: n{i} must stay in original incarnation (no re-found)"
            );
            assert!(
                c.node(i).meta.is_durable_log(),
                "round {round}: n{i} must stay in durable_log mode while 2 voters remain off"
            );
        }
        for &i in &cut {
            assert!(c.node(i).prior.dirty(), "n{i} must be marked dirty");
            assert!(
                c.node(i).recovery.is_some(),
                "n{i} must run recovery fsck before serving"
            );
        }
        assert!(
            !stray_path.exists(),
            "recovery fsck must clean unknown object in same incarnation"
        );

        let tag_after = format!("after-rejoin-{round}");
        let f_after = write_file(&c, running[0], &tag_after).await;
        c.converge().await;
        for &i in &five {
            assert_eq!(read_all(&c, i, f_five).await, tag_five.as_bytes(), "n{i}");
            assert_eq!(read_all(&c, i, f_after).await, tag_after.as_bytes(), "n{i}");
        }

        // Bring both off voters back cleanly before the next round.
        c.restart_many(&off).await;
        c.eventually("all seven serve", Duration::from_secs(15), |c| {
            (1..=7).all(|i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        })
        .await;
        c.converge().await;
        for i in 1..=7 {
            assert_eq!(c.node(i).meta.incarnation(), initial_inc, "n{i}");
            assert_eq!(read_all(&c, i, f_before).await, b"before-cut", "n{i}");
            assert_eq!(read_all(&c, i, f_five).await, tag_five.as_bytes(), "n{i}");
            assert_eq!(read_all(&c, i, f_after).await, tag_after.as_bytes(), "n{i}");
        }
        if round == 1 {
            // Once all 7 voters stay healthy continuously, adaptive durable_log
            // automatically relaxes back to ADR-026 synchronous=NORMAL.
            wait_durable_log(&c, &[1, 2, 3, 4, 5, 6, 7], false).await;
        }
    }
    stop_running(&mut c).await;
}

/// 7 voters, 2 off, 2 non-leaders lose power while the leader keeps running:
/// continues to recover promptly without re-founding.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seven_voters_two_non_leaders_power_loss_with_leader_alive() {
    let mut c = ready(7).await;
    let initial_inc = c.node(1).meta.incarnation();
    let f0 = write_file(&c, 1, "initial").await;
    c.converge().await;

    let leader = c.wait_leader().await;
    let non_leaders: Vec<u64> = (1..=7).filter(|&i| i != leader).collect();
    let off = [non_leaders[0], non_leaders[1]];
    let cut = [non_leaders[2], non_leaders[3]];
    let running = [leader, non_leaders[4], non_leaders[5]];
    let five: Vec<u64> = running.iter().chain(cut.iter()).copied().collect();

    for i in off {
        c.stop(i).await;
    }
    wait_durable_log(&c, &five, true).await;
    let f1 = write_file(&c, leader, "five-up").await;
    c.converge().await;

    cut_power(&mut c, &cut, &running, &[None, None]).await;
    // Let read leases expire while only 3 voters (including leader) remain.
    c.eventually("leader lease expired", Duration::from_secs(10), |c| {
        !c.node(leader).data.lease_valid()
    })
    .await;

    tokio::time::timeout(Duration::from_secs(12), c.restart_many(&cut))
        .await
        .expect("2 non-leaders must rejoin live leader promptly");

    c.eventually("five serve", Duration::from_secs(15), |c| {
        five.iter().all(|&i| {
            c.node(i).data.caught_up()
                && c.node(i).data.lease_valid()
                && c.node(i).data.session().is_some()
        })
    })
    .await;
    let f2 = write_file(&c, cut[0], "after-nonleader-cut").await;
    c.converge().await;

    c.restart_many(&off).await;
    c.eventually("all seven serve", Duration::from_secs(15), |c| {
        (1..=7).all(|i| {
            c.node(i).data.caught_up()
                && c.node(i).data.lease_valid()
                && c.node(i).data.session().is_some()
        })
    })
    .await;
    c.converge().await;
    for i in 1..=7 {
        assert_eq!(c.node(i).meta.incarnation(), initial_inc, "n{i}");
        assert_eq!(read_all(&c, i, f0).await, b"initial", "n{i}");
        assert_eq!(read_all(&c, i, f1).await, b"five-up", "n{i}");
        assert_eq!(read_all(&c, i, f2).await, b"after-nonleader-cut", "n{i}");
    }
    stop_running(&mut c).await;
}

/// 7 voters, 2 off, leader + 2 others (3 hosts) lose power while 2 keep
/// running. Covers both staggered return (1st waits at 3/7, 2nd recovers at
/// 4/7, 3rd joins) and simultaneous return of all 3 (2 running + 3 returned =
/// 5/7), followed by both off hosts returning cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seven_voters_leader_and_two_others_power_loss_recovers_once_four_are_up() {
    let mut c = ready(7).await;
    let initial_inc = c.node(1).meta.incarnation();
    let f0 = write_file(&c, 1, "before-three-cut").await;
    c.converge().await;

    // Round 1: staggered return (1 waits, 2 recover -> 4/7, 3rd joins -> 5/7).
    {
        let leader = c.wait_leader().await;
        let non_leaders: Vec<u64> = (1..=7).filter(|&i| i != leader).collect();
        let off = [non_leaders[0], non_leaders[1]];
        let cut = [leader, non_leaders[2], non_leaders[3]];
        let running = [non_leaders[4], non_leaders[5]];
        let five = [running[0], running[1], cut[0], cut[1], cut[2]];

        for i in off {
            c.stop(i).await;
        }
        wait_durable_log(&c, &five, true).await;
        let f1 = write_file(&c, leader, "while-five-staggered").await;
        c.converge().await;

        cut_power(&mut c, &cut, &running, &[None, None, None]).await;
        wait_leaderless(&c, &running).await;

        // 1st of 3 returns: 2 running + 1 recovering = 3 < 4 -> must stay waiting.
        let one = tokio::time::timeout(Duration::from_secs(3), c.start_detached(cut[0])).await;
        assert!(
            one.is_err(),
            "2 running + 1 recovering (3 of 7) must not form a cluster"
        );

        // 2 of 3 return together: 2 running + 2 recovering = 4 >= 4 -> recovers!
        tokio::time::timeout(Duration::from_secs(12), c.restart_many(&cut[..2]))
            .await
            .expect("4 of 7 voters (2 running + 2 returning) must recover promptly");

        let four = [running[0], running[1], cut[0], cut[1]];
        c.eventually("four voters serve", Duration::from_secs(15), |c| {
            four.iter().all(|&i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        })
        .await;
        let f2 = write_file(&c, running[0], "at-four").await;
        c.converge().await;

        // 3rd lost host returns.
        tokio::time::timeout(Duration::from_secs(12), c.restart(cut[2]))
            .await
            .expect("3rd lost host rejoins running four");
        // Both off hosts return.
        c.restart_many(&off).await;
        c.eventually("all seven serve", Duration::from_secs(15), |c| {
            (1..=7).all(|i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        })
        .await;
        c.converge().await;
        for i in 1..=7 {
            assert_eq!(c.node(i).meta.incarnation(), initial_inc, "n{i}");
            assert_eq!(read_all(&c, i, f0).await, b"before-three-cut", "n{i}");
            assert_eq!(read_all(&c, i, f1).await, b"while-five-staggered", "n{i}");
            assert_eq!(read_all(&c, i, f2).await, b"at-four", "n{i}");
        }
    }

    // Round 2: simultaneous return of all 3 (2 running + 3 returning = 5/7).
    {
        let leader = c.wait_leader().await;
        let non_leaders: Vec<u64> = (1..=7).filter(|&i| i != leader).collect();
        let off = [non_leaders[0], non_leaders[1]];
        let cut = [leader, non_leaders[2], non_leaders[3]];
        let running = [non_leaders[4], non_leaders[5]];
        let five = [running[0], running[1], cut[0], cut[1], cut[2]];

        for i in off {
            c.stop(i).await;
        }
        wait_durable_log(&c, &five, true).await;
        let f3 = write_file(&c, leader, "while-five-simultaneous").await;
        c.converge().await;

        cut_power(&mut c, &cut, &running, &[None, None, None]).await;
        wait_leaderless(&c, &running).await;

        tokio::time::timeout(Duration::from_secs(12), c.restart_many(&cut))
            .await
            .expect("5 of 7 voters (2 running + 3 returning) must recover promptly");

        c.eventually("five voters serve", Duration::from_secs(15), |c| {
            five.iter().all(|&i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        })
        .await;
        let f4 = write_file(&c, cut[0], "after-simultaneous-three-cut").await;
        c.converge().await;

        c.restart_many(&off).await;
        c.eventually("all seven serve", Duration::from_secs(15), |c| {
            (1..=7).all(|i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        })
        .await;
        c.converge().await;
        for i in 1..=7 {
            assert_eq!(c.node(i).meta.incarnation(), initial_inc, "n{i}");
            assert_eq!(read_all(&c, i, f0).await, b"before-three-cut", "n{i}");
            assert_eq!(
                read_all(&c, i, f3).await,
                b"while-five-simultaneous",
                "n{i}"
            );
            assert_eq!(
                read_all(&c, i, f4).await,
                b"after-simultaneous-three-cut",
                "n{i}"
            );
        }
    }
    stop_running(&mut c).await;
}

/// Review #5388 [BLOCKER] #1 negative safety regression:
/// When 3 power-cut voters roll back their WAL under relaxed ADR-026
/// durability (`durable_log == false`), `lagging` + the 3 rolled-back voters
/// (4/7) MUST FAIL CLOSED when `ahead` (the sole holder of a committed suffix)
/// is partitioned through election, delayed on `HELLO`, or running a pre-#1433
/// build answering `RejoinState::Unknown`. `committed-before-cut` is never
/// overwritten and survives intact once the offline voters return.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn relaxed_wal_rollback_with_partitioned_delayed_or_unknown_ahead_fails_closed() {
    let mut c = ready(7).await;
    let initial_inc = c.node(1).meta.incarnation();
    let f0 = write_file(&c, 1, "base").await;
    c.converge().await;
    assert!(
        (1..=7).all(|i| !c.node(i).meta.is_durable_log()),
        "all 7 healthy voters start in relaxed ADR-026 mode"
    );

    // Save relaxed (`durable_log == false`) disk snapshots for all 7 hosts.
    let mut saved = BTreeMap::new();
    for i in 1..=7 {
        c.stop(i).await;
        let snap = c.save_disk(i);
        assert!(
            !nest_raft::log_store::LogStore::is_durable_log_on_disk(&snap.join("raft.sqlite"))
                .unwrap(),
            "saved disk for n{i} must be in relaxed mode (durable_log == false)"
        );
        saved.insert(i, snap);
    }

    let off = [6, 7];
    let five = [1, 2, 3, 4, 5];
    c.restart_many(&five).await;
    c.eventually("five serving", Duration::from_secs(15), |c| {
        five.iter()
            .all(|&i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;

    let leader = c.wait_leader().await;
    let five_non_leaders: Vec<u64> = five.iter().copied().filter(|&i| i != leader).collect();
    let cut = [leader, five_non_leaders[0], five_non_leaders[1]];
    let ahead = five_non_leaders[2];
    let lagging = five_non_leaders[3];
    let running = [ahead, lagging];

    // Commit `committed-before-cut` on `{ahead, cut[0..3]}` while `lagging` is isolated.
    c.partition(&[lagging], &[ahead, cut[0], cut[1], cut[2]]);
    let f_committed = write_file(&c, ahead, "committed-before-cut").await;
    assert!(
        c.lookup(ahead, FileId::ROOT, "committed-before-cut")
            .is_some()
    );
    assert!(
        c.lookup(lagging, FileId::ROOT, "committed-before-cut")
            .is_none()
    );

    // Cut power to `cut[0..3]` restoring their relaxed pre-commit `saved` disks
    // (`durable_log == false` AND WAL rolled back past `committed-before-cut`).
    let durable: Vec<Option<&std::path::Path>> =
        cut.iter().map(|i| Some(saved[i].as_path())).collect();
    cut_power(&mut c, &cut, &running, &durable).await;
    wait_leaderless(&c, &running).await;

    // (a) Isolate `ahead` AFTER heal in `cut_power` and BEFORE restarting `cut`:
    //     `lagging` + 3 rolled-back voters = 4/7 MUST FAIL CLOSED!
    c.partition(&[ahead], &[lagging, cut[0], cut[1], cut[2]]);
    let res_part = tokio::time::timeout(Duration::from_secs(3), c.restart_many(&cut)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        res_part.is_err(),
        "relaxed rolled-back voters + lagging MUST fail closed when ahead is partitioned"
    );
    assert!(
        c.node(lagging).meta.leader().is_none() && !c.node(lagging).data.lease_valid(),
        "lagging must not form a leader or lease without ahead"
    );
    assert!(
        c.lookup(ahead, FileId::ROOT, "committed-before-cut")
            .is_some(),
        "committed entry on ahead must remain untouched"
    );

    // (b) Delayed `HELLO` from `ahead`: STILL fails closed on relaxed dirty voters.
    c.heal();
    for &peer in &cut {
        c.node(ahead)
            .rpc
            .filter()
            .slow(NodeId(peer), service::HELLO, Duration::from_secs(2));
    }
    let res_slow = tokio::time::timeout(Duration::from_secs(3), c.restart_many(&cut)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        res_slow.is_err(),
        "relaxed rolled-back voters MUST fail closed even when ahead's HELLO is delayed"
    );
    assert!(c.node(lagging).meta.leader().is_none());

    // (c) `Unknown` (pre-#1433) `ahead`: STILL fails closed on relaxed dirty voters.
    c.heal();
    let orig_hello = c
        .node(ahead)
        .rpc
        .register(
            service::HELLO,
            Arc::new(LegacyHelloHandler {
                info: LegacyInfo0114 {
                    version: "0.11.4".into(),
                    raft_format: nest_raft::RAFT_FORMAT,
                    phase: Phase::Running { leader: None },
                    incarnation: initial_inc.clone(),
                    accepted: None,
                    committed: false,
                    seed: None,
                    refounds: None,
                    carries_learners: true,
                },
                delay: Duration::ZERO,
            }),
        )
        .unwrap();
    let res_unknown = tokio::time::timeout(Duration::from_secs(3), c.restart_many(&cut)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        res_unknown.is_err(),
        "relaxed rolled-back voters MUST fail closed when ahead answers RejoinState::Unknown"
    );
    assert!(c.node(lagging).meta.leader().is_none());
    c.node(ahead).rpc.register(service::HELLO, orig_hello);

    // Clean recovery: bring the 2 cleanly stopped `off` hosts back -> `{ahead,
    // lagging, off[0], off[1]}` = 4 clean/running voters elect `ahead` (preserving
    // `committed-before-cut`!) and then the 3 dirty hosts rejoin the live leader.
    c.restart_many(&off).await;
    let four_clean = [ahead, lagging, off[0], off[1]];
    c.eventually(
        "four clean/running voters serve",
        Duration::from_secs(15),
        |c| {
            four_clean.iter().all(|&i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        },
    )
    .await;
    c.restart_many(&cut).await;
    c.eventually("all seven serve", Duration::from_secs(15), |c| {
        (1..=7).all(|i| {
            c.node(i).data.caught_up()
                && c.node(i).data.lease_valid()
                && c.node(i).data.session().is_some()
        })
    })
    .await;
    c.converge().await;
    for i in 1..=7 {
        assert_eq!(c.node(i).meta.incarnation(), initial_inc, "n{i}");
        assert_eq!(read_all(&c, i, f0).await, b"base", "n{i}");
        assert_eq!(
            read_all(&c, i, f_committed).await,
            b"committed-before-cut",
            "n{i} must preserve committed entry after relaxed fail-closed recovery"
        );
    }
    stop_running(&mut c).await;
}

/// Review #5388 [BLOCKER] #1 positive safety & liveness regression:
/// Once adaptive `durable_log` (`synchronous=FULL` + on-disk proof) is active
/// on the 5 degraded voters, Raft log appends cannot roll back on power loss:
/// - `{lagging, cut[0..3]}` (4/7) recover cleanly AND preserve
///   `committed-before-cut` EVEN when `ahead` is partitioned through the
///   entire election, delayed on `HELLO`, or answering `RejoinState::Unknown`.
/// - Meanwhile, an `Unknown` running `ahead` is NEVER counted toward quorum
///   (1 `RunningVoter` + 1 `Unknown` + 2 recovering = 3 counted < 4 fails closed).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn durable_log_recovers_with_ahead_partitioned_delayed_hello_or_unknown_ahead() {
    let mut c = ready(7).await;
    let initial_inc = c.node(1).meta.incarnation();
    let f0 = write_file(&c, 1, "base").await;
    c.converge().await;

    let initial_leader = c.wait_leader().await;
    let non_leaders: Vec<u64> = (1..=7).filter(|&i| i != initial_leader).collect();
    let off = [non_leaders[0], non_leaders[1]];
    let five: Vec<u64> = (1..=7).filter(|i| !off.contains(i)).collect();
    for i in off {
        c.stop(i).await;
    }
    wait_durable_log(&c, &five, true).await;

    // (a) Partition `ahead` through the ENTIRE election after leader + 2 cut.
    let leader = c.wait_leader().await;
    let five_non_leaders: Vec<u64> = five.iter().copied().filter(|&i| i != leader).collect();
    let cut = [leader, five_non_leaders[0], five_non_leaders[1]];
    let ahead = five_non_leaders[2];
    let lagging = five_non_leaders[3];
    let running = [ahead, lagging];

    c.partition(&[lagging], &[ahead, cut[0], cut[1], cut[2]]);
    let f_committed = write_file(&c, cut[0], "committed-durable-1").await;
    c.eventually(
        "ahead applied committed-durable-1",
        Duration::from_secs(10),
        |c| {
            c.lookup(ahead, FileId::ROOT, "committed-durable-1")
                .is_some()
        },
    )
    .await;
    assert!(
        c.lookup(lagging, FileId::ROOT, "committed-durable-1")
            .is_none()
    );

    cut_power(&mut c, &cut, &running, &[None, None, None]).await;
    wait_leaderless(&c, &running).await;

    // Partition `ahead` BEFORE restarting `cut`: `{lagging, cut[0..3]}` = 4/7
    // must recover AND preserve `committed-durable-1` without ever hearing `ahead`.
    c.partition(&[ahead], &[lagging, cut[0], cut[1], cut[2]]);
    tokio::time::timeout(Duration::from_secs(15), c.restart_many(&cut))
        .await
        .expect("durable-log 4/7 must recover even with ahead partitioned through election");
    let four = [lagging, cut[0], cut[1], cut[2]];
    c.eventually(
        "four voters serve without ahead",
        Duration::from_secs(15),
        |c| {
            four.iter().all(|&i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        },
    )
    .await;
    for &i in &four {
        assert_eq!(c.node(i).meta.incarnation(), initial_inc, "n{i}");
        assert_eq!(
            read_all(&c, i, f_committed).await,
            b"committed-durable-1",
            "n{i} must preserve committed entry with ahead partitioned"
        );
    }

    // Heal `ahead`: joins the existing incarnation cleanly with zero split-brain.
    c.heal();
    c.eventually(
        "five serve after ahead heals",
        Duration::from_secs(15),
        |c| {
            five.iter().all(|&i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        },
    )
    .await;
    assert_eq!(c.node(ahead).meta.incarnation(), initial_inc);

    // (b) Delayed + `Unknown` (pre-#1433) `ahead`:
    //     First verify `Unknown` `ahead` is NEVER counted toward quorum (1
    //     RunningVoter `lagging` + 1 `Unknown` `ahead` + 2 returning `cut[..2]`
    //     = 3 counted < 4 fails closed), then bringing the 3rd durable returnee
    //     (`cut[2]`) reaches 4 counted and recovers with zero data loss!
    let leader2 = c.wait_leader().await;
    let rest2: Vec<u64> = five.iter().copied().filter(|&i| i != leader2).collect();
    let cut2 = [leader2, rest2[0], rest2[1]];
    let ahead2 = rest2[2];
    let lagging2 = rest2[3];
    let running2 = [ahead2, lagging2];
    wait_durable_log(&c, &five, true).await;

    c.partition(&[lagging2], &[ahead2, cut2[0], cut2[1], cut2[2]]);
    let f_committed2 = write_file(&c, ahead2, "committed-durable-2").await;
    cut_power(&mut c, &cut2, &running2, &[None, None, None]).await;
    wait_leaderless(&c, &running2).await;

    let orig_hello = c
        .node(ahead2)
        .rpc
        .register(
            service::HELLO,
            Arc::new(LegacyHelloHandler {
                info: LegacyInfo0114 {
                    version: "0.11.4".into(),
                    raft_format: nest_raft::RAFT_FORMAT,
                    phase: Phase::Running { leader: None },
                    incarnation: initial_inc.clone(),
                    accepted: None,
                    committed: false,
                    seed: None,
                    refounds: None,
                    carries_learners: true,
                },
                delay: Duration::from_millis(1500),
            }),
        )
        .unwrap();

    // Only 2 of 3 returnees: 1 RunningVoter + 1 Unknown(delayed) + 2 recovering
    // = 3 counted < 4 -> MUST fail closed (Unknown peer is never counted).
    let short = tokio::time::timeout(Duration::from_secs(3), c.restart_many(&cut2[..2])).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        short.is_err(),
        "Unknown/delayed ahead must not be counted to reach quorum 4"
    );

    // All 3 durable returnees: 1 RunningVoter (`lagging2`) + 3 RecoveringVoter
    // (`cut2`) = 4 >= 4 -> recovers cleanly AND preserves `committed-durable-2`.
    tokio::time::timeout(Duration::from_secs(15), c.restart_many(&cut2))
        .await
        .expect("4 durable voters must recover despite slow Unknown ahead");
    c.node(ahead2).rpc.register(service::HELLO, orig_hello);
    c.eventually("all five serve", Duration::from_secs(15), |c| {
        five.iter().all(|&i| {
            c.node(i).data.caught_up()
                && c.node(i).data.lease_valid()
                && c.node(i).data.session().is_some()
        })
    })
    .await;
    c.converge().await;
    for &i in &five {
        assert_eq!(c.node(i).meta.incarnation(), initial_inc, "n{i}");
        assert_eq!(read_all(&c, i, f0).await, b"base", "n{i}");
        assert_eq!(
            read_all(&c, i, f_committed).await,
            b"committed-durable-1",
            "n{i}"
        );
        assert_eq!(
            read_all(&c, i, f_committed2).await,
            b"committed-durable-2",
            "n{i}"
        );
    }
    stop_running(&mut c).await;
}

/// 7 voters, 2 off stay offline across a leader + 1 power cut, rejoin, heavy
/// writes, and snapshot + log purge: when both off voters return later they
/// catch up cleanly via snapshot with zero split-brain and intact data.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seven_voters_offline_voters_rejoin_after_log_purge_via_snapshot() {
    let mut c = ready(7).await;
    let initial_inc = c.node(1).meta.incarnation();
    let f0 = write_file(&c, 1, "day0").await;
    c.converge().await;

    let leader = c.wait_leader().await;
    let non_leaders: Vec<u64> = (1..=7).filter(|&i| i != leader).collect();
    let off = [non_leaders[0], non_leaders[1]];
    let cut = [leader, non_leaders[2]];
    let running: Vec<u64> = non_leaders[3..].to_vec();
    let five: Vec<u64> = running.iter().chain(cut.iter()).copied().collect();

    let off_applied_before = c.node(off[0]).meta.applied_index();
    for i in off {
        c.stop(i).await;
    }
    wait_durable_log(&c, &five, true).await;

    cut_power(&mut c, &cut, &running, &[None, None]).await;
    wait_leaderless(&c, &running).await;

    tokio::time::timeout(Duration::from_secs(12), c.restart_many(&cut))
        .await
        .expect("five voters recover without re-found");
    c.eventually("five serve", Duration::from_secs(15), |c| {
        five.iter().all(|&i| {
            c.node(i).data.caught_up()
                && c.node(i).data.lease_valid()
                && c.node(i).data.session().is_some()
        })
    })
    .await;

    let mut later = Vec::new();
    for n in 0..8 {
        let name = format!("day1-{n}");
        let id = write_file(&c, running[0], &name).await;
        later.push((name, id));
    }
    c.converge().await;

    // Compact and purge the Raft log past where `off` stopped so they must
    // catch up via snapshot when they return later.
    let new_leader = c.wait_leader().await;
    c.node(new_leader).meta.compact_now().await.unwrap();
    let purged = c.node(new_leader).meta.metrics().purged.unwrap().index();
    assert!(
        purged > off_applied_before,
        "leader log must be purged past offline hosts ({purged} <= {off_applied_before})"
    );

    // Offline voters return "a day later" and catch up via snapshot.
    c.restart_many(&off).await;
    c.eventually(
        "all seven serve after snapshot catch-up",
        Duration::from_secs(20),
        |c| {
            (1..=7).all(|i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        },
    )
    .await;
    c.converge().await;
    for i in 1..=7 {
        assert_eq!(c.node(i).meta.incarnation(), initial_inc, "n{i}");
        assert_eq!(read_all(&c, i, f0).await, b"day0", "n{i}");
        for (name, id) in &later {
            assert_eq!(read_all(&c, i, *id).await, name.as_bytes(), "n{i} {name}");
        }
    }
    stop_running(&mut c).await;
}

/// Review #5388 [BLOCKER] #2 regression:
/// - Layer 1 (Durable `RejoinFence`): in 3 voters `{A=1, B=2, C=3}`, `A+B`
///   accept re-found plan `P`; `A` commits `P` and is isolated while founding,
///   while `Commit(P)` to `B` is lost on the wire. Even after TTL expiry and
///   full restart of `B` with ONLY `C` reachable, `B` MUST NOT rejoin `C` in
///   the old incarnation (preventing split-brain and lost writes on a second
///   cut). When `A` becomes reachable again, `B` completes `P` cleanly.
/// - Layer 2 (`under_way` seed freshness): even on a second cut where `B` has
///   applied newer writes in incarnation `I` and restarts with ONLY isolated
///   `A` (advertising a stale committed plan `P`) reachable, `under_way`
///   rejects stale `P` and never wipes `B`'s newer committed writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn lost_commit_ttl_restart_and_second_cut_cannot_split_or_lose_writes() {
    // --- Layer 1: Lost Commit(P) + TTL/restart cannot rejoin C ---
    {
        let mut c = ready(3).await;
        let f_before = write_file(&c, 1, "before-split").await;
        c.converge().await;

        // Briefly stop C so A and B enter `durable_log == true`, then restart C
        // so both A and B would otherwise be eligible for leaderless rejoin!
        c.stop(3).await;
        wait_durable_log(&c, &[1, 2], true).await;
        c.restart(3).await;
        c.eventually("all three serving", Duration::from_secs(10), |c| {
            (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
        })
        .await;
        assert!(c.node(1).meta.is_durable_log() && c.node(2).meta.is_durable_log());

        cut_power(&mut c, &[1, 2], &[3], &[None, None]).await;
        wait_leaderless(&c, &[3]).await;

        // Isolate C from A and B while A proposes P to B and B misses Commit(P).
        c.partition(&[3], &[1, 2]);
        let cfg_a = c.node_config(1);
        let cfg_b = c.node_config(2);
        let rpc_a = Rpc::bind(RpcConfig {
            node: NodeId(1),
            cluster: cfg_a.cluster.name.clone(),
            secret: b"testkit-secret".to_vec(),
            listen: cfg_a.node.listen,
            connect_timeout: Duration::from_millis(300),
        })
        .await
        .unwrap();
        let rpc_b = Rpc::bind(RpcConfig {
            node: NodeId(2),
            cluster: cfg_b.cluster.name.clone(),
            secret: b"testkit-secret".to_vec(),
            listen: cfg_b.node.listen,
            connect_timeout: Duration::from_millis(300),
        })
        .await
        .unwrap();
        for m in &cfg_a.cluster.members {
            if m.id != NodeId(1) {
                rpc_a.set_peer(m.id, m.addr);
            }
        }
        for m in &cfg_b.cluster.members {
            if m.id != NodeId(2) {
                rpc_b.set_peer(m.id, m.addr);
            }
        }
        rpc_a.filter().block(NodeId(3));
        rpc_b.filter().block(NodeId(3));

        let (rs_a, prior_a) = RunState::begin(&cfg_a.node.state_dir, &c.boot_id(1)).unwrap();
        let (rs_b, prior_b) = RunState::begin(&cfg_b.node.state_dir, &c.boot_id(2)).unwrap();
        let rs_a = rs_a.shared();
        let rs_b = rs_b.shared();
        let local_a = Local::read(
            &cfg_a.node.state_dir,
            &rs_a.lock(),
            prior_a.dirty(),
            NodeId(1),
        )
        .unwrap();
        let local_b = Local::read(
            &cfg_b.node.state_dir,
            &rs_b.lock(),
            prior_b.dirty(),
            NodeId(2),
        )
        .unwrap();

        let hello_a = Hello::register(
            &rpc_a,
            local_a.phase(),
            local_a.incarnation.clone(),
            local_a.refounds,
            None,
            local_a.applied_log_id.map(LogPos::from_log_id),
            Some(rs_a.clone()),
        );
        let hello_b = Hello::register(
            &rpc_b,
            local_b.phase(),
            local_b.incarnation.clone(),
            local_b.refounds,
            None,
            local_b.applied_log_id.map(LogPos::from_log_id),
            Some(rs_b.clone()),
        );
        // Intercept `HelloReq::Commit` on B so B accepts Propose (persisting
        // its durable RejoinFence!) but NEVER receives Commit(P).
        let dropped = Arc::new(AtomicBool::new(false));
        let orig_b = rpc_b
            .register(
                service::HELLO,
                Arc::new(DropCommitHandler {
                    inner: Arc::new(hello_b.clone()),
                    dropped: dropped.clone(),
                }),
            )
            .unwrap();
        let _ = orig_b;

        let dec_b = tokio::spawn({
            let cfg_b = cfg_b.clone();
            let rpc_b = rpc_b.clone();
            let hello_b = hello_b.clone();
            let local_b = local_b.clone();
            async move {
                recovery::decide(
                    &cfg_b,
                    &rpc_b,
                    &hello_b,
                    &local_b,
                    None,
                    Duration::from_millis(100),
                )
                .await
            }
        });
        let outcome_a = tokio::time::timeout(
            Duration::from_secs(10),
            recovery::decide(
                &cfg_a,
                &rpc_a,
                &hello_a,
                &local_a,
                None,
                Duration::from_millis(100),
            ),
        )
        .await
        .expect("A commits plan P")
        .unwrap();
        let plan_p = match outcome_a {
            Outcome::Refound(p) => p,
            other => panic!("expected A to commit Refound, got {other:?}"),
        };
        assert!(
            dropped.load(Ordering::Acquire),
            "Commit(P) to B must have been dropped"
        );
        dec_b.abort();
        let _ = dec_b.await;

        // Persist A's committed plan just as Node::start does before founding,
        // then shut down both temporary RPCs (simulating A isolated + B restart/TTL).
        {
            let mut rs = rs_a.lock();
            if plan_p.seed == 1 {
                rs.set_seed_applied(
                    &plan_p.id,
                    local_a
                        .applied_log_id
                        .map(|l| LogPos::from_log_id(l).to_tuple()),
                )
                .unwrap();
            }
            rs.set_aside(Some(plan_p.clone())).unwrap();
        }
        assert!(
            rs_b.lock().is_rejoin_fenced(local_b.incarnation.as_deref()),
            "B must durably persist RejoinFence before acknowledging Propose(P)"
        );
        rpc_a.shutdown();
        rpc_b.shutdown();
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(rs_a);
        drop(rs_b);

        // Heal C while A stays isolated/down: B restarts with ONLY C reachable.
        // Because of the durable RejoinFence, B MUST NOT rejoin C!
        c.heal();
        let rejoin_c = tokio::time::timeout(Duration::from_secs(3), c.restart(2)).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            rejoin_c.is_err(),
            "fenced B (after lost Commit + restart) MUST NOT rejoin leaderless C"
        );
        assert!(
            c.node(3).meta.leader().is_none() && !c.node(3).data.lease_valid(),
            "C must remain leaderless while B is fenced"
        );

        // Now isolate C and bring A + B up together: B completes A's committed
        // plan P cleanly, and C later notices left_behind and joins P.
        c.partition(&[3], &[1, 2]);
        tokio::time::timeout(Duration::from_secs(15), c.restart_many(&[1, 2]))
            .await
            .expect("A and B must finish committed plan P");
        assert_eq!(
            c.node(1).meta.incarnation().as_deref(),
            Some(plan_p.id.as_str())
        );
        assert_eq!(
            c.node(2).meta.incarnation().as_deref(),
            Some(plan_p.id.as_str())
        );
        c.eventually("A and B serve", Duration::from_secs(15), |c| {
            [1, 2]
                .iter()
                .all(|&i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
        })
        .await;
        let f_new = write_file(&c, 1, "on-refounded-p").await;

        c.heal();
        let err = tokio::time::timeout(
            Duration::from_secs(15),
            c.node(3).run(std::future::pending()),
        )
        .await
        .expect("C notices re-founded plan P")
        .unwrap_err();
        assert!(err.to_string().contains("re-founded"), "{err:#}");
        c.stop(3).await;
        c.restart(3).await;
        c.eventually("all three serve on P", Duration::from_secs(15), |c| {
            (1..=3).all(|i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        })
        .await;
        c.converge().await;
        for i in 1..=3 {
            assert_eq!(
                c.node(i).meta.incarnation().as_deref(),
                Some(plan_p.id.as_str()),
                "n{i}"
            );
            assert_eq!(read_all(&c, i, f_before).await, b"before-split", "n{i}");
            assert_eq!(read_all(&c, i, f_new).await, b"on-refounded-p", "n{i}");
        }
        stop_running(&mut c).await;
    }

    // --- Layer 2: Stale committed `under_way` plan behind B's newer writes ---
    {
        let mut c = ready(3).await;
        let initial_inc = c.node(1).meta.incarnation();
        let _f0 = write_file(&c, 1, "base").await;
        c.converge().await;

        // Capture A's applied LogPos BEFORE B + C commit newer writes.
        let stale_seed_pos = LogPos::from_log_id(
            nest_raft::seed::applied_log_id_of(&c.state_dir(1).join("meta.sqlite"))
                .unwrap()
                .unwrap(),
        );

        // Isolate A while B + C commit newer writes in the same incarnation.
        c.partition(&[1], &[2, 3]);
        let _f_newer = write_file(&c, 2, "newer-on-bc").await;
        c.eventually("C applied newer-on-bc", Duration::from_secs(10), |c| {
            c.lookup(3, FileId::ROOT, "newer-on-bc").is_some()
        })
        .await;

        // Stop A and C, power-cut B so B restarts with ONLY isolated A reachable.
        c.stop(1).await;
        c.stop(3).await;
        c.power_loss(2, None).await;

        let cfg_a = c.node_config(1);
        let rpc_a = Rpc::bind(RpcConfig {
            node: NodeId(1),
            cluster: cfg_a.cluster.name.clone(),
            secret: b"testkit-secret".to_vec(),
            listen: cfg_a.node.listen,
            connect_timeout: Duration::from_millis(300),
        })
        .await
        .unwrap();
        let parent_own = initial_inc
            .as_deref()
            .unwrap_or_default()
            .split_once('-')
            .map_or(initial_inc.as_deref().unwrap_or_default(), |(o, _)| o);
        let stale_plan = Plan {
            id: format!("000000000000stale-{parent_own}"),
            coordinator: 1,
            seed: 1,
            participants: vec![1, 2],
        };
        rpc_a.register(
            service::HELLO,
            Arc::new(StaticHelloInfoHandler {
                info: Info {
                    version: env!("CARGO_PKG_VERSION").into(),
                    raft_format: nest_raft::RAFT_FORMAT,
                    phase: Phase::Recovering {
                        dirty: true,
                        disk_format: Some(nest_raft::RAFT_FORMAT),
                        applied: Some((stale_seed_pos.term, stale_seed_pos.index)),
                    },
                    incarnation: initial_inc.clone(),
                    accepted: Some(stale_plan),
                    committed: true,
                    seed: None,
                    refounds: Some(0),
                    carries_learners: true,
                    rejoin_state: RejoinState::Refounding(Some(stale_seed_pos)),
                },
            }),
        );

        // B MUST refuse A's stale committed plan via `under_way` because
        // B's applied metadata is strictly newer than `stale_seed_pos`.
        let adopt_stale = tokio::time::timeout(Duration::from_secs(3), c.restart(2)).await;
        assert!(
            adopt_stale.is_err(),
            "B with newer applied writes MUST refuse stale committed under_way plan from isolated A"
        );
        rpc_a.shutdown();

        // Confirm B's metadata was NOT wiped by A's stale seed.
        let meta_b = nest_meta::open_read(&c.state_dir(2).join("meta.sqlite")).unwrap();
        assert!(
            nest_meta::query::lookup(&meta_b, FileId::ROOT, b"newer-on-bc")
                .unwrap()
                .is_some(),
            "B's newer committed write must remain intact on disk"
        );
        stop_running(&mut c).await;
    }
}

/// Review #5388 [IMPORTANT] #2 regression:
/// - (a) A `set_aside` host whose `raft.sqlite` and `meta.sqlite` are STILL
///   intact on disk (the exact `Exit::LeftBehind` state from `node.rs:894-899`)
///   MUST NOT take the intact-voter leaderless rejoin path.
/// - (b) A host whose stale `node.toml` config lists it as a voter, while its
///   persisted `meta.sqlite` membership records it as a non-voting learner
///   (not a committed voter), MUST NOT rejoin a leaderless minority.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn set_aside_and_uncommitted_learner_cannot_rejoin_leaderless_minority() {
    // (a) `set_aside` host with intact `raft.sqlite` + `meta.sqlite` fails closed.
    {
        let mut c = ready(7).await;
        write_file(&c, 1, "before-set-aside").await;
        c.converge().await;

        let leader = c.wait_leader().await;
        let non_leaders: Vec<u64> = (1..=7).filter(|&i| i != leader).collect();
        let off = [non_leaders[0], non_leaders[1]];
        let cut = [leader, non_leaders[2]];
        let running: Vec<u64> = non_leaders[3..].to_vec();
        let five: Vec<u64> = running.iter().chain(cut.iter()).copied().collect();

        for i in off {
            c.stop(i).await;
        }
        wait_durable_log(&c, &five, true).await;
        cut_power(&mut c, &cut, &running, &[None, None]).await;
        wait_leaderless(&c, &running).await;

        // Mark `cut[0]` as `set_aside: true` WITHOUT wiping `raft.sqlite` or
        // `meta.sqlite` (matching `Exit::LeftBehind` in `sparknestd/src/node.rs`).
        let dir0 = c.state_dir(cut[0]);
        let (mut rs, _) = RunState::begin(&dir0, &c.boot_id(cut[0])).unwrap();
        rs.set_aside(None).unwrap();
        drop(rs);
        assert!(dir0.join("raft.sqlite").exists() && dir0.join("meta.sqlite").exists());

        // 3 running + 1 `set_aside` (with intact disk!) MUST fail closed.
        let res = tokio::time::timeout(Duration::from_secs(3), c.restart(cut[0])).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            res.is_err(),
            "set_aside host with intact raft.sqlite must not rejoin leaderless minority"
        );
        assert!(
            running
                .iter()
                .all(|&i| c.node(i).meta.leader().is_none() && !c.node(i).data.lease_valid()),
            "running minority must remain leaderless"
        );

        // Bringing the non-set-aside durable voter `cut[1]` up reaches 4/7 and recovers!
        tokio::time::timeout(Duration::from_secs(12), c.restart(cut[1]))
            .await
            .expect("3 running + 1 eligible durable voter = 4/7 must recover");
        let four = [running[0], running[1], running[2], cut[1]];
        c.eventually("four eligible voters serve", Duration::from_secs(15), |c| {
            four.iter().all(|&i| {
                c.node(i).data.caught_up()
                    && c.node(i).data.lease_valid()
                    && c.node(i).data.session().is_some()
            })
        })
        .await;
        stop_running(&mut c).await;
    }

    // (b) Stale config claiming `voter = true` on a committed non-voting learner
    //     MUST NOT advertise or count as a rejoin voter.
    {
        let mut c = ready(4).await;
        c.add_offgrid_at(5).await;
        c.eventually("learner 5 caught up", Duration::from_secs(10), |c| {
            c.node(5).data.caught_up() && c.node(5).data.session().is_some()
        })
        .await;
        write_file(&c, 1, "with-learner").await;
        c.converge().await;

        // Cleanly stop learner 5 (flushing its raft.sqlite), then flip its
        // local config to stale `Fabric` (`voter = true` across 5 members ->
        // need = 3), while `meta.sqlite` still records node 5 as a non-voting learner.
        c.stop(5).await;
        let meta5 = nest_meta::schema::open_existing(&c.state_dir(5).join("meta.sqlite"))
            .unwrap()
            .unwrap();
        assert!(
            !nest_raft::seed::is_committed_voter(&meta5, NodeId(5)).unwrap(),
            "node 5 must NOT be a committed voter in meta.sqlite"
        );
        drop(meta5);

        // Stop leader + one other voter so the remaining 2 voters run
        // leaderless (2/4 < 3).
        let leader = c.wait_leader().await;
        let other_voters: Vec<u64> = (1..=4).filter(|&i| i != leader).collect();
        let stop_two = [leader, other_voters[0]];
        let running_two = [other_voters[1], other_voters[2]];
        cut_power(&mut c, &stop_two, &running_two, &[None, None]).await;
        wait_leaderless(&c, &running_two).await;

        // Mark node 5 dirty with stale voter=true config: even with 2 running
        // voters + 1 self = 3 >= 3, node 5 MUST fail closed because it is not
        // a committed voter in persisted Raft membership!
        c.set_offgrid(5, false);
        c.power_loss(5, None).await;
        let res = tokio::time::timeout(Duration::from_secs(3), c.restart(5)).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            res.is_err(),
            "stale-config non-voting learner must not rejoin leaderless minority"
        );
        assert!(
            running_two
                .iter()
                .all(|&i| c.node(i).meta.leader().is_none() && !c.node(i).data.lease_valid()),
            "2/4 running voters must stay leaderless without a 3rd committed voter"
        );
        stop_running(&mut c).await;
    }
}

/// Negative safety tests: minorities (even with full mutual HELLO connectivity
/// on their real addresses), set-aside/wiped nodes, and partitioned running
/// minorities can NEVER form a second group, trigger an unsafe re-found, or
/// lose committed writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn minority_wiped_and_partitioned_nodes_cannot_split_brain() {
    // (a) 1 running + 2 recovering on real addresses (3/7 reachable): MUST NOT
    // elect a leader or re-found.
    {
        let mut c = ready(7).await;
        write_file(&c, 1, "safe-a").await;
        c.converge().await;
        let leader = c.wait_leader().await;
        let others: Vec<u64> = (1..=7).filter(|&i| i != leader).collect();

        let off = &others[..4];
        let cut = [leader, others[4]];
        let running = [others[5]];
        for &i in off {
            c.stop(i).await;
        }
        cut_power(&mut c, &cut, &running, &[None, None]).await;
        wait_leaderless(&c, &running).await;

        let res = tokio::time::timeout(Duration::from_secs(3), c.restart_many(&cut)).await;
        assert!(
            res.is_err(),
            "1 running + 2 recovering (3 of 7) on real addresses must not leave recovery or form a group"
        );
        assert!(
            c.node(running[0]).meta.leader().is_none() && !c.node(running[0]).data.lease_valid(),
            "running minority voter must not gain a leader or lease"
        );
        stop_running(&mut c).await;
    }

    // (b) 0 running + 3 recovering on real addresses (3/7 reachable): MUST NOT
    // re-found a split cluster.
    {
        let mut c = ready(7).await;
        write_file(&c, 1, "safe-b").await;
        c.converge().await;
        for i in 4..=7 {
            c.stop(i).await;
        }
        for i in 1..=3 {
            c.power_loss(i, None).await;
        }
        let res = tokio::time::timeout(Duration::from_secs(3), c.restart_many(&[1, 2, 3])).await;
        assert!(
            res.is_err(),
            "3 recovering voters alone (3 of 7) on real addresses must not re-found"
        );
        stop_running(&mut c).await;
    }

    // (c) 3 running leaderless + 1 set-aside/wiped empty node (4 up, only 3
    // intact): the wiped node MUST NOT take the intact-voter rejoin path.
    {
        let mut c = ready(7).await;
        write_file(&c, 1, "safe-c").await;
        c.converge().await;
        let leader = c.wait_leader().await;
        let others: Vec<u64> = (1..=7).filter(|&i| i != leader).collect();
        let off = &others[..3];
        let running = [others[3], others[4], others[5]];
        for &i in off {
            c.stop(i).await;
        }
        cut_power(&mut c, &[leader], &running, &[None]).await;
        wait_leaderless(&c, &running).await;

        let dir = c.state_dir(leader);
        let _ = nest_raft::seed::discard(&dir, "test-wipe").unwrap();
        let marker = serde_json::json!({
            "boot_id": "recovery pending",
            "clean": false,
            "recovery": { "set_aside": true, "plan": null, "raft_sound": null }
        });
        std::fs::write(dir.join("run.json"), marker.to_string()).unwrap();

        let wiped_start =
            tokio::time::timeout(Duration::from_secs(3), c.start_detached(leader)).await;
        assert!(
            wiped_start.is_err(),
            "a set-aside/wiped node with no intact Raft state must not rejoin a leaderless minority"
        );
        assert!(
            running
                .iter()
                .all(|&i| c.node(i).meta.leader().is_none() && !c.node(i).data.lease_valid()),
            "running minority must remain leaderless"
        );
        stop_running(&mut c).await;
    }

    // (d) Partitioned 3 running voters vs 4 power-cut voters: the 4 re-found a
    // new incarnation while the 3 cannot elect or commit; on heal, the 3 notice
    // they were left behind and cleanly join the new incarnation with zero
    // split-brain and zero lost writes.
    {
        let mut c = ready(7).await;
        let initial_inc = c.node(1).meta.incarnation();
        let f_pre = write_file(&c, 1, "pre-split").await;
        c.converge().await;

        let part_a = [1, 2, 3];
        let part_b = [4, 5, 6, 7];
        c.partition(&part_a, &part_b);
        for &i in &part_b {
            c.power_loss(i, None).await;
        }
        tokio::time::timeout(Duration::from_secs(20), c.restart_many(&part_b))
            .await
            .expect("4 partitioned recovering voters must re-found cleanly");

        let new_inc = c.node(4).meta.incarnation();
        assert_ne!(new_inc, initial_inc, "4 recovering voters must re-found");
        c.eventually(
            "new incarnation serves on part_b",
            Duration::from_secs(15),
            |c| {
                part_b.iter().all(|&i| {
                    c.node(i).data.caught_up()
                        && c.node(i).data.lease_valid()
                        && c.node(i).data.session().is_some()
                })
            },
        )
        .await;
        let f_new = write_file(&c, 4, "on-refounded").await;
        c.converge().await;

        // Meanwhile `part_a` (3 of 7 in the old incarnation) has no quorum,
        // no valid lease, and refuses metadata writes.
        c.eventually("part_a leases expired", Duration::from_secs(10), |c| {
            part_a.iter().all(|&i| !c.node(i).data.lease_valid())
        })
        .await;
        let stale_write = c
            .node(1)
            .meta
            .propose(nest_meta::Command::SetSetting {
                name: Setting::SmallFileMib.name().into(),
                value: Some(123),
            })
            .await;
        assert!(
            stale_write.is_err(),
            "partitioned minority must not commit writes: {stale_write:?}"
        );

        // Heal partition: `part_a` detects the re-founded cluster, ends, and
        // rejoins the new incarnation cleanly on restart.
        c.heal();
        for &i in &part_a {
            let err = tokio::time::timeout(
                Duration::from_secs(15),
                c.node(i).run(std::future::pending()),
            )
            .await
            .expect("old minority notices re-found")
            .unwrap_err();
            assert!(err.to_string().contains("re-founded"), "{err:#}");
            c.stop(i).await;
        }
        c.restart_many(&part_a).await;
        c.eventually(
            "all seven serve on new incarnation",
            Duration::from_secs(20),
            |c| {
                (1..=7).all(|i| {
                    c.node(i).data.caught_up()
                        && c.node(i).data.lease_valid()
                        && c.node(i).data.session().is_some()
                })
            },
        )
        .await;
        c.converge().await;
        for i in 1..=7 {
            assert_eq!(c.node(i).meta.incarnation(), new_inc, "n{i}");
            assert_eq!(read_all(&c, i, f_pre).await, b"pre-split", "n{i}");
            assert_eq!(read_all(&c, i, f_new).await, b"on-refounded", "n{i}");
        }
        stop_running(&mut c).await;
    }
}

/// Review #5394 [BLOCKER] #1 regression:
/// When voter `flush_on_shutdown()` fails on orderly shutdown, `Node::shutdown`
/// MUST NOT write `end_clean()`; it must retain a dirty recovery marker so the
/// next start (even on the same kernel boot or after a reboot) treats the node
/// as dirty (`Prior::HostCrashed`).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn voter_shutdown_sync_failure_retains_dirty_marker() {
    let mut c = ready(3).await;
    write_file(&c, 1, "before-bad-shutdown").await;
    c.converge().await;

    let leader = c.wait_leader().await;
    let follower = (1..=3).find(|&i| i != leader).unwrap();
    let dir = c.state_dir(follower);
    let boot = c.boot_id(follower);

    let hook = nest_raft::storage_hook::HookGuard::register(&dir);
    hook.set_shutdown_sync_fail(true);
    c.stop(follower).await;
    drop(hook);

    // run.json MUST NOT record clean: true.
    let raw: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("run.json")).unwrap()).unwrap();
    assert_eq!(
        raw["clean"].as_bool(),
        Some(false),
        "failed voter shutdown flush must never record clean: true ({raw})"
    );
    assert!(
        !raw["recovery"].is_null(),
        "failed voter shutdown flush must retain pending recovery marker ({raw})"
    );

    // Both same-boot and reboot starts classify this host as dirty (`HostCrashed`).
    let (_, prior_same_boot) = RunState::begin(&dir, &boot).unwrap();
    assert!(
        prior_same_boot.dirty(),
        "same-boot restart after failed shutdown sync must be dirty, got {prior_same_boot:?}"
    );
    let (_, prior_reboot) = RunState::begin(&dir, "next-boot").unwrap();
    assert!(
        prior_reboot.dirty(),
        "reboot after failed shutdown sync must be dirty, got {prior_reboot:?}"
    );
    stop_running(&mut c).await;
}

/// Review #5394 [BLOCKER] #2 regression:
/// A dirty relaxed-mode returnee with a pending repair floor (`repair_pending`
/// + `repair_floor` persisted under `synchronous=FULL`) must:
/// 1. Refuse `RaftReq::DurableLog(true)` certification while repair is pending
///    (`is_durable_log()` and `is_durable_log_on_disk()` stay `false`), and
///    advertise `voter_frontier() == None` (`Ineligible`).
/// 2. Across a second crash BEFORE catch-up completes, reload persisted
///    `repair_pending == true` and `repair_floor == Some(F)` on restart, fail
///    closed on leaderless rejoin, and continue enforcing `vote_floor >= F`
///    (rejecting votes below `F`) until it actually catches up and
///    `finish_dirty_repair()` fsyncs the WAL!
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn pending_repair_floor_persists_across_durable_log_rpc_and_second_crash() {
    let mut c = ready(7).await;
    let f0 = write_file(&c, 1, "base").await;
    c.converge().await;

    // Save relaxed (`durable_log == false`) snapshots for all 7 hosts.
    let mut saved = BTreeMap::new();
    for i in 1..=7 {
        c.stop(i).await;
        saved.insert(i, c.save_disk(i));
    }
    let off = [6, 7];
    let five = [1, 2, 3, 4, 5];
    c.restart_many(&five).await;
    c.eventually("five serving", Duration::from_secs(15), |c| {
        five.iter()
            .all(|&i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;

    let leader = c.wait_leader().await;
    let rest: Vec<u64> = five.iter().copied().filter(|&i| i != leader).collect();
    let victim = rest[0];
    // Commit newer entries on the remaining 4 voters while `victim` is down
    // with its rolled-back relaxed disk.
    c.power_loss(victim, Some(&saved[&victim])).await;
    let f_new = write_file(&c, leader, "after-victim-rollback").await;
    c.converge().await;
    let target_floor = c
        .node(leader)
        .meta
        .voter_frontier()
        .expect("leader frontier");

    // Start `victim`'s `MetaNode` in dirty-repair mode (`repair_pending = true`,
    // `vote_floor = Some(target_floor)`) while isolated from all peers so it
    // CANNOT catch up yet.
    let cfg_v = c.node_config(victim);
    let rpc_v = Rpc::bind(RpcConfig {
        node: NodeId(victim),
        cluster: cfg_v.cluster.name.clone(),
        secret: b"testkit-secret".to_vec(),
        listen: cfg_v.node.listen,
        connect_timeout: Duration::from_millis(300),
    })
    .await
    .unwrap();
    for i in 1..=7 {
        if i != victim {
            rpc_v.filter().block(NodeId(i));
        }
    }
    let mut mc = nest_raft::MetaNodeConfig::new(
        NodeId(victim),
        cfg_v.node.state_dir.clone(),
        cfg_v.cluster.name.clone(),
    );
    mc.vote_floor = Some(target_floor);
    mc.repair_pending = true;
    let meta_v =
        nest_raft::MetaNode::start(mc, rpc_v.clone(), Arc::new(|_: &nest_raft::SmEvent| {}))
            .await
            .unwrap();

    // While repair is pending:
    // - `is_repair_pending()` is true, `vote_floor()` == Some(target_floor),
    //   `voter_frontier()` is None (never counted as a certified RunningVoter).
    // - `set_durable_log(true)` (same path as `RaftReq::DurableLog(true)`)
    //   MUST refuse to certify `durable_log = true` on disk!
    assert!(meta_v.is_repair_pending());
    assert_eq!(meta_v.vote_floor(), Some(target_floor));
    assert_eq!(meta_v.voter_frontier(), None);
    assert!(
        meta_v.set_durable_log(true).await.is_err(),
        "DurableLog(true) must not certify an incomplete repairing WAL"
    );
    assert!(!meta_v.is_durable_log());
    assert!(
        !nest_raft::log_store::LogStore::is_durable_log_on_disk(
            &cfg_v.node.state_dir.join("raft.sqlite")
        )
        .unwrap(),
        "raft.sqlite on disk must NOT report durable_log == true while repair is pending"
    );
    // `finish_dirty_repair()` must also fail closed while behind `target_floor`.
    assert!(meta_v.finish_dirty_repair().await.is_err());

    // Simulate a second crash BEFORE catch-up completes.
    meta_v.shutdown().await;
    rpc_v.shutdown();
    tokio::time::sleep(Duration::from_millis(100)).await;
    c.power_loss(victim, None).await;

    // Inspect disk after the second crash: persisted repair state MUST survive!
    let raft_path = cfg_v.node.state_dir.join("raft.sqlite");
    assert!(
        !nest_raft::log_store::LogStore::is_durable_log_on_disk(&raft_path).unwrap(),
        "second crash before repair completes must NOT see durable_log == true"
    );
    assert_eq!(
        nest_raft::log_store::LogStore::repair_state_on_disk(&raft_path).unwrap(),
        (true, Some(target_floor)),
        "persisted repair_pending and repair_floor must survive second crash"
    );

    // Even if `victim` starts a fresh `MetaNode` with `vote_floor = None,
    // repair_pending = false`, `MetaNode::start` reloads the persisted floor!
    let rpc_v2 = Rpc::bind(RpcConfig {
        node: NodeId(victim),
        cluster: cfg_v.cluster.name.clone(),
        secret: b"testkit-secret".to_vec(),
        listen: cfg_v.node.listen,
        connect_timeout: Duration::from_millis(300),
    })
    .await
    .unwrap();
    for i in 1..=7 {
        if i != victim {
            rpc_v2.filter().block(NodeId(i));
        }
    }
    let mc2 = nest_raft::MetaNodeConfig::new(
        NodeId(victim),
        cfg_v.node.state_dir.clone(),
        cfg_v.cluster.name.clone(),
    );
    let meta_v2 =
        nest_raft::MetaNode::start(mc2, rpc_v2.clone(), Arc::new(|_: &nest_raft::SmEvent| {}))
            .await
            .unwrap();
    assert!(meta_v2.is_repair_pending());
    assert_eq!(meta_v2.vote_floor(), Some(target_floor));
    assert!(!meta_v2.is_durable_log());
    meta_v2.shutdown().await;
    rpc_v2.shutdown();
    tokio::time::sleep(Duration::from_millis(100)).await;
    c.power_loss(victim, None).await;

    // Now restart `victim` normally against the live 4-voter cluster: it catches
    // up, completes `finish_dirty_repair()`, clears `repair_pending`/`repair_floor`,
    // and receives `durable_log = true` from the leader (since `off` are still off)!
    tokio::time::timeout(Duration::from_secs(15), c.restart(victim))
        .await
        .expect("victim completes repair and rejoins live cluster");
    c.eventually(
        "victim caught up and durable",
        Duration::from_secs(15),
        |c| {
            c.node(victim).data.caught_up()
                && c.node(victim).data.lease_valid()
                && !c.node(victim).meta.is_repair_pending()
                && c.node(victim).meta.is_durable_log()
        },
    )
    .await;
    assert_eq!(
        nest_raft::log_store::LogStore::repair_state_on_disk(&raft_path).unwrap(),
        (false, None)
    );
    assert!(nest_raft::log_store::LogStore::is_durable_log_on_disk(&raft_path).unwrap());
    assert_eq!(read_all(&c, victim, f0).await, b"base");
    assert_eq!(read_all(&c, victim, f_new).await, b"after-victim-rollback");
    let _ = off;
    stop_running(&mut c).await;
}

/// Review #5394 [IMPORTANT] #1 regression:
/// Across successive re-founds (`I0 -> I1 -> I2`), `I0` advances to a high log
/// index `N_0` before re-founding to `I1` (so `I1`'s `meta.sqlite` stores
/// `refound_seed_applied = (I1, N_0)`). `I1` then runs at a LOWER index `N_1 <
/// N_0`. When `A` is isolated at `N_1` while `B + C` advance `I1` to `N_1'`
/// (with `N_1 < N_1' < N_0`), a stale re-found plan `P2` built from `A` MUST
/// advertise `I1`'s actual `N_1` (NOT `I0`'s stale `N_0`), so `B` refuses `P2`
/// via `under_way()` instead of falsely accepting `N_1' < N_0`! And a real
/// `I1 -> I2` re-found records `I1`'s applied position as `I2`'s seed frontier.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn successive_refounds_advertise_current_incarnation_applied_not_stale_parent_seed() {
    let mut c = ready(3).await;
    // Advance I0 to a high log index N_0 (> 25).
    for k in 0..20 {
        write_file(&c, 1, &format!("i0-file-{k}")).await;
    }
    c.converge().await;
    // Outage #1: full re-found I0 -> I1. Partition before cutting so
    // sequential power_loss calls cannot hand off leadership between hosts.
    c.partition(&[1], &[2, 3]);
    c.partition(&[2], &[3]);
    for i in 1..=3 {
        c.power_loss(i, None).await;
    }
    let n0 = (1..=3)
        .filter_map(|i| {
            nest_raft::seed::applied_log_id_of(&c.state_dir(i).join("meta.sqlite")).unwrap()
        })
        .max()
        .unwrap();
    assert!(n0.index() >= 25, "expected high I0 index, got {n0}");
    c.heal();
    tokio::time::timeout(Duration::from_secs(20), c.restart_many(&[1, 2, 3]))
        .await
        .expect("I0 -> I1 re-found succeeds");
    c.eventually("I1 serving", Duration::from_secs(15), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    let inc1 = c.node(1).meta.incarnation().expect("I1 incarnation");
    let f_i1_base = write_file(&c, 1, "i1-base").await;
    c.converge().await;

    // Confirm I1's meta.sqlite carries I0's high `n0` as `seed_applied_of`,
    // while I1's own `applied_log_id` (`n1`) is strictly LOWER than `n0`!
    let n1 = nest_raft::seed::applied_log_id_of(&c.state_dir(1).join("meta.sqlite"))
        .unwrap()
        .unwrap();
    {
        let conn = nest_meta::open_read(&c.state_dir(1).join("meta.sqlite")).unwrap();
        assert_eq!(nest_raft::seed::seed_applied_of(&conn).unwrap(), Some(n0));
    }
    assert!(
        n1.index() < n0.index(),
        "I1 applied index ({n1}) must be strictly below I0 seed index ({n0})"
    );

    // Isolate A (1) at `n1`, while B (2) + C (3) advance I1 to `n1_newer`
    // (still with index < n0.index()!).
    c.partition(&[1], &[2, 3]);
    let f_i1_newer = write_file(&c, 2, "i1-newer-on-bc").await;
    c.eventually("C applied i1-newer-on-bc", Duration::from_secs(10), |c| {
        c.lookup(3, FileId::ROOT, "i1-newer-on-bc").is_some()
    })
    .await;
    // Power-cut all 3 hosts (isolating 2 from 3 first so no extra handoff
    // entry lands between stops) and check what `Local::read` + `Hello` on A
    // actually advertise when A commits a stale plan P2 out of I1: MUST be
    // `n1`, NOT `n0`!
    c.partition(&[2], &[3]);
    c.power_loss(1, None).await;
    c.power_loss(2, None).await;
    c.power_loss(3, None).await;
    c.heal();
    let n1_newer = [2, 3]
        .into_iter()
        .filter_map(|i| {
            nest_raft::seed::applied_log_id_of(&c.state_dir(i).join("meta.sqlite")).unwrap()
        })
        .max()
        .unwrap();
    assert!(n1_newer > n1 && n1_newer.index() < n0.index());

    let cfg_a = c.node_config(1);
    let (rs_a, prior_a) = RunState::begin(&cfg_a.node.state_dir, &c.boot_id(1)).unwrap();
    let local_a = Local::read(&cfg_a.node.state_dir, &rs_a, prior_a.dirty(), NodeId(1)).unwrap();
    assert_eq!(local_a.incarnation.as_deref(), Some(inc1.as_str()));
    assert_eq!(local_a.applied_log_id, Some(n1));
    assert_eq!(
        local_a.plan_seed_applied, None,
        "booting in I1 with no active plan must NOT inherit I0's seed_applied"
    );

    // Have A advertise a real committed P2 using `Hello::register` with
    // `local_a.applied_log_id` + `local_a.plan_seed_applied` (exact `Node::start`
    // wiring) and verify B (at `n1_newer < n0`) refuses stale P2!
    let rpc_a = Rpc::bind(RpcConfig {
        node: NodeId(1),
        cluster: cfg_a.cluster.name.clone(),
        secret: b"testkit-secret".to_vec(),
        listen: cfg_a.node.listen,
        connect_timeout: Duration::from_millis(300),
    })
    .await
    .unwrap();
    let parent_own = inc1.split_once('-').map_or(inc1.as_str(), |(o, _)| o);
    let p2_stale = Plan {
        id: format!("00000000000000p2-{parent_own}"),
        coordinator: 1,
        seed: 1,
        participants: vec![1, 2],
    };
    let rs_a = rs_a.shared();
    let _hello_a = Hello::register(
        &rpc_a,
        local_a.phase(),
        local_a.incarnation.clone(),
        local_a.refounds,
        Some((&p2_stale, local_a.applied_log_id.map(LogPos::from_log_id))),
        local_a.applied_log_id.map(LogPos::from_log_id),
        Some(rs_a),
    );
    let adopt = tokio::time::timeout(Duration::from_secs(3), c.restart(2)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        adopt.is_err(),
        "B at n1_newer ({n1_newer}) must refuse stale P2 seeded from A at n1 ({n1}), even though n1_newer < n0 ({n0})"
    );
    rpc_a.shutdown();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Now perform a genuine second re-found `I1 -> I2` across all 3 hosts:
    // B/C win seed selection (at `n1_newer`), both `i1-base` and
    // `i1-newer-on-bc` survive, and `I2`'s `seed_applied_of` records `I1`'s
    // `n1_newer` (NOT `I0`'s `n0`)!
    tokio::time::timeout(Duration::from_secs(20), c.restart_many(&[1, 2, 3]))
        .await
        .expect("I1 -> I2 re-found succeeds");
    c.eventually("I2 serving", Duration::from_secs(15), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    c.converge().await;
    let inc2 = c.node(1).meta.incarnation().expect("I2 incarnation");
    assert_ne!(inc2, inc1);
    for i in 1..=3 {
        assert_eq!(c.node(i).meta.incarnation().as_deref(), Some(inc2.as_str()));
        assert_eq!(read_all(&c, i, f_i1_base).await, b"i1-base", "n{i}");
        assert_eq!(read_all(&c, i, f_i1_newer).await, b"i1-newer-on-bc", "n{i}");
        let conn = nest_meta::open_read(&c.state_dir(i).join("meta.sqlite")).unwrap();
        assert_eq!(
            nest_raft::seed::seed_applied_of(&conn).unwrap(),
            Some(n1_newer),
            "n{i}: I2 seed_applied_of must record I1's applied position {n1_newer}, not I0's {n0}"
        );
    }
    stop_running(&mut c).await;
}

/// Verify end-to-end `#1433` + `#1680` + `#1626` shutdown & reopen interaction:
/// 1. Orderly shutdown of a degraded-cluster voter (`durable_log = true`) under
///    a 3600 s checkpoint interval truncates BOTH `meta.sqlite-wal` and
///    `raft.sqlite-wal` to 0 bytes (`#1680`), records `clean: true`, preserves
///    `durable_log = true` on disk, and still rejoins a leaderless running
///    group without re-founding (`#1433`).
/// 2. A stale `-shm` left beside an unowned `raft.sqlite` is recovered cleanly
///    through `open_existing` by `LogStore::last_log_id`,
///    `is_durable_log_on_disk`, `repair_state_on_disk`, and `saved_vote` even
///    before `LogStore::probe` runs (`#1680` + `#1433`).
/// 3. Fatal storage checkpoint error (`Exit::Fatal` -> `shutdown_inner(false)`)
///    skips `end_clean()` and persists a dirty recovery marker (`mark_dirty`)
///    so BOTH same-boot and reboot restarts classify as `Prior::HostCrashed`
///    (dirty) (`#1433` Review #5394 + `#1626` + `#1680`).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn shutdown_1680_wal_truncate_fatal_dirty_marker_and_stale_shm_rejoin() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(5, tuning).await;
    c.eventually("5 voters serving", Duration::from_secs(15), |c| {
        (1..=5).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;

    let inc0 = c.node(1).meta.incarnation();

    // 1. Stop voter 5 so adaptive durable_log engages on {1..4}.
    c.stop(5).await;
    c.eventually(
        "durable_log engaged on 4 online voters",
        Duration::from_secs(10),
        |c| (1..=4).all(|i| c.node(i).meta.is_durable_log()),
    )
    .await;

    let leader = c.wait_leader().await;
    // Pick a follower voter with non-empty uncheckpointed WALs under 3600 s interval.
    let follower = (1..=4).find(|&i| i != leader).unwrap();
    let f0 = write_file(&c, follower, "base-1680").await;
    let f1 = write_file(&c, follower, "degraded-1680").await;
    c.converge().await;

    let fdir = c.state_dir(follower);
    assert!(
        std::fs::metadata(fdir.join("meta.sqlite-wal")).map_or(0, |m| m.len()) > 0,
        "expected uncheckpointed meta.sqlite-wal before shutdown"
    );
    assert!(
        std::fs::metadata(fdir.join("raft.sqlite-wal")).map_or(0, |m| m.len()) > 0,
        "expected uncheckpointed raft.sqlite-wal before shutdown"
    );

    // Snapshot follower's uncheckpointed raft.sqlite + raft.sqlite-wal into an
    // unowned temp dir BEFORE orderly shutdown truncates them, then plant a
    // stale `-shm` next to it (mirroring an unowned post-power-loss DB).
    let unowned = tempfile::tempdir().unwrap();
    let unowned_raft = unowned.path().join("raft.sqlite");
    let unowned_wal = unowned.path().join("raft.sqlite-wal");
    let unowned_shm = unowned.path().join("raft.sqlite-shm");
    let shm_watch = unowned.path().join("raft.sqlite-shm.watch");
    std::fs::copy(fdir.join("raft.sqlite"), &unowned_raft).unwrap();
    std::fs::copy(fdir.join("raft.sqlite-wal"), &unowned_wal).unwrap();
    let stale_bytes = vec![0xA5u8; 32_768];
    std::fs::write(&unowned_shm, &stale_bytes).unwrap();
    std::fs::hard_link(&unowned_shm, &shm_watch).unwrap();
    let stale_shm_ino = {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(&unowned_shm).unwrap().ino()
    };

    // Orderly stop must truncate BOTH WALs to 0 bytes (#1680), record clean: true,
    // and preserve durable_log = true on disk (#1433).
    c.stop(follower).await;
    assert_eq!(
        std::fs::metadata(fdir.join("meta.sqlite-wal")).map_or(0, |m| m.len()),
        0,
        "orderly voter shutdown must truncate meta.sqlite-wal (#1680)"
    );
    assert_eq!(
        std::fs::metadata(fdir.join("raft.sqlite-wal")).map_or(0, |m| m.len()),
        0,
        "orderly voter shutdown must truncate raft.sqlite-wal (#1680)"
    );
    let raw_clean: serde_json::Value =
        serde_json::from_slice(&std::fs::read(fdir.join("run.json")).unwrap()).unwrap();
    assert_eq!(raw_clean["clean"].as_bool(), Some(true), "{raw_clean}");
    assert!(
        nest_raft::log_store::LogStore::is_durable_log_on_disk(&fdir.join("raft.sqlite")).unwrap(),
        "durable_log = true must survive orderly shutdown WAL truncation"
    );

    // 2. Verify #1433's static helpers recover an unowned raft.sqlite with an
    //    uncheckpointed WAL + stale `-shm` cleanly via open_existing (#1680)
    //    even before LogStore::probe runs.
    assert!(
        nest_raft::log_store::LogStore::is_durable_log_on_disk(&unowned_raft).unwrap(),
        "is_durable_log_on_disk must recover stale -shm and see durable_log = true from WAL"
    );
    assert!(
        nest_raft::log_store::LogStore::last_log_id(&unowned_raft)
            .unwrap()
            .is_some()
    );
    assert_eq!(
        nest_raft::log_store::LogStore::repair_state_on_disk(&unowned_raft).unwrap(),
        (false, None)
    );
    assert!(
        nest_raft::log_store::LogStore::saved_vote(&unowned_raft)
            .unwrap()
            .is_some()
    );
    assert_eq!(
        std::fs::read(&shm_watch).unwrap(),
        stale_bytes,
        "open_existing must bypass stale -shm via WAL_HEAPMEMORY_MODE without mutating its inode"
    );
    assert_eq!(
        std::fs::metadata(&unowned_wal).map_or(0, |m| m.len()),
        0,
        "open_existing exclusive recovery must checkpoint unowned raft.sqlite-wal"
    );
    if let Ok(meta) = std::fs::metadata(&unowned_shm) {
        use std::os::unix::fs::MetadataExt;
        assert_ne!(
            meta.ino(),
            stale_shm_ino,
            "open_existing exclusive recovery must unlink the stale raft.sqlite-shm inode"
        );
    }

    // Cut power to the leader (no handoff) so the 2 remaining running voters
    // lose quorum and enter leaderless Running, then restart `follower` to
    // prove it still rejoins the leaderless running group cleanly (#1433).
    let remaining: Vec<u64> = (1..=4).filter(|&i| i != leader && i != follower).collect();
    cut_power(&mut c, &[leader], &remaining, &[None]).await;
    wait_leaderless(&c, &remaining).await;
    c.restart(follower).await;
    c.wait_leader().await;
    c.converge().await;
    assert_eq!(
        c.node(follower).meta.incarnation(),
        inc0,
        "rejoined voter must preserve incarnation without re-founding"
    );
    assert_eq!(read_all(&c, follower, f0).await, b"base-1680");
    assert_eq!(read_all(&c, follower, f1).await, b"degraded-1680");

    // 3. Fatal storage checkpoint error (Exit::Fatal -> shutdown_inner(false))
    //    must retain a dirty recovery marker (RunState::mark_dirty) so BOTH
    //    same-boot and reboot restarts classify as dirty (Prior::HostCrashed).
    c.restart(leader).await;
    c.restart(5).await;
    c.eventually("all 5 serving", Duration::from_secs(15), |c| {
        (1..=5).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    let cur_leader = c.wait_leader().await;
    let doomed = (1..=5).find(|&i| i != cur_leader).unwrap();
    let doomed_dir = c.state_dir(doomed);
    let doomed_boot = c.boot_id(doomed);
    c.node(doomed)
        .meta
        .set_checkpoint_min_fatal_duration(Duration::from_millis(100));
    let fatal_hook = nest_raft::storage_hook::HookGuard::register(&doomed_dir);
    fatal_hook.set_checkpoint_fail(true);
    // Lower checkpoint interval to 1 s via cluster setting so checkpointer triggers quickly.
    c.node(cur_leader)
        .meta
        .propose(nest_meta::Command::SetSetting {
            name: "wal-checkpoint-secs".into(),
            value: Some(1),
        })
        .await
        .unwrap();
    // Drive writes until doomed's checkpointer trips fatal_error().
    let mut seq = 0u64;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while c.node(doomed).meta.fatal_error().is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "doomed voter did not hit fatal checkpoint error in time"
        );
        seq += 1;
        c.node(cur_leader)
            .meta
            .propose(nest_meta::Command::SetSetting {
                name: format!("fatal-trigger-{seq}"),
                value: Some(seq),
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Drive Node::run's Exit::Fatal -> shutdown_inner(false) path.
    let fatal_res = tokio::time::timeout(
        Duration::from_secs(10),
        c.node(doomed).run(std::future::pending()),
    )
    .await
    .expect("Node::run must exit on fatal storage error");
    assert!(fatal_res.is_err(), "expected Exit::Fatal error");
    drop(fatal_hook);

    let raw_fatal: serde_json::Value =
        serde_json::from_slice(&std::fs::read(doomed_dir.join("run.json")).unwrap()).unwrap();
    assert_eq!(
        raw_fatal["clean"].as_bool(),
        Some(false),
        "Exit::Fatal must never record clean: true ({raw_fatal})"
    );
    assert!(
        !raw_fatal["recovery"].is_null(),
        "Exit::Fatal must persist dirty recovery marker ({raw_fatal})"
    );
    let (_, prior_same) = RunState::begin(&doomed_dir, &doomed_boot).unwrap();
    assert!(
        prior_same.dirty(),
        "same-boot restart after Exit::Fatal must be dirty, got {prior_same:?}"
    );
    let (_, prior_reboot) = RunState::begin(&doomed_dir, "next-boot").unwrap();
    assert!(
        prior_reboot.dirty(),
        "reboot after Exit::Fatal must be dirty, got {prior_reboot:?}"
    );

    // Stop the remaining live nodes cleanly (doomed already shut down inside Node::run).
    for i in c.running() {
        if i != doomed {
            c.stop(i).await;
        }
    }
}
