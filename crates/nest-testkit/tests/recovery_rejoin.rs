//! Partial power-loss recovery when intact voters return to a leaderless
//! running minority of their own incarnation (#1433, ADR-123).

use nest_data::vfs::oflags;
use nest_testkit::TestCluster;
use nest_types::*;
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

/// Exact #1433 repro: 7 voters, 2 off, leader + 1 other lose power long enough
/// that the 3 running survivors lose leadership and read leases (`leader: None`).
/// Covers both an immediate and a delayed outage, verifies recovery fsck still
/// runs on dirty returnees, and verifies both off voters rejoin cleanly later.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seven_voters_leader_and_one_other_power_loss_rejoins_without_refound() {
    let mut c = ready(7).await;
    let initial_inc = c.node(1).meta.incarnation();
    let f_before = write_file(&c, 1, "before-cut").await;
    c.converge().await;

    for (round, delay) in [Duration::ZERO, Duration::from_secs(1)]
        .into_iter()
        .enumerate()
    {
        let leader = c.wait_leader().await;
        let non_leaders: Vec<u64> = (1..=7).filter(|&i| i != leader).collect();
        let off = [non_leaders[0], non_leaders[1]];
        let cut = [leader, non_leaders[2]];
        let running: Vec<u64> = non_leaders[3..].to_vec();
        assert_eq!(running.len(), 3);

        for i in off {
            c.stop(i).await;
        }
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

        let five: Vec<u64> = running.iter().chain(cut.iter()).copied().collect();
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

    for i in off {
        c.stop(i).await;
    }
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

    let five: Vec<u64> = running.iter().chain(cut.iter()).copied().collect();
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

        for i in off {
            c.stop(i).await;
        }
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

        for i in off {
            c.stop(i).await;
        }
        let f3 = write_file(&c, leader, "while-five-simultaneous").await;
        c.converge().await;

        cut_power(&mut c, &cut, &running, &[None, None, None]).await;
        wait_leaderless(&c, &running).await;

        tokio::time::timeout(Duration::from_secs(12), c.restart_many(&cut))
            .await
            .expect("5 of 7 voters (2 running + 3 returning) must recover promptly");

        let five = [running[0], running[1], cut[0], cut[1], cut[2]];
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

/// Worst-case relaxed-durability rollback (ADR-026 + #1433): 7 voters, 2 off.
/// A committed entry lands on 4 voters (`ahead` + 3 hosts that lose power)
/// while the other running voter (`lagging`) has not yet received it. All 3
/// power-cut hosts roll back their WAL to before that commit, leaving 4 of 5
/// up voters behind `ahead`. `vote_floor` guarantees `ahead` wins the election
/// so the committed entry is never overwritten or diverged.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seven_voters_three_lost_hosts_with_wal_rollback_preserves_committed_entries() {
    let mut c = ready(7).await;
    let initial_inc = c.node(1).meta.incarnation();
    let f0 = write_file(&c, 1, "base").await;
    c.converge().await;

    let initial_leader = c.wait_leader().await;
    let non_leaders: Vec<u64> = (1..=7).filter(|&i| i != initial_leader).collect();
    let off = [non_leaders[0], non_leaders[1]];
    let five: Vec<u64> = (1..=7).filter(|i| !off.contains(i)).collect();
    assert_eq!(five.len(), 5);

    for i in off {
        c.stop(i).await;
    }
    c.converge().await;

    // Save durable disk snapshots for all five up hosts cleanly, then restart
    // them and pick `cut` around the *actual* current leader so the leader is
    // guaranteed to be among the 3 power-cut hosts.
    let mut saved = std::collections::BTreeMap::new();
    for &i in &five {
        c.stop(i).await;
        saved.insert(i, c.save_disk(i));
    }
    c.restart_many(&five).await;
    c.eventually("five serving", Duration::from_secs(15), |c| {
        five.iter()
            .all(|&i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;

    let leader = c.wait_leader().await;
    assert!(five.contains(&leader));
    let five_non_leaders: Vec<u64> = five.iter().copied().filter(|&i| i != leader).collect();
    let cut = [leader, five_non_leaders[0], five_non_leaders[1]];
    let ahead = five_non_leaders[2];
    let lagging = five_non_leaders[3];
    let running = [ahead, lagging];

    // Hold `lagging` back while committing a new file on the other 4 voters
    // (`ahead` + the 3 doomed hosts).
    c.partition(&[lagging], &[ahead, cut[0], cut[1], cut[2]]);
    let f_committed = write_file(&c, ahead, "committed-before-cut").await;
    assert!(
        c.lookup(ahead, FileId::ROOT, "committed-before-cut")
            .is_some()
    );
    assert!(
        c.lookup(lagging, FileId::ROOT, "committed-before-cut")
            .is_none(),
        "lagging must not have the entry before the power cut"
    );

    // Cut power to all 3 doomed hosts and roll ALL 3 disks back to before
    // `committed-before-cut`!
    let durable: Vec<Option<&std::path::Path>> =
        cut.iter().map(|i| Some(saved[i].as_path())).collect();
    cut_power(&mut c, &cut, &running, &durable).await;
    wait_leaderless(&c, &running).await;
    assert!(
        c.lookup(lagging, FileId::ROOT, "committed-before-cut")
            .is_none()
    );

    // Restart all 3 rolled-back hosts. 4 of 5 voters (`lagging` + 3 rolled
    // back) lack `committed-before-cut`; only `ahead` has it.
    tokio::time::timeout(Duration::from_secs(15), c.restart_many(&cut))
        .await
        .expect("five voters must recover with vote_floor protecting `ahead`");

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
            b"committed-before-cut",
            "n{i} must preserve entry committed on `ahead` before WAL rollback"
        );
    }

    // Subsequent writes succeed across the whole cluster, including returning
    // off hosts.
    let f_after = write_file(&c, cut[0], "after-rollback-recovery").await;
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
        assert_eq!(
            read_all(&c, i, f_committed).await,
            b"committed-before-cut",
            "n{i}"
        );
        assert_eq!(
            read_all(&c, i, f_after).await,
            b"after-rollback-recovery",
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

    let off_applied_before = c.node(off[0]).meta.applied_index();
    for i in off {
        c.stop(i).await;
    }

    cut_power(&mut c, &cut, &running, &[None, None]).await;
    wait_leaderless(&c, &running).await;

    tokio::time::timeout(Duration::from_secs(12), c.restart_many(&cut))
        .await
        .expect("five voters recover without re-found");
    let five: Vec<u64> = running.iter().chain(cut.iter()).copied().collect();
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
