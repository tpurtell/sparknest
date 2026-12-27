//! The hub's small files are kept on every fabric host (ADR-103), so a
//! host that goes down never holds the only copy of a tokenizer.

use nest_data::vfs::oflags;
use nest_place::import::{ImportOptions, SealMode};
use nest_place::placer::ClusterJob;
use nest_place::plan::{Goal, Step};
use nest_place::{Selector, small};
use nest_testkit::TestCluster;
use nest_types::*;
use std::time::{Duration, Instant};

async fn ready(n: u64) -> TestCluster {
    let c = TestCluster::start(n).await;
    settled(&c, n).await;
    // Nearly full hosts get no automatic copies, so nothing here would work.
    let disk = c.node(1).data.store().capacity().unwrap();
    assert!(
        disk.free > (80 << 30) && disk.free > disk.total / 20,
        "the disk under TMPDIR is nearly full for these tests: {} of {} GiB free, 5 % and 80 GiB needed",
        disk.free >> 30,
        disk.total >> 30
    );
    c
}

async fn settled(c: &TestCluster, n: u64) {
    c.eventually("serving", Duration::from_secs(10), |c| {
        (1..=n).all(|i| {
            c.node(i).data.caught_up()
                && c.node(i).data.session().is_some()
                && c.node(i).data.lease_valid()
        })
    })
    .await;
    c.eventually("names", Duration::from_secs(10), |c| {
        (1..=n).all(|i| {
            c.node(i)
                .placer
                .nodes()
                .is_ok_and(|h| h.iter().all(|h| !h.name.starts_with("node")))
        })
    })
    .await;
}

/// The hub's directory, made on node 1.
async fn hub(c: &TestCluster) -> FileId {
    let v = &c.node(1).vfs;
    let home = v.mkdir(FileId::ROOT, b"hf-home", 0o755).await.unwrap().id;
    let hub = v.mkdir(home, b"hub", 0o755).await.unwrap().id;
    c.converge().await;
    hub
}

async fn file(c: &TestCluster, node: u64, dir: FileId, name: &str, size: usize) -> FileId {
    let v = &c.node(node).vfs;
    let (a, fh, _) = v
        .create(dir, name.as_bytes(), 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, vec![7u8; size]).await.unwrap();
    v.release(fh, None).await;
    c.eventually("stable", Duration::from_secs(10), |c| {
        c.running().iter().all(|n| {
            c.attr(*n, a.id)
                .is_some_and(|x| x.gen_state == GenState::Stable)
        })
    })
    .await;
    a.id
}

fn on(c: &TestCluster, f: FileId) -> Vec<u64> {
    let r = c.node(1).meta.open_reader().unwrap();
    let a = c.attr(1, f).unwrap();
    let mut v: Vec<u64> = nest_meta::query::replicas(&r, f)
        .unwrap()
        .into_iter()
        .filter(|r| r.generation == a.generation && r.state == ReplicaState::Live)
        .map(|r| r.store.0)
        .collect();
    v.sort();
    v
}

async fn wait_job(c: &TestCluster, id: u64, within: Duration) -> ClusterJob {
    c.eventually("job", within, |c| {
        c.node(1).placer.job(id).is_some_and(|j| j.finished)
    })
    .await;
    c.converge().await;
    c.node(1).placer.job(id).unwrap()
}

async fn repair(c: &TestCluster) -> ClusterJob {
    let id = c.node(1).placer.repair_small_files();
    wait_job(c, id, Duration::from_secs(60)).await
}

async fn apply(c: &TestCluster, goal: Goal) -> (nest_place::plan::Plan, ClusterJob) {
    let p = &c.node(1).placer;
    let plan = p.plan(goal).await.unwrap();
    let id = p.apply_plan(plan.id).await.unwrap();
    (plan, wait_job(c, id, Duration::from_secs(60)).await)
}

const BIG: usize = (32 << 20) + 1;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_new_small_file_gets_a_copy_on_every_fabric_host_by_itself() {
    let mut c = ready(3).await;
    c.add_offgrid(4).await;
    c.eventually("n4 serving", Duration::from_secs(10), |c| {
        c.node(4).data.caught_up() && c.node(4).data.session().is_some()
    })
    .await;
    c.small_files(None).await;
    let hub = hub(&c).await;
    let snap = c.node(1).vfs.mkdir(hub, b"models--a--b", 0o755).await;
    let repo = snap.unwrap().id;
    // Written on a fabric host, and on one off the fabric.
    let tok = file(&c, 2, repo, "tokenizer.json", 20 << 20).await;
    let tpl = file(&c, 4, repo, "chat_template.jinja", 300).await;
    let weights = file(&c, 2, repo, "weights", BIG).await;
    let empty = file(&c, 2, repo, "empty", 0).await;
    let outside = file(&c, 2, FileId::ROOT, "build-output", 300).await;
    c.eventually("copies everywhere", Duration::from_secs(40), |c| {
        on(c, tok) == [1, 2, 3] && on(c, tpl) == [1, 2, 3, 4]
    })
    .await;
    // Weights, files outside the hub and empty ones (nothing to read
    // from a holder) stay where they are.
    for f in [weights, empty, outside] {
        assert_eq!(on(&c, f), [2]);
    }
    assert!(c.node(1).placer.jobs().is_empty(), "not a job people see");

    // Rewritten: the new content goes everywhere again.
    let v = &c.node(3).vfs;
    let (fh, _) = v.open(tpl, oflags::RDWR).await.unwrap();
    v.write(fh, 0, b"new".to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("the new generation too", Duration::from_secs(40), |c| {
        c.attr(1, tpl).unwrap().gen_state == GenState::Stable && on(c, tpl) == [1, 2, 3]
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_host_that_is_down_is_named_skipped_and_caught_up_later() {
    // Not for the first 15 s, in which the host may be restarting (ADR-099).
    let mut tuning = nest_testkit::fast_tuning();
    tuning.vfs.restart_wait = Duration::ZERO;
    let mut c = TestCluster::start_with(5, tuning).await;
    settled(&c, 5).await;
    let dir = hub(&c).await;
    let sole = file(&c, 5, dir, "tokenizer.json", 4096).await;
    let other = file(&c, 2, dir, "config.json", 100).await;
    let weights = file(&c, 2, dir, "weights", BIG).await;
    let log = file(&c, 2, FileId::ROOT, "log", 100).await;
    c.stop(5).await;
    if c.wait_leader().await != 1 {
        c.eventually("a leader", Duration::from_secs(10), |c| {
            c.node(1).meta.leader().is_some_and(|l| l.0 != 5)
        })
        .await;
    }
    c.small_files(None).await;
    let p = &c.node(1).placer;

    // A read says which host to bring back, and soon.
    let v = &c.node(1).vfs;
    let (fh, _) = v.open(sole, 0).await.unwrap();
    let t = Instant::now();
    let e = v.read(fh, 0, 64).await.unwrap_err();
    assert!(t.elapsed() < Duration::from_secs(6), "{:?}", t.elapsed());
    assert_eq!(e.errno(), libc::EIO);
    assert!(e.to_string().ends_with("unreachable: n5"), "{e}");
    v.release(fh, None).await;
    // So does `nest where`.
    let sel = Selector::parse("/hf-home/hub", "/hub").unwrap();
    let m = p.manifest(&sel).await.unwrap();
    assert_eq!(
        p.unreachable(&m.into()).await.unwrap(),
        [("/hf-home/hub/tokenizer.json".into(), vec!["n5".into()])]
    );

    let r = p.small_files(0).await.unwrap();
    assert_eq!((r.files, r.short, r.single, r.unreachable), (2, 2, 2, 1));
    assert_eq!(r.down, ["n5"]);
    assert!(!r.list[0].reachable);
    assert_eq!(r.list[0].on, ["n5"]);
    assert_eq!(r.list[1].on, ["n2"]);
    assert_eq!(p.small_files(1).await.unwrap().list.len(), 1);

    // The repair does what it can and is no failure.
    let j = repair(&c).await;
    assert!(j.error.is_none(), "{j:?}");
    assert_eq!(on(&c, other), [1, 2, 3, 4]);
    assert_eq!(on(&c, sole), [5]);

    // With nothing left to do for the hosts that answer, a pass starts
    // nothing and commits nothing.
    let before = c.node(1).meta.applied_index();
    let j = repair(&c).await;
    assert!(j.error.is_none() && j.hosts.is_empty(), "{j:?}");
    let renewals = c.node(1).meta.applied_index() - before;
    assert!(renewals < 10, "{renewals} commits by an idle pass");

    // Plans about other files go on without the host.
    let (plan, j) = apply(
        &c,
        Goal::Consolidate {
            selector: "/log".into(),
            host: Some("n1".into()),
            hub: "/hub".into(),
        },
    )
    .await;
    assert!(plan.feasible, "{plan:?}");
    assert!(j.error.is_none(), "{j:?}");
    assert_eq!(on(&c, log), [1]);

    // Back again: it gives its file and gets what it missed, by itself.
    c.restart(5).await;
    settled(&c, 5).await;
    c.eventually("caught up", Duration::from_secs(40), |c| {
        [sole, other].iter().all(|f| on(c, *f) == [1, 2, 3, 4, 5])
    })
    .await;
    assert_eq!(on(&c, weights), [2]);
    let r = c.node(1).placer.small_files(0).await.unwrap();
    assert_eq!((r.files, r.short), (2, 0));

    // And now any host may go.
    c.stop(5).await;
    let v = &c.node(1).vfs;
    let (fh, _) = v.open(sole, 0).await.unwrap();
    assert_eq!(v.read(fh, 0, 64).await.unwrap(), [7u8; 64]);
    v.release(fh, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn nothing_that_removes_copies_takes_a_small_file() {
    let c = ready(3).await;
    let hub = hub(&c).await;
    let tok = file(&c, 1, hub, "tokenizer.json", 4096).await;
    let weights = file(&c, 1, hub, "weights", BIG).await;
    let p = &c.node(1).placer;
    let sel = Selector::parse("/hf-home/hub", "/hub").unwrap();
    let everywhere = || async {
        let id = p
            .replicate(sel.clone(), vec!["@all".into()], 4)
            .await
            .unwrap();
        assert!(
            wait_job(&c, id, Duration::from_secs(30))
                .await
                .error
                .is_none()
        );
        assert_eq!(on(&c, weights), [1, 2, 3]);
        assert_eq!(on(&c, tok), [1, 2, 3]);
    };
    c.small_files(None).await;
    everywhere().await;

    // Onto one host, one copy each, and as much room as there can be.
    let one = |host: &str| Goal::Consolidate {
        selector: "/hf-home/hub".into(),
        host: Some(host.into()),
        hub: "/hub".into(),
    };
    let (plan, j) = apply(&c, one("n2")).await;
    assert!(j.error.is_none(), "{j:?}");
    assert!(
        plan.notes.iter().any(|n| n.contains(small::RULE)),
        "{plan:?}"
    );
    assert_eq!((on(&c, weights), on(&c, tok)), (vec![2], vec![1, 2, 3]));

    everywhere().await;
    let spread = Goal::Place {
        selector: "/hf-home/hub".into(),
        hosts: Vec::new(),
        factor: 1.0 / 3.0,
        by_speed: false,
        hub: "/hub".into(),
    };
    let plan = p.plan(spread).await.unwrap();
    let free = Goal::Free {
        free: vec![("n1".into(), 1 << 60)],
        archives: Vec::new(),
    };
    let freed = p.plan(free).await.unwrap();
    let mut evicted = Vec::new();
    for s in plan.steps.iter().chain(&freed.steps) {
        if let Step::Evict { copies, .. } = s {
            evicted.extend(copies.iter().map(|x| x.file));
        }
    }
    assert!(evicted.contains(&weights) && !evicted.contains(&tok));

    // By hand: refused, with the reason.
    let r = p.evict(&sel, &["n1".into()]).await.unwrap();
    assert_eq!(r[0].removed, 1);
    assert_eq!(r[0].refused.len(), 1);
    assert!(r[0].refused[0].1.contains("every fabric host"), "{r:?}");
    c.converge().await;
    assert_eq!((on(&c, weights), on(&c, tok)), (vec![2, 3], vec![1, 2, 3]));

    // Offloaded: the weights go to the archive, the small file stays.
    let scratch = c.state_dir(1).join("scratch-disk");
    std::fs::create_dir_all(&scratch).unwrap();
    p.add_store("scratch", scratch.to_str().unwrap(), &["n1".into()])
        .await
        .unwrap();
    let id = p.offload(sel.clone(), "scratch".into(), 4).await.unwrap();
    let j = wait_job(&c, id, Duration::from_secs(30)).await;
    assert!(j.error.is_none(), "{j:?}");
    let archive = p.stores().await.unwrap()[0].id.0;
    assert_eq!(on(&c, weights), [archive]);
    assert_eq!(on(&c, tok), [1, 2, 3, archive]);

    // Off: an evict is an evict again.
    c.small_files(Some(0)).await;
    let r = p.evict(&sel, &["n1".into()]).await.unwrap();
    assert!(r[0].refused.is_empty(), "{r:?}");
    c.converge().await;
    assert_eq!(on(&c, tok), [2, 3, archive]);
}

/// Import `n` small files (and links to them, as a hub has) into node 1.
async fn import_many(c: &TestCluster, n: usize) {
    let src = c.state_dir(1).join("import-src");
    for d in 0..256 {
        std::fs::create_dir_all(src.join(format!("blobs/{d:02x}"))).unwrap();
        std::fs::create_dir_all(src.join(format!("snap/{d:02x}"))).unwrap();
    }
    for i in 0..n {
        let (d, name) = (i % 256, format!("{i:040x}"));
        std::fs::write(src.join(format!("blobs/{d:02x}/{name}")), [1u8; 600]).unwrap();
        std::os::unix::fs::symlink(
            format!("../../blobs/{d:02x}/{name}"),
            src.join(format!("snap/{d:02x}/{name}")),
        )
        .unwrap();
    }
    let id = c.node(1).placer.import(ImportOptions {
        src,
        dst: small::HUB.into(),
        r#move: false,
        seal: SealMode::Auto,
        copy: false,
    });
    let j = wait_job(c, id, Duration::from_secs(300)).await;
    assert!(j.error.is_none(), "{j:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_host_that_goes_down_mid_pass_ends_it() {
    let mut c = ready(5).await;
    hub(&c).await;
    import_many(&c, 4000).await;
    c.small_files(None).await;
    let before = c.node(1).meta.applied_index();
    let id = c.node(1).placer.repair_small_files();
    c.eventually("copying", Duration::from_secs(20), |c| {
        let j = c.node(1).placer.job(id).unwrap();
        j.hosts.get("n5").is_some_and(|p| p.done_files > 0)
    })
    .await;
    c.stop(5).await;
    let j = wait_job(&c, id, Duration::from_secs(60)).await;
    assert!(j.error.unwrap().contains("n5 stopped answering"));
    let j = repair(&c).await;
    assert!(j.error.is_none(), "{j:?}");
    let r = c.node(1).placer.small_files(0).await.unwrap();
    assert!(
        r.list.iter().all(|f| f.missing == ["n5"]),
        "{:?}",
        r.list[0]
    );
    // Grouped commits: 4000 files on 4 hosts, not 16000 log entries.
    let commits = c.node(1).meta.applied_index() - before;
    assert!(commits < 400, "{commits} commits");
}

/// Two hosts repairing at once (or one, and the leader's own pass): the
/// copies are made, and neither calls the other's a failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn repairs_from_two_hosts_do_not_trip_over_each_other() {
    let c = ready(3).await;
    hub(&c).await;
    import_many(&c, 3000).await;
    c.small_files(None).await;
    let ids = [1, 2].map(|n| (n, c.node(n).placer.repair_small_files()));
    for (n, id) in ids {
        c.eventually("both done", Duration::from_secs(60), |c| {
            c.node(n).placer.job(id).is_some_and(|j| j.finished)
        })
        .await;
        let j = c.node(n).placer.job(id).unwrap();
        assert!(j.error.is_none(), "{j:?}");
    }
    c.converge().await;
    let r = c.node(1).placer.small_files(0).await.unwrap();
    assert_eq!((r.files, r.short), (3000, 0));
    // Every copy listed is there.
    for n in [2, 3] {
        assert_eq!(c.node(n).data.store().scan().unwrap().len(), 3000);
    }
}

/// Files listed on a host that has lost them hold up none of the others,
/// neither their copying nor their commit (#1356).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn files_nobody_can_serve_do_not_hold_up_the_others() {
    const WAIT: Duration = Duration::from_secs(20);
    let mut tuning = nest_testkit::fast_tuning();
    tuning.vfs.copy_wait = WAIT;
    let c = TestCluster::start_with(3, tuning).await;
    settled(&c, 3).await;
    let dir = hub(&c).await;
    // The older files, so first in the pass, and more than are copied at once.
    let mut lost = Vec::new();
    for i in 0..20 {
        let f = file(&c, 2, dir, &format!("lost{i}"), 100).await;
        let key = nest_store::ObjectKey::new(f, c.attr(1, f).unwrap().generation);
        std::fs::remove_file(c.node(2).data.store().path(key)).unwrap();
        lost.push(f);
    }
    import_many(&c, 300).await;
    c.small_files(None).await;
    let p = &c.node(1).placer;
    let t = Instant::now();
    let id = p.repair_small_files();
    c.eventually("the others are everywhere", WAIT / 2, |c| {
        [2, 3].iter().all(|n| {
            let r = c.node(1).meta.open_reader().unwrap();
            let store = NodeId(*n).live_store();
            let here: i64 = r
                .query_row(
                    "SELECT count(*) FROM replicas WHERE store = ?1 AND state = 1",
                    [store.0 as i64],
                    |r| r.get(0),
                )
                .unwrap();
            here >= 300
        })
    })
    .await;
    println!("the others after {:?}", t.elapsed());
    assert!(!p.job(id).unwrap().finished, "it still tries the lost ones");
    // All of the lost ones together take one wait, not one each.
    let j = wait_job(&c, id, WAIT * 2).await;
    println!("the pass took {:?}", t.elapsed());
    assert!(j.error.is_some(), "{j:?}");
    // n1 has the others, and n2 is listed with the lost ones.
    for (host, want) in [("n1", (0, 20)), ("n2", (300, 0)), ("n3", (300, 20))] {
        let h = &j.hosts[host];
        assert!(h.failed.iter().all(|(f, _)| lost.contains(f)), "{h:?}");
        assert_eq!((h.done_files, h.failed.len()), want, "{host}");
    }
    for f in lost {
        assert_eq!(on(&c, f), [2]);
    }
}

/// A host that cannot catch up fails its whole part. That says nothing about
/// the files: the leader's next pass brings them (#1356).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn trouble_at_the_target_puts_no_file_on_hold() {
    let mut tuning = nest_testkit::fast_tuning();
    // It goes on serving meanwhile, so the pass does not leave it out.
    tuning.lease = Duration::from_secs(60);
    let c = TestCluster::start_with(3, tuning).await;
    settled(&c, 3).await;
    let dir = hub(&c).await;
    c.small_files(None).await;
    let leader = c.wait_leader().await;
    let (target, other) = if leader == 3 { (2, 3) } else { (3, 2) };
    let filter = c.node(leader).rpc.filter().clone();
    let meta = nest_rpc::service::META;
    let has = |c: &TestCluster, n: u64| c.node(n).data.store().scan().unwrap().len();
    filter.slow(NodeId(target), meta, Duration::from_secs(60));
    import_many(&c, 50).await;
    // Two passes: the first gives the other host its copies, so in the
    // second the files fail with the holders they still have in the third.
    for n in [50, 51] {
        if n > 50 {
            file(&c, 1, dir, "one more", 100).await;
        }
        c.eventually("the other host has them", Duration::from_secs(30), |c| {
            has(c, other) == n
        })
        .await;
        // Its part fails once it gives up on the leader's answer.
        tokio::time::sleep(c.tuning.propose_deadline + Duration::from_secs(2)).await;
        assert_eq!(has(&c, target), 0);
    }
    filter.slow(NodeId(target), meta, Duration::ZERO);
    // The next change starts the next pass.
    file(&c, 1, dir, "and another", 100).await;
    c.eventually(
        "the next pass brings them all",
        Duration::from_secs(30),
        |c| has(c, target) == 52,
    )
    .await;
}

/// A small file replaced by a large one between the plan and the copy is
/// not copied: the plan's room and the group's size did not count it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_file_that_grew_since_the_plan_is_left_alone() {
    let c = ready(3).await;
    let dir = hub(&c).await;
    let f = file(&c, 3, dir, "tokenizer.json", 4096).await;
    let other = file(&c, 3, dir, "config.json", 100).await;
    c.small_files(None).await;
    // n1 and n2 take the request two seconds after it was planned.
    let by = Duration::from_secs(2);
    for n in [1, 2] {
        let filter = c.node(n).rpc.filter().clone();
        filter.slow(NodeId(1), nest_rpc::service::ADMIN, by);
    }
    let p = &c.node(1).placer;
    let id = p.repair_small_files();
    c.eventually("planned", Duration::from_secs(10), |c| {
        let j = c.node(1).placer.job(id).unwrap();
        j.hosts.get("n2").is_some_and(|p| p.total_files == 2)
    })
    .await;
    let v = &c.node(3).vfs;
    let (fh, _) = v.open(f, oflags::WRONLY).await.unwrap();
    v.write(fh, 0, vec![8u8; BIG]).await.unwrap();
    v.release(fh, None).await;
    c.eventually("grown", Duration::from_secs(2), |c| {
        (1..=3).all(|n| {
            let a = c.attr(n, f).unwrap();
            a.gen_state == GenState::Stable && a.size == BIG as u64
        })
    })
    .await;
    let j = wait_job(&c, id, Duration::from_secs(30)).await;
    // n1's own part needs no request and began at once: its copy of the
    // old content was refused, or it saw the new size too.
    let why = &j.hosts["n2"].failed;
    assert!(
        why.len() == 1 && why[0].1.contains("another size"),
        "{why:?}"
    );
    assert_eq!((on(&c, f), on(&c, other)), (vec![3], vec![1, 2, 3]));
    // The next pass plans by its new size.
    c.heal();
    let j = repair(&c).await;
    assert!(j.error.is_none(), "{j:?}");
    assert_eq!(on(&c, f), [3]);
}

/// A host whose answer to the start is lost: the other hosts' parts run to
/// their end, the lost one is told to stop, and a pass beside what it may
/// still be doing ends well.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lost_start_ends_no_other_part_and_the_next_pass_works() {
    let c = ready(4).await;
    hub(&c).await;
    import_many(&c, 3000).await;
    let admin = nest_rpc::service::ADMIN;
    c.small_files(None).await;
    // n4 answers the first question, whether it is there. The second is the
    // start: it gets to it only after its caller gave up. Then it is quick
    // again, or the pass would end for everyone after three checks missed.
    let turns = [Duration::ZERO, Duration::from_secs(11)];
    let filter = c.node(4).rpc.filter().clone();
    filter.slow_in_turn(NodeId(1), admin, turns);
    let p = &c.node(1).placer;
    let id = p.repair_small_files();
    let j = wait_job(&c, id, Duration::from_secs(120)).await;
    let why = j.error.clone().unwrap();
    assert!(
        why.contains("n4") && !why.contains("stopped answering"),
        "{why}"
    );
    for n in ["n2", "n3"] {
        assert_eq!(j.hosts[n].done_files, 3000, "{:?}", j.hosts);
    }
    // The next pass, while n4 may be at the part nobody watches.
    let j = repair(&c).await;
    assert!(j.error.is_none(), "{j:?}");
    let r = p.small_files(0).await.unwrap();
    assert_eq!((r.files, r.short), (3000, 0));
    assert_eq!(c.node(4).data.store().scan().unwrap().len(), 3000);
}

/// Two parts for the same files on the same host at once, one of them
/// watched by nobody: no failure, no file twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_pass_beside_a_forgotten_part_does_no_harm() {
    let c = ready(3).await;
    hub(&c).await;
    import_many(&c, 3000).await;
    let v = c.node(2).vfs.clone();
    let mut files: Vec<_> = {
        let r = c.node(1).meta.open_reader().unwrap();
        let hub = nest_meta::query::resolve(&r, small::HUB.as_bytes()).unwrap();
        nest_meta::query::small_files(&r, hub.unwrap(), 1 << 20)
            .unwrap()
            .into_iter()
            .map(|f| (f.file, f.size, Default::default()))
            .collect()
    };
    assert_eq!(files.len(), 3000);
    let forgotten = tokio::spawn(async move {
        let live = NodeId(2).live_store();
        while !files.is_empty() {
            let group = files.split_off(files.len().saturating_sub(256));
            let r = v.replicate_together(group, live, 8, || false).await;
            assert!(r.iter().all(|r| matches!(r, Some(Ok(_)))), "{r:?}");
        }
    });
    c.small_files(None).await;
    let j = repair(&c).await;
    assert!(j.error.is_none(), "{j:?}");
    forgotten.await.unwrap();
    c.converge().await;
    assert_eq!(p_short(&c).await, 0);
    assert_eq!(c.node(2).data.store().scan().unwrap().len(), 3000);
}

async fn p_short(c: &TestCluster) -> u64 {
    c.node(1).placer.small_files(1).await.unwrap().short
}

fn dir_bytes(p: std::path::PathBuf) -> u64 {
    let Ok(rd) = std::fs::read_dir(p) else {
        return 0;
    };
    rd.flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => dir_bytes(e.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}

/// What the first pass costs with as many files as the real hub has:
/// log entries, metadata size, and the latency of other metadata calls.
/// Run with --release -- --ignored --nocapture.
#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
#[ignore = "a measurement"]
async fn measure_a_first_pass() {
    let mut c = ready(7).await;
    hub(&c).await;
    let env = |k: &str, d: usize| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let files = env("FILES", 20_000);
    import_many(&c, files).await;
    let sizes = |c: &TestCluster| {
        let s = c.state_dir(1);
        let mut v: Vec<_> = std::fs::read_dir(&s)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().contains("sqlite"))
            .map(|e| {
                (
                    e.file_name().into_string().unwrap(),
                    e.metadata().unwrap().len(),
                )
            })
            .collect();
        v.sort();
        (v, dir_bytes(s.join("snapshots")))
    };
    let probe = |c: &TestCluster, n: usize| {
        let v = c.node(2).vfs.clone();
        async move {
            let mut t = Vec::new();
            for i in 0..n {
                let s = Instant::now();
                v.mkdir(FileId::ROOT, format!("p{i}-{:?}", s).as_bytes(), 0o755)
                    .await
                    .unwrap();
                t.push(s.elapsed());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            t.sort();
            (t[t.len() / 2], t[t.len() * 99 / 100], *t.last().unwrap())
        }
    };
    c.stop(7).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    println!("before: {:?}", sizes(&c));
    println!("mkdir alone p50/p99/max: {:?}", probe(&c, 400).await);
    c.small_files(None).await;
    let before = c.node(1).meta.applied_index();
    let t = Instant::now();
    let id = c.node(1).placer.repair_small_files();
    let mut during = Vec::new();
    while !c.node(1).placer.job(id).unwrap().finished {
        during.push(probe(&c, 100).await);
    }
    let j = c.node(1).placer.job(id).unwrap();
    println!(
        "first pass: {:?}, error {:?}, log entries {} (with the probes' {})",
        t.elapsed(),
        j.error,
        c.node(1).meta.applied_index() - before,
        during.len() * 100
    );
    println!("mkdir during, per 100: {during:?}");
    println!("after: {:?}", sizes(&c));
    let idle = |c: &TestCluster| {
        let p = c.node(1).placer.clone();
        async move {
            let t = Instant::now();
            let id = p.repair_small_files();
            while !p.job(id).unwrap().finished {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(p.job(id).unwrap().hosts.is_empty());
            t.elapsed()
        }
    };
    let before = c.node(1).meta.applied_index();
    println!(
        "every file lacks its copy on the host that is down, a pass: {:?}, {} log entries",
        idle(&c).await,
        c.node(1).meta.applied_index() - before
    );
    c.restart(7).await;
    settled(&c, 7).await;
    let before = c.node(1).meta.applied_index();
    let t = Instant::now();
    let id = c.node(1).placer.repair_small_files();
    let j = wait_job(&c, id, Duration::from_secs(300)).await;
    println!(
        "the host is back: {:?}, error {:?}, {} log entries",
        t.elapsed(),
        j.error,
        c.node(1).meta.applied_index() - before
    );
    println!("nothing missing, a pass: {:?}", idle(&c).await);
    let t = Instant::now();
    let n = nest_place::plan::requirements(&c.node(1).placer)
        .await
        .unwrap()
        .len();
    println!("a plan's requirements ({n}): {:?}", t.elapsed());
}
