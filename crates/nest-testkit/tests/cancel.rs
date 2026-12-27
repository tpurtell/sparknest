//! Cancelling a job that removes copies, and plans with few threads.

use nest_data::vfs::oflags;
use nest_place::Selector;
use nest_testkit::TestCluster;
use nest_types::*;
#[cfg(debug_assertions)]
use std::sync::mpsc;
use std::time::Duration;

async fn ready(n: u64) -> TestCluster {
    let c = TestCluster::start(n).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=n).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.eventually("names", Duration::from_secs(8), |c| {
        c.node(1)
            .placer
            .nodes()
            .map(|n| n.iter().all(|h| !h.name.starts_with("node")))
            .unwrap_or(false)
    })
    .await;
    c
}

fn stores_of(c: &TestCluster, f: FileId) -> Vec<u64> {
    let r = c.node(1).meta.open_reader().unwrap();
    nest_meta::query::replicas(&r, f)
        .unwrap()
        .iter()
        .map(|r| r.store.0)
        .collect()
}

fn all() -> Selector {
    Selector::parse("/d", "/hub").unwrap()
}

async fn wait_job(c: &TestCluster, id: u64) -> nest_place::placer::ClusterJob {
    c.eventually("job finished", Duration::from_secs(20), |c| {
        c.node(1).placer.job(id).is_some_and(|j| j.finished)
    })
    .await;
    c.node(1).placer.job(id).unwrap()
}

/// Five files in /d, on n1 and the hosts `on`; the archive "nas", served by
/// n1, holds none of them yet. Returns the files and the archive's store.
async fn files(c: &TestCluster, on: &[&str]) -> (Vec<FileId>, u64) {
    let p = &c.node(1).placer;
    let nas = c.state_dir(1).join("nas");
    std::fs::create_dir_all(&nas).unwrap();
    p.add_store("nas", nas.to_str().unwrap(), &["n1".into()])
        .await
        .unwrap();
    let v = &c.node(1).vfs;
    let dir = v.mkdir(FileId::ROOT, b"d", 0o755).await.unwrap().id;
    let mut out = Vec::new();
    for i in 0..5u8 {
        let name = format!("f{i}");
        let (a, fh, _) = v
            .create(dir, name.as_bytes(), 0o644, oflags::WRONLY)
            .await
            .unwrap();
        v.write(fh, 0, vec![i; 1 << 20]).await.unwrap();
        v.release(fh, None).await;
        out.push(a.id);
    }
    c.eventually("stable", Duration::from_secs(10), |c| {
        out.iter().all(|f| {
            c.attr(1, *f)
                .is_some_and(|x| x.gen_state == GenState::Stable)
        })
    })
    .await;
    if !on.is_empty() {
        let hosts = on.iter().map(|h| h.to_string()).collect();
        let j = wait_job(c, p.replicate(all(), hosts, 2).await.unwrap()).await;
        assert_eq!(j.error, None);
    }
    (out, p.archive_stores().unwrap()[0].0.0)
}

/// The next walk of node 1 whose function has `name` in it waits: the first
/// channel says that it is there, dropping or using the second lets it go on.
#[cfg(debug_assertions)]
fn hold(c: &TestCluster, name: &'static str) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (there, is_there) = mpsc::channel();
    let (go_on, wait) = mpsc::channel();
    let hook = nest_store::Hook::default();
    *hook.0.lock().unwrap() = Some(Box::new(move || {
        there.send(()).unwrap();
        let _ = wait.recv();
    }));
    *c.node(1).data.before_walk.lock() = Some((name, hook));
    (is_there, go_on)
}

#[cfg(debug_assertions)]
async fn held(at: mpsc::Receiver<()>) {
    tokio::task::spawn_blocking(move || at.recv_timeout(Duration::from_secs(20)).unwrap())
        .await
        .unwrap();
}

/// Cancel `job` while its walk waits, let it go on, and return how it ended.
#[cfg(debug_assertions)]
async fn cancel_held(
    c: &TestCluster,
    job: u64,
    (at, go_on): (mpsc::Receiver<()>, mpsc::Sender<()>),
) -> nest_place::placer::ClusterJob {
    held(at).await;
    c.node(1).placer.cancel_job(job).await.unwrap();
    drop(go_on);
    let j = wait_job(c, job).await;
    // Longer than a copy or an eviction sent all the same would need.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(j.cancelled, "{j:?}");
    j
}

/// A cancel confirmed while the job works out which copies to start.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn nothing_is_copied_after_a_cancel_during_the_walk_before() {
    let c = ready(2).await;
    let (f, _) = files(&c, &[]).await;
    let h = hold(&c, "start_host_part");
    let id = c
        .node(1)
        .placer
        .replicate(all(), vec!["n2".into()], 2)
        .await
        .unwrap();
    let j = cancel_held(&c, id, h).await;
    for f in &f {
        assert_eq!(stores_of(&c, *f), [1], "{j:?}");
    }
    assert!(j.hosts["n2"].finished, "{j:?}");
}

/// A cancel confirmed when every file is in the archive, while the job works
/// out which copies to keep.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_offload_removes_nothing_after_a_cancel_during_the_walk_before() {
    let c = ready(2).await;
    let (f, nas) = files(&c, &["n2"]).await;
    let h = hold(&c, "small_kept");
    let id = c
        .node(1)
        .placer
        .offload(all(), "nas".into(), 2)
        .await
        .unwrap();
    let j = cancel_held(&c, id, h).await;
    let e = j.error.unwrap();
    assert!(
        e.contains("cancelled") && e.contains("nothing was removed"),
        "{e}"
    );
    for f in &f {
        let mut on = stores_of(&c, *f);
        on.sort_unstable();
        let mut want = vec![1, 2, nas];
        want.sort_unstable();
        assert_eq!(on, want);
    }
}

/// A cancel confirmed while one host removes its copies: the hosts after it
/// keep theirs, and the job says what is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_offload_stops_between_hosts_and_says_what_it_removed() {
    let c = ready(3).await;
    let (f, _) = files(&c, &["n2", "n3"]).await;
    let on = |c: &TestCluster, h: u64| f.iter().filter(|f| stores_of(c, **f).contains(&h)).count();
    // n2 works on its request, already sent, until after the cancel.
    let (admin, by) = (nest_rpc::service::ADMIN, Duration::from_secs(3));
    c.node(2).rpc.filter().slow(NodeId(1), admin, by);
    let p = &c.node(1).placer;
    let id = p.offload(all(), "nas".into(), 2).await.unwrap();
    c.eventually("n1's copies gone", Duration::from_secs(20), |c| {
        on(c, 1) == 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!((on(&c, 2), on(&c, 3)), (5, 5));
    p.cancel_job(id).await.unwrap();
    let j = wait_job(&c, id).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let e = j.error.clone().unwrap();
    assert_eq!((on(&c, 2), on(&c, 3)), (0, 5), "{e}");
    assert!(
        e.contains("copies removed before it stopped: 5 on n1, 5 on n2"),
        "{e}"
    );
}

/// A cancel confirmed while a plan's step works out what rules need: neither
/// that step nor the next removes anything.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_plan_removes_nothing_after_a_cancel_during_the_walk_before() {
    let c = ready(3).await;
    let (f, _) = files(&c, &["n2", "n3"]).await;
    let p = &c.node(1).placer;
    // A rule, so that the step goes over the files.
    let rule = nest_place::RuleSpec {
        selector: all(),
        hosts: vec!["n1".into()],
        auto: false,
    };
    p.set_rule("keep", &rule).await.unwrap();
    let goal = nest_place::plan::Goal::Consolidate {
        selector: "/d".into(),
        host: Some("n1".into()),
        hub: "/hub".into(),
    };
    let plan = p.plan(goal).await.unwrap();
    assert_eq!(plan.steps.len(), 2, "{plan:?}");
    let h = hold(&c, "selector::resolve");
    let id = p.apply_plan(plan.id).await.unwrap();
    let j = cancel_held(&c, id, h).await;
    let e = j.error.unwrap();
    assert!(
        e.contains("cancelled") && e.contains("nothing was removed"),
        "{e}"
    );
    for f in &f {
        assert_eq!(stores_of(&c, *f).len(), 3);
    }
}

/// Making and applying a plan needs no second blocking thread while it holds
/// one: with a single one, it would wait for itself.
#[test]
fn a_plan_with_a_single_blocking_thread() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let c = rt.block_on(ready(3));
    let (f, _) = rt.block_on(files(&c, &["n2", "n3"]));
    let few = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let p = c.node(1).placer.clone();
    let done = few.block_on(async {
        let work = async {
            let goal = nest_place::plan::Goal::Consolidate {
                selector: "/d".into(),
                host: Some("n1".into()),
                hub: "/hub".into(),
            };
            let plan = p.plan(goal).await.unwrap();
            let id = p.apply_plan(plan.id).await.unwrap();
            while !p.job(id).unwrap().finished {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            p.job(id).unwrap().error
        };
        tokio::time::timeout(Duration::from_secs(20), work).await
    });
    // Without waiting for a thread that never ends.
    few.shutdown_background();
    assert_eq!(done.expect("the plan waits for its own thread"), None);
    for f in &f {
        assert_eq!(stores_of(&c, *f), [1]);
    }
    rt.block_on(async { drop(c) });
}
