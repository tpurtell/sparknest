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

#[cfg(debug_assertions)]
fn live_stores_of(c: &TestCluster, f: FileId) -> Vec<StoreId> {
    let r = c.node(1).meta.open_reader().unwrap();
    nest_meta::query::replicas(&r, f)
        .unwrap()
        .iter()
        .filter(|r| r.state == ReplicaState::Live)
        .map(|r| r.store)
        .collect()
}

#[cfg(debug_assertions)]
async fn set_new_files(c: &TestCluster, host: &str, mode: &str, node: u64) {
    c.node(1).placer.set_new_files(host, mode).await.unwrap();
    c.eventually("policy applied", Duration::from_secs(5), |c| {
        c.node(node).placer.new_files(NodeId(node)).ok()
            == c.node(1).placer.new_files(NodeId(node)).ok()
    })
    .await;
}

/// A cancel confirmed while `settle_onto` walks the snapshot leaves every
/// file on its original store: no `MoveLocal` starts and nothing is evicted.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cancelled_download_settle_moves_nothing_after_the_walk() {
    let c = ready(3).await;
    let p = c.node(1).placer.clone();
    let d = c.state_dir(2).join("nvme1");
    std::fs::create_dir_all(&d).unwrap();
    let s = p.add_disk("n2", d.to_str().unwrap(), None).await.unwrap();
    set_new_files(&c, "n2", "n2", 2).await;

    let v2 = &c.node(2).vfs;
    let hub = v2.mkdir(FileId::ROOT, b"hub", 0o755).await.unwrap().id;
    let repo = v2.mkdir(hub, b"models--o--m", 0o755).await.unwrap().id;
    let blobs = v2.mkdir(repo, b"blobs", 0o755).await.unwrap().id;
    let snaps = v2.mkdir(repo, b"snapshots", 0o755).await.unwrap().id;
    let snap = v2.mkdir(snaps, b"abc", 0o755).await.unwrap().id;
    let mut files = Vec::new();
    for (i, n) in ["a.safetensors", "b.safetensors"].iter().enumerate() {
        let blob = format!("e{i}");
        let (a, fh, _) = v2
            .create(blobs, blob.as_bytes(), 0o644, oflags::WRONLY)
            .await
            .unwrap();
        v2.write(fh, 0, vec![i as u8 + 1; 1 << 20]).await.unwrap();
        v2.release(fh, None).await;
        v2.symlink(snap, n.as_bytes(), format!("../../blobs/{blob}").as_bytes())
            .await
            .unwrap();
        files.push(a.id);
    }
    for f in &files {
        c.eventually("stable", Duration::from_secs(5), |c| {
            c.attr(1, *f)
                .is_some_and(|x| x.gen_state == GenState::Stable)
        })
        .await;
        assert_eq!(stores_of(&c, *f), [2]);
    }

    let h = hold(&c, "settle_onto");
    let id = p.settle_onto_job(
        NodeId(2),
        "/hub/models--o--m/snapshots/abc".into(),
        vec!["a.safetensors".into(), "b.safetensors".into()],
        s,
    );
    let j = cancel_held(&c, id, h).await;
    assert!(
        j.error.as_deref().is_some_and(|e| e.contains("cancelled")),
        "{j:?}"
    );
    assert!(j.host_jobs().is_empty(), "{j:?}");
    c.converge().await;
    for f in &files {
        assert_eq!(stores_of(&c, *f), [2], "{j:?}");
    }
}

/// A cancel confirmed while `settle_onto` already has a `MoveLocal` running
/// reaches that host job via `host_jobs`, stops it from evicting the copy in
/// flight, skips later source stores, and deregisters `host_jobs`.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cancelled_download_settle_cancels_an_in_flight_move_via_host_jobs() {
    let c = ready(3).await;
    let p = c.node(1).placer.clone();
    let d2 = c.state_dir(2).join("nvme1");
    let d3 = c.state_dir(2).join("nvme2");
    std::fs::create_dir_all(&d2).unwrap();
    std::fs::create_dir_all(&d3).unwrap();
    let s2 = p.add_disk("n2", d2.to_str().unwrap(), None).await.unwrap();
    let s3 = p.add_disk("n2", d3.to_str().unwrap(), None).await.unwrap();

    let v2 = &c.node(2).vfs;
    let hub = v2.mkdir(FileId::ROOT, b"hub", 0o755).await.unwrap().id;
    let repo = v2.mkdir(hub, b"models--o--m", 0o755).await.unwrap().id;
    let blobs = v2.mkdir(repo, b"blobs", 0o755).await.unwrap().id;
    let snaps = v2.mkdir(repo, b"snapshots", 0o755).await.unwrap().id;
    let snap = v2.mkdir(snaps, b"abc", 0o755).await.unwrap().id;

    // One file on n2's primary disk (moves first because StoreId(2) < s3).
    set_new_files(&c, "n2", "n2", 2).await;
    let (a0, fh, _) = v2
        .create(blobs, b"e0", 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v2.write(fh, 0, vec![1u8; 1 << 20]).await.unwrap();
    v2.release(fh, None).await;
    v2.symlink(snap, b"f0.safetensors", b"../../blobs/e0")
        .await
        .unwrap();

    // Two files on n2's third disk s3 (would be moved in a second MoveLocal).
    set_new_files(&c, "n2", "n2 (D3)", 2).await;
    let mut on_s3 = Vec::new();
    for (i, n) in ["f1.safetensors", "f2.safetensors"].iter().enumerate() {
        let blob = format!("e{}", i + 1);
        let (a, fh, _) = v2
            .create(blobs, blob.as_bytes(), 0o644, oflags::WRONLY)
            .await
            .unwrap();
        v2.write(fh, 0, vec![i as u8 + 2; 1 << 20]).await.unwrap();
        v2.release(fh, None).await;
        v2.symlink(snap, n.as_bytes(), format!("../../blobs/{blob}").as_bytes())
            .await
            .unwrap();
        on_s3.push(a.id);
    }

    for f in std::iter::once(a0.id).chain(on_s3.iter().copied()) {
        c.eventually("stable", Duration::from_secs(5), |c| {
            c.attr(1, f)
                .is_some_and(|x| x.gen_state == GenState::Stable)
        })
        .await;
    }
    assert_eq!(stores_of(&c, a0.id), [2]);
    for f in &on_s3 {
        assert_eq!(stores_of(&c, *f), [s3.0]);
    }

    // Pause the first MoveLocal while copying a0 onto s2 (before eviction).
    let (there, is_there) = mpsc::channel();
    let (go_on, wait) = mpsc::channel::<()>();
    *c.node(2)
        .data
        .disk(s2)
        .unwrap()
        .store
        .after_rename
        .0
        .lock()
        .unwrap() = Some(Box::new(move || {
        there.send(()).unwrap();
        let _ = wait.recv();
    }));

    let id = p.settle_onto_job(
        NodeId(2),
        "/hub/models--o--m/snapshots/abc".into(),
        vec![
            "f0.safetensors".into(),
            "f1.safetensors".into(),
            "f2.safetensors".into(),
        ],
        s2,
    );
    held(is_there).await;

    // While MoveLocal is active on n2, it must be tracked in host_jobs.
    let active = p.job(id).unwrap();
    assert_eq!(active.host_jobs().len(), 1, "{active:?}");
    assert_eq!(active.host_jobs()[0].0, NodeId(2), "{active:?}");

    p.cancel_job(id).await.unwrap();
    drop(go_on);

    let j = wait_job(&c, id).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    c.converge().await;

    assert!(j.cancelled, "{j:?}");
    assert!(
        j.error.as_deref().is_some_and(|e| e.contains("cancelled")),
        "{j:?}"
    );
    assert!(j.host_jobs().is_empty(), "{j:?}");
    // The copy in flight was cancelled before evicting its original on D1.
    assert!(
        live_stores_of(&c, a0.id).contains(&StoreId(2)),
        "expected StoreId(2) to keep a0 after cancel, got {:?}",
        live_stores_of(&c, a0.id)
    );
    // The second source store's MoveLocal never started.
    for f in &on_s3 {
        assert_eq!(stores_of(&c, *f), [s3.0], "{j:?}");
    }
}

/// Cancelling an active multi-file `MoveLocal` aborts in-flight
/// `replicate_into` copies promptly without duplicating the remaining files
/// onto both disks, leaves no partial staging or uncommitted objects behind,
/// and lets a subsequent `settle_onto` move every file cleanly.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cancelling_a_multi_file_move_aborts_in_flight_copies_and_allows_retry() {
    let mut c = ready(3).await;
    // Allow one concurrent transfer into n2's target disk so while the first
    // file is held mid-copy, the remaining files in the same MoveLocal batch
    // are queued inside `replicate_into` waiting for the disk slot.
    c.set_disk_transfers(2, 1);
    c.stop(2).await;
    c.restart(2).await;
    c.eventually("n2 serving", Duration::from_secs(10), |c| {
        c.node(2).data.caught_up() && c.node(2).data.session().is_some()
    })
    .await;
    assert_eq!(c.node(2).data.disk_transfers(), 1);

    let p = c.node(1).placer.clone();
    let d2 = c.state_dir(2).join("nvme1");
    std::fs::create_dir_all(&d2).unwrap();
    let s2 = p.add_disk("n2", d2.to_str().unwrap(), None).await.unwrap();
    set_new_files(&c, "n2", "n2", 2).await;

    let v2 = &c.node(2).vfs;
    let hub = v2.mkdir(FileId::ROOT, b"hub", 0o755).await.unwrap().id;
    let repo = v2.mkdir(hub, b"models--o--m", 0o755).await.unwrap().id;
    let blobs = v2.mkdir(repo, b"blobs", 0o755).await.unwrap().id;
    let snaps = v2.mkdir(repo, b"snapshots", 0o755).await.unwrap().id;
    let snap = v2.mkdir(snaps, b"abc", 0o755).await.unwrap().id;

    let mut files = Vec::new();
    let mut names = Vec::new();
    for i in 0..6u8 {
        let name = format!("f{i}.safetensors");
        let blob = format!("e{i}");
        let (a, fh, _) = v2
            .create(blobs, blob.as_bytes(), 0o644, oflags::WRONLY)
            .await
            .unwrap();
        v2.write(fh, 0, vec![i + 1; 1 << 20]).await.unwrap();
        v2.release(fh, None).await;
        v2.symlink(
            snap,
            name.as_bytes(),
            format!("../../blobs/{blob}").as_bytes(),
        )
        .await
        .unwrap();
        files.push(a.id);
        names.push(name);
    }
    for f in &files {
        c.eventually("stable", Duration::from_secs(5), |c| {
            c.attr(1, *f)
                .is_some_and(|x| x.gen_state == GenState::Stable)
        })
        .await;
        assert_eq!(live_stores_of(&c, *f), vec![StoreId(2)]);
    }

    // Hold the first file inside `commit_staging` on s2. With
    // `disk_transfers = 1`, the other 5 files are parked inside
    // `replicate_into` waiting for the disk slot.
    let s2_store = c.node(2).data.disk(s2).unwrap().store.clone();
    let (there, is_there) = mpsc::channel();
    let (go_on, wait) = mpsc::channel::<()>();
    *s2_store.after_rename.0.lock().unwrap() = Some(Box::new(move || {
        there.send(()).unwrap();
        let _ = wait.recv();
    }));

    let id = p.settle_onto_job(
        NodeId(2),
        "/hub/models--o--m/snapshots/abc".into(),
        names.clone(),
        s2,
    );
    held(is_there).await;
    assert_eq!(p.job(id).unwrap().host_jobs().len(), 1);

    // Cancel while `after_rename` is still blocked: `move_between_until` must
    // abort every in-flight copy promptly without waiting for the blocked copy
    // or duplicating the remaining files onto s2.
    p.cancel_job(id).await.unwrap();
    let j = tokio::time::timeout(Duration::from_secs(5), wait_job(&c, id))
        .await
        .expect("cancelled MoveLocal must abort promptly while a copy is stalled");
    assert!(j.cancelled, "{j:?}");
    assert!(j.host_jobs().is_empty(), "{j:?}");

    // Release the abandoned blocking copy; its Claim drop must delete the
    // unpublished object on s2 and leave no staging files behind.
    drop(go_on);
    let s2_check = s2_store.clone();
    c.eventually("abandoned copy cleaned up", Duration::from_secs(5), |_| {
        s2_check.scan().unwrap().is_empty()
    })
    .await;
    assert_eq!(
        std::fs::read_dir(s2_store.root().join("staging"))
            .unwrap()
            .count(),
        0
    );
    c.converge().await;

    // Every file stayed single-copy on StoreId(2): none duplicated on s2.
    for f in &files {
        assert_eq!(
            live_stores_of(&c, *f),
            vec![StoreId(2)],
            "file {f:?} should not be duplicated after cancelled MoveLocal"
        );
    }

    // A subsequent `settle_onto` moves every file cleanly onto s2.
    let unmoved = p
        .settle_onto(
            None,
            NodeId(2),
            "/hub/models--o--m/snapshots/abc",
            names,
            s2,
        )
        .await
        .unwrap();
    assert!(unmoved.is_empty(), "{unmoved:?}");
    c.converge().await;
    for (i, f) in files.iter().enumerate() {
        assert_eq!(live_stores_of(&c, *f), vec![s2], "file {f:?} not moved");
        let (fh, _) = c.node(3).vfs.open(*f, 0).await.unwrap();
        let mut data = Vec::new();
        while data.len() < (1 << 20) {
            let chunk = c
                .node(3)
                .vfs
                .read(fh, data.len() as u64, 1 << 20)
                .await
                .unwrap();
            assert!(!chunk.is_empty(), "short read on file {f:?}");
            data.extend(chunk);
        }
        c.node(3).vfs.release(fh, None).await;
        assert_eq!(data, vec![i as u8 + 1; 1 << 20]);
    }
}
