//! A placement rule whose files are gone holds nothing: plans, plan
//! application and reconciling every rule pass over it instead of failing
//! (a pin on a blob deleted with its model once failed every plan for
//! every model), rule listings say so, and sparknest's own deletes remove
//! the rules on what they took.

use nest_data::vfs::oflags;
use nest_meta::{Command, Reply};
use nest_place::Selector;
use nest_place::plan::Goal;
use nest_testkit::TestCluster;
use nest_types::*;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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

async fn file(c: &TestCluster, dir: FileId, name: &str) -> FileId {
    let v = &c.node(1).vfs;
    let (a, fh, _) = v
        .create(dir, name.as_bytes(), 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, vec![7u8; 1 << 20]).await.unwrap();
    v.release(fh, None).await;
    a.id
}

async fn stable(c: &TestCluster, files: &[FileId]) {
    c.eventually("stable", Duration::from_secs(8), |c| {
        files.iter().all(|f| {
            c.attr(1, *f)
                .is_some_and(|x| x.gen_state == GenState::Stable)
        })
    })
    .await;
}

fn rule(path: &str, hosts: &[&str]) -> nest_place::RuleSpec {
    nest_place::RuleSpec {
        selector: Selector::parse(path, "/hub").unwrap(),
        hosts: hosts.iter().map(|h| h.to_string()).collect(),
        auto: true,
    }
}

fn place(sel: &str) -> Goal {
    Goal::Place {
        selector: sel.into(),
        hosts: Vec::new(),
        factor: 1.0,
        by_speed: false,
        hub: "/hub".into(),
    }
}

fn names(rules: &[(String, nest_place::RuleSpec, u64)]) -> Vec<&str> {
    rules.iter().map(|(n, _, _)| n.as_str()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_rule_on_deleted_files_holds_nothing_and_blocks_no_plan() {
    let c = ready(3).await;
    let p = &c.node(1).placer;
    let keep = file(&c, FileId::ROOT, "keep").await;
    let pinned = file(&c, FileId::ROOT, "pinned").await;
    stable(&c, &[keep, pinned]).await;
    p.set_rule("live", &rule("/keep", &["n2"])).await.unwrap();
    p.set_rule("pin", &rule("/pinned", &["n1"])).await.unwrap();
    // Set on a path that never existed: gone from the start.
    p.set_rule("ghost", &rule("/never", &["n1"])).await.unwrap();
    c.converge().await;

    let before = p.rules_alive().await;
    assert!(
        before.contains("live") && before.contains("pin"),
        "{before:?}"
    );
    assert!(!before.contains("ghost"));
    assert!(
        p.rule_manifest(&rule("/never", &[]).selector)
            .await
            .unwrap()
            .is_none()
    );

    // Deleted outside sparknest's own deletes (through the mount, say):
    // the rule stays, holding nothing.
    c.node(1).vfs.unlink(FileId::ROOT, b"pinned").await.unwrap();
    c.converge().await;
    assert!(
        p.rule_manifest(&rule("/pinned", &[]).selector)
            .await
            .unwrap()
            .is_none()
    );

    // Every kind of plan still plans, and says which rules hold nothing.
    let plan = p.plan(place("/keep")).await.unwrap();
    for r in ["pin", "ghost"] {
        assert!(
            plan.notes
                .iter()
                .any(|n| n.contains(&format!("{r:?}")) && n.contains("holds nothing")),
            "{:?}",
            plan.notes
        );
    }
    assert!(
        !plan.notes.iter().any(|n| n.contains("\"live\"")),
        "{:?}",
        plan.notes
    );
    let free = Goal::Free {
        free: vec![("n1".into(), 0)],
        archives: Vec::new(),
    };
    p.plan(free).await.unwrap();
    // The live rule is still enforced: n2's copy of /keep is required.
    let req = nest_place::plan::requirements(p).await.unwrap();
    assert_eq!(
        req.get(&(keep, NodeId(2))).map(String::as_str),
        Some("live")
    );
    assert_eq!(req.len(), 1, "{req:?}");

    // Reconciling every rule starts only the live one; asked by name, a
    // gone rule says why it cannot.
    let ids = p.reconcile(None, 4).await.unwrap();
    assert_eq!(ids.len(), 1, "{ids:?}");
    assert!(p.reconcile(Some("pin"), 4).await.is_err());

    // A plan applies with a gone rule present (application rechecks the
    // rules before each eviction).
    let j = p
        .replicate(
            Selector::parse("/keep", "/hub").unwrap(),
            vec!["n3".into()],
            2,
        )
        .await
        .unwrap();
    c.eventually("copied to n3", Duration::from_secs(10), |c| {
        c.node(1)
            .placer
            .jobs()
            .iter()
            .any(|x| x.id == j && x.finished)
    })
    .await;
    let plan = p
        .plan(Goal::Consolidate {
            selector: "/keep".into(),
            host: Some("n2".into()),
            hub: "/hub".into(),
        })
        .await
        .unwrap();
    let job = p.apply_plan(plan.id).await.unwrap();
    c.eventually("plan applied", Duration::from_secs(10), |c| {
        c.node(1)
            .placer
            .jobs()
            .iter()
            .any(|x| x.id == job && x.finished)
    })
    .await;
    let done = p.jobs().into_iter().find(|x| x.id == job).unwrap();
    assert!(done.error.is_none(), "{done:?}");

    // The sweep after a delete removes only what that delete took: a
    // rule alive before and gone now. One gone before (ghost) and one
    // still alive (live) stay.
    let dropped = p.drop_rules_gone(&before).await;
    assert_eq!(dropped, ["pin"]);
    c.converge().await;
    assert_eq!(names(&p.rules().unwrap()), ["ghost", "live"]);
}

/// Speak HTTP/1.1 to the management socket: (status, JSON body).
async fn http(
    sock: &std::path::Path,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> (u16, serde_json::Value) {
    let mut s = tokio::net::UnixStream::connect(sock).await.unwrap();
    let body = body.map(|b| b.to_string()).unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out);
    let (head, rest) = text.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(rest).unwrap_or_default())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn removing_files_removes_the_rules_on_them_and_listings_show_gone_rules() {
    let c = ready(2).await;
    let p = &c.node(1).placer;
    let v = &c.node(1).vfs;
    let tree = v.mkdir(FileId::ROOT, b"tree", 0o755).await.unwrap().id;
    let a = file(&c, tree, "a").await;
    let b = file(&c, tree, "b").await;
    let other = file(&c, FileId::ROOT, "other").await;
    stable(&c, &[a, b, other]).await;
    p.set_rule("on-a", &rule("/tree/a", &["n2"])).await.unwrap();
    p.set_rule("on-tree", &rule("/tree", &["n2"]))
        .await
        .unwrap();
    p.set_rule("on-other", &rule("/other", &["n2"]))
        .await
        .unwrap();
    c.converge().await;

    let n = c.node(1);
    let api = nest_api::Api {
        vfs: n.vfs.clone(),
        push: None,
        placer: n.placer.clone(),
        mountpoint: None,
        hub: "/hub".into(),
        web_token: String::new(),
        web_addr: None,
        host: "node1".into(),
        events: Default::default(),
        refs_cache: Default::default(),
    };
    let sock = c.state_dir(1).join("dead-rules-api.sock");
    tokio::spawn(nest_api::serve_unix(api, sock.clone()));
    c.eventually("api up", Duration::from_secs(5), |_| sock.exists())
        .await;

    let listed = |v: &serde_json::Value| -> Vec<(String, bool)> {
        v["rules"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r["name"].as_str().unwrap().to_string(),
                    r["gone"].as_bool().unwrap(),
                )
            })
            .collect()
    };
    let (st, v0) = http(&sock, "GET", "/v1/rules", None).await;
    assert_eq!(st, 200);
    assert!(listed(&v0).iter().all(|(_, g)| !g), "{v0}");

    // A dry run removes nothing, rules included.
    let (st, dry) = http(
        &sock,
        "POST",
        "/v1/rm",
        Some(serde_json::json!({ "path": "/tree/a", "dry_run": true })),
    )
    .await;
    assert_eq!(st, 200, "{dry}");
    assert!(dry.get("rules_removed").is_none(), "{dry}");
    assert_eq!(p.rules().unwrap().len(), 3);

    // Removing one file takes the rule on it; the rule on its folder
    // still holds the other file.
    let (st, r) = http(
        &sock,
        "POST",
        "/v1/rm",
        Some(serde_json::json!({ "path": "/tree/a" })),
    )
    .await;
    assert_eq!(st, 200, "{r}");
    assert_eq!(r["rules_removed"], serde_json::json!(["on-a"]), "{r}");
    c.converge().await;
    assert_eq!(names(&p.rules().unwrap()), ["on-other", "on-tree"]);

    // Removing the folder takes its rule too.
    let (_, r) = http(
        &sock,
        "POST",
        "/v1/rm",
        Some(serde_json::json!({ "path": "/tree", "recursive": true })),
    )
    .await;
    assert_eq!(r["rules_removed"], serde_json::json!(["on-tree"]), "{r}");
    c.converge().await;
    assert_eq!(names(&p.rules().unwrap()), ["on-other"]);

    // Deleted another way, a rule stays and is listed as holding nothing.
    v.unlink(FileId::ROOT, b"other").await.unwrap();
    c.converge().await;
    let (_, v1) = http(&sock, "GET", "/v1/rules", None).await;
    assert_eq!(listed(&v1), [("on-other".to_string(), true)], "{v1}");
    assert!(
        v1["rules"][0]["summary"]["error"]
            .as_str()
            .unwrap()
            .contains("holds nothing"),
        "{v1}"
    );
}

/// #1436: a rule over 2,756 files with long names, beside 37,741 links, kept
/// a daemon from answering heartbeats for 10 to 25 s when its rules were
/// listed; the cluster took another leader. The API runs here on a single
/// thread, with a probe beside it: no request may keep the thread for long,
/// whatever it has to go over.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn requests_over_many_files_do_not_hold_up_the_daemon() {
    const FILES: u64 = 3_000;
    const LINKS: u64 = 40_000;
    let c = ready(3).await;
    let n = c.node(1);
    let meta = n.data.meta();
    let add = |cmds: Vec<Command>| async move {
        for part in cmds.chunks(1_000) {
            let r = meta.propose(Command::Batch(part.to_vec())).await.unwrap();
            let Reply::Batch(r) = r else { panic!("{r:?}") };
            assert!(r.iter().all(|x| x.is_ok()), "{:?}", r[0]);
        }
    };
    let mut at = Vec::new();
    for (up, name) in [
        (None, "long"),
        (None, "hub"),
        (Some(1), "blobs"),
        (Some(2), "aa"),
        (Some(1), "models--org--name"),
        (Some(4), "snapshots"),
    ] {
        let up = up.map_or(FileId::ROOT, |i: usize| at[i]);
        at.push(n.vfs.mkdir(up, name.as_bytes(), 0o755).await.unwrap().id);
    }
    let r = meta
        .propose(Command::ReserveFileIds { count: FILES + 1 })
        .await
        .unwrap();
    let Reply::FileIds(first) = r else {
        panic!("{r:?}")
    };
    let empty = |i: u64, parent: FileId, name: String| Command::Import {
        parent,
        name: name.into_bytes(),
        file: FileId(first.0 + i),
        perm: 0o644,
        size: 0,
        mtime: Timestamp::now(),
        node: NodeId(1),
        sealed: false,
        now: Timestamp::now(),
    };
    let mut cmds: Vec<_> = (0..FILES)
        .map(|i| empty(i, at[0], format!("window-{i:064}.safetensors")))
        .collect();
    // One shared blob, which the last link names.
    cmds.push(empty(FILES, at[3], format!("{:064x}", LINKS - 1)));
    cmds.extend((0..LINKS).map(|i| Command::Symlink {
        parent: at[5],
        name: format!("link-{i}").into_bytes(),
        target: format!("../../blobs/aa/{i:064x}").into_bytes(),
        now: Timestamp::now(),
    }));
    add(cmds).await;
    let p = &n.placer;
    p.set_rule("long", &rule("/long", &["n1"])).await.unwrap();
    p.set_rule("blob", &rule("/hub/blobs", &["n1"]))
        .await
        .unwrap();
    c.converge().await;
    let api = nest_api::Api {
        vfs: n.vfs.clone(),
        push: None,
        placer: n.placer.clone(),
        mountpoint: None,
        hub: "/hub".into(),
        web_token: String::new(),
        web_addr: None,
        host: "node1".into(),
        events: Default::default(),
        refs_cache: Default::default(),
    };
    let sock = c.state_dir(1).join("many-files-api.sock");
    let at = sock.clone();
    let longest = Arc::new(AtomicU64::new(0));
    let probe = longest.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let one_thread = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.spawn(nest_api::serve_unix(api, at));
        rt.spawn(async move {
            loop {
                let t = Instant::now();
                tokio::time::sleep(Duration::from_millis(5)).await;
                probe.fetch_max(t.elapsed().as_millis() as u64, Relaxed);
            }
        });
        let _ = rt.block_on(stopped);
    });
    c.eventually("api up", Duration::from_secs(5), |_| sock.exists())
        .await;

    let term = || {
        let m = meta.metrics();
        (m.current_leader, m.current_term)
    };
    let before = term();
    let mut held_up = Vec::new();
    let mut ask = async |method, path: &str, body| {
        longest.store(0, Relaxed);
        let t = Instant::now();
        let (st, v) = http(&sock, method, path, body).await;
        assert_eq!(st, 200, "{method} {path}: {v}");
        let held = longest.load(Relaxed);
        println!("{method} {path}: {:?}, thread held {held} ms", t.elapsed());
        if held >= 500 {
            held_up.push(format!("{method} {path}: {held} ms"));
        }
        v
    };
    let v = ask("GET", "/v1/rules", None).await;
    let of = |name: &str| {
        let r = v["rules"].as_array().unwrap();
        r.iter().find(|r| r["name"] == name).unwrap()["summary"].clone()
    };
    assert_eq!(of("long")["files"], FILES);
    assert_eq!(of("long")["models"], serde_json::json!([]));
    assert_eq!(of("blob")["models"], serde_json::json!(["org/name"]));
    let v = ask("GET", "/v1/where?selector=/long", None).await;
    assert_eq!((&v["files"], &v["bytes"]), (&json!(FILES), &json!(0)));
    let v = ask("GET", "/v1/where?selector=/hub", None).await;
    assert_eq!(v["files"], 1);
    assert_eq!(v["dangling"].as_array().unwrap().len() as u64, LINKS - 1);
    let v = ask("GET", "/v1/where?selector=hf:org/name", None).await;
    assert_eq!(v["files"], 1);
    let v = ask("GET", "/v1/ls?path=/long", None).await;
    assert_eq!(v["entries"].as_array().unwrap().len() as u64, FILES);
    let v = ask("GET", "/v1/hf", None).await;
    assert_eq!(v["repos"][0]["repo"], "org/name");
    let v = ask("GET", "/v1/passthrough?selector=/hub", None).await;
    assert_eq!(v, json!({ "files": 1, "always": 0 }));
    let v = ask("GET", "/v1/jobs", None).await;
    assert!(v["jobs"].is_array());
    for body in [
        json!({ "goal": "tidy", "days": 30 }),
        json!({ "goal": "consolidate", "selector": "/long" }),
    ] {
        ask("POST", "/v1/plans", Some(body)).await;
    }
    let gone = json!({ "path": "/long", "recursive": true, "dry_run": true });
    let v = ask("POST", "/v1/rm", Some(gone)).await;
    assert_eq!(v["files"], FILES);
    let every = json!({ "selector": "/long", "hosts": ["n2"] });
    ask("POST", "/v1/replicate", Some(every)).await;
    assert_eq!(held_up, [""; 0]);
    assert_eq!(term(), before, "the cluster elected again");
    drop(stop);
    one_thread.join().unwrap();
}
