//! `nest hf import`: Hugging Face caches in either layout land in the hub
//! as huggingface_hub would write them, verified, and with `--move` safely
//! replaced by symlinks after fast metadata/liveness verification, durable
//! metadata sync, and pre-swap hub/alias canary checks (#1456, #1512, #1524).

use nest_place::Selector;
use nest_place::hfimport::HfImportOptions;
use nest_testkit::TestCluster;
#[cfg(debug_assertions)]
use nest_testkit::{hold_walk, wait_held};
use nest_types::*;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
#[cfg(debug_assertions)]
use std::sync::mpsc;
use std::time::Duration;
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

async fn wait_job(c: &TestCluster, id: u64) -> nest_place::placer::ClusterJob {
    c.eventually("job finished", Duration::from_secs(30), |c| {
        c.node(1).placer.job(id).is_some_and(|j| j.finished)
    })
    .await;
    c.node(1).placer.job(id).unwrap()
}

fn write(p: &Path, body: &[u8]) {
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, body).unwrap();
}

/// A classic-layout model and an hf 2.0 (shared store) dataset.
fn fake_cache(root: &Path) -> PathBuf {
    let hub = root.join("hub");
    let m = hub.join("models--org--old");
    write(&m.join("blobs/etag-weights"), &vec![3u8; 3 << 20]);
    write(&m.join("blobs/etag-config"), b"{\"a\":1}");
    write(&m.join("blobs/etag-unused"), b"old revision leftovers");
    std::fs::create_dir_all(m.join("snapshots/c1/sub")).unwrap();
    symlink("../../blobs/etag-weights", m.join("snapshots/c1/model.bin")).unwrap();
    symlink(
        "../../../blobs/etag-config",
        m.join("snapshots/c1/sub/config.json"),
    )
    .unwrap();
    write(&m.join("refs/main"), b"c1");
    // hf 2.0: repo blob entries link into the shared store.
    let d = hub.join("datasets--org--new");
    write(&hub.join("blobs/ab/abcdef"), &vec![5u8; 1 << 20]);
    std::fs::create_dir_all(d.join("blobs")).unwrap();
    symlink("../../blobs/ab/abcdef", d.join("blobs/etag-data")).unwrap();
    std::fs::create_dir_all(d.join("snapshots/c2")).unwrap();
    symlink(
        "../../blobs/etag-data",
        d.join("snapshots/c2/train.parquet"),
    )
    .unwrap();
    write(&d.join("refs/main"), b"c2");
    root.to_path_buf()
}

async fn read_path(c: &TestCluster, path: &str) -> Vec<u8> {
    let conn = c.node(1).meta.open_reader().unwrap();
    // Follow links the way a reader through the mount would.
    let mut p = path.to_string();
    let id = loop {
        let (id, dir) = nest_place::selector::resolve_path(&conn, &p).unwrap();
        match nest_meta::query::readlink(&conn, id).unwrap() {
            Some(t) if !t.is_empty() => {
                let base = nest_meta::query::path_of(&conn, dir)
                    .unwrap()
                    .unwrap_or_default();
                p = format!(
                    "{}/{}",
                    String::from_utf8_lossy(&base).trim_end_matches('/'),
                    String::from_utf8_lossy(&t)
                );
            }
            _ => break id,
        }
    };
    let v = c.node(1).vfs.clone();
    let (fh, _) = v.open(id, 0).await.unwrap();
    let mut out = Vec::new();
    loop {
        let b = v.read(fh, out.len() as u64, 1 << 20).await.unwrap();
        if b.is_empty() {
            break;
        }
        out.extend(b);
    }
    v.release(fh, None).await;
    out
}

fn opts(src: PathBuf, mv: bool, mount_hub: Option<PathBuf>) -> HfImportOptions {
    HfImportOptions {
        src,
        hub: "/hub".into(),
        mount_hub,
        hf: None,
        r#move: mv,
        copy: true,
        spread: false,
        archive: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn both_layouts_import_verified_and_sources_stay_untouched() {
    let c = ready(2).await;
    let p = c.node(1).placer.clone();
    // Beside the state directory: the same filesystem, so blobs hard-link.
    let root = c.state_dir(1).parent().unwrap().join("hf-home");
    let src = fake_cache(&root);

    let job = wait_job(&c, p.hf_import(opts(src.clone(), false, None))).await;
    assert!(job.error.is_none(), "{job:?}");
    assert_eq!(job.notes.len(), 2, "{:?}", job.notes);
    assert!(
        job.notes.iter().all(|n| n.contains("mirrored")),
        "{:?}",
        job.notes
    );

    // Blobs are regular files where hf looks; snapshots resolve; refs kept.
    assert_eq!(
        read_path(&c, "/hub/models--org--old/snapshots/c1/model.bin").await,
        vec![3u8; 3 << 20]
    );
    assert_eq!(
        read_path(&c, "/hub/models--org--old/snapshots/c1/sub/config.json").await,
        b"{\"a\":1}"
    );
    assert_eq!(
        read_path(&c, "/hub/models--org--old/refs/main").await,
        b"c1"
    );
    assert_eq!(
        read_path(&c, "/hub/datasets--org--new/snapshots/c2/train.parquet").await,
        vec![5u8; 1 << 20]
    );
    let conn = c.node(1).meta.open_reader().unwrap();
    let (blob, _) =
        nest_place::selector::resolve_path(&conn, "/hub/datasets--org--new/blobs/etag-data")
            .unwrap();
    let a = nest_meta::query::getattr(&conn, blob).unwrap().unwrap();
    assert_eq!(
        a.kind,
        FileKind::Regular,
        "the shared-store link was followed"
    );
    assert!(a.sealed);
    assert!(
        nest_place::selector::resolve_path(&conn, "/hub/models--org--old/blobs/etag-unused")
            .is_err(),
        "blobs no snapshot uses are left behind"
    );
    // Complete once the refs just written settle (a short linger).
    for sel in ["hf:org/old", "hf-dataset:org/new"] {
        let sel = Selector::parse(sel, "/hub").unwrap();
        let mut r = Vec::new();
        for _ in 0..50 {
            r = p.readiness(&sel, &["n1".into()]).await.unwrap().1;
            if r[0].ready {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(r[0].ready, "{sel:?}: {r:?}");
    }
    assert!(
        src.join("hub/models--org--old/blobs/etag-weights")
            .is_file(),
        "source untouched"
    );

    // Retrying with --move against a live FUSE mount succeeds for clean repos
    // while keeping any repo containing unimported files (`etag-unused`) intact;
    // once `etag-unused` is removed, the entire `hub` becomes a symlink to
    // SparkNest's hub and every model stays readable through the symlink.
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mount_hub = mp.join("hub");
    let hub = src.join("hub");
    let job = wait_job(
        &c,
        p.hf_import(opts(src.clone(), true, Some(mount_hub.clone()))),
    )
    .await;
    assert_eq!(job.error, None, "{job:?}");
    // `datasets--org--new` was clean -> swapped to symlink; `models--org--old`
    // had `etag-unused` -> kept untouched in place with a note.
    assert!(hub.symlink_metadata().unwrap().is_dir());
    assert!(
        hub.join("datasets--org--new")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(
        hub.join("models--org--old")
            .symlink_metadata()
            .unwrap()
            .is_dir()
    );
    assert_eq!(
        std::fs::read(hub.join("models--org--old/blobs/etag-unused")).unwrap(),
        b"old revision leftovers"
    );
    assert!(
        job.notes.iter().any(|n| n.contains("etag-unused")),
        "{:?}",
        job.notes
    );
    assert!(
        job.notes.iter().any(|n| n.contains("shared blobs left")),
        "{:?}",
        job.notes
    );

    // Removing the unimported blob lets a repeat `--move` swap `models--org--old`
    // as well (while refusing to blindly delete `hub/blobs/ab/abcdef` because
    // `datasets--org--new` was already a symlink on this second run).
    std::fs::remove_file(hub.join("models--org--old/blobs/etag-unused")).unwrap();
    let job = wait_job(
        &c,
        p.hf_import(opts(src.clone(), true, Some(mount_hub.clone()))),
    )
    .await;
    assert_eq!(job.error, None, "{job:?}");
    assert!(
        hub.join("models--org--old")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink(),
        "models--org--old should be replaced by a symlink once etag-unused is removed"
    );
    assert_eq!(
        std::fs::read_link(hub.join("models--org--old")).unwrap(),
        mount_hub.join("models--org--old")
    );
    let h_read = hub.clone();
    let got =
        blk(move || std::fs::read(h_read.join("models--org--old/snapshots/c1/model.bin")).unwrap())
            .await;
    assert_eq!(got, vec![3u8; 3 << 20]);

    // Meanwhile a completely clean cache (no unimported `etag-unused`) moves
    // the entire `hub/` directory to a single symlink in one shot, freeing
    // both classic blobs and hf 2.0 shared blobs completely.
    let clean_root = c.state_dir(1).parent().unwrap().join("hf-home-clean");
    let clean_src = fake_cache(&clean_root);
    std::fs::remove_file(clean_src.join("hub/models--org--old/blobs/etag-unused")).unwrap();
    let job = wait_job(
        &c,
        p.hf_import(opts(clean_src.clone(), true, Some(mount_hub.clone()))),
    )
    .await;
    assert_eq!(job.error, None, "{job:?}");
    let clean_hub = clean_src.join("hub");
    assert!(
        clean_hub
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink(),
        "clean hub should be replaced by a symlink"
    );
    assert_eq!(std::fs::read_link(&clean_hub).unwrap(), mount_hub);
    let h_read2 = clean_hub.clone();
    let got2 = blk(move || {
        std::fs::read(h_read2.join("datasets--org--new/snapshots/c2/train.parquet")).unwrap()
    })
    .await;
    assert_eq!(got2, vec![5u8; 1 << 20]);
}

struct UnmountGuard<'a>(&'a TestCluster, u64);
impl Drop for UnmountGuard<'_> {
    fn drop(&mut self) {
        self.0.node(self.1).unmount();
    }
}

async fn blk<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f).await.unwrap()
}

fn simple_repo(hub: &Path, dir: &str, body: &[u8]) -> PathBuf {
    let m = hub.join(dir);
    write(&m.join("blobs/etag-w"), body);
    std::fs::create_dir_all(m.join("snapshots/c1")).unwrap();
    symlink("../../blobs/etag-w", m.join("snapshots/c1/w.bin")).unwrap();
    write(&m.join("refs/main"), b"c1");
    m
}

fn ls_names(d: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(d)
        .unwrap()
        .flatten()
        .map(|e| {
            format!(
                "{}{}",
                e.file_name().to_string_lossy(),
                std::fs::read_link(e.path())
                    .map(|t| format!(" -> {}", t.display()))
                    .unwrap_or_default()
            )
        })
        .collect();
    v.sort();
    v
}

async fn post_unix(sock: &Path, path: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
    let mut s = tokio::net::UnixStream::connect(sock).await.unwrap();
    let payload = body.to_string();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    let status: u16 = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, serde_json::from_str(body).unwrap())
}

/// HTTP API `POST /v1/hf/import` with `move: true`:
/// - Returns 400 before job creation when the node has no mount or on symlink loops.
/// - Fails closed via pre-import mount/canary check when `mount_hub` is an
///   unmounted local directory, leaving sources and the fake dir untouched.
/// - Succeeds cleanly against a live FUSE mount, replacing `hub` with a symlink.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_http_api_requires_live_mount_and_succeeds_cleanly_when_mounted() {
    let c = ready(1).await;
    let n = c.node(1);
    let root = c.state_dir(1).parent().unwrap().join("hf-move-api");
    let src = fake_cache(&root);
    std::fs::remove_file(src.join("hub/models--org--old/blobs/etag-unused")).unwrap();
    let fake_mnt = c.state_dir(1).parent().unwrap().join("fake-mnt");
    let fake_hub = fake_mnt.join("hub");
    write(&fake_hub.join("sentinel.txt"), b"keep-me");

    // 1. Node with `mountpoint: None` refuses --move with HTTP 400 before creating a job.
    let api_no_mp = nest_api::Api {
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
    let sock_no_mp = c.state_dir(1).join("hf-api-nomp.sock");
    tokio::spawn(nest_api::serve_unix(api_no_mp, sock_no_mp.clone()));
    c.eventually("api up", Duration::from_secs(5), |_| sock_no_mp.exists())
        .await;

    let (status, resp) = post_unix(
        &sock_no_mp,
        "/v1/hf/import",
        serde_json::json!({ "src": src, "move": true, "hf": null }),
    )
    .await;
    assert_eq!(status, 400, "{resp}");
    assert!(
        resp["error"]
            .as_str()
            .is_some_and(|e| e.contains("must have its mount")),
        "{resp}"
    );
    assert!(n.placer.jobs().is_empty());

    // Symlink loop is also refused with HTTP 400 before creating a job.
    let loop_a = c.state_dir(1).parent().unwrap().join("hf-loop-a");
    let loop_b = c.state_dir(1).parent().unwrap().join("hf-loop-b");
    symlink(&loop_b, &loop_a).unwrap();
    symlink(&loop_a, &loop_b).unwrap();
    let (status, resp) = post_unix(
        &sock_no_mp,
        "/v1/hf/import",
        serde_json::json!({ "src": loop_a, "move": true, "hf": null }),
    )
    .await;
    assert_eq!(status, 400, "{resp}");
    assert!(n.placer.jobs().is_empty());

    // 2. Direct `hf_import` targeting an unmounted local directory fails closed
    //    via the pre-import mount/canary check without importing or mutating sources.
    let job = wait_job(
        &c,
        n.placer
            .hf_import(opts(src.clone(), true, Some(fake_hub.clone()))),
    )
    .await;
    assert!(
        job.error
            .as_deref()
            .is_some_and(|e| e.contains("not on a FUSE mount") || e.contains("not a mounted")),
        "{job:?}"
    );
    assert!(src.join("hub").symlink_metadata().unwrap().is_dir());
    assert_eq!(
        std::fs::read(fake_hub.join("sentinel.txt")).unwrap(),
        b"keep-me"
    );
    assert!(lookup(&c, "/hub/models--org--old").is_none());

    // 3. Against a live FUSE mount, POST /v1/hf/import with move=true succeeds cleanly.
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let api_mp = nest_api::Api {
        vfs: n.vfs.clone(),
        push: None,
        placer: n.placer.clone(),
        mountpoint: Some(mp.to_string_lossy().into_owned()),
        hub: "/hub".into(),
        web_token: String::new(),
        web_addr: None,
        host: "node1".into(),
        events: Default::default(),
        refs_cache: Default::default(),
    };
    let sock_mp = c.state_dir(1).join("hf-api-mp.sock");
    tokio::spawn(nest_api::serve_unix(api_mp, sock_mp.clone()));
    c.eventually("api up", Duration::from_secs(5), |_| sock_mp.exists())
        .await;
    let (status, resp) = post_unix(
        &sock_mp,
        "/v1/hf/import",
        serde_json::json!({ "src": src, "move": true, "hf": null }),
    )
    .await;
    assert_eq!(status, 200, "{resp}");
    let job = wait_job(&c, resp["job"].as_u64().unwrap()).await;
    assert_eq!(job.error, None, "{job:?}");
    assert!(
        src.join("hub")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(std::fs::read_link(src.join("hub")).unwrap(), mp.join("hub"));
}

/// From another filesystem the blobs are copied into the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn another_filesystem_is_copied() {
    let shm = Path::new("/dev/shm");
    if !shm.is_dir() {
        return;
    }
    let c = ready(1).await;
    use std::os::unix::fs::MetadataExt;
    if std::fs::metadata(shm).unwrap().dev() == std::fs::metadata(c.state_dir(1)).unwrap().dev() {
        return; // same filesystem here: nothing to prove
    }
    let root = shm.join(format!("nest-hf-{}", std::process::id()));
    let src = fake_cache(&root);
    let p = c.node(1).placer.clone();
    let mut o = opts(src.clone(), false, None);
    o.copy = false;
    let job = wait_job(&c, p.hf_import(o)).await;
    assert!(
        job.notes.iter().any(|n| n.contains("failed")),
        "without copy, another filesystem fails: {:?}",
        job.notes
    );
    assert!(job.error.is_some(), "{job:?}");
    let job = wait_job(&c, p.hf_import(opts(src.clone(), false, None))).await;
    assert!(job.error.is_none(), "{job:?}");
    assert!(
        job.notes.iter().all(|n| n.contains("mirrored")),
        "{:?}",
        job.notes
    );
    assert_eq!(
        read_path(&c, "/hub/models--org--old/snapshots/c1/model.bin").await,
        vec![3u8; 3 << 20]
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A spread import leaves exactly one copy of each blob, handed out over
/// the hosts (the importing node keeps only what it won), all readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn spread_import_leaves_one_copy_spread_over_the_hosts() {
    let c = ready(3).await;
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("hf-spread");
    let m = root.join("hub/models--org--big");
    std::fs::create_dir_all(m.join("snapshots/c1")).unwrap();
    for i in 0..12u8 {
        write(
            &m.join(format!("blobs/etag-{i}")),
            &vec![i; (1 << 20) + i as usize],
        );
        symlink(
            format!("../../blobs/etag-{i}"),
            m.join(format!("snapshots/c1/shard-{i}.bin")),
        )
        .unwrap();
    }
    write(&m.join("refs/main"), b"c1");
    let mut o = opts(root.clone(), false, None);
    o.spread = true;
    let job = wait_job(&c, p.hf_import(o)).await;
    assert!(job.error.is_none(), "{job:?}");
    let conn = c.node(1).meta.open_reader().unwrap();
    let mut hosts = std::collections::HashSet::new();
    for i in 0..12u8 {
        let path = format!("/hub/models--org--big/blobs/etag-{i}");
        let (id, _) = nest_place::selector::resolve_path(&conn, &path).unwrap();
        let a = nest_meta::query::getattr(&conn, id).unwrap().unwrap();
        let live: Vec<u64> = nest_meta::query::replicas(&conn, id)
            .unwrap()
            .into_iter()
            .filter(|r| r.generation == a.generation && r.state == ReplicaState::Live)
            .map(|r| r.store.0)
            .collect();
        assert_eq!(live.len(), 1, "{path}: {live:?}");
        hosts.insert(live[0]);
        assert_eq!(
            read_path(
                &c,
                &format!("/hub/models--org--big/snapshots/c1/shard-{i}.bin")
            )
            .await,
            vec![i; (1 << 20) + i as usize]
        );
    }
    assert!(hosts.len() >= 2, "all blobs on {hosts:?}");
    let ip = p.import_progress(job.id).unwrap();
    assert!(ip.spread_files > 0, "{ip:?}");
    assert_eq!(ip.spread_files + ip.kept_files, 12, "{ip:?}");
}

/// Live stores holding the current generation of `path`'s file.
fn live_stores(c: &TestCluster, path: &str) -> Vec<u64> {
    let conn = c.node(1).meta.open_reader().unwrap();
    let (id, _) = nest_place::selector::resolve_path(&conn, path).unwrap();
    let a = nest_meta::query::getattr(&conn, id).unwrap().unwrap();
    let mut v: Vec<u64> = nest_meta::query::replicas(&conn, id)
        .unwrap()
        .into_iter()
        .filter(|r| r.generation == a.generation && r.state == ReplicaState::Live)
        .map(|r| r.store.0)
        .collect();
    v.sort();
    v
}

/// Into an archive (ADR-055): every blob's one copy is in the archive,
/// hard-linked from a source on its filesystem, none on a host; the models
/// read through the gateway from any host; importing again changes
/// nothing; a host that is not a gateway is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_into_an_archive_links_blobs_there_and_nowhere_else() {
    use std::os::unix::fs::MetadataExt;
    let c = ready(3).await;
    let p = c.node(1).placer.clone();
    // One disk holds both the archive and the cache, like /mnt/scratch.
    let disk = c.state_dir(1).parent().unwrap().join("scratch-disk");
    let archive = disk.join("sparknest");
    std::fs::create_dir_all(&archive).unwrap();
    let r = p
        .add_store("scratch", archive.to_str().unwrap(), &["n1".into()])
        .await
        .unwrap();
    assert!(r.iter().all(|(_, r)| r.is_ok()), "{r:?}");
    let sid = p.stores().await.unwrap()[0].id.0;
    let src = fake_cache(&disk.join("hf"));

    let mut o = opts(src.clone(), false, None);
    o.archive = Some("scratch".into());
    // Only a gateway takes it.
    assert!(c.node(2).placer.archive_here("scratch").is_err());
    let job = wait_job(&c, p.hf_import(o.clone())).await;
    assert!(job.error.is_none(), "{job:?}");
    assert!(
        job.notes.iter().all(|n| n.ends_with(": done")),
        "{:?}",
        job.notes
    );
    c.converge().await;

    for (path, body) in [
        (
            "/hub/models--org--old/snapshots/c1/model.bin",
            vec![3u8; 3 << 20],
        ),
        (
            "/hub/models--org--old/snapshots/c1/sub/config.json",
            b"{\"a\":1}".to_vec(),
        ),
        (
            "/hub/datasets--org--new/snapshots/c2/train.parquet",
            vec![5u8; 1 << 20],
        ),
    ] {
        assert_eq!(read_path(&c, path).await, body, "{path}");
    }
    for blob in [
        "/hub/models--org--old/blobs/etag-weights",
        "/hub/models--org--old/blobs/etag-config",
        "/hub/datasets--org--new/blobs/etag-data",
    ] {
        assert_eq!(live_stores(&c, blob), vec![sid], "{blob}");
    }
    // The archive's object is the source file itself: a hard link.
    let weights = src.join("hub/models--org--old/blobs/etag-weights");
    assert_eq!(std::fs::metadata(&weights).unwrap().nlink(), 2);
    // No blob went into a host's store (refs, written in place, did).
    for n in 1..=3 {
        let big: Vec<_> = c
            .node(n)
            .data
            .store()
            .scan()
            .unwrap()
            .into_iter()
            .filter(|o| o.size > 64)
            .collect();
        assert!(big.is_empty(), "objects on n{n}: {big:?}");
    }
    // A host without a copy reads through the gateway.
    let conn = c.node(3).meta.open_reader().unwrap();
    let (id, _) =
        nest_place::selector::resolve_path(&conn, "/hub/models--org--old/blobs/etag-weights")
            .unwrap();
    let v3 = &c.node(3).vfs;
    let (fh, _) = v3.open(id, 0).await.unwrap();
    assert_eq!(v3.read(fh, (3 << 20) - 4, 16).await.unwrap(), vec![3u8; 4]);
    v3.release(fh, None).await;

    // Again: everything is there already.
    let job = wait_job(&c, p.hf_import(o)).await;
    assert!(job.error.is_none(), "{job:?}");
    let ip = p.import_progress(job.id).unwrap();
    assert_eq!(ip.files, 0, "{ip:?}");
    assert_eq!(
        live_stores(&c, "/hub/models--org--old/blobs/etag-weights"),
        vec![sid]
    );
}

/// From another filesystem the blobs are copied into the archive; a blob
/// the cluster already has on a host gains the archive's copy beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_into_an_archive_copies_from_another_filesystem() {
    let shm = Path::new("/dev/shm");
    if !shm.is_dir() {
        return;
    }
    let c = ready(1).await;
    use std::os::unix::fs::MetadataExt;
    if std::fs::metadata(shm).unwrap().dev() == std::fs::metadata(c.state_dir(1)).unwrap().dev() {
        return;
    }
    let p = c.node(1).placer.clone();
    let archive = c.state_dir(1).join("archive");
    std::fs::create_dir_all(&archive).unwrap();
    p.add_store("nas", archive.to_str().unwrap(), &["n1".into()])
        .await
        .unwrap();
    let sid = p.stores().await.unwrap()[0].id.0;
    let root = shm.join(format!("nest-hf-archive-{}", std::process::id()));
    let src = fake_cache(&root);
    // The model is already on this host (an ordinary import); the dataset
    // is not.
    let mut first = opts(src.join("hub/models--org--old"), false, None);
    first.copy = true;
    assert!(wait_job(&c, p.hf_import(first)).await.error.is_none());
    let mut o = opts(src.clone(), false, None);
    o.archive = Some("nas".into());
    let job = wait_job(&c, p.hf_import(o)).await;
    assert!(job.error.is_none(), "{job:?}");
    c.converge().await;
    assert_eq!(
        live_stores(&c, "/hub/models--org--old/blobs/etag-weights"),
        vec![1, sid],
        "an archive copy beside the host's"
    );
    assert_eq!(
        live_stores(&c, "/hub/datasets--org--new/blobs/etag-data"),
        vec![sid]
    );
    assert_eq!(
        read_path(&c, "/hub/datasets--org--new/snapshots/c2/train.parquet").await,
        vec![5u8; 1 << 20]
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The name the Hub gives a large file's blob: its SHA-256.
fn sha(body: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(body)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A staged cache of `org/m` holding one revision, as an upload leaves it:
/// blobs named by SHA-256, one snapshot, one ref.
fn staged_revision(root: &Path, commit: &str, branch: &str, files: &[(&str, &[u8])]) -> PathBuf {
    let m = root.join("models--org--m");
    std::fs::create_dir_all(m.join("snapshots").join(commit)).unwrap();
    for (name, body) in files {
        let blob = sha(body);
        write(&m.join("blobs").join(&blob), body);
        symlink(
            format!("../../blobs/{blob}"),
            m.join("snapshots").join(commit).join(name),
        )
        .unwrap();
    }
    write(&m.join("refs").join(branch), commit.as_bytes());
    m
}

/// `nest hf import --offline --no-copy`.
fn offline(src: PathBuf) -> HfImportOptions {
    HfImportOptions {
        copy: false,
        ..opts(src, false, None)
    }
}

fn lookup(c: &TestCluster, path: &str) -> Option<FileAttr> {
    let conn = c.node(1).meta.open_reader().unwrap();
    let (id, _) = nest_place::selector::resolve_path(&conn, path).ok()?;
    nest_meta::query::getattr(&conn, id).unwrap()
}

async fn dir_id(c: &TestCluster, path: &str) -> FileId {
    let mut id = FileId::ROOT;
    let mut at = String::new();
    for comp in path.split('/').filter(|x| !x.is_empty()) {
        at = format!("{at}/{comp}");
        id = match lookup(c, &at) {
            Some(a) => a.id,
            None => {
                let v = &c.node(1).vfs;
                v.mkdir(id, comp.as_bytes(), 0o755).await.unwrap().id
            }
        };
    }
    id
}

/// Point `org/m`'s blob `name` at `target`, replacing what is there.
async fn relink(c: &TestCluster, name: &str, target: &str) {
    let v = &c.node(1).vfs;
    let blobs = dir_id(c, "/hub/models--org--m/blobs").await;
    if lookup(c, &format!("/hub/models--org--m/blobs/{name}")).is_some() {
        v.unlink(blobs, name.as_bytes()).await.unwrap();
    }
    v.symlink(blobs, name.as_bytes(), target.as_bytes())
        .await
        .unwrap();
}

/// Move `org/m`'s blob of `body` into the hub's shared store and leave a
/// link, as huggingface_hub ≥ 1.32 (and an import's last step) does.
/// Returns the shared path.
async fn share_blob(c: &TestCluster, body: &[u8]) -> String {
    let name = sha(body);
    // Its Xet hash: any other 64 hex digits.
    let xet = sha(name.as_bytes());
    let blobs = dir_id(c, "/hub/models--org--m/blobs").await;
    let shared = dir_id(c, &format!("/hub/blobs/{}", &xet[..2])).await;
    c.node(1)
        .vfs
        .rename(
            blobs,
            name.as_bytes(),
            shared,
            xet.as_bytes(),
            Default::default(),
        )
        .await
        .unwrap();
    relink(c, &name, &format!("../../blobs/{}/{xet}", &xet[..2])).await;
    format!("/hub/blobs/{}/{xet}", &xet[..2])
}

/// The first revision of `org/m` imported, its weights in the shared store.
async fn first_revision(c: &TestCluster, root: &Path, a: &[u8], b: &[u8]) {
    let src = staged_revision(root, "c1", "main", &[("a.bin", a), ("b.bin", b)]);
    let job = wait_job(c, c.node(1).placer.hf_import(offline(src))).await;
    assert_eq!(job.error, None, "{job:?}");
    share_blob(c, a).await;
    share_blob(c, b).await;
}

/// A second revision (#1306): files it shares with the first are links into
/// the hub's shared store by then and count as there; so does everything
/// when the same revision comes again, and nothing of a revision that
/// shares no file.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_later_revision_imports_beside_blobs_in_the_shared_store() {
    let c = ready(2).await;
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("stage");
    let (a, b, d, e) = (
        vec![1u8; 2 << 20],
        vec![2u8; 1 << 20],
        vec![4u8; 1 << 20],
        vec![5u8; 1 << 20],
    );
    first_revision(&c, &root.join("1"), &a, &b).await;
    let base = "/hub/models--org--m";

    let second = staged_revision(
        &root.join("2"),
        "c2",
        "low",
        &[("a.bin", &a), ("b.bin", &b), ("d.bin", &d)],
    );
    let job = wait_job(&c, p.hf_import(offline(second.clone()))).await;
    assert_eq!(job.error, None, "{job:?}");
    let ip = p.import_progress(job.id).unwrap();
    assert_eq!((ip.files, ip.skipped), (1, 2), "{ip:?}");
    for (name, body) in [("a.bin", &a), ("b.bin", &b), ("d.bin", &d)] {
        assert_eq!(
            &read_path(&c, &format!("{base}/snapshots/c2/{name}")).await,
            body
        );
    }
    assert_eq!(read_path(&c, &format!("{base}/refs/low")).await, b"c2");
    let kept = lookup(&c, &format!("{base}/blobs/{}", sha(&a))).unwrap();
    assert_eq!(kept.kind, FileKind::Symlink, "the link stays as it was");

    let job = wait_job(&c, p.hf_import(offline(second))).await;
    assert_eq!(job.error, None, "{job:?}");
    let ip = p.import_progress(job.id).unwrap();
    assert_eq!((ip.files, ip.skipped), (0, 3), "{ip:?}");

    let third = staged_revision(&root.join("3"), "c3", "other", &[("e.bin", &e)]);
    let job = wait_job(&c, p.hf_import(offline(third))).await;
    assert_eq!(job.error, None, "{job:?}");
    let ip = p.import_progress(job.id).unwrap();
    assert_eq!((ip.files, ip.skipped), (1, 0), "{ip:?}");
    assert_eq!(
        read_path(&c, &format!("{base}/snapshots/c3/e.bin")).await,
        e
    );
    assert_eq!(read_path(&c, &format!("{base}/refs/other")).await, b"c3");
}

/// A shared blob only another host holds gains this host's copy, and an
/// archive's, as a repo's own blob does.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_shared_blob_is_adopted_like_a_repos_own() {
    let c = ready(2).await;
    let root = c.state_dir(1).parent().unwrap().join("stage");
    let a = vec![1u8; 2 << 20];
    let src = staged_revision(&root, "c1", "main", &[("a.bin", &a)]);
    let job = c.node(2).placer.hf_import(offline(src.clone()));
    c.eventually("n2's import", Duration::from_secs(30), |c| {
        c.node(2).placer.job(job).is_some_and(|j| j.finished)
    })
    .await;
    c.converge().await;
    let shared = share_blob(&c, &a).await;
    assert_eq!(live_stores(&c, &shared), [2]);

    let p = c.node(1).placer.clone();
    let job = wait_job(&c, p.hf_import(offline(src.clone()))).await;
    assert_eq!(job.error, None, "{job:?}");
    assert_eq!(p.import_progress(job.id).unwrap().adopted, 1);
    assert_eq!(live_stores(&c, &shared), [1, 2]);

    let archive = root.join("archive");
    std::fs::create_dir_all(&archive).unwrap();
    p.add_store("nas", archive.to_str().unwrap(), &["n1".into()])
        .await
        .unwrap();
    let sid = p.stores().await.unwrap()[0].id.0;
    let mut o = offline(src);
    o.archive = Some("nas".into());
    let job = wait_job(&c, p.hf_import(o)).await;
    assert_eq!(job.error, None, "{job:?}");
    assert_eq!(live_stores(&c, &shared), [1, 2, sid]);
}

/// One of three files cannot be placed: whatever is in its place (a file or
/// link with other content, a link to nothing, one that leaves the shared
/// store), the job fails, names it, and leaves no snapshot or ref.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn one_file_of_three_that_cannot_be_placed_fails_the_job() {
    let c = ready(1).await;
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("stage");
    let (a, b, d) = (vec![1u8; 2 << 20], vec![2u8; 1 << 20], vec![4u8; 1 << 20]);
    first_revision(&c, &root.join("1"), &a, &b).await;
    let other = {
        let l = lookup(&c, &format!("/hub/models--org--m/blobs/{}", sha(&b))).unwrap();
        let conn = c.node(1).meta.open_reader().unwrap();
        let t = nest_meta::query::readlink(&conn, l.id).unwrap().unwrap();
        String::from_utf8(t).unwrap()
    };
    // The right content, but outside the shared store.
    let stray = root.join("stray");
    write(&stray.join("a.bin"), &a);
    let job = p.import(nest_place::import::ImportOptions {
        src: stray,
        dst: "/data".into(),
        r#move: false,
        seal: nest_place::import::SealMode::None,
        copy: false,
    });
    assert_eq!(wait_job(&c, job).await.error, None);
    // From the root, the shared path of `a` names another file of its size;
    // only read as relative would the link lead to `a` itself.
    let xet = sha(sha(&a).as_bytes());
    let rooted = root.join("rooted");
    write(&rooted.join(&xet), &vec![9u8; a.len()]);
    let job = p.import(nest_place::import::ImportOptions {
        src: rooted,
        dst: format!("/blobs/{}", &xet[..2]),
        r#move: false,
        seal: nest_place::import::SealMode::None,
        copy: false,
    });
    assert_eq!(wait_job(&c, job).await.error, None);
    let absolute = format!("/../../blobs/{}/{xet}", &xet[..2]);

    let src = staged_revision(
        &root.join("2"),
        "c2",
        "low",
        &[("a.bin", &a), ("b.bin", &b), ("d.bin", &d)],
    );
    for (target, why) in [
        (other.as_str(), "left alone"),
        ("../../blobs/00/gone", "not found"),
        (absolute.as_str(), "an absolute path"),
        (
            "../../../data/a.bin",
            "not to a file in the hub's shared store",
        ),
        ("../../blobs", "not to a file in the hub's shared store"),
    ] {
        relink(&c, &sha(&a), target).await;
        let job = wait_job(&c, p.hf_import(offline(src.clone()))).await;
        let failed = &job.hosts["n1"].failed;
        assert_eq!(failed.len(), 1, "{target}: {job:?}");
        assert!(
            failed[0].1.contains(&sha(&a)) && failed[0].1.contains(why),
            "{target}: {failed:?}"
        );
        assert!(
            job.error.as_ref().is_some_and(|e| e.contains(&sha(&a))),
            "{target}: {job:?}"
        );
        assert!(lookup(&c, "/hub/models--org--m/snapshots/c2").is_none());
        assert!(lookup(&c, "/hub/models--org--m/refs/low").is_none());
    }

    // `nest import` of the same tree judges the blob the same way.
    let tree = nest_place::import::ImportOptions {
        src: src.clone(),
        dst: "/hub/models--org--m".into(),
        r#move: false,
        seal: nest_place::import::SealMode::Blobs,
        copy: false,
    };
    let job = wait_job(&c, p.import(tree.clone())).await;
    assert!(job.error.is_some(), "{job:?}");
    relink(&c, &sha(&a), &format!("../../blobs/{}/{xet}", &xet[..2])).await;
    let job = wait_job(&c, p.import(tree)).await;
    assert_eq!(job.error, None, "{job:?}");

    // Every blob in place, but a snapshot entry that leads nowhere.
    let v = &c.node(1).vfs;
    let snap = dir_id(&c, "/hub/models--org--m/snapshots/c2").await;
    v.unlink(snap, b"d.bin").await.unwrap();
    v.symlink(snap, b"d.bin", b"../../blobs/gone")
        .await
        .unwrap();
    let job = wait_job(&c, p.hf_import(offline(src.clone()))).await;
    assert!(
        job.error
            .as_ref()
            .is_some_and(|e| e.contains("did not verify")),
        "{job:?}"
    );
    v.unlink(snap, b"d.bin").await.unwrap();
    let job = wait_job(&c, p.hf_import(offline(src))).await;
    assert_eq!(job.error, None, "{job:?}");
}

/// A cancel arriving while `hf import --spread` waits for the last handoff
/// (#1456): the job stops cleanly, all source files remain untouched regular
/// files, and re-running without cancel completes cleanly.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cancelled_spread_import_during_the_last_handoff_leaves_sources_untouched() {
    let c = ready(3).await;
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("hf-spread-cancel");
    let m = root.join("hub/models--org--big");
    std::fs::create_dir_all(m.join("snapshots/c1")).unwrap();
    for i in 0..12u8 {
        write(
            &m.join(format!("blobs/etag-{i}")),
            &vec![i; (1 << 20) + i as usize],
        );
        symlink(
            format!("../../blobs/etag-{i}"),
            m.join(format!("snapshots/c1/shard-{i}.bin")),
        )
        .unwrap();
    }
    write(&m.join("refs/main"), b"c1");

    // Pause `Placer::spread` inside `small_kept` and synchronize via
    // `before_final_handoff` right when `hfimport::run` has finished verifying
    // the repo and is entering `finish_handoff`, avoiding any wall-clock race.
    let (at_spread, go_spread) = hold_walk(&c, "small_kept");
    let (handoff_tx, at_handoff) = mpsc::channel();
    *p.before_final_handoff.0.lock().unwrap() = Some(Box::new(move || {
        let _ = handoff_tx.send(());
    }));
    let mut o = opts(root.clone(), false, None);
    o.spread = true;
    let id = p.hf_import(o.clone());

    wait_held(at_handoff).await;
    wait_held(at_spread).await;

    p.cancel_job(id).await.unwrap();
    drop(go_spread);

    let job = wait_job(&c, id).await;
    assert!(job.cancelled, "{job:?}");
    let err = job.error.as_deref().unwrap_or("");
    assert!(
        err.contains("cancelled") && err.contains("sources untouched"),
        "{job:?}"
    );
    assert!(
        job.notes
            .iter()
            .any(|n| n.contains("org/big") && !n.contains("moved")),
        "expected verified repo in notes: {:?}",
        job.notes
    );

    // Sources must remain regular directories and regular files.
    let hub = root.join("hub");
    let hub_md = std::fs::symlink_metadata(&hub).unwrap();
    assert!(hub_md.is_dir() && !hub_md.file_type().is_symlink());
    let repo_md = std::fs::symlink_metadata(&m).unwrap();
    assert!(repo_md.is_dir() && !repo_md.file_type().is_symlink());
    for i in 0..12u8 {
        let blob = m.join(format!("blobs/etag-{i}"));
        let md = std::fs::symlink_metadata(&blob).unwrap();
        assert!(
            md.is_file() && !md.file_type().is_symlink(),
            "blob {i} must stay a regular file"
        );
        assert_eq!(md.len(), (1 << 20) + i as u64);
    }
    let root_entries: Vec<_> = std::fs::read_dir(&root)
        .unwrap()
        .flatten()
        .map(|e| e.file_name())
        .collect();
    assert_eq!(root_entries, [std::ffi::OsString::from("hub")]);

    // The imported data is safely in the cluster.
    assert_eq!(
        read_path(&c, "/hub/models--org--big/snapshots/c1/shard-0.bin").await,
        vec![0u8; 1 << 20]
    );

    // Normal non-cancelled `--spread` on the same source completes cleanly.
    let job2 = wait_job(&c, p.hf_import(o)).await;
    assert_eq!(job2.error, None, "{job2:?}");
    assert!(
        job2.notes
            .iter()
            .all(|n| n.contains("org/big") && !n.contains("moved")),
        "{:?}",
        job2.notes
    );
    assert!(hub.symlink_metadata().unwrap().is_dir());
}

/// A cancel arriving between repos of a multi-repo `hf import`:
/// already-verified repos stay in the cluster, later repos are skipped, and
/// all sources stay untouched regular directories/files.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cancelled_multi_repo_import_between_repos_leaves_all_sources_untouched() {
    let c = ready(2).await;
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("hf-multi-cancel");
    let src = fake_cache(&root);

    // Pause during repo 1's post-verification `fill_small_files` walk.
    let (at, go_on) = hold_walk(&c, "fill_small_files");
    let id = p.hf_import(opts(src.clone(), false, None));
    wait_held(at).await;
    p.cancel_job(id).await.unwrap();
    drop(go_on);

    let job = wait_job(&c, id).await;
    assert!(job.cancelled, "{job:?}");
    let err = job.error.as_deref().unwrap_or("");
    assert!(
        err.contains("cancelled") && err.contains("sources untouched"),
        "{job:?}"
    );
    // Repo 1 (`datasets--org--new`, sorted before `models--org--old`) verified
    // before the cancel, and repo 2 was skipped.
    assert_eq!(job.notes.len(), 1, "{:?}", job.notes);
    assert!(
        job.notes[0].contains("org/new") && !job.notes[0].contains("moved"),
        "{:?}",
        job.notes
    );
    assert!(lookup(&c, "/hub/datasets--org--new/refs/main").is_some());
    assert!(lookup(&c, "/hub/models--org--old").is_none());
    assert!(src.join("hub").symlink_metadata().unwrap().is_dir());
    assert!(
        src.join("hub/datasets--org--new")
            .symlink_metadata()
            .unwrap()
            .is_dir()
    );
    assert!(
        src.join("hub/models--org--old")
            .symlink_metadata()
            .unwrap()
            .is_dir()
    );
    assert!(
        src.join("hub/models--org--old/blobs/etag-weights")
            .symlink_metadata()
            .unwrap()
            .is_file()
    );
    assert!(
        src.join("hub/blobs/ab/abcdef")
            .symlink_metadata()
            .unwrap()
            .is_file()
    );
}

/// Non-cancelled import when one of two repos fails: the verified repo lands
/// cleanly, the failed repo fails the job, and all sources remain untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn partial_import_when_one_repo_fails_reports_it_and_leaves_sources_untouched() {
    let c = ready(1).await;
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("hf-partial-import");
    let hub = root.join("hub");

    // Pre-seed a broken blob symlink in the hub for `models--org--m` so that
    // repo fails placement while `datasets--org--good` succeeds.
    let bad_body = vec![7u8; 1 << 20];
    let bad_sha = sha(&bad_body);
    relink(&c, &bad_sha, "../../blobs/00/gone").await;

    staged_revision(&hub, "c1", "main", &[("a.bin", &bad_body)]);
    let good = hub.join("datasets--org--good");
    write(&good.join("blobs/etag-good"), &vec![4u8; 1 << 20]);
    std::fs::create_dir_all(good.join("snapshots/c2")).unwrap();
    symlink("../../blobs/etag-good", good.join("snapshots/c2/data.bin")).unwrap();
    write(&good.join("refs/main"), b"c2");

    let job = wait_job(&c, p.hf_import(opts(root.clone(), false, None))).await;
    assert!(
        job.error.is_some(),
        "failed repo must fail the job: {job:?}"
    );
    assert!(!job.cancelled, "{job:?}");
    assert!(
        job.notes
            .iter()
            .any(|n| n.contains("org/good") && !n.contains("failed") && !n.contains("moved")),
        "{:?}",
        job.notes
    );
    assert!(
        job.notes
            .iter()
            .any(|n| n.contains("org/m") && n.contains("failed") && !n.contains("moved")),
        "{:?}",
        job.notes
    );

    assert!(hub.symlink_metadata().unwrap().is_dir());
    assert!(good.symlink_metadata().unwrap().is_dir());
    let bad_dir = hub.join("models--org--m");
    assert!(bad_dir.symlink_metadata().unwrap().is_dir());
    assert!(
        bad_dir
            .join("blobs")
            .join(&bad_sha)
            .symlink_metadata()
            .unwrap()
            .is_file()
    );
}

/// Repeat `--move` after the source became a symlink to the SparkNest hub —
/// tested for whole `hub`, single `models--*`, and `HF_HOME` with symlinked
/// `hub/` (both raw symlink and canonicalized target) — MUST be refused
/// without modifying or deleting the hub.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_repeat_on_symlinked_hub_hf_home_and_single_repo_is_refused() {
    for single in [false, true] {
        let c = ready(1).await;
        let mp = c
            .mount(1)
            .expect("FUSE (/dev/fuse) required for hf import --move tests");
        let _u = UnmountGuard(&c, 1);
        let mh = mp.join("hub");
        let p = c.node(1).placer.clone();
        let root = c.state_dir(1).parent().unwrap().join("cache");
        let hub = root.join("hub");
        let r = simple_repo(&hub, "models--org--a", &vec![9u8; 100_000]);
        let src = if single { r.clone() } else { hub.clone() };

        let j = wait_job(&c, p.hf_import(opts(src.clone(), true, Some(mh.clone())))).await;
        assert_eq!(j.error, None, "single={single} first: {j:?}");
        assert!(src.symlink_metadata().unwrap().file_type().is_symlink());

        let s2 = src.clone();
        let real = blk(move || std::fs::canonicalize(s2).unwrap()).await;
        let mut repeats = vec![real, src.clone()];
        if !single {
            repeats.push(root.clone());
        }
        for again in repeats {
            let j = wait_job(&c, p.hf_import(opts(again.clone(), true, Some(mh.clone())))).await;
            assert!(
                j.error.is_some(),
                "single={single} repeat on {} must fail: {j:?}",
                again.display()
            );
            let f = mh.join("models--org--a/snapshots/c1/w.bin");
            let data = blk(move || std::fs::read(f).unwrap()).await;
            assert_eq!(data, vec![9u8; 100_000]);
            assert_eq!(
                lookup(&c, "/hub/models--org--a/blobs/etag-w").map(|a| a.size),
                Some(100_000)
            );
            let mp_check = mp.clone();
            let hub_is_dir =
                blk(move || mp_check.join("hub").symlink_metadata().unwrap().is_dir()).await;
            assert!(hub_is_dir, "hub on mount must stay a real directory");
        }
    }
}

/// The same cluster hub reached through a second node's FUSE mount (`mp2/hub`),
/// a cluster symlink (`mp2/hub2 -> hub`), the mount root (`mp2`), and a repo
/// inside the cluster symlink (`mp2/hub2/models--org--b`) MUST ALL be refused
/// before any swap, leaving the hub, private folders, and both models intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_refuses_second_cluster_mount_cluster_symlink_mount_root_and_subdir() {
    let c = ready(2).await;
    let mp1 = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u1 = UnmountGuard(&c, 1);
    let mp2 = c
        .mount(2)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u2 = UnmountGuard(&c, 2);
    let mh = mp1.join("hub");
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("cache");
    simple_repo(&root.join("hub"), "models--org--a", &vec![9u8; 100_000]);
    simple_repo(&root.join("hub"), "models--org--b", &vec![8u8; 100_000]);
    let j = wait_job(&c, p.hf_import(opts(root, true, Some(mh.clone())))).await;
    assert_eq!(j.error, None, "{j:?}");

    let m1 = mp1.clone();
    blk(move || {
        write(&m1.join("hub/private/x.bin"), b"private-only-copy");
        symlink("hub", m1.join("hub2")).unwrap();
    })
    .await;
    c.converge().await;

    for src in [
        mp2.join("hub"),
        mp2.join("hub2"),
        mp2.clone(),
        mp2.join("hub/models--org--a"),
        mp2.join("hub2/models--org--b"),
    ] {
        let j = wait_job(&c, p.hf_import(opts(src.clone(), true, Some(mh.clone())))).await;
        assert!(
            j.error.is_some(),
            "second-mount alias {} must be refused: {j:?}",
            src.display()
        );
        assert_eq!(
            lookup(&c, "/hub/models--org--a/blobs/etag-w").map(|a| a.size),
            Some(100_000)
        );
        assert_eq!(
            lookup(&c, "/hub/models--org--b/blobs/etag-w").map(|a| a.size),
            Some(100_000)
        );
        assert_eq!(
            read_path(&c, "/hub/private/x.bin").await,
            b"private-only-copy"
        );
        let m1_c = mp1.clone();
        assert!(
            blk(move || m1_c.join("hub").symlink_metadata().unwrap().is_dir()).await,
            "hub must stay a real directory after refusing {}",
            src.display()
        );
    }
}

/// A second cluster mount placed INSIDE the source tree (`models--org--a/trees`)
/// MUST be refused before touching any file; neither the cluster's private file
/// nor the imported model nor the source tree may be mutated.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_refuses_nested_mount_inside_source_tree() {
    let c = ready(2).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u1 = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("cache");
    let mp1 = mp.clone();
    blk(move || write(&mp1.join("private/only.bin"), b"only copy")).await;

    let r = simple_repo(&root.join("hub"), "models--org--a", &vec![9u8; 100_000]);
    let inner = r.join("trees");
    std::fs::create_dir_all(&inner).unwrap();
    c.node(2)
        .mount_at(&inner)
        .expect("FUSE (/dev/fuse) required for nested mount test");
    let _u2 = UnmountGuard(&c, 2);

    let j = wait_job(&c, p.hf_import(opts(root.clone(), true, Some(mh.clone())))).await;
    assert!(j.error.is_some(), "nested mount must be refused: {j:?}");
    assert_eq!(read_path(&c, "/private/only.bin").await, b"only copy");
    assert!(
        root.join("hub/models--org--a/blobs/etag-w")
            .symlink_metadata()
            .unwrap()
            .is_file()
    );
}

/// Private folders, extra files inside a repo, and a repo downloaded
/// concurrently during import MUST ALL survive untouched.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_preserves_unimported_private_folders_and_concurrent_downloads() {
    let c = ready(1).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("cache");
    let hub = root.join("hub");
    let r = simple_repo(&hub, "models--org--a", &vec![9u8; 100_000]);
    write(&hub.join("my-finetune/adapter.bin"), b"only copy");
    write(&r.join("notes.txt"), b"only copy 2");

    let (at, go) = hold_walk(&c, "fill_small_files");
    let id = p.hf_import(opts(root.clone(), true, Some(mh)));
    wait_held(at).await;
    simple_repo(&hub, "models--org--late", b"downloaded during the import");
    drop(go);

    let j = wait_job(&c, id).await;
    assert_eq!(j.error, None, "{j:?}");
    assert!(hub.symlink_metadata().unwrap().is_dir());
    assert_eq!(
        std::fs::read(hub.join("my-finetune/adapter.bin")).unwrap(),
        b"only copy"
    );
    assert_eq!(std::fs::read(r.join("notes.txt")).unwrap(), b"only copy 2");
    assert_eq!(
        std::fs::read(hub.join("models--org--late/blobs/etag-w")).unwrap(),
        b"downloaded during the import"
    );
    assert!(lookup(&c, "/hub/models--org--late").is_none());
    assert!(lookup(&c, "/hub/my-finetune").is_none());
}

/// Ordinary HF housekeeping, partial repeat, `.incomplete`, shared blobs beside
/// private folders, and user files dropped into `trees/`, `.locks/`, `.no_exist/`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_ordinary_cache_housekeeping_partial_repeat_incomplete_shared_private_and_user_files()
{
    let c = ready(1).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let p = c.node(1).placer.clone();
    let base = c.state_dir(1).parent().unwrap().to_path_buf();

    // 1. Ordinary HF housekeeping files (+ `trees/c1.json`) are all freed cleanly.
    for (name, extra, body) in [
        (
            "cachedir",
            "CACHEDIR.TAG",
            b"Signature: 8a477f597d28d172789f06886806bc55\n".as_slice(),
        ),
        ("locks", ".locks/models--org--a/etag-w.lock", b""),
        (
            "trees",
            "models--org--a/trees/c1.json",
            b"{\"format_version\":1}",
        ),
        ("no_exist", "models--org--a/.no_exist/c1/missing.json", b""),
        ("marker", "blobs/.huggingface-shared-blobs", b""),
    ] {
        let root = base.join(format!("ord-{name}"));
        let hub = root.join("hub");
        simple_repo(&hub, "models--org--a", &vec![9u8; 100_000]);
        write(&hub.join(extra), body);
        let j = wait_job(&c, p.hf_import(opts(root.clone(), true, Some(mh.clone())))).await;
        assert_eq!(j.error, None, "ordinary {name}: {j:?}");
        assert_eq!(
            ls_names(&root),
            vec![format!("hub -> {}", mh.display())],
            "ordinary {name}: old cache must be completely freed"
        );
    }

    // 2. Partial move of one repo, then whole cache, then 3rd run refused.
    let part = base.join("partial");
    let part_hub = part.join("hub");
    let a = simple_repo(&part_hub, "models--org--a", &vec![9u8; 100_000]);
    simple_repo(&part_hub, "models--org--b", &vec![8u8; 100_000]);
    let j = wait_job(&c, p.hf_import(opts(a.clone(), true, Some(mh.clone())))).await;
    assert_eq!(j.error, None, "{j:?}");
    assert!(a.symlink_metadata().unwrap().file_type().is_symlink());
    let j = wait_job(&c, p.hf_import(opts(part.clone(), true, Some(mh.clone())))).await;
    assert_eq!(j.error, None, "{j:?}");
    assert_eq!(ls_names(&part), vec![format!("hub -> {}", mh.display())]);
    let j = wait_job(&c, p.hf_import(opts(part.clone(), true, Some(mh.clone())))).await;
    assert!(
        j.error.is_some(),
        "3rd run on already-moved cache must refuse: {j:?}"
    );

    // 3. One `.incomplete` file in one of two repos: clean repo moves, other stays in place.
    let inc = base.join("incomplete-one");
    let inc_a = simple_repo(&inc.join("hub"), "models--org--a", &vec![9u8; 100_000]);
    let inc_b = simple_repo(&inc.join("hub"), "models--org--b", &vec![8u8; 100_000]);
    write(&inc_b.join("blobs/zzz.incomplete"), b"half");
    let j = wait_job(&c, p.hf_import(opts(inc.clone(), true, Some(mh.clone())))).await;
    assert_eq!(j.error, None, "{j:?}");
    assert!(
        inc_a.symlink_metadata().unwrap().file_type().is_symlink(),
        "clean repo `a` should be freed even though `b` has .incomplete"
    );
    assert!(inc_b.symlink_metadata().unwrap().is_dir());
    assert_eq!(
        std::fs::read(inc_b.join("blobs/zzz.incomplete")).unwrap(),
        b"half"
    );
    assert!(
        j.notes.iter().any(|n| n.contains("zzz.incomplete")),
        "{:?}",
        j.notes
    );

    // 4. Shared blobs beside a private folder: note names leftover `hub/blobs`.
    let sp = base.join("shared-private");
    fake_cache(&sp);
    write(&sp.join("hub/my-finetune/a.bin"), b"mine");
    let j = wait_job(&c, p.hf_import(opts(sp.clone(), true, Some(mh.clone())))).await;
    assert_eq!(j.error, None, "{j:?}");
    assert!(
        sp.join("hub/datasets--org--new")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        std::fs::read(sp.join("hub/my-finetune/a.bin")).unwrap(),
        b"mine"
    );
    assert!(
        j.notes.iter().any(|n| n.contains("shared blobs left")),
        "{:?}",
        j.notes
    );

    // 5. User files in `trees/`, `.locks/`, `.no_exist/` are NOT treated as housekeeping.
    for (tag, rel, body) in [
        (
            "trees-txt",
            "models--org--a/trees/my-notes.txt",
            b"only copy".as_slice(),
        ),
        ("locks-nonempty", ".locks/models--org--a/a.lock", b"secret"),
        (
            "noexist-nonempty",
            "models--org--a/.no_exist/c1/secret.bin",
            b"secret",
        ),
    ] {
        let dir = base.join(format!("user-{tag}"));
        let hub = dir.join("hub");
        simple_repo(&hub, "models--org--a", &vec![9u8; 100_000]);
        write(&hub.join(rel), body);
        let j = wait_job(&c, p.hf_import(opts(dir.clone(), true, Some(mh.clone())))).await;
        assert_eq!(j.error, None, "{tag}: {j:?}");
        assert_eq!(
            std::fs::read(hub.join(rel)).unwrap(),
            body,
            "{tag}: user file {rel} must survive untouched"
        );
    }
}

/// Zero-checksum adoption + `--move` contract:
/// - When a file is ALREADY in SparkNest (held on `n2`, same name+size),
///   running `hf import --move` on `n1` adopts cleanly and replaces/deletes
///   the source (works both same-filesystem and cross-filesystem, and tolerates
///   trailing newlines in `refs/main`).
/// - When a source blob has a DIFFERENT size from the cluster's existing blob,
///   import fails cleanly with ZERO source mutation.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_already_in_cluster_deletes_source_and_size_mismatch_refuses() {
    let c = ready(2).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let base = c.state_dir(1).parent().unwrap().to_path_buf();
    let p = c.node(1).placer.clone();

    // Seed on node 2 first.
    let s1 = base.join("n2-seed/hub");
    let payload = vec![0x42u8; 2 << 20];
    simple_repo(&s1, "models--org--already", &payload);
    let j2 = c.node(2).placer.hf_import(offline(s1));
    c.eventually("n2 import", Duration::from_secs(30), |c| {
        c.node(2).placer.job(j2).is_some_and(|j| j.finished)
    })
    .await;
    assert_eq!(c.node(2).placer.job(j2).unwrap().error, None);
    c.converge().await;
    assert_eq!(
        live_stores(&c, "/hub/models--org--already/blobs/etag-w"),
        vec![2]
    );

    // 1. Node 1 runs `--move` on a duplicate cache (including trailing `\n` in refs/main):
    //    adopts by name+size, verifies live replica + nlink >= 2, replaces with symlink.
    let dup = base.join("n1-dup");
    let dup_hub = dup.join("hub");
    let dr = simple_repo(&dup_hub, "models--org--already", &payload);
    write(&dr.join("refs/main"), b"c1\n");
    let j = wait_job(&c, p.hf_import(opts(dup.clone(), true, Some(mh.clone())))).await;
    assert_eq!(j.error, None, "already-in-cluster move must succeed: {j:?}");
    assert!(dup_hub.symlink_metadata().unwrap().file_type().is_symlink());
    assert_eq!(ls_names(&dup), vec![format!("hub -> {}", mh.display())]);
    assert_eq!(
        read_path(&c, "/hub/models--org--already/snapshots/c1/w.bin").await,
        payload
    );

    // 2. Size mismatch refuses cleanly with ZERO source mutation.
    let bad = base.join("size-mismatch");
    let bad_hub = bad.join("hub");
    simple_repo(&bad_hub, "models--org--already", b"shorter");
    let j = wait_job(&c, p.hf_import(opts(bad.clone(), true, Some(mh.clone())))).await;
    assert!(j.error.is_some(), "size mismatch must refuse --move: {j:?}");
    assert!(bad_hub.symlink_metadata().unwrap().is_dir());
    assert_eq!(
        std::fs::read(bad_hub.join("models--org--already/blobs/etag-w")).unwrap(),
        b"shorter"
    );

    // 3. Cross-filesystem duplicate when cluster already holds the file:
    //    `adopt_local` skips (EXDEV), live replica exists on cluster -> `--move` frees source!
    let shm = Path::new("/dev/shm");
    if shm.is_dir() {
        use std::os::unix::fs::MetadataExt;
        if std::fs::metadata(shm).unwrap().dev() != std::fs::metadata(c.state_dir(1)).unwrap().dev()
        {
            let t = tempfile::tempdir_in(shm).unwrap();
            let shm_hub = t.path().join("hub");
            simple_repo(&shm_hub, "models--org--already", &payload);
            let j = wait_job(&c, p.hf_import(opts(shm_hub.clone(), true, Some(mh)))).await;
            assert_eq!(
                j.error, None,
                "cross-fs duplicate already in cluster should move cleanly: {j:?}"
            );
            assert!(shm_hub.symlink_metadata().unwrap().file_type().is_symlink());
        }
    }
}

/// Concurrent in-place write to a cross-device source blob during import —
/// BOTH when `mtime` advances AND when `mtime` is restored (`rsync --inplace -t`)
/// — MUST be caught by metadata fingerprint (`mtime`/`ctime`) with ZERO source
/// deletion and ZERO file-content hashing.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_catches_concurrent_source_mutation_with_and_without_restored_mtime() {
    let shm = Path::new("/dev/shm");
    if !shm.is_dir() {
        return;
    }
    for keep_mtime in [false, true] {
        let c = ready(1).await;
        use std::os::unix::fs::MetadataExt;
        if std::fs::metadata(shm).unwrap().dev() == std::fs::metadata(c.state_dir(1)).unwrap().dev()
        {
            return;
        }
        let mp = c
            .mount(1)
            .expect("FUSE (/dev/fuse) required for hf import --move tests");
        let _u = UnmountGuard(&c, 1);
        let mh = mp.join("hub");
        let p = c.node(1).placer.clone();
        let t = tempfile::tempdir_in(shm).unwrap();
        let hub = t.path().join("hub");
        let r = simple_repo(&hub, "models--org--a", b"version-1");
        let blob = r.join("blobs/etag-w");
        let orig_mt = std::fs::metadata(&blob).unwrap().modified().unwrap();

        let (at, go) = hold_walk(&c, "fill_small_files");
        let id = p.hf_import(opts(hub.clone(), true, Some(mh)));
        wait_held(at).await;
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new().write(true).open(&blob).unwrap();
            f.write_all(b"version-2").unwrap();
            if keep_mtime {
                f.set_modified(orig_mt).unwrap();
            }
        }
        drop(go);

        let j = wait_job(&c, id).await;
        assert!(
            j.error.is_some(),
            "keep_mtime={keep_mtime}: concurrent source overwrite MUST fail: {j:?}"
        );
        assert!(hub.symlink_metadata().unwrap().is_dir());
        assert_eq!(
            std::fs::read(&blob).unwrap(),
            b"version-2",
            "keep_mtime={keep_mtime}: new source bytes must survive untouched"
        );
    }
}

/// Unreadable subdir (`chmod 000`), unremovable subdir (`chmod 555`), and
/// hardlinked blobs + external hardlinks.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_handles_unreadable_subdir_unremovable_dir_and_hardlinks() {
    use std::os::unix::fs::PermissionsExt;
    let c = ready(1).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let p = c.node(1).placer.clone();
    let base = c.state_dir(1).parent().unwrap().to_path_buf();

    // 1. Unreadable subdir fails closed without mutating anything.
    let unread = base.join("unread/hub");
    let ur = simple_repo(&unread, "models--org--u", b"uuu");
    write(&ur.join("snapshots/c1/sub/secret.bin"), b"only copy");
    std::fs::set_permissions(
        ur.join("snapshots/c1/sub"),
        std::fs::Permissions::from_mode(0o000),
    )
    .unwrap();
    let j = wait_job(
        &c,
        p.hf_import(opts(unread.clone(), true, Some(mh.clone()))),
    )
    .await;
    std::fs::set_permissions(
        ur.join("snapshots/c1/sub"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    assert!(j.error.is_some(), "unreadable subdir must refuse: {j:?}");
    assert!(unread.symlink_metadata().unwrap().is_dir());
    assert_eq!(
        std::fs::read(ur.join("snapshots/c1/sub/secret.bin")).unwrap(),
        b"only copy"
    );

    // 2. Unremovable `blobs/` dir (0o555) reports exact aside path in notes & error.
    let unrem = base.join("unrem");
    let unrem_hub = unrem.join("hub");
    let rr = simple_repo(&unrem_hub, "models--org--ro", &vec![9u8; 64_000]);
    std::fs::set_permissions(rr.join("blobs"), std::fs::Permissions::from_mode(0o555)).unwrap();
    let j = wait_job(&c, p.hf_import(opts(unrem.clone(), true, Some(mh.clone())))).await;
    let aside_path = std::fs::read_dir(&unrem)
        .unwrap()
        .flatten()
        .find(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with(".hub.sparknest-moved-")
        })
        .map(|e| e.path())
        .expect("set-aside directory must remain when blobs is 0o555");
    std::fs::set_permissions(
        aside_path.join("models--org--ro/blobs"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    let aside_s = aside_path.display().to_string();
    assert!(
        j.error.as_deref().is_some_and(|e| e.contains(&aside_s)),
        "error must name aside path {aside_s}: {j:?}"
    );
    assert!(
        j.notes.iter().any(|n| n.contains(&aside_s)),
        "notes must name aside path {aside_s}: {:?}",
        j.notes
    );
    assert_eq!(
        std::fs::read(aside_path.join("models--org--ro/blobs/etag-w")).unwrap(),
        vec![9u8; 64_000]
    );

    // 3. Hardlinked blobs move cleanly while external hardlink `outside.bin` survives.
    let hl = base.join("hardlinks/hub");
    let hr = simple_repo(&hl, "models--org--h", b"hhhh");
    std::fs::hard_link(hr.join("blobs/etag-w"), hr.join("blobs/etag-x")).unwrap();
    let outside = base.join("outside.bin");
    std::fs::hard_link(hr.join("blobs/etag-w"), &outside).unwrap();
    symlink("../../blobs/etag-x", hr.join("snapshots/c1/x.bin")).unwrap();
    let j = wait_job(&c, p.hf_import(opts(hl.clone(), true, Some(mh)))).await;
    assert_eq!(j.error, None, "hardlinked blobs must move cleanly: {j:?}");
    assert!(hl.symlink_metadata().unwrap().file_type().is_symlink());
    assert_eq!(std::fs::read(&outside).unwrap(), b"hhhh");
    for f in ["w.bin", "x.bin"] {
        assert_eq!(
            read_path(&c, &format!("/hub/models--org--h/snapshots/c1/{f}")).await,
            b"hhhh"
        );
    }
}

/// `--archive --move`, `--spread --move`, and plain non-`--move` copy from mount.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_archive_spread_and_copy_from_mount_without_move() {
    let c = ready(3).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let p = c.node(1).placer.clone();
    let base = c.state_dir(1).parent().unwrap().to_path_buf();

    // 1. Archive `--move` on the archive's disk.
    let disk = base.join("scratch-disk");
    let archive = disk.join("sparknest");
    std::fs::create_dir_all(&archive).unwrap();
    p.add_store("scratch", archive.to_str().unwrap(), &["n1".into()])
        .await
        .unwrap();
    p.stores().await.unwrap();
    let arch_src = fake_cache(&disk.join("hf"));
    std::fs::remove_file(arch_src.join("hub/models--org--old/blobs/etag-unused")).unwrap();
    let mut o = opts(arch_src.clone(), true, Some(mh.clone()));
    o.archive = Some("scratch".into());
    let j = wait_job(&c, p.hf_import(o)).await;
    assert_eq!(j.error, None, "archive --move: {j:?}");
    assert!(
        arch_src
            .join("hub")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink(),
        "archive source hub not replaced by symlink: {j:?}"
    );
    assert_eq!(
        read_path(&c, "/hub/models--org--old/snapshots/c1/model.bin").await,
        vec![3u8; 3 << 20]
    );

    // 2. Spread `--move` across 3 nodes.
    let sp_root = base.join("hf-spread-move");
    let sp_m = sp_root.join("hub/models--org--spreadmv");
    std::fs::create_dir_all(sp_m.join("snapshots/c1")).unwrap();
    for i in 0..6u8 {
        write(
            &sp_m.join(format!("blobs/etag-{i}")),
            &vec![i + 1; 512 << 10],
        );
        symlink(
            format!("../../blobs/etag-{i}"),
            sp_m.join(format!("snapshots/c1/shard-{i}.bin")),
        )
        .unwrap();
    }
    write(&sp_m.join("refs/main"), b"c1");
    let mut so = opts(sp_root.clone(), true, Some(mh.clone()));
    so.spread = true;
    let j = wait_job(&c, p.hf_import(so)).await;
    assert_eq!(j.error, None, "spread --move: {j:?}");
    assert!(
        sp_root
            .join("hub")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink(),
        "spread source hub not replaced by symlink: {j:?}"
    );
    assert_eq!(
        read_path(&c, "/hub/models--org--spreadmv/snapshots/c1/shard-0.bin").await,
        vec![1u8; 512 << 10]
    );

    // 3. Non-`--move` copy from inside the mount outside the hub still works.
    let st = mp.join("staging");
    let s_c = st.clone();
    blk(move || {
        simple_repo(&s_c, "models--org--staged", b"staged-bytes");
    })
    .await;
    let j = wait_job(&c, p.hf_import(opts(st, false, Some(mh)))).await;
    assert_eq!(j.error, None, "copy-from-mount without --move: {j:?}");
    assert_eq!(
        read_path(&c, "/hub/models--org--staged/snapshots/c1/w.bin").await,
        b"staged-bytes"
    );
}

/// ZERO source mutation on partial failure OR cancel with `--move` (including
/// right before the final spread handoff).
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_zero_source_mutation_on_partial_failure_and_cancel() {
    let c = ready(3).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let p = c.node(1).placer.clone();
    let base = c.state_dir(1).parent().unwrap().to_path_buf();

    // 1. Partial failure (1 of 2 repos fails placement) -> ZERO source mutation on EITHER repo.
    let part = base.join("partial-move");
    let part_hub = part.join("hub");
    let bad_body = vec![7u8; 1 << 20];
    let bad_sha = sha(&bad_body);
    relink(&c, &bad_sha, "../../blobs/00/gone").await;
    staged_revision(&part_hub, "c1", "main", &[("a.bin", &bad_body)]);
    let good = simple_repo(&part_hub, "datasets--org--good", &vec![4u8; 1 << 20]);
    let j = wait_job(&c, p.hf_import(opts(part.clone(), true, Some(mh.clone())))).await;
    assert!(j.error.is_some(), "partial failure must fail job: {j:?}");
    assert!(part_hub.symlink_metadata().unwrap().is_dir());
    assert!(
        good.symlink_metadata().unwrap().is_dir(),
        "clean sibling repo MUST stay untouched when any repo fails"
    );
    assert!(
        part_hub
            .join("models--org--m")
            .symlink_metadata()
            .unwrap()
            .is_dir()
    );
    assert!(
        j.notes.iter().all(|n| !n.contains(", moved")),
        "no repo may report moved on partial failure: {:?}",
        j.notes
    );

    // 2. Cancelled `--spread --move` during `before_final_handoff` -> ZERO source mutation.
    let sp = base.join("spread-move-cancel");
    let sp_m = sp.join("hub/models--org--bigcancel");
    std::fs::create_dir_all(sp_m.join("snapshots/c1")).unwrap();
    for i in 0..8u8 {
        write(
            &sp_m.join(format!("blobs/etag-{i}")),
            &vec![i; (512 << 10) + i as usize],
        );
        symlink(
            format!("../../blobs/etag-{i}"),
            sp_m.join(format!("snapshots/c1/shard-{i}.bin")),
        )
        .unwrap();
    }
    write(&sp_m.join("refs/main"), b"c1");

    let (at_spread, go_spread) = hold_walk(&c, "small_kept");
    let (handoff_tx, at_handoff) = mpsc::channel();
    *p.before_final_handoff.0.lock().unwrap() = Some(Box::new(move || {
        let _ = handoff_tx.send(());
    }));
    let mut so = opts(sp.clone(), true, Some(mh.clone()));
    so.spread = true;
    let id = p.hf_import(so);
    wait_held(at_handoff).await;
    wait_held(at_spread).await;
    p.cancel_job(id).await.unwrap();
    drop(go_spread);

    let j = wait_job(&c, id).await;
    assert!(j.cancelled, "{j:?}");
    let err = j.error.as_deref().unwrap_or("");
    assert!(
        err.contains("cancelled") && err.contains("sources untouched"),
        "{j:?}"
    );
    assert!(sp.join("hub").symlink_metadata().unwrap().is_dir());
    assert!(sp_m.symlink_metadata().unwrap().is_dir());
    assert_eq!(ls_names(&sp), vec!["hub"]);

    // 3. Cancelled multi-repo `--move` between repos -> ZERO source mutation.
    let mc = base.join("multi-move-cancel");
    let mc_hub = mc.join("hub");
    simple_repo(&mc_hub, "datasets--org--c1", &vec![2u8; 512 << 10]);
    simple_repo(&mc_hub, "models--org--c2", &vec![3u8; 512 << 10]);
    let (at, go_on) = hold_walk(&c, "fill_small_files");
    let id = p.hf_import(opts(mc.clone(), true, Some(mh)));
    wait_held(at).await;
    p.cancel_job(id).await.unwrap();
    drop(go_on);

    let j = wait_job(&c, id).await;
    assert!(j.cancelled, "{j:?}");
    let err = j.error.as_deref().unwrap_or("");
    assert!(
        err.contains("cancelled") && err.contains("sources untouched"),
        "{j:?}"
    );
    assert!(mc_hub.symlink_metadata().unwrap().is_dir());
    assert!(
        mc_hub
            .join("datasets--org--c1")
            .symlink_metadata()
            .unwrap()
            .is_dir()
    );
    assert!(
        mc_hub
            .join("models--org--c2")
            .symlink_metadata()
            .unwrap()
            .is_dir()
    );
}

/// Blob-symlink escape into store/mount is refused fail-closed, and 0-byte
/// blobs verify and move cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_refuses_blob_symlink_into_store_or_mount_and_handles_empty_blob() {
    let c = ready(1).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let p = c.node(1).placer.clone();
    let base = c.state_dir(1).parent().unwrap().to_path_buf();

    let seed = base.join("escape-seed/hub");
    simple_repo(&seed, "models--org--seed", b"seed-bytes");
    assert_eq!(
        wait_job(&c, p.hf_import(opts(seed, false, Some(mh.clone()))))
            .await
            .error,
        None
    );

    for (tag, target) in [
        ("mount", mh.join("models--org--seed/blobs/etag-w")),
        ("state", c.state_dir(1).join("meta.sqlite")),
    ] {
        let esc = base.join(format!("escape-{tag}/hub"));
        let r = esc.join("models--org--esc");
        std::fs::create_dir_all(r.join("blobs")).unwrap();
        std::fs::create_dir_all(r.join("snapshots/c1")).unwrap();
        symlink(&target, r.join("blobs/etag-esc")).unwrap();
        symlink("../../blobs/etag-esc", r.join("snapshots/c1/w.bin")).unwrap();
        write(&r.join("refs/main"), b"c1");

        let j = wait_job(&c, p.hf_import(opts(esc.clone(), true, Some(mh.clone())))).await;
        assert!(
            j.error
                .as_deref()
                .is_some_and(|e| e.contains("refusing import --move")),
            "blob symlink into {tag} must be refused: {j:?}"
        );
        assert!(esc.symlink_metadata().unwrap().is_dir());
    }

    let empty_root = base.join("empty-blob");
    let empty_hub = empty_root.join("hub");
    simple_repo(&empty_hub, "models--org--empty", b"");
    let j = wait_job(
        &c,
        p.hf_import(opts(empty_root.clone(), true, Some(mh.clone()))),
    )
    .await;
    assert_eq!(j.error, None, "0-byte blob move: {j:?}");
    assert!(
        empty_hub
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        read_path(&c, "/hub/models--org--empty/snapshots/c1/w.bin").await,
        b""
    );
}

/// When a verified repo's blob/snapshot disappears from the cluster:
/// - Right before swap (`before_move_swap`): refused with ZERO swap and ZERO
///   source mutation.
/// - Right after `rename_exchange` and before unlinks (`before_move_unlink`):
///   caught before any unlink and restored intact via `swap_back`.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_refuses_when_cluster_blob_disappears_before_swap_or_before_unlink() {
    for after_swap in [false, true] {
        let c = ready(1).await;
        let mp = c
            .mount(1)
            .expect("FUSE (/dev/fuse) required for hf import --move tests");
        let _u = UnmountGuard(&c, 1);
        let mh = mp.join("hub");
        let base = c.state_dir(1).parent().unwrap().to_path_buf();
        let hub = base.join("livecheck/hub");
        simple_repo(&hub, "models--org--a", b"small and only");
        simple_repo(&hub, "models--org--b", b"second repo bytes");

        let (at_tx, at_rx) = mpsc::channel();
        let (go_tx, go_rx) = mpsc::channel();
        let hook_fn: Box<dyn FnOnce() + Send> = Box::new(move || {
            let _ = at_tx.send(());
            let _ = go_rx.recv();
        });
        if after_swap {
            nest_place::hfimport::set_before_move_unlink_for_test(&c.node(1).vfs, Some(hook_fn));
        } else {
            nest_place::hfimport::set_before_move_swap_for_test(&c.node(1).vfs, Some(hook_fn));
        }

        let p = c.node(1).placer.clone();
        let id = p.hf_import(opts(hub.clone(), true, Some(mh)));
        wait_held(at_rx).await;

        for (d, n) in [("snapshots/c1", "w.bin"), ("blobs", "etag-w")] {
            let dir = dir_id(&c, &format!("/hub/models--org--a/{d}")).await;
            c.node(1).vfs.unlink(dir, n.as_bytes()).await.unwrap();
        }
        let _ = go_tx.send(());

        let j = wait_job(&c, id).await;
        assert!(
            j.error
                .as_deref()
                .is_some_and(|e| e.contains("disappeared from the cluster")),
            "after_swap={after_swap}: expected cluster disappearance refusal: {j:?}"
        );
        assert!(
            hub.symlink_metadata().unwrap().is_dir(),
            "after_swap={after_swap}: source hub must remain (or be restored as) a real dir"
        );
        assert_eq!(
            std::fs::read(hub.join("models--org--a/blobs/etag-w")).unwrap(),
            b"small and only",
            "after_swap={after_swap}: source blob must remain intact"
        );
        assert_eq!(
            std::fs::read(hub.join("models--org--b/blobs/etag-w")).unwrap(),
            b"second repo bytes"
        );
    }
}

/// `--move` must durably commit Raft metadata via `Vfs::sync_metadata()` before
/// mutating any source, and fail closed with ZERO source mutation on error.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_requires_durable_sync_metadata_and_fails_closed_on_error() {
    let c = ready(1).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let p = c.node(1).placer.clone();
    let base = c.state_dir(1).parent().unwrap().to_path_buf();

    let ok_root = base.join("sync-ok");
    simple_repo(&ok_root.join("hub"), "models--org--sync1", b"durable-ok");
    assert_eq!(
        wait_job(
            &c,
            p.hf_import(opts(ok_root.clone(), false, Some(mh.clone()))),
        )
        .await
        .error,
        None
    );
    let before = nest_place::hfimport::sync_metadata_calls_for_test(&c.node(1).vfs);
    let j = wait_job(
        &c,
        p.hf_import(opts(ok_root.clone(), true, Some(mh.clone()))),
    )
    .await;
    assert_eq!(j.error, None, "{j:?}");
    assert_eq!(
        nest_place::hfimport::sync_metadata_calls_for_test(&c.node(1).vfs),
        before + 1,
        "clean --move must call vfs.sync_metadata() after verification"
    );
    assert!(
        ok_root
            .join("hub")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );

    let fail_root = base.join("sync-fail");
    let fail_hub = fail_root.join("hub");
    simple_repo(&fail_hub, "models--org--sync2", b"must-not-delete");
    assert_eq!(
        wait_job(
            &c,
            p.hf_import(opts(fail_root.clone(), false, Some(mh.clone()))),
        )
        .await
        .error,
        None
    );
    nest_place::hfimport::set_fail_sync_metadata_for_test(&c.node(1).vfs, true);
    let j = wait_job(
        &c,
        p.hf_import(opts(fail_root.clone(), true, Some(mh.clone()))),
    )
    .await;
    nest_place::hfimport::set_fail_sync_metadata_for_test(&c.node(1).vfs, false);
    assert!(
        j.error
            .as_deref()
            .is_some_and(|e| e.contains("syncing metadata before move")),
        "sync_metadata failure must fail closed: {j:?}"
    );
    assert!(fail_hub.symlink_metadata().unwrap().is_dir());
    assert_eq!(
        std::fs::read(fail_hub.join("models--org--sync2/blobs/etag-w")).unwrap(),
        b"must-not-delete"
    );

    let j = wait_job(&c, p.hf_import(opts(fail_root.clone(), true, Some(mh)))).await;
    assert_eq!(j.error, None, "{j:?}");
    assert!(
        fail_hub
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

/// Dedicated canary-only alias test where FUSE-magic checks are bypassed
/// (simulating an NFS/SMB re-export of the cluster mount with distinct path
/// and distinct `st_dev`), proving BOTH the target-side canary AND the
/// source-side canary independently catch every alias shape while leaving
/// zero leftover canaries.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_canary_only_alias_detection_catches_every_alias_independently() {
    let c = ready(2).await;
    let mp1 = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u1 = UnmountGuard(&c, 1);
    let mp2 = c
        .mount(2)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u2 = UnmountGuard(&c, 2);
    let mh1 = mp1.join("hub");
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("canary-seed");
    simple_repo(&root.join("hub"), "models--org--a", b"model-a");
    simple_repo(&root.join("hub"), "models--org--b", b"model-b");
    let j = wait_job(&c, p.hf_import(opts(root, false, Some(mh1.clone())))).await;
    assert_eq!(j.error, None, "{j:?}");

    let m1_c = mp1.clone();
    blk(move || {
        symlink("hub", m1_c.join("hub2")).unwrap();
    })
    .await;
    c.converge().await;

    let cases = [
        ("same-hub-via-mp2", mp2.join("hub"), mh1.clone(), true),
        ("mount-root-ancestor", mp2.clone(), mh1.clone(), true),
        (
            "nested-repo-under-hub",
            mp2.join("hub/models--org--a"),
            mh1.clone(),
            true,
        ),
        (
            "single-repo-via-mp2",
            mp2.join("hub/models--org--a"),
            mh1.join("models--org--a"),
            false,
        ),
        (
            "single-repo-via-cluster-symlink",
            mp2.join("hub2/models--org--b"),
            mh1.join("models--org--b"),
            false,
        ),
    ];

    for (label, src, target, whole) in cases {
        // 1. Control: with BOTH canary checks disabled, NONE of the other
        //    checks catch these aliases (proving ONLY the canary refuses them).
        {
            let vfs = c.node(1).vfs.clone();
            let (s, t, mh, mr) = (src.clone(), target.clone(), mh1.clone(), mp1.clone());
            blk(move || {
                nest_place::hfimport::probe_canary_alias_only_for_test(
                    &s,
                    &t,
                    &mh,
                    Some(&mr),
                    whole,
                    vfs,
                    "/hub".into(),
                    false,
                    false,
                    None,
                )
            })
            .await
            .unwrap_or_else(|e| {
                panic!("case={label}: control with canaries disabled should pass, got: {e}")
            });
        }

        // 2. Target-side canary ONLY (after syncing n2's Raft replica): catches every alias.
        {
            let vfs = c.node(1).vfs.clone();
            let n2_meta = c.node(2).meta.clone();
            let rt = tokio::runtime::Handle::current();
            let sync_n2: Box<dyn FnOnce() + Send> = Box::new(move || {
                let _ = rt.block_on(n2_meta.barrier());
            });
            let (s, t, mh, mr) = (src.clone(), target.clone(), mh1.clone(), mp1.clone());
            let err = blk(move || {
                nest_place::hfimport::probe_canary_alias_only_for_test(
                    &s,
                    &t,
                    &mh,
                    Some(&mr),
                    whole,
                    vfs,
                    "/hub".into(),
                    true,
                    false,
                    Some(sync_n2),
                )
            })
            .await
            .expect_err(&format!(
                "case={label}: target-side canary MUST catch alias"
            ))
            .to_string();
            assert!(
                err.contains("canary") && !err.contains("source canary"),
                "case={label}: target-side canary should catch alias, got: {err}"
            );
        }

        // 3. Source-side canary ONLY: catches every alias independently.
        {
            let vfs = c.node(1).vfs.clone();
            let (s, t, mh, mr) = (src.clone(), target.clone(), mh1.clone(), mp1.clone());
            let err = blk(move || {
                nest_place::hfimport::probe_canary_alias_only_for_test(
                    &s,
                    &t,
                    &mh,
                    Some(&mr),
                    whole,
                    vfs,
                    "/hub".into(),
                    false,
                    true,
                    None,
                )
            })
            .await
            .expect_err(&format!(
                "case={label}: source-side canary MUST catch alias independently"
            ))
            .to_string();
            assert!(
                err.contains("source canary"),
                "case={label}: source-side canary should catch alias independently, got: {err}"
            );
        }

        // 4. Both canaries enabled (production configuration): catches every alias.
        {
            let vfs = c.node(1).vfs.clone();
            let (s, t, mh, mr) = (src.clone(), target.clone(), mh1.clone(), mp1.clone());
            let err = blk(move || {
                nest_place::hfimport::probe_canary_alias_only_for_test(
                    &s,
                    &t,
                    &mh,
                    Some(&mr),
                    whole,
                    vfs,
                    "/hub".into(),
                    true,
                    true,
                    None,
                )
            })
            .await
            .expect_err(&format!(
                "case={label}: bidirectional canary MUST catch alias"
            ))
            .to_string();
            assert!(err.contains("canary"), "case={label}: {err}");
        }
    }

    // Disjoint external directory succeeds cleanly and leaves zero canaries anywhere.
    let ext = c.state_dir(1).parent().unwrap().join("canary-ext/hub");
    std::fs::create_dir_all(&ext).unwrap();
    let vfs = c.node(1).vfs.clone();
    let (e_c, mh_c, mr_c) = (ext.clone(), mh1.clone(), mp1.clone());
    blk(move || {
        nest_place::hfimport::probe_canary_alias_only_for_test(
            &e_c,
            &mh_c,
            &mh_c,
            Some(&mr_c),
            true,
            vfs,
            "/hub".into(),
            true,
            true,
            None,
        )
    })
    .await
    .expect("disjoint dir must pass canary probe");

    let check_dirs = vec![
        ext.clone(),
        ext.parent().unwrap().to_path_buf(),
        mp1.clone(),
        mh1.clone(),
        mp2.clone(),
    ];
    blk(move || {
        for d in check_dirs {
            let leftover: Vec<_> = std::fs::read_dir(&d)
                .unwrap()
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().contains("canary"))
                .collect();
            assert!(
                leftover.is_empty(),
                "leftover canary in {}: {leftover:?}",
                d.display()
            );
        }
    })
    .await;
}

/// Crash recovery: leftover `.sparknest-moved-*` aside path is surfaced on
/// refusal, stale canary symlinks from killed runs are cleaned up, and regular
/// files with canary-like names are preserved untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_crash_recovery_names_leftover_aside_and_reaps_stale_canaries() {
    let c = ready(1).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let base = c.state_dir(1).parent().unwrap().to_path_buf();
    let p = c.node(1).placer.clone();

    // 1. Simulated kill right after `rename_exchange`.
    let k1 = base.join("k1");
    let hub1 = k1.join("hub");
    simple_repo(&hub1, "models--org--a", b"abc");
    assert_eq!(
        wait_job(&c, p.hf_import(opts(hub1.clone(), false, Some(mh.clone()))))
            .await
            .error,
        None
    );
    let aside1 = k1.join(".hub.sparknest-moved-1");
    std::fs::rename(&hub1, &aside1).unwrap();
    symlink(&mh, &hub1).unwrap();
    let aside_s = aside1.display().to_string();
    for retry_src in [hub1.clone(), k1.clone()] {
        let j = wait_job(
            &c,
            p.hf_import(opts(retry_src.clone(), true, Some(mh.clone()))),
        )
        .await;
        assert!(
            j.error.as_deref().is_some_and(|e| e.contains(&aside_s)),
            "retry on {} must name leftover aside {aside_s}: {j:?}",
            retry_src.display()
        );
    }
    assert_eq!(
        std::fs::read(aside1.join("models--org--a/blobs/etag-w")).unwrap(),
        b"abc"
    );

    // 2. Simulated kill during canary probe leaves stale canary symlinks -> next `--move` succeeds.
    let k2 = base.join("k2");
    let hub2 = k2.join("hub");
    let r2 = simple_repo(&hub2, "models--org--a", b"abc");
    symlink("tok", hub2.join(".sparknest-src-canary-1-00")).unwrap();
    symlink("tok", r2.join(".sparknest-src-canary-1-01")).unwrap();
    let j = wait_job(&c, p.hf_import(opts(hub2.clone(), true, Some(mh.clone())))).await;
    assert_eq!(
        j.error, None,
        "stale canary symlinks must not block move: {j:?}"
    );
    assert!(hub2.symlink_metadata().unwrap().file_type().is_symlink());
    assert_eq!(ls_names(&k2), vec![format!("hub -> {}", mh.display())]);

    // 3. Regular file with canary-like name is NEVER deleted as a stale canary.
    let k3 = base.join("k3");
    let hub3 = k3.join("hub");
    simple_repo(&hub3, "models--org--a", b"abc");
    write(&hub3.join(".sparknest-src-canary-1-00"), b"real user file");
    let j = wait_job(&c, p.hf_import(opts(hub3.clone(), true, Some(mh)))).await;
    assert_eq!(j.error, None, "{j:?}");
    assert!(hub3.symlink_metadata().unwrap().is_dir());
    assert_eq!(
        std::fs::read(hub3.join(".sparknest-src-canary-1-00")).unwrap(),
        b"real user file"
    );
}

/// `trees/*.json` is imported as an independent small copy (NEVER hard-linked
/// with `seal: false`), so mutating the hub's `trees/*.json` NEVER mutates the
/// user's source file; `trees/*.json` size mismatches fail safely; and
/// `blobs/xx/<xet>.refs` sidecars are verified before cleanup.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_verifies_trees_json_copy_isolation_and_shared_refs_before_cleanup() {
    let c = ready(1).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let base = c.state_dir(1).parent().unwrap().to_path_buf();
    let p = c.node(1).placer.clone();

    // 1. Plain (non-`--move`) import copies `trees/c1.json` independently:
    //    mutating the hub's `trees/c1.json` through the mount MUST NOT mutate
    //    the user's source `trees/c1.json`!
    let iso = base.join("tree-iso");
    let iso_hub = iso.join("hub");
    let iso_r = simple_repo(&iso_hub, "models--org--treeiso", b"tree-iso-body");
    let src_tree = iso_r.join("trees/c1.json");
    write(&src_tree, b"{\"format_version\":1,\"v\":1}");
    let j = wait_job(&c, p.hf_import(opts(iso.clone(), false, Some(mh.clone())))).await;
    assert_eq!(j.error, None, "{j:?}");
    assert_eq!(
        read_path(&c, "/hub/models--org--treeiso/trees/c1.json").await,
        b"{\"format_version\":1,\"v\":1}"
    );
    // Overwrite `/hub/models--org--treeiso/trees/c1.json` on the mount!
    let hub_tree = mh.join("models--org--treeiso/trees/c1.json");
    blk(move || {
        std::fs::write(
            &hub_tree,
            b"{\"format_version\":1,\"v\":999,\"mutated\":true}",
        )
        .unwrap();
    })
    .await;
    assert_eq!(
        std::fs::read(&src_tree).unwrap(),
        b"{\"format_version\":1,\"v\":1}",
        "mutating hub trees/c1.json MUST NOT mutate the user's source file!"
    );

    // 2. `--move` imports `trees/c1.json`, verifies it, and frees cleanly.
    let t1 = base.join("tree-ok");
    let hub1 = t1.join("hub");
    let r1 = simple_repo(&hub1, "models--org--tree", b"tree-model-body");
    write(&r1.join("trees/c1.json"), b"{\"format_version\":1,\"v\":1}");
    let j = wait_job(&c, p.hf_import(opts(t1.clone(), true, Some(mh.clone())))).await;
    assert_eq!(j.error, None, "{j:?}");
    assert!(hub1.symlink_metadata().unwrap().file_type().is_symlink());
    assert_eq!(
        read_path(&c, "/hub/models--org--tree/trees/c1.json").await,
        b"{\"format_version\":1,\"v\":1}"
    );

    // 3. A second cache with a DIFFERENT-SIZED `trees/c1.json` fails
    //    verification and preserves the source `trees/c1.json` untouched.
    let t2 = base.join("tree-diff-size");
    let hub2 = t2.join("hub");
    let r2 = simple_repo(&hub2, "models--org--tree", b"tree-model-body");
    write(
        &r2.join("trees/c1.json"),
        b"{\"format_version\":1,\"v\":2,\"extra\":true}",
    );
    let j = wait_job(&c, p.hf_import(opts(t2.clone(), true, Some(mh.clone())))).await;
    assert!(
        j.error
            .as_deref()
            .is_some_and(|e| e.contains("trees/c1.json") && e.contains("size mismatch")),
        "different-sized trees/c1.json must fail verification: {j:?}"
    );
    assert!(hub2.symlink_metadata().unwrap().is_dir());
    assert_eq!(
        std::fs::read(r2.join("trees/c1.json")).unwrap(),
        b"{\"format_version\":1,\"v\":2,\"extra\":true}"
    );

    // 4. `blobs/ab/<xet>.refs` referencing only verified repos frees cleanly,
    //    while a `.refs` naming an unmoved repo is preserved untouched.
    let good_ref = base.join("refs-ok");
    let good_hub = good_ref.join("hub");
    let gd = good_hub.join("datasets--org--sh1");
    write(&good_hub.join("blobs/ab/abcdef"), b"shared-payload");
    write(
        &good_hub.join("blobs/ab/abcdef.refs"),
        b"datasets--org--sh1/blobs/etag-s\n",
    );
    std::fs::create_dir_all(gd.join("blobs")).unwrap();
    symlink("../../blobs/ab/abcdef", gd.join("blobs/etag-s")).unwrap();
    std::fs::create_dir_all(gd.join("snapshots/c1")).unwrap();
    symlink("../../blobs/etag-s", gd.join("snapshots/c1/data.bin")).unwrap();
    write(&gd.join("refs/main"), b"c1");
    let j = wait_job(
        &c,
        p.hf_import(opts(good_ref.clone(), true, Some(mh.clone()))),
    )
    .await;
    assert_eq!(j.error, None, "{j:?}");
    assert!(
        good_hub
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );

    let bad_ref = base.join("refs-bad");
    let bad_hub = bad_ref.join("hub");
    let bd = bad_hub.join("datasets--org--sh2");
    write(&bad_hub.join("blobs/ab/fedcba"), b"shared-payload-2");
    write(
        &bad_hub.join("blobs/ab/fedcba.refs"),
        b"datasets--org--sh2/blobs/etag-s\nmodels--org--unmoved/blobs/etag-x\n",
    );
    std::fs::create_dir_all(bd.join("blobs")).unwrap();
    symlink("../../blobs/ab/fedcba", bd.join("blobs/etag-s")).unwrap();
    std::fs::create_dir_all(bd.join("snapshots/c1")).unwrap();
    symlink("../../blobs/etag-s", bd.join("snapshots/c1/data.bin")).unwrap();
    write(&bd.join("refs/main"), b"c1");
    let j = wait_job(&c, p.hf_import(opts(bad_ref.clone(), true, Some(mh)))).await;
    assert_eq!(j.error, None, "{j:?}");
    assert!(bad_hub.symlink_metadata().unwrap().is_dir());
    assert_eq!(
        std::fs::read(bad_hub.join("blobs/ab/fedcba.refs")).unwrap(),
        b"datasets--org--sh2/blobs/etag-s\nmodels--org--unmoved/blobs/etag-x\n"
    );
}

/// Concurrent two `hf import --move` runs targeting the same cache or an
/// overlapping repo are refused cleanly with `Busy` while the first run
/// finishes without corruption.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_rejects_concurrent_move_on_same_or_overlapping_source() {
    let c = ready(1).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let base = c.state_dir(1).parent().unwrap().to_path_buf();
    let root = base.join("concurrent");
    let hub = root.join("hub");
    let repo_a = simple_repo(&hub, "models--org--conc", b"concurrent-bytes");
    let p = c.node(1).placer.clone();

    let (at, go) = hold_walk(&c, "fill_small_files");
    let first = p.hf_import(opts(root.clone(), true, Some(mh.clone())));
    wait_held(at).await;

    let second = wait_job(&c, p.hf_import(opts(root.clone(), true, Some(mh.clone())))).await;
    assert!(
        second
            .error
            .as_deref()
            .is_some_and(|e| e.contains("already running")),
        "concurrent move on same cache must fail with Busy: {second:?}"
    );
    let third = wait_job(&c, p.hf_import(opts(repo_a, true, Some(mh.clone())))).await;
    assert!(
        third
            .error
            .as_deref()
            .is_some_and(|e| e.contains("already running")),
        "concurrent move on overlapping repo must fail with Busy: {third:?}"
    );

    drop(go);
    let first_done = wait_job(&c, first).await;
    assert_eq!(first_done.error, None, "{first_done:?}");
    assert!(hub.symlink_metadata().unwrap().file_type().is_symlink());
    assert_eq!(
        read_path(&c, "/hub/models--org--conc/snapshots/c1/w.bin").await,
        b"concurrent-bytes"
    );
}

/// R3 Finding #1 (BLOCKER): when the only cluster copy lives on a peer that is
/// offline (`n3` stopped) and `n1` has no local copy (source on another
/// filesystem), `--move` MUST fail closed via 1-byte VFS readback (and peer
/// liveness probe for 0-byte files) and leave the source directory intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_refuses_when_sole_remote_holder_is_offline() {
    let shm = Path::new("/dev/shm");
    assert!(shm.is_dir(), "/dev/shm required for cross-fs offline test");
    let mut c = ready(3).await;
    use std::os::unix::fs::MetadataExt;
    assert_ne!(
        std::fs::metadata(shm).unwrap().dev(),
        std::fs::metadata(c.state_dir(1)).unwrap().dev(),
        "/dev/shm must be a separate filesystem from state_dir"
    );
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let mh = mp.join("hub");

    // 1. Seed a non-empty model AND a 0-byte-only model (both with no refs/, so
    //    `offbig` genuinely exercises the 1-byte remote readback probe and
    //    `offempty` exercises the `size == 0` peer liveness probe) on node 3 ONLY.
    let seed = c.root_dir().join("offline-seed/hub");
    let payload = vec![7u8; 2 << 20];
    let m_big_seed = simple_repo(&seed, "models--org--offbig", &payload);
    std::fs::remove_dir_all(m_big_seed.join("refs")).unwrap();
    let m_empty_seed = simple_repo(&seed, "models--org--offempty", b"");
    std::fs::remove_dir_all(m_empty_seed.join("refs")).unwrap();
    let j3 = c.node(3).placer.hf_import(opts(seed, false, None));
    c.eventually("n3 seed", Duration::from_secs(60), |c| {
        c.node(3).placer.job(j3).is_some_and(|j| j.finished)
    })
    .await;
    assert_eq!(c.node(3).placer.job(j3).unwrap().error, None);
    c.converge().await;
    assert_eq!(
        live_stores(&c, "/hub/models--org--offbig/blobs/etag-w"),
        vec![3]
    );
    assert_eq!(
        live_stores(&c, "/hub/models--org--offempty/blobs/etag-w"),
        vec![3]
    );

    // 2. Stop node 3 so the sole holder of both models is offline.
    c.stop(3).await;

    // 3. Cross-fs `--move` on node 1 for the non-empty model -> MUST refuse and keep source!
    let t_big = tempfile::tempdir_in(shm).unwrap();
    let hub_big = t_big.path().join("hub");
    let m_big = simple_repo(&hub_big, "models--org--offbig", &payload);
    std::fs::remove_dir_all(m_big.join("refs")).unwrap();
    let j_big_id = c
        .node(1)
        .placer
        .hf_import(opts(hub_big.clone(), true, Some(mh.clone())));
    c.eventually("offline big job", Duration::from_secs(60), |c| {
        c.node(1).placer.job(j_big_id).is_some_and(|j| j.finished)
    })
    .await;
    let j_big = c.node(1).placer.job(j_big_id).unwrap();
    assert!(
        j_big.error.as_deref().is_some_and(|e| {
            e.contains("w.bin")
                && (e.contains("no online reachable copy") || e.contains("unreachable"))
        }),
        "offline sole holder (non-empty) MUST refuse --move via remote blob probe: {j_big:?}"
    );
    assert!(
        hub_big.symlink_metadata().unwrap().is_dir(),
        "source hub must stay a real dir when sole holder is offline"
    );
    assert_eq!(
        std::fs::read(hub_big.join("models--org--offbig/blobs/etag-w")).unwrap(),
        payload
    );

    // 4. Cross-fs `--move` on node 1 for the 0-byte-only model -> MUST ALSO refuse and keep source!
    let t_empty = tempfile::tempdir_in(shm).unwrap();
    let hub_empty = t_empty.path().join("hub");
    let m_empty = simple_repo(&hub_empty, "models--org--offempty", b"");
    std::fs::remove_dir_all(m_empty.join("refs")).unwrap();
    let j_empty_id = c
        .node(1)
        .placer
        .hf_import(opts(hub_empty.clone(), true, Some(mh.clone())));
    c.eventually("offline empty job", Duration::from_secs(60), |c| {
        c.node(1).placer.job(j_empty_id).is_some_and(|j| j.finished)
    })
    .await;
    let j_empty = c.node(1).placer.job(j_empty_id).unwrap();
    assert!(
        j_empty.error.as_deref().is_some_and(|e| {
            e.contains("w.bin")
                && (e.contains("no online reachable copy") || e.contains("unreachable"))
        }),
        "offline sole holder (0-byte) MUST refuse --move: {j_empty:?}"
    );
    assert!(hub_empty.symlink_metadata().unwrap().is_dir());
    assert_eq!(
        std::fs::read(hub_empty.join("models--org--offempty/blobs/etag-w")).unwrap(),
        b""
    );

    // 5. Meanwhile a model held on an ONLINE peer (`n2`) moves cleanly cross-fs.
    let seed2 = c.root_dir().join("online-seed/hub");
    simple_repo(&seed2, "models--org--onlinepeer", b"live-on-n2");
    let j2 = c.node(2).placer.hf_import(opts(seed2, false, None));
    c.eventually("n2 seed", Duration::from_secs(60), |c| {
        c.node(2).placer.job(j2).is_some_and(|j| j.finished)
    })
    .await;
    assert_eq!(c.node(2).placer.job(j2).unwrap().error, None);
    c.converge().await;

    let t_ok = tempfile::tempdir_in(shm).unwrap();
    let hub_ok = t_ok.path().join("hub");
    simple_repo(&hub_ok, "models--org--onlinepeer", b"live-on-n2");
    let j_ok = wait_job(
        &c,
        c.node(1)
            .placer
            .hf_import(opts(hub_ok.clone(), true, Some(mh))),
    )
    .await;
    assert_eq!(
        j_ok.error, None,
        "online remote holder must allow cross-fs --move: {j_ok:?}"
    );
    assert!(hub_ok.symlink_metadata().unwrap().file_type().is_symlink());

    c.node(1).unmount();
}

/// R3 Finding #2 (IMPORTANT) & Finding #3:
/// - When hub `refs/main` holds a different commit ID (`c1`) from the source
///   (`c2`), `--move` MUST refuse with a clear error naming the ref, exact hub
///   path, and both commit IDs, keeping the source intact (while plain
///   non-`--move` import keeps `c1` without error).
/// - When an interrupted run left an empty 0-byte `refs/main` or
///   `trees/c1.json` in the hub, `--move` fails closed and names the exact hub
///   path to remove.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_refuses_conflicting_ref_commit_and_names_empty_hub_files() {
    let c = ready(1).await;
    let mp = c
        .mount(1)
        .expect("FUSE (/dev/fuse) required for hf import --move tests");
    let _u = UnmountGuard(&c, 1);
    let mh = mp.join("hub");
    let p = c.node(1).placer.clone();
    let base = c.state_dir(1).parent().unwrap().to_path_buf();

    // 1. Seed `models--org--refc` with `refs/main = c1`.
    let s1 = base.join("refc-1/hub");
    simple_repo(&s1, "models--org--refc", b"first-rev");
    assert_eq!(
        wait_job(&c, p.hf_import(opts(s1, false, Some(mh.clone()))))
            .await
            .error,
        None
    );

    // 2. Source with `refs/main = c2` pointing to a second revision:
    //    `--move` MUST refuse and name `refs/main`, hub path, `c2`, and `c1`.
    let s2 = base.join("refc-2/hub");
    let m2 = s2.join("models--org--refc");
    write(&m2.join("blobs/etag-new"), b"second-rev");
    std::fs::create_dir_all(m2.join("snapshots/c2")).unwrap();
    symlink("../../blobs/etag-new", m2.join("snapshots/c2/w.bin")).unwrap();
    write(&m2.join("refs/main"), b"c2");

    let j = wait_job(&c, p.hf_import(opts(s2.clone(), true, Some(mh.clone())))).await;
    let err = j.error.as_deref().unwrap_or("");
    assert!(
        err.contains("refs/main")
            && err.contains("/hub/models--org--refc/refs/main")
            && err.contains("c2")
            && err.contains("c1"),
        "conflicting refs/main must refuse naming ref, hub path, and both commits: {j:?}"
    );
    assert!(
        s2.symlink_metadata().unwrap().is_dir(),
        "source must stay intact on conflicting ref"
    );
    assert_eq!(std::fs::read(m2.join("refs/main")).unwrap(), b"c2");
    assert_eq!(
        read_path(&c, "/hub/models--org--refc/refs/main").await,
        b"c1"
    );

    // Plain non-`--move` import still succeeds and keeps hub's existing `c1`.
    let j_plain = wait_job(&c, p.hf_import(opts(s2.clone(), false, Some(mh.clone())))).await;
    assert_eq!(j_plain.error, None, "{j_plain:?}");
    assert_eq!(
        read_path(&c, "/hub/models--org--refc/refs/main").await,
        b"c1"
    );

    // 3. Empty 0-byte `refs/main` and empty 0-byte `trees/c1.json` in the hub
    //    (e.g. left by a kill between create and write): `--move` refuses and
    //    names the exact hub file path.
    for (repo, what) in [
        ("models--org--emptyref", "refs/main"),
        ("models--org--emptytree", "trees/c1.json"),
    ] {
        let s = base.join(format!("empty-{repo}/hub"));
        let m = simple_repo(&s, repo, b"abc");
        write(&m.join("trees/c1.json"), b"{\"v\": 1}");
        let target = mh.join(repo).join(what);
        blk(move || {
            std::fs::create_dir_all(target.parent().unwrap()).unwrap();
            std::fs::write(&target, b"").unwrap();
        })
        .await;
        let expected_ns = format!("/hub/{repo}/{what}");
        let j = wait_job(&c, p.hf_import(opts(s.clone(), true, Some(mh.clone())))).await;
        let err = j.error.as_deref().unwrap_or("");
        assert!(
            err.contains(&expected_ns) && err.contains("empty"),
            "empty {what} must fail naming exact hub path {expected_ns}: {j:?}"
        );
        assert!(s.symlink_metadata().unwrap().is_dir());
    }
}

/// Repeated reachability check in `verify_cluster_targets_live` (#1524):
/// when the sole remote holder (`n3`) is partitioned after `n1` has warmed the
/// file through its mount, `--move` must still refuse:
/// - before swap (`swap`): source stays untouched as a real directory;
/// - before unlink (`unlink`): source is restored intact via `swap_back`;
/// - before unlink with `swap_back` denied (`unlink+noback`): old tree stays
///   complete at `.hub.sparknest-moved-*`, error and notes name that path, and
///   a second run refuses both while `n3` is down and after it heals.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn move_rechecks_remote_holder_reachability_before_swap_and_unlink() {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePerms(PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let shm = Path::new("/dev/shm");
    assert!(shm.is_dir(), "/dev/shm required for cross-fs move test");

    for mode in ["swap", "unlink", "unlink+noback"] {
        let c = ready(3).await;
        let mp = c
            .mount(1)
            .expect("FUSE (/dev/fuse) required for hf import --move tests");
        let _u = UnmountGuard(&c, 1);
        let mh = mp.join("hub");
        let seed = c.root_dir().join("recheck-seed/hub");
        let body = vec![7u8; 20 << 20];
        simple_repo(&seed, "models--org--a", &body);
        let seed_id = c.node(3).placer.hf_import(opts(seed, false, None));
        c.eventually("n3 seed", Duration::from_secs(60), |c| {
            c.node(3).placer.job(seed_id).is_some_and(|j| j.finished)
        })
        .await;
        assert_eq!(c.node(3).placer.job(seed_id).unwrap().error, None);
        c.converge().await;
        assert_eq!(live_stores(&c, "/hub/models--org--a/blobs/etag-w"), vec![3]);

        // Warm mount/page caches on n1 so a false cache hit would be exposed.
        let mounted_file = mh.join("models--org--a/snapshots/c1/w.bin");
        let warm = blk(move || std::fs::read(mounted_file).map(|b| b.len()))
            .await
            .expect("n1 warm read");
        assert_eq!(warm, body.len());

        let t = tempfile::tempdir_in(shm).unwrap();
        let hub = t.path().join("p/hub");
        let m = simple_repo(&hub, "models--org--a", &body);
        let p = hub.parent().unwrap().to_path_buf();

        let (at_tx, at_rx) = mpsc::channel();
        let (go_tx, go_rx) = mpsc::channel();
        let hook: Option<Box<dyn FnOnce() + Send>> = Some(Box::new(move || {
            let _ = at_tx.send(());
            let _ = go_rx.recv();
        }));
        if mode == "swap" {
            nest_place::hfimport::set_before_move_swap_for_test(&c.node(1).vfs, hook);
        } else {
            nest_place::hfimport::set_before_move_unlink_for_test(&c.node(1).vfs, hook);
        }

        let id = c
            .node(1)
            .placer
            .hf_import(opts(hub.clone(), true, Some(mh.clone())));
        wait_held(at_rx).await;

        c.partition(&[1, 2], &[3]);
        let perms_guard = if mode == "unlink+noback" {
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o555)).unwrap();
            Some(RestorePerms(p.clone()))
        } else {
            None
        };
        let _ = go_tx.send(());

        c.eventually("recheck job", Duration::from_secs(120), |c| {
            c.node(1).placer.job(id).is_some_and(|j| j.finished)
        })
        .await;
        drop(perms_guard);

        let j = c.node(1).placer.job(id).unwrap();
        let err = j.error.as_deref().unwrap_or("");
        assert!(
            err.contains("w.bin")
                && (err.contains("no online reachable copy") || err.contains("unreachable")),
            "{mode}: expected unreachable-holder refusal for w.bin: {j:?}"
        );

        let kept: Vec<_> = ls_names(&p)
            .into_iter()
            .map(|n| p.join(n))
            .filter(|d| d.symlink_metadata().is_ok_and(|md| md.is_dir()))
            .map(|d| std::fs::read(d.join("models--org--a/blobs/etag-w")).is_ok_and(|b| b == body))
            .collect();
        assert_eq!(kept, vec![true], "{mode}: source content must be preserved");

        match mode {
            "swap" => {
                assert!(hub.symlink_metadata().unwrap().is_dir());
                assert!(m.join("blobs/etag-w").exists());
                assert_eq!(ls_names(&p), vec!["hub"]);
            }
            "unlink" => {
                assert!(
                    err.contains("restored source"),
                    "{mode}: expected swap_back confirmation: {j:?}"
                );
                assert!(hub.symlink_metadata().unwrap().is_dir());
                assert!(m.join("blobs/etag-w").exists());
                assert_eq!(ls_names(&p), vec!["hub"]);
            }
            "unlink+noback" => {
                let leftovers: Vec<_> = ls_names(&p)
                    .into_iter()
                    .filter(|n| n.starts_with(".hub.sparknest-moved-"))
                    .collect();
                assert_eq!(leftovers.len(), 1, "{mode}: expected one leftover tree");
                let leftover_path = p.join(&leftovers[0]).display().to_string();
                assert!(
                    err.contains("restore from") && err.contains(&leftover_path),
                    "{mode}: error must name failed restore path {leftover_path}: {j:?}"
                );
                assert!(
                    j.notes
                        .iter()
                        .any(|n| n.contains("original files preserved at")
                            && n.contains(&leftover_path)),
                    "{mode}: notes must name preserved path {leftover_path}: {j:?}"
                );
                assert!(hub.symlink_metadata().unwrap().file_type().is_symlink());

                for (what, heal) in [("holder still off", false), ("holder back", true)] {
                    if heal {
                        c.heal();
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                    let j2_id =
                        c.node(1)
                            .placer
                            .hf_import(opts(hub.clone(), true, Some(mh.clone())));
                    let j2 = wait_job(&c, j2_id).await;
                    let err2 = j2.error.as_deref().unwrap_or("");
                    assert!(
                        err2.contains("leftover old tree") && err2.contains(&leftover_path),
                        "{mode} second run ({what}): must refuse naming {leftover_path}: {j2:?}"
                    );
                }
            }
            _ => unreachable!(),
        }
    }
}
