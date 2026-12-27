//! `nest hf import`: Hugging Face caches in either layout land in the hub
//! as huggingface_hub would write them, verified, sources kept unless moved.

use nest_place::Selector;
use nest_place::hfimport::HfImportOptions;
use nest_testkit::TestCluster;
use nest_types::*;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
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
async fn both_layouts_import_verified_and_move_leaves_a_link() {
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

    // Again with --move: nothing new to place, and the cache becomes a link.
    let mount_hub = PathBuf::from("/mnt/sparknest/hub");
    let job = wait_job(
        &c,
        p.hf_import(opts(src.clone(), true, Some(mount_hub.clone()))),
    )
    .await;
    assert!(job.error.is_none(), "{job:?}");
    assert!(
        job.notes.iter().all(|n| n.contains("moved")),
        "{:?}",
        job.notes
    );
    let hub = src.join("hub");
    assert_eq!(std::fs::read_link(&hub).unwrap(), mount_hub);
    let leftovers: Vec<_> = std::fs::read_dir(&src)
        .unwrap()
        .flatten()
        .map(|e| e.file_name())
        .collect();
    assert_eq!(
        leftovers,
        [std::ffi::OsString::from("hub")],
        "old tree removed"
    );
    // The data lives on in the store (the import held its own link).
    assert_eq!(
        read_path(&c, "/hub/models--org--old/snapshots/c1/model.bin").await,
        vec![3u8; 3 << 20]
    );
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

/// The next walk of node 1 whose closure type name contains `name` pauses:
/// `is_there` fires when it arrives; dropping `go_on` lets it continue.
#[cfg(debug_assertions)]
fn hold_walk(c: &TestCluster, name: &'static str) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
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
async fn wait_held(at: mpsc::Receiver<()>) {
    tokio::task::spawn_blocking(move || at.recv_timeout(Duration::from_secs(20)).unwrap())
        .await
        .unwrap();
}

/// A cancel arriving while `hf import --spread --move` waits for the last
/// handoff (#1456): `swap_in_links` must not run, all source files remain
/// regular files (not symlinks), and the job reports cancelled with sources
/// untouched. Re-running without cancel still swaps the cache to a link.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cancelled_spread_move_during_the_last_handoff_leaves_sources_untouched() {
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

    // Pause the last handoff (`Placer::spread`) inside its `small_kept` walk,
    // after remote copies finish and while `hfimport::run` awaits the handoff.
    let (at, go_on) = hold_walk(&c, "small_kept");
    let mount_hub = PathBuf::from("/mnt/sparknest/hub");
    let mut o = opts(root.clone(), true, Some(mount_hub.clone()));
    o.spread = true;
    let id = p.hf_import(o.clone());

    wait_held(at).await;
    // Wait until the single repo's refs have settled (its verification + loop
    // finish in a few milliseconds while `spread` waited >= 500 ms before
    // `small_kept`).
    c.eventually(
        "refs settled before handoff wait",
        Duration::from_secs(10),
        |c| {
            lookup(c, "/hub/models--org--big/refs/main")
                .is_some_and(|a| a.gen_state == GenState::Stable)
        },
    )
    .await;

    p.cancel_job(id).await.unwrap();
    drop(go_on);

    let job = wait_job(&c, id).await;
    assert!(job.cancelled, "{job:?}");
    let err = job.error.as_deref().unwrap_or("");
    assert!(
        err.contains("cancelled") && err.contains("sources untouched"),
        "{job:?}"
    );
    // The repo verified before the handoff finished, yet must not be moved.
    assert!(
        job.notes
            .iter()
            .any(|n| n.contains("org/big") && !n.contains("moved")),
        "expected verified unmoved repo in notes: {:?}",
        job.notes
    );

    // Sources must remain regular directories and regular files — no symlinks,
    // no `.sparknest-moved-*` leftovers.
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

    // Normal non-cancelled `--spread --move` on the same source swaps cleanly.
    let job2 = wait_job(&c, p.hf_import(o)).await;
    assert_eq!(job2.error, None, "{job2:?}");
    assert!(
        job2.notes
            .iter()
            .all(|n| n.contains("org/big") && n.contains("moved")),
        "{:?}",
        job2.notes
    );
    assert_eq!(std::fs::read_link(&hub).unwrap(), mount_hub);
}

/// A cancel arriving between repos of a multi-repo `hf import --move`:
/// already-verified repos stay in the cluster, but `swap_in_links` does not
/// run and all sources stay regular directories/files.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cancelled_multi_repo_move_between_repos_leaves_all_sources_untouched() {
    let c = ready(2).await;
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("hf-multi-cancel");
    let src = fake_cache(&root);
    let mount_hub = PathBuf::from("/mnt/sparknest/hub");

    // Pause during repo 1's post-verification `fill_small_files` walk.
    let (at, go_on) = hold_walk(&c, "fill_small_files");
    let id = p.hf_import(opts(src.clone(), true, Some(mount_hub)));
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
    // before the cancel, repo 2 was skipped, and neither was moved.
    assert_eq!(job.notes.len(), 1, "{:?}", job.notes);
    assert!(
        job.notes[0].contains("org/new") && !job.notes[0].contains("moved"),
        "{:?}",
        job.notes
    );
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

/// Non-cancelled `--move` when one of two repos fails: only the verified repo
/// is replaced by a link (not the whole cache, not the failed repo), and the
/// job notes report moved accurately per repo.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn partial_move_when_one_repo_fails_only_swaps_verified_repo_and_reports_it() {
    let c = ready(1).await;
    let p = c.node(1).placer.clone();
    let root = c.state_dir(1).parent().unwrap().join("hf-partial-move");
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

    let mount_hub = PathBuf::from("/mnt/sparknest/hub");
    let job = wait_job(
        &c,
        p.hf_import(opts(root.clone(), true, Some(mount_hub.clone()))),
    )
    .await;
    assert!(
        job.error.is_some(),
        "failed repo must fail the job: {job:?}"
    );
    assert!(!job.cancelled, "{job:?}");
    assert!(
        job.notes
            .iter()
            .any(|n| n.contains("org/good") && n.contains("moved")),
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
    assert_eq!(
        std::fs::read_link(&good).unwrap(),
        mount_hub.join("datasets--org--good")
    );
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
