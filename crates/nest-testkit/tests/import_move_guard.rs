//! Regression tests for #1530: `nest import --move` and `nest hf import --move`
//! must refuse sources equal to, inside, symlinked into, or containing the
//! daemon's state directory, split data directory, extra disk stores, archive
//! stores, or FUSE mountpoint, leaving zero files deleted or modified while
//! allowing legitimate external `--move` sources.

use nest_data::vfs::oflags;
use nest_place::hfimport::{HfImportOptions, MOVE_DISABLED_MSG};
use nest_place::import::{Entry, ImportOptions, SealMode, import_entries};
use nest_testkit::TestCluster;
use nest_types::{FileId, NestError};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f).await.unwrap()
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

async fn wait_job(c: &TestCluster, node: u64, id: u64) -> nest_place::placer::ClusterJob {
    c.eventually("job finished", Duration::from_secs(15), |c| {
        c.node(node).placer.job(id).is_some_and(|j| j.finished)
    })
    .await;
    c.node(node).placer.job(id).unwrap()
}

/// Snapshot regular files under `root`, skipping SQLite WAL/SHM/DB files and
/// Unix sockets whose bytes may churn from metadata reads.
fn snapshot_non_db_files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(rd) = fs::read_dir(&d) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            let Ok(md) = fs::symlink_metadata(&p) else {
                continue;
            };
            let name = e.file_name().to_string_lossy().into_owned();
            if name.ends_with(".sqlite")
                || name.ends_with(".sqlite-wal")
                || name.ends_with(".sqlite-shm")
                || name.ends_with(".sock")
                || name == "raft"
            {
                continue;
            }
            if md.is_dir() {
                stack.push(p);
            } else if md.is_file() {
                let rel = p.strip_prefix(root).unwrap().to_path_buf();
                out.insert(rel, fs::read(&p).unwrap());
            }
        }
    }
    out
}

async fn start_api(
    c: &TestCluster,
    node: u64,
    mountpoint: Option<PathBuf>,
    sock_name: &str,
) -> PathBuf {
    let n = c.node(node);
    let api = nest_api::Api {
        vfs: n.vfs.clone(),
        push: None,
        placer: n.placer.clone(),
        mountpoint: mountpoint.map(|p| p.to_string_lossy().into_owned()),
        hub: "/hf-home/hub".into(),
        web_token: String::new(),
        web_addr: None,
        host: format!("n{node}"),
        events: Default::default(),
        refs_cache: Default::default(),
    };
    let sock = c.state_dir(node).join(sock_name);
    tokio::spawn(nest_api::serve_unix(api, sock.clone()));
    c.eventually("api socket up", Duration::from_secs(5), |_| sock.exists())
        .await;
    sock
}

async fn write_live_cluster_file(c: &TestCluster, node: u64, name: &str, data: &[u8]) -> FileId {
    let v = &c.node(node).vfs;
    let (a, fh, _) = v
        .create(FileId::ROOT, name.as_bytes(), 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, data.to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("file stable", Duration::from_secs(5), |c| {
        c.attr(node, a.id)
            .is_some_and(|x| x.gen_state == nest_types::GenState::Stable)
    })
    .await;
    a.id
}

async fn read_cluster_file(c: &TestCluster, node: u64, id: FileId, len: u32) -> Vec<u8> {
    let v = &c.node(node).vfs;
    let (fh, _) = v.open(id, 0).await.unwrap();
    let bytes = v.read(fh, 0, len).await.unwrap();
    v.release(fh, None).await;
    bytes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_and_hf_import_move_refuse_state_dir_children_symlinks_parents_and_keep_external_working()
 {
    let c = TestCluster::start(1).await;
    c.eventually("caught up", Duration::from_secs(5), |c| {
        c.node(1).data.caught_up()
    })
    .await;

    // Put a real settled object inside node 1's store plus synthetic subtrees
    // mirroring common layouts (`blobs/`, `store/`, `unmounted-fake/`).
    let live_data = b"live-cluster-object-must-survive".to_vec();
    let live_id = write_live_cluster_file(&c, 1, "live.bin", &live_data).await;

    let state = c.state_dir(1);
    let root = c.root_dir().to_path_buf();
    let configured_mp = root.join("unmounted-mp-parent/sparknest-mp");
    fs::create_dir_all(state.join("blobs/00")).unwrap();
    fs::create_dir_all(state.join("store")).unwrap();
    fs::create_dir_all(state.join("unmounted-fake")).unwrap();
    fs::create_dir_all(&configured_mp).unwrap();
    fs::write(state.join("blobs/00/b1"), b"state-blob").unwrap();
    fs::write(state.join("store/s1"), b"state-store").unwrap();
    fs::write(state.join("unmounted-fake/u1"), b"unmounted-fake").unwrap();
    fs::write(configured_mp.join("sentinel"), b"mp-sentinel").unwrap();

    // Symlinks outside state_dir pointing into state_dir or the configured mountpoint.
    let sym_state = root.join("sym-state");
    let sym_objects = root.join("sym-objects");
    let sym_chain = root.join("sym-chain");
    let sym_meta = root.join("sym-meta");
    let sym_dangling = root.join("sym-dangling-state");
    let sym_mp = root.join("sym-mp");
    symlink(&state, &sym_state).unwrap();
    symlink(state.join("objects"), &sym_objects).unwrap();
    symlink(&sym_objects, &sym_chain).unwrap();
    symlink(state.join("meta.sqlite"), &sym_meta).unwrap();
    symlink(state.join("missing/leaf"), &sym_dangling).unwrap();
    symlink(&configured_mp, &sym_mp).unwrap();

    // Legitimate external sibling sharing string prefix with `node1`.
    let external = root.join("node1-external");
    fs::create_dir_all(external.join("sub")).unwrap();
    fs::write(external.join("sub/ok.txt"), b"external-payload").unwrap();

    let sock = start_api(&c, 1, Some(configured_mp.clone()), "move-guard-api.sock").await;
    let before_state = snapshot_non_db_files(&state);
    assert!(state.join("meta.sqlite").is_file());

    let n = c.node(1);
    let jobs_before_http = n.placer.jobs().len();

    let refused_http_cases: Vec<(PathBuf, &str)> = vec![
        (state.clone(), "state directory"),
        (state.join("objects"), "state directory"),
        (state.join("blobs/00"), "state directory"),
        (state.join("store"), "state directory"),
        (state.join("meta.sqlite"), "state directory"),
        (state.join("unmounted-fake"), "state directory"),
        (state.join("does-not-exist/leaf"), "state directory"),
        (sym_state.clone(), "state directory"),
        (sym_objects.clone(), "state directory"),
        (sym_chain.clone(), "state directory"),
        (sym_meta.clone(), "state directory"),
        (sym_dangling.clone(), "state directory"),
        (root.clone(), "contains"),
        (configured_mp.clone(), "FUSE"),
        (configured_mp.join("sentinel"), "FUSE"),
        (sym_mp.clone(), "FUSE"),
        (root.join("unmounted-mp-parent"), "FUSE"),
    ];

    // 1. HTTP API (`POST /v1/import` and `POST /v1/hf/import`) returns 400
    //    before creating any job.
    for (src, expect) in &refused_http_cases {
        let (status, resp) = post_unix(
            &sock,
            "/v1/import",
            serde_json::json!({
                "src": src,
                "dst": "/imported",
                "move": true,
            }),
        )
        .await;
        let err = resp["error"].as_str().unwrap_or("");
        assert_eq!(status, 400, "POST /v1/import {}: {resp}", src.display());
        assert!(
            err.contains("refusing import --move") && err.contains(expect),
            "POST /v1/import {}: {resp}",
            src.display()
        );

        let (hf_status, hf_resp) = post_unix(
            &sock,
            "/v1/hf/import",
            serde_json::json!({
                "src": src,
                "move": true,
                "hf": null,
            }),
        )
        .await;
        let hf_err = hf_resp["error"].as_str().unwrap_or("");
        assert_eq!(
            hf_status,
            400,
            "POST /v1/hf/import {}: {hf_resp}",
            src.display()
        );
        assert!(
            hf_err.contains("refusing import --move") && hf_err.contains(expect),
            "POST /v1/hf/import {}: {hf_resp}",
            src.display()
        );
    }
    assert_eq!(
        n.placer.jobs().len(),
        jobs_before_http,
        "HTTP 400 refusals must not create any jobs"
    );

    // 2. Direct `Placer::import` (`import::run`) and `Placer::hf_import`
    //    (`hfimport::run`) refuse state_dir, children, symlinks, and parent.
    for src in [
        state.clone(),
        state.join("objects"),
        state.join("blobs/00"),
        state.join("store"),
        state.join("meta.sqlite"),
        state.join("unmounted-fake"),
        state.join("does-not-exist/leaf"),
        sym_state.clone(),
        sym_objects.clone(),
        sym_chain.clone(),
        sym_meta.clone(),
        sym_dangling.clone(),
        root.clone(),
    ] {
        let id = n.placer.import(ImportOptions {
            src: src.clone(),
            dst: "/imported".into(),
            r#move: true,
            seal: SealMode::Auto,
            copy: false,
        });
        let job = wait_job(&c, 1, id).await;
        assert!(
            job.error
                .as_deref()
                .is_some_and(|e| e.contains("refusing import --move")),
            "placer.import {}: {job:?}",
            src.display()
        );

        let hf_id = n.placer.hf_import(HfImportOptions {
            src: src.clone(),
            hub: "/hf-home/hub".into(),
            mount_hub: Some(configured_mp.join("hf-home/hub")),
            hf: None,
            r#move: true,
            copy: true,
            spread: false,
            archive: None,
        });
        let hf_job = wait_job(&c, 1, hf_id).await;
        assert!(
            hf_job
                .error
                .as_deref()
                .is_some_and(|e| e.contains("refusing import --move")),
            "placer.hf_import {}: {hf_job:?}",
            src.display()
        );
    }

    // 3. `import_entries` refuses files and symlinks pointing into state_dir
    //    even in a mixed batch (zero entries imported or deleted).
    for bad in [
        state.join("blobs/00/b1"),
        state.join("meta.sqlite"),
        sym_meta.clone(),
    ] {
        let progress = Default::default();
        let err = import_entries(
            &n.vfs,
            vec![
                Entry {
                    src: external.join("sub/ok.txt"),
                    dst: "/mixed/ok.txt".into(),
                    seal: false,
                },
                Entry {
                    src: bad.clone(),
                    dst: "/mixed/bad".into(),
                    seal: false,
                },
            ],
            true,
            false,
            None,
            &progress,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, NestError::Invalid(_))
                && err.to_string().contains("refusing import --move"),
            "import_entries {}: {err:?}",
            bad.display()
        );
    }
    assert!(
        c.lookup(1, FileId::ROOT, "mixed").is_none(),
        "mixed batch refusal must not import earlier entries"
    );
    assert!(external.join("sub/ok.txt").is_file());

    // Zero files under state_dir were deleted, modified, or replaced.
    assert_eq!(snapshot_non_db_files(&state), before_state);
    assert!(state.join("meta.sqlite").is_file());
    assert_eq!(
        read_cluster_file(&c, 1, live_id, live_data.len() as u32).await,
        live_data
    );
    assert_eq!(
        fs::read(configured_mp.join("sentinel")).unwrap(),
        b"mp-sentinel"
    );

    // 4. External sibling `node1-external`:
    //    - `POST /v1/hf/import` with `move: true` returns MOVE_DISABLED_MSG (400)
    //    - `POST /v1/import` with `move: true` succeeds cleanly!
    let (hf_status, hf_resp) = post_unix(
        &sock,
        "/v1/hf/import",
        serde_json::json!({
            "src": external,
            "move": true,
            "hf": null,
        }),
    )
    .await;
    assert_eq!(hf_status, 400, "{hf_resp}");
    assert_eq!(hf_resp["error"].as_str(), Some(MOVE_DISABLED_MSG));
    assert!(external.join("sub/ok.txt").is_file());

    let (ok_status, ok_resp) = post_unix(
        &sock,
        "/v1/import",
        serde_json::json!({
            "src": external,
            "dst": "/external-moved",
            "move": true,
        }),
    )
    .await;
    assert_eq!(ok_status, 200, "{ok_resp}");
    let job_id = ok_resp["job"].as_u64().unwrap();
    let job = wait_job(&c, 1, job_id).await;
    assert_eq!(job.error, None, "{job:?}");
    assert!(
        !external.join("sub/ok.txt").exists(),
        "legitimate external --move should remove moved source file"
    );
    let r = n.meta.open_reader().unwrap();
    let (moved_id, _) =
        nest_place::selector::resolve_path(&r, "/external-moved/sub/ok.txt").unwrap();
    assert_eq!(
        read_cluster_file(&c, 1, moved_id, 16).await,
        b"external-payload"
    );
    // Live file and state sentinels remain completely intact.
    assert_eq!(
        read_cluster_file(&c, 1, live_id, live_data.len() as u32).await,
        live_data
    );
    assert_eq!(fs::read(state.join("blobs/00/b1")).unwrap(), b"state-blob");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_move_refuses_split_data_dir_extra_disk_and_archive_store() {
    let mut c = TestCluster::start(1).await;
    c.eventually("caught up", Duration::from_secs(5), |c| {
        c.node(1).data.caught_up()
    })
    .await;

    // Split node 1's object data_dir away from its state_dir (ADR-094).
    c.stop(1).await;
    c.split_data(1);
    let state = c.state_dir(1);
    let data = c.data_dir(1);
    assert_ne!(state, data);
    fs::create_dir_all(&data).unwrap();
    for entry in ["objects", "staging", nest_data::HOST_MARKER] {
        let from = state.join(entry);
        if from.exists() {
            fs::rename(&from, data.join(entry)).unwrap();
        }
    }
    c.restart(1).await;
    c.eventually("caught up after split", Duration::from_secs(5), |c| {
        c.node(1).data.caught_up()
    })
    .await;

    // Also attach an extra disk store (ADR-073) and a gateway archive store (ADR-055).
    let disk_parent = c.root_dir().join("extra-disk-parent");
    let disk = disk_parent.join("disk1");
    fs::create_dir_all(&disk).unwrap();
    c.node(1)
        .placer
        .add_disk("n1", disk.to_str().unwrap(), Some("d1"))
        .await
        .unwrap();

    let archive_parent = c.root_dir().join("archive-parent");
    let archive = archive_parent.join("nas");
    fs::create_dir_all(&archive).unwrap();
    c.node(1)
        .placer
        .add_store("nas", archive.to_str().unwrap(), &["n1".into()])
        .await
        .unwrap();

    // Write a settled object and sentinels in split data_dir, disk, and archive.
    let live_data = b"split-store-object-bytes".to_vec();
    let live_id = write_live_cluster_file(&c, 1, "split.bin", &live_data).await;
    fs::write(data.join("objects/sentinel-data"), b"keep-data").unwrap();
    fs::write(disk.join("objects/sentinel-disk"), b"keep-disk").unwrap();
    fs::write(archive.join("objects/sentinel-archive"), b"keep-archive").unwrap();

    let sym_data = c.root_dir().join("sym-split-data");
    let sym_disk = c.root_dir().join("sym-extra-disk");
    let sym_archive = c.root_dir().join("sym-archive");
    symlink(&data, &sym_data).unwrap();
    symlink(&disk, &sym_disk).unwrap();
    symlink(&archive, &sym_archive).unwrap();

    let sock = start_api(&c, 1, None, "split-guard-api.sock").await;
    let before_data = snapshot_non_db_files(&data);
    let before_disk = snapshot_non_db_files(&disk);
    let before_archive = snapshot_non_db_files(&archive);
    let jobs_before = c.node(1).placer.jobs().len();

    for (src, expect) in [
        (data.clone(), "data directory"),
        (data.join("objects"), "data directory"),
        (sym_data.clone(), "data directory"),
        (disk.clone(), "disk store"),
        (disk.join("objects"), "disk store"),
        (sym_disk.clone(), "disk store"),
        (disk_parent.clone(), "contains"),
        (archive.clone(), "archive store"),
        (archive.join("objects"), "archive store"),
        (sym_archive.clone(), "archive store"),
        (archive_parent.clone(), "contains"),
        (c.root_dir().to_path_buf(), "contains"),
    ] {
        let (status, resp) = post_unix(
            &sock,
            "/v1/import",
            serde_json::json!({
                "src": src,
                "dst": "/imported",
                "move": true,
            }),
        )
        .await;
        let err = resp["error"].as_str().unwrap_or("");
        assert_eq!(status, 400, "POST /v1/import {}: {resp}", src.display());
        assert!(
            err.contains("refusing import --move") && err.contains(expect),
            "POST /v1/import {}: {resp}",
            src.display()
        );

        let (hf_status, hf_resp) = post_unix(
            &sock,
            "/v1/hf/import",
            serde_json::json!({
                "src": src,
                "move": true,
                "hf": null,
            }),
        )
        .await;
        let hf_err = hf_resp["error"].as_str().unwrap_or("");
        assert_eq!(
            hf_status,
            400,
            "POST /v1/hf/import {}: {hf_resp}",
            src.display()
        );
        assert!(
            hf_err.contains("refusing import --move") && hf_err.contains(expect),
            "POST /v1/hf/import {}: {hf_resp}",
            src.display()
        );
    }

    assert_eq!(c.node(1).placer.jobs().len(), jobs_before);
    assert_eq!(snapshot_non_db_files(&data), before_data);
    assert_eq!(snapshot_non_db_files(&disk), before_disk);
    assert_eq!(snapshot_non_db_files(&archive), before_archive);
    assert_eq!(
        read_cluster_file(&c, 1, live_id, live_data.len() as u32).await,
        live_data
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_and_hf_import_move_refuse_real_fuse_mount_parent_child_and_symlinks() {
    let c = TestCluster::start(1).await;
    c.eventually("caught up", Duration::from_secs(5), |c| {
        c.node(1).data.caught_up()
    })
    .await;
    let Some(mp) = c.mount(1) else {
        return;
    };

    let root = c.root_dir().to_path_buf();
    let hub = mp.join("hf-home/hub");
    let blob = hub.join("models--org--m/blobs/etag-1");
    let blob_data = b"fuse-blob-must-stay".to_vec();
    let sym_mp = root.join("sym-fuse-mp");
    let sym_hub = root.join("sym-fuse-hub");
    let (hub_c, blob_c, data_c, mp_c, sym_mp_c, sym_hub_c) = (
        hub.clone(),
        blob.clone(),
        blob_data.clone(),
        mp.clone(),
        sym_mp.clone(),
        sym_hub.clone(),
    );
    blocking(move || {
        fs::create_dir_all(blob_c.parent().unwrap()).unwrap();
        fs::write(&blob_c, &data_c).unwrap();
        symlink(&mp_c, &sym_mp_c).unwrap();
        symlink(&hub_c, &sym_hub_c).unwrap();
    })
    .await;

    let external = root.join("external-ok");
    fs::create_dir_all(&external).unwrap();
    fs::write(external.join("good.bin"), b"good-external").unwrap();

    let sock = start_api(&c, 1, Some(mp.clone()), "fuse-move-guard-api.sock").await;
    let jobs_before = c.node(1).placer.jobs().len();

    // Equal to mount, child of mount, symlinks into mount, AND parent directory
    // containing mount are all refused for both `import --move` and `hf import --move`.
    for src in [
        mp.clone(),
        hub.clone(),
        sym_mp.clone(),
        sym_hub.clone(),
        root.clone(),
    ] {
        let (status, resp) = post_unix(
            &sock,
            "/v1/import",
            serde_json::json!({
                "src": src,
                "dst": "/dst",
                "move": true,
            }),
        )
        .await;
        let err = resp["error"].as_str().unwrap_or("");
        assert_eq!(status, 400, "POST /v1/import {}: {resp}", src.display());
        assert!(err.contains("refusing import --move"), "{resp}");

        let (hf_status, hf_resp) = post_unix(
            &sock,
            "/v1/hf/import",
            serde_json::json!({
                "src": src,
                "move": true,
                "hf": null,
            }),
        )
        .await;
        let hf_err = hf_resp["error"].as_str().unwrap_or("");
        assert_eq!(
            hf_status,
            400,
            "POST /v1/hf/import {}: {hf_resp}",
            src.display()
        );
        assert!(hf_err.contains("refusing import --move"), "{hf_resp}");
    }
    assert_eq!(c.node(1).placer.jobs().len(), jobs_before);

    // Legitimate external `--move` still works while the FUSE mount is active.
    let (ok_status, ok_resp) = post_unix(
        &sock,
        "/v1/import",
        serde_json::json!({
            "src": external,
            "dst": "/from-external",
            "move": true,
        }),
    )
    .await;
    assert_eq!(ok_status, 200, "{ok_resp}");
    let job = wait_job(&c, 1, ok_resp["job"].as_u64().unwrap()).await;
    assert_eq!(job.error, None, "{job:?}");
    assert!(!external.join("good.bin").exists());

    // FUSE mount contents are completely intact.
    let blob_c = blob.clone();
    let data_c = blob_data.clone();
    blocking(move || {
        assert_eq!(fs::read(&blob_c).unwrap(), data_c);
    })
    .await;

    c.node(1).unmount();
    assert!(
        nest_testkit::sparknest_mounts_under(&root)
            .unwrap()
            .is_empty(),
        "no stale fuse.sparknest mounts should remain"
    );
}
