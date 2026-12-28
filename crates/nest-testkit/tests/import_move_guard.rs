//! Regression tests for #1530: `nest import --move` and `nest hf import --move`
//! must refuse sources equal to, inside, symlinked into, or containing the
//! daemon's state directory, split data directory, extra disk stores, archive
//! stores, or FUSE mountpoint, leaving zero files deleted or modified while
//! allowing legitimate external `--move` sources.

use nest_data::vfs::oflags;
use nest_place::hfimport::HfImportOptions;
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
    //    - `POST /v1/hf/import` with `move: true` passes the protected-root
    //      guard (200) and fails safely because `configured_mp` is not a live
    //      FUSE mount, leaving `external/sub/ok.txt` untouched!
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
    assert_eq!(hf_status, 200, "{hf_resp}");
    let hf_job = wait_job(&c, 1, hf_resp["job"].as_u64().unwrap()).await;
    assert!(
        hf_job
            .error
            .as_deref()
            .is_some_and(|e| e.contains("not on a FUSE mount") || e.contains("not a mounted")),
        "{hf_job:?}"
    );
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

async fn ready_single() -> TestCluster {
    let c = TestCluster::start(1).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        c.node(1).data.caught_up() && c.node(1).data.session().is_some()
    })
    .await;
    c.eventually("host name registered", Duration::from_secs(8), |c| {
        c.node(1)
            .placer
            .nodes()
            .is_ok_and(|ns| ns.iter().any(|h| h.name == "n1"))
    })
    .await;
    c
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_move_refuses_split_data_dir_extra_disk_and_archive_store() {
    let mut c = ready_single().await;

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
    c.eventually("serving after split", Duration::from_secs(8), |c| {
        c.node(1).data.caught_up()
            && c.node(1)
                .placer
                .nodes()
                .is_ok_and(|ns| ns.iter().any(|h| h.name == "n1"))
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

/// Regression test (#1530, Nit 3): `Placer::import` and `Placer::hf_import`
/// directly refuse an extra disk store, its children, symlinks to it, and its
/// parent directory — even when `.sparknest-store` is absent (simulating an
/// unmounted extra-disk mountpoint where only `DataNode::disk_rows()` knows
/// about the disk).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn placer_import_directly_refuses_extra_disk_even_without_marker() {
    let c = ready_single().await;

    let disk_parent = c.root_dir().join("direct-disk-parent");
    let disk = disk_parent.join("disk1");
    fs::create_dir_all(&disk).unwrap();
    c.node(1)
        .placer
        .add_disk("n1", disk.to_str().unwrap(), Some("d1"))
        .await
        .unwrap();
    fs::write(disk.join("objects/sentinel-disk"), b"keep-disk").unwrap();
    let sym_disk = c.root_dir().join("sym-direct-disk");
    symlink(&disk, &sym_disk).unwrap();

    let n = c.node(1);
    for (src, expect) in [
        (disk.clone(), "disk store 'd1'"),
        (disk.join("objects"), "disk store 'd1'"),
        (sym_disk.clone(), "disk store 'd1'"),
        (disk_parent.clone(), "disk store 'd1'"),
    ] {
        let id = n.placer.import(ImportOptions {
            src: src.clone(),
            dst: "/from-disk".into(),
            r#move: true,
            seal: SealMode::Auto,
            copy: false,
        });
        let job = wait_job(&c, 1, id).await;
        assert!(
            job.error
                .as_deref()
                .is_some_and(|e| e.contains("refusing import --move") && e.contains(expect)),
            "placer.import {}: {job:?}",
            src.display()
        );

        let hf_id = n.placer.hf_import(HfImportOptions {
            src: src.clone(),
            hub: "/hf-home/hub".into(),
            mount_hub: None,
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
                .is_some_and(|e| e.contains("refusing import --move") && e.contains(expect)),
            "placer.hf_import {}: {hf_job:?}",
            src.display()
        );
    }

    // Remove `.sparknest-store` to simulate an unmounted disk mountpoint where
    // marker-based checks cannot fire; the placer's `disk_rows()` guard must
    // still refuse both `disk` and `disk_parent` directly.
    fs::remove_file(disk.join(nest_store::MARKER)).unwrap();
    let unmounted_sentinel = disk.join("unmounted-sentinel");
    fs::write(&unmounted_sentinel, b"do-not-delete").unwrap();

    for src in [disk.clone(), disk_parent.clone()] {
        let id = n.placer.import(ImportOptions {
            src: src.clone(),
            dst: "/from-unmounted-disk".into(),
            r#move: true,
            seal: SealMode::Auto,
            copy: false,
        });
        let job = wait_job(&c, 1, id).await;
        assert!(
            job.error.as_deref().is_some_and(|e| {
                e.contains("refusing import --move") && e.contains("disk store 'd1'")
            }),
            "markerless placer.import {}: {job:?}",
            src.display()
        );
    }
    assert_eq!(fs::read(&unmounted_sentinel).unwrap(), b"do-not-delete");
    assert_eq!(
        fs::read(disk.join("objects/sentinel-disk")).unwrap(),
        b"keep-disk"
    );
}

/// Find the live object directory and object file inside `state_dir/objects/`.
fn find_live_object(state: &Path) -> (PathBuf, PathBuf) {
    for e in fs::read_dir(state.join("objects")).unwrap().flatten() {
        if let Some(f) = fs::read_dir(e.path()).unwrap().flatten().next() {
            return (e.path(), f.path());
        }
    }
    panic!("no live object found under {}", state.display());
}

/// Regression test (#1530 TOCTOU): swapping a queued source subdirectory for a
/// symlink pointing into `<state_dir>/objects/<xx>` after the upfront guard has
/// passed must abort `import --move` without following the symlink or deleting
/// any store object.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_move_aborts_on_mid_walk_symlink_swap_into_store_without_deleting_objects() {
    let c = TestCluster::start(1).await;
    c.eventually("caught up", Duration::from_secs(5), |c| {
        c.node(1).data.caught_up()
    })
    .await;

    let live_data = b"live-cluster-object-must-survive-toctou".to_vec();
    let live_id = write_live_cluster_file(&c, 1, "live.bin", &live_data).await;
    let state = c.state_dir(1);
    let (obj_dir, obj_file) = find_live_object(&state);

    // Part A: deterministic queued-subdir symlink swap.
    // Both `a/` and `b/` are queued on the walk stack before either is entered;
    // whichever subdir starts unlinking its 320 files first guarantees the
    // sibling is already queued on the stack with its recorded `(dev, ino)`.
    let root = c.root_dir().to_path_buf();
    let src = root.join("toctou-symlink-src");
    let trash = root.join("toctou-symlink-trash");
    fs::create_dir_all(src.join("a")).unwrap();
    fs::create_dir_all(src.join("b")).unwrap();
    fs::create_dir_all(&trash).unwrap();
    for dir in ["a", "b"] {
        for i in 0..320 {
            fs::write(src.join(dir).join(format!("f{i:04}")), b"payload").unwrap();
        }
    }

    let id = c.node(1).placer.import(ImportOptions {
        src: src.clone(),
        dst: "/toctou-symlink".into(),
        r#move: true,
        seal: SealMode::None,
        copy: false,
    });

    let (src_c, trash_c, obj_dir_c) = (src.clone(), trash.clone(), obj_dir.clone());
    let swapped = blocking(move || {
        let t0 = std::time::Instant::now();
        let victim = loop {
            let a_left = (0..320)
                .filter(|i| src_c.join("a").join(format!("f{i:04}")).exists())
                .count();
            if a_left < 320 {
                break Some("b");
            }
            let b_left = (0..320)
                .filter(|i| src_c.join("b").join(format!("f{i:04}")).exists())
                .count();
            if b_left < 320 {
                break Some("a");
            }
            if t0.elapsed() > Duration::from_secs(30) {
                break None;
            }
            std::thread::yield_now();
        };
        let Some(v) = victim else {
            return false;
        };
        let d = src_c.join(v);
        fs::rename(&d, trash_c.join(v)).is_ok() && symlink(&obj_dir_c, &d).is_ok()
    })
    .await;
    assert!(swapped, "expected deterministic swap of queued sibling dir");

    let job = wait_job(&c, 1, id).await;
    assert!(
        job.error
            .as_deref()
            .is_some_and(|e| e.contains("refusing import --move")),
        "queued-dir symlink swap must abort import --move: {job:?}"
    );
    assert!(
        obj_file.exists(),
        "live store object {} must survive symlink swap",
        obj_file.display()
    );
    assert_eq!(
        read_cluster_file(&c, 1, live_id, live_data.len() as u32).await,
        live_data
    );

    // Part B: many-subdirs + many-root-files concurrent swap race (matches
    // adversarial review repro).
    let src2 = root.join("toctou-race-src");
    let trash2 = root.join("toctou-race-trash");
    fs::create_dir_all(&src2).unwrap();
    fs::create_dir_all(&trash2).unwrap();
    for i in 0..60 {
        fs::create_dir_all(src2.join(format!("d{i:03}"))).unwrap();
        fs::write(src2.join(format!("d{i:03}/f")), b"x").unwrap();
    }
    for i in 0..600 {
        fs::write(src2.join(format!("f{i:04}")), b"y").unwrap();
    }
    let id2 = c.node(1).placer.import(ImportOptions {
        src: src2.clone(),
        dst: "/toctou-race".into(),
        r#move: true,
        seal: SealMode::None,
        copy: false,
    });
    let (s2, t2, o2) = (src2.clone(), trash2.clone(), obj_dir.clone());
    let _ = blocking(move || {
        let t0 = std::time::Instant::now();
        loop {
            let left = (0..600)
                .filter(|i| s2.join(format!("f{i:04}")).exists())
                .count();
            if left < 600 || t0.elapsed() > Duration::from_secs(30) {
                break;
            }
            std::thread::yield_now();
        }
        for i in 0..60 {
            let d = s2.join(format!("d{i:03}"));
            if fs::symlink_metadata(&d).is_ok_and(|m| m.is_dir())
                && fs::rename(&d, t2.join(format!("d{i:03}"))).is_ok()
            {
                let _ = symlink(&o2, &d);
            }
        }
    })
    .await;
    let _job2 = wait_job(&c, 1, id2).await;
    assert!(
        obj_file.exists(),
        "live store object {} must survive concurrent 60-dir symlink race",
        obj_file.display()
    );
    assert_eq!(
        read_cluster_file(&c, 1, live_id, live_data.len() as u32).await,
        live_data
    );
}

/// Regression test (#1530 TOCTOU): replacing a queued source subdirectory with
/// a *different real directory* (changing `(st_dev, st_ino)`, as also happens
/// when a mount appears over a queued directory) must abort `import --move`
/// before reading or deleting anything inside the replacement directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_move_aborts_on_mid_walk_directory_inode_replacement() {
    let c = TestCluster::start(1).await;
    c.eventually("caught up", Duration::from_secs(5), |c| {
        c.node(1).data.caught_up()
    })
    .await;

    let root = c.root_dir().to_path_buf();
    let src = root.join("toctou-inode-src");
    let trash = root.join("toctou-inode-trash");
    fs::create_dir_all(src.join("a")).unwrap();
    fs::create_dir_all(src.join("b")).unwrap();
    fs::create_dir_all(&trash).unwrap();
    for dir in ["a", "b"] {
        for i in 0..320 {
            fs::write(src.join(dir).join(format!("f{i:04}")), b"payload").unwrap();
        }
    }

    let id = c.node(1).placer.import(ImportOptions {
        src: src.clone(),
        dst: "/toctou-inode".into(),
        r#move: true,
        seal: SealMode::None,
        copy: false,
    });

    let (src_c, trash_c) = (src.clone(), trash.clone());
    let victim_sentinel = blocking(move || {
        let t0 = std::time::Instant::now();
        let victim = loop {
            let a_left = (0..320)
                .filter(|i| src_c.join("a").join(format!("f{i:04}")).exists())
                .count();
            if a_left < 320 {
                break Some("b");
            }
            let b_left = (0..320)
                .filter(|i| src_c.join("b").join(format!("f{i:04}")).exists())
                .count();
            if b_left < 320 {
                break Some("a");
            }
            if t0.elapsed() > Duration::from_secs(30) {
                break None;
            }
            std::thread::yield_now();
        }?;
        let d = src_c.join(victim);
        fs::rename(&d, trash_c.join(victim)).ok()?;
        fs::create_dir(&d).ok()?;
        let sentinel = d.join("replacement-sentinel");
        fs::write(&sentinel, b"must-not-be-moved-or-deleted").ok()?;
        Some(sentinel)
    })
    .await
    .expect("expected deterministic replacement of queued sibling dir");

    let job = wait_job(&c, 1, id).await;
    assert!(
        job.error
            .as_deref()
            .is_some_and(|e| e.contains("refusing import --move") && e.contains("identity changed")),
        "queued-dir inode replacement must abort import --move: {job:?}"
    );
    assert_eq!(
        fs::read(&victim_sentinel).unwrap(),
        b"must-not-be-moved-or-deleted",
        "files inside replacement directory must not be deleted"
    );
}

fn rename_exchange(a: &Path, b: &Path) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let ca = CString::new(a.as_os_str().as_bytes()).unwrap();
    let cb = CString::new(b.as_os_str().as_bytes()).unwrap();
    // SAFETY: `ca` and `cb` are valid NUL-terminated paths.
    unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            ca.as_ptr(),
            libc::AT_FDCWD,
            cb.as_ptr(),
            libc::RENAME_EXCHANGE,
        ) == 0
    }
}

/// Regression test (#1530 R2): concurrent same-directory `RENAME_EXCHANGE`
/// chaos while `import --move` runs must NEVER lose any file's content (every
/// original payload remains either on disk in `src` or readable in the
/// namespace).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_move_name_exchange_chaos_loses_no_content() {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let c = ready_single().await;
    let root = c.root_dir().to_path_buf();
    let rounds: usize = std::env::var("IMPORT_MOVE_CHAOS_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(40);
    const PAIRS: usize = 24;
    let mut lost_total = 0usize;
    let mut leftover_stage_dirs = 0usize;

    for round in 0..rounds {
        let src = root.join(format!("xchg-src-{round}"));
        fs::create_dir_all(&src).unwrap();
        let mut originals: BTreeMap<Vec<u8>, String> = BTreeMap::new();
        for i in 0..PAIRS {
            for side in ["a", "b"] {
                let name = format!("{side}{i:03}");
                let content = format!("r{round:03}-{name}-content").into_bytes();
                fs::write(src.join(&name), &content).unwrap();
                originals.insert(content, name);
            }
        }

        let stop = Arc::new(AtomicBool::new(false));
        let mut chaos = Vec::new();
        for t in 0..3usize {
            let (s, stop) = (src.clone(), stop.clone());
            chaos.push(std::thread::spawn(move || {
                let mine: Vec<(PathBuf, PathBuf)> = (0..PAIRS)
                    .filter(|i| i % 3 == t)
                    .map(|i| (s.join(format!("a{i:03}")), s.join(format!("b{i:03}"))))
                    .collect();
                while !stop.load(Ordering::Relaxed) {
                    for (a, b) in &mine {
                        rename_exchange(a, b);
                    }
                }
            }));
        }

        let dst = format!("xchg-dst-{round}");
        let id = c.node(1).placer.import(ImportOptions {
            src: src.clone(),
            dst: format!("/{dst}"),
            r#move: true,
            seal: SealMode::None,
            copy: false,
        });
        let _job = wait_job(&c, 1, id).await;
        stop.store(true, Ordering::Relaxed);
        for h in chaos {
            h.join().unwrap();
        }

        let mut have: BTreeSet<Vec<u8>> = BTreeSet::new();
        if src.exists() {
            let mut stack = vec![src.clone()];
            while let Some(d) = stack.pop() {
                let Ok(rd) = fs::read_dir(&d) else { continue };
                for e in rd.flatten() {
                    let p = e.path();
                    if e.file_name()
                        .to_string_lossy()
                        .starts_with(".sparknest-unlink.")
                    {
                        leftover_stage_dirs += 1;
                    }
                    let Ok(md) = fs::symlink_metadata(&p) else {
                        continue;
                    };
                    if md.is_dir() {
                        stack.push(p);
                    } else if md.is_file() {
                        have.insert(fs::read(&p).unwrap());
                    }
                }
            }
        }
        let len = originals.keys().next().unwrap().len() as u32;
        let v = &c.node(1).vfs;
        if let Ok(dir_attr) = v.lookup(FileId::ROOT, dst.as_bytes()).await {
            for name in originals.values() {
                if let Ok(f_attr) = v.lookup(dir_attr.id, name.as_bytes()).await
                    && let Ok((fh, _)) = v.open(f_attr.id, 0).await
                {
                    if let Ok(b) = v.read(fh, 0, len + 8).await {
                        have.insert(b);
                    }
                    v.release(fh, None).await;
                }
            }
        }
        let lost = originals.keys().filter(|k| !have.contains(*k)).count();
        lost_total += lost;
    }

    assert_eq!(
        lost_total, 0,
        "import --move must never lose file contents under concurrent name exchange"
    );
    assert_eq!(
        leftover_stage_dirs, 0,
        "private unlink staging dirs must be cleaned up cleanly"
    );
}
