//! End-to-end CLI tests for `nest import --move` and `nest hf import --move`
//! path guards (#1512, #1530). All tests operate solely on isolated temporary
//! directories and never touch `/srv/sparknest` or `/mnt/sparknest`.

use nest_types::move_guard::{HOST_MARKER, STORE_MARKER};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::Command;

fn nest_bin() -> &'static str {
    env!("CARGO_BIN_EXE_nest")
}

/// Snapshot every regular file (relative path -> contents) under `root`.
fn snapshot_files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            let md = fs::symlink_metadata(&p).unwrap();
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

fn run_nest(cwd: &Path, args: &[&str]) -> (bool, String) {
    let out = Command::new(nest_bin())
        .current_dir(cwd)
        .env_remove("SPARKNEST_CONFIG")
        .env_remove("SPARKNEST_SOCKET")
        .args(args)
        .output()
        .expect("spawn nest binary");
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), combined)
}

#[test]
fn cli_refuses_import_and_hf_import_move_on_state_data_mount_symlinks_relatives_and_parents() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();

    let state = root.join("state-parent/sparknest");
    let data = root.join("data-parent/sparknest-data");
    let mount = root.join("mount-parent/sparknest-mnt");
    let extra_store = root.join("extra-disk");
    let external = root.join("state-parent/sparknest-external");

    fs::create_dir_all(state.join("blobs/00")).unwrap();
    fs::create_dir_all(state.join("objects/01")).unwrap();
    fs::create_dir_all(state.join("store")).unwrap();
    fs::create_dir_all(data.join("objects/02")).unwrap();
    fs::create_dir_all(mount.join("hf-home/hub")).unwrap();
    fs::create_dir_all(extra_store.join("objects/03")).unwrap();
    fs::create_dir_all(&external).unwrap();

    fs::write(state.join("meta.sqlite"), b"sqlite-sentinel").unwrap();
    fs::write(state.join("blobs/00/blob-a"), b"blob-a-bytes").unwrap();
    fs::write(state.join("objects/01/obj-a"), b"obj-a-bytes").unwrap();
    fs::write(state.join("store/keep"), b"store-keep").unwrap();
    fs::write(data.join(HOST_MARKER), b"cluster=test host=1\n").unwrap();
    fs::write(data.join("objects/02/obj-b"), b"obj-b-bytes").unwrap();
    fs::write(mount.join("hf-home/hub/keep"), b"mount-keep").unwrap();
    fs::write(
        extra_store.join(STORE_MARKER),
        b"cluster=test store=1 name=d\n",
    )
    .unwrap();
    fs::write(extra_store.join("objects/03/obj-c"), b"obj-c-bytes").unwrap();
    fs::write(external.join("user.bin"), b"user-data").unwrap();

    let cfg = root.join("node.toml");
    fs::write(
        &cfg,
        format!(
            "[node]\nid = 1\nname = \"n1\"\nstate_dir = {:?}\ndata_dir = {:?}\nmountpoint = {:?}\n",
            state.display().to_string(),
            data.display().to_string(),
            mount.display().to_string(),
        ),
    )
    .unwrap();

    let sym_state = root.join("sym-to-state");
    let sym_blobs = root.join("sym-to-blobs");
    let sym_meta = root.join("sym-to-meta");
    let sym_dangling = root.join("sym-dangling-inside-state");
    let sym_mount = root.join("sym-to-mount");
    let sym_parent = root.join("sym-to-parent");

    symlink(&state, &sym_state).unwrap();
    symlink(state.join("blobs/00"), &sym_blobs).unwrap();
    symlink(state.join("meta.sqlite"), &sym_meta).unwrap();
    symlink(state.join("nonexistent/leaf"), &sym_dangling).unwrap();
    symlink(&mount, &sym_mount).unwrap();
    symlink(root.join("state-parent"), &sym_parent).unwrap();

    let before_state = snapshot_files(&state);
    let before_data = snapshot_files(&data);
    let before_mount = snapshot_files(&mount);
    let before_extra = snapshot_files(&extra_store);

    let cfg_s = cfg.to_str().unwrap();
    let cases: Vec<(&Path, String, &str)> = vec![
        (&root, state.display().to_string(), "state directory"),
        (
            &root,
            state.join("blobs/00").display().to_string(),
            "state directory",
        ),
        (
            &root,
            state.join("store").display().to_string(),
            "state directory",
        ),
        (
            &root,
            state.join("meta.sqlite").display().to_string(),
            "state directory",
        ),
        (
            &root,
            state.join("does-not-exist/leaf").display().to_string(),
            "state directory",
        ),
        (&root, sym_state.display().to_string(), "state directory"),
        (&root, sym_blobs.display().to_string(), "state directory"),
        (&root, sym_meta.display().to_string(), "state directory"),
        (&root, sym_dangling.display().to_string(), "state directory"),
        (
            &root,
            root.join("state-parent").display().to_string(),
            "contains",
        ),
        (&root, sym_parent.display().to_string(), "contains"),
        (&root, data.display().to_string(), "data directory"),
        (
            &root,
            data.join("objects/02").display().to_string(),
            "data directory",
        ),
        (
            &root,
            root.join("data-parent").display().to_string(),
            "contains",
        ),
        (&root, mount.display().to_string(), "FUSE"),
        (
            &root,
            mount.join("hf-home/hub").display().to_string(),
            "FUSE",
        ),
        (&root, sym_mount.display().to_string(), "FUSE"),
        (
            &root,
            root.join("mount-parent").display().to_string(),
            "FUSE",
        ),
        // Unconfigured store caught via `.sparknest-store` marker even without being in node.toml.
        (&root, extra_store.display().to_string(), "SparkNest store"),
        (
            &root,
            extra_store.join("objects/03").display().to_string(),
            "SparkNest store",
        ),
        // Relative paths resolved against subprocess CWD.
        (&state, ".".into(), "state directory"),
        (&state, "./objects/01".into(), "state directory"),
        (&state, "..".into(), "contains"),
        (
            &external,
            "../sparknest/meta.sqlite".into(),
            "state directory",
        ),
    ];

    for (cwd, src, expect) in &cases {
        let (ok, out) = run_nest(cwd, &["--config", cfg_s, "import", src, "/dst", "--move"]);
        assert!(
            !ok && out.contains("refusing import --move") && out.contains(expect),
            "nest import --move src={src} cwd={} -> ok={ok}\n{out}",
            cwd.display()
        );

        let (ok, out) = run_nest(cwd, &["--config", cfg_s, "hf", "import", src, "--move"]);
        assert!(
            !ok && out.contains("refusing import --move") && out.contains(expect),
            "nest hf import --move src={src} cwd={} -> ok={ok}\n{out}",
            cwd.display()
        );
    }

    // Socket-only discovery (no --config): `--socket <state>/api.sock` still refuses
    // `<state>`, its children, and its parent before attempting any connection.
    let fake_sock = state.join("api.sock");
    let sock_s = fake_sock.to_str().unwrap();
    for src in [
        state.display().to_string(),
        state.join("objects/01").display().to_string(),
        root.join("state-parent").display().to_string(),
    ] {
        let (ok, out) = run_nest(
            &root,
            &["--socket", sock_s, "import", &src, "/dst", "--move"],
        );
        assert!(
            !ok && out.contains("refusing import --move"),
            "socket-only import --move {src} -> ok={ok}\n{out}"
        );
        let (ok, out) = run_nest(&root, &["--socket", sock_s, "hf", "import", &src, "--move"]);
        assert!(
            !ok && out.contains("refusing import --move"),
            "socket-only hf import --move {src} -> ok={ok}\n{out}"
        );
    }

    // Legitimate external sibling directory:
    // both `nest hf import --move` and `nest import --move` pass the client-side
    // guard and only fail trying to connect to the (non-running) daemon socket.
    let ext_s = external.to_str().unwrap();
    let (ok, out) = run_nest(&root, &["--config", cfg_s, "hf", "import", ext_s, "--move"]);
    assert!(
        !ok && out.contains("connecting to") && !out.contains("refusing import --move"),
        "external hf import --move should pass guard and try daemon socket -> ok={ok}\n{out}"
    );
    let (ok, out) = run_nest(
        &root,
        &["--config", cfg_s, "import", ext_s, "/dst", "--move"],
    );
    assert!(
        !ok && out.contains("connecting to") && !out.contains("refusing import --move"),
        "external import --move should pass guard and try daemon socket -> ok={ok}\n{out}"
    );

    // HF_HOME whose `hub` child is a symlink into the SparkNest mount is refused
    // client-side before attempting any daemon connection.
    let hf_home_sym = root.join("hf-home-sym-mount");
    fs::create_dir_all(&hf_home_sym).unwrap();
    symlink(mount.join("hf-home/hub"), hf_home_sym.join("hub")).unwrap();
    let (ok, out) = run_nest(
        &root,
        &[
            "--config",
            cfg_s,
            "hf",
            "import",
            hf_home_sym.to_str().unwrap(),
            "--move",
        ],
    );
    assert!(
        !ok && out.contains("refusing import --move") && out.contains("FUSE"),
        "hf import --move on HF_HOME with symlinked hub -> ok={ok}\n{out}"
    );

    // Every single protected file is byte-for-byte untouched.
    assert_eq!(snapshot_files(&state), before_state);
    assert_eq!(snapshot_files(&data), before_data);
    assert_eq!(snapshot_files(&mount), before_mount);
    assert_eq!(snapshot_files(&extra_store), before_extra);
    assert_eq!(fs::read(external.join("user.bin")).unwrap(), b"user-data");
}
