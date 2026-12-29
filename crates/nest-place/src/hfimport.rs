//! `nest hf import`: bring a Hugging Face cache (the classic per-repo layout
//! or hf 2.0's shared blob store) into sparknest's hub, in the form
//! huggingface_hub itself would have written, without re-implementing its
//! layout rules.
//!
//! Per repo:
//! 1. **Seed blobs.** Every blob a source snapshot uses is placed at
//!    `<hub>/<repo>/blobs/<etag>` as a regular file: hard-linked when the
//!    source shares the store's filesystem, else copied into the store. The
//!    source names blobs by their etag in both layouts (hf 2.0's repo entry
//!    is a link into `blobs/xx/<xet>`, followed here).
//! 2. **Finalize with hf.** `hf download <repo> <the files that snapshot
//!    had> --revision <commit>` runs against the mount. It finds each blob
//!    where it looks first and only writes the snapshot entries; files the
//!    source never finished are downloaded. When hf cannot reach the Hub
//!    (offline, gated, deleted repos), the source's snapshot links are
//!    mirrored exactly instead. Refs are copied from the source unless the
//!    destination already has them.
//! 3. **Verify.** Every file of every source snapshot must resolve in
//!    sparknest to a settled file of the same size. With `--move`, every
//!    source blob, plain snapshot file, `trees/*.json`, and ref is
//!    additionally verified via cluster metadata (size, `GenState::Stable`,
//!    live replica, distinct mount inode, and `st_nlink >= 2` when sharing an
//!    inode with a local store object) and durable `sync_metadata()` before
//!    any source is touched — with zero file-content hashing.
//! 4. **Move** (only when asked, `#1524`): only after every repo and every
//!    file has imported, committed, and passed metadata/liveness verification
//!    (with zero errors and no cancellation), a bidirectional hub/alias canary
//!    probe and single-mount (`openat2` + `statx`) checks verify the mount
//!    target is live and disjoint from the source, and clean caches/repos are
//!    atomically swapped with symlinks to SparkNest's hub before fd-anchored
//!    staged cleanup of audited entries only. Any unimported, unreadable,
//!    cross-filesystem, bind-mounted, or concurrently modified entry is kept
//!    intact and reported in the job notes.
//!
//! **Into an archive** (`archive`, ADR-055): this host is a gateway of the
//! archive store and the blobs go into it, never into a host's store:
//! hard-linked when the source is on the archive's filesystem, else copied
//! (paced, as every write into an archive). hf would write blobs through
//! the mount onto this host, so snapshots are mirrored from the source.

use crate::hfimport_move::{
    ActiveMoveGuard, EntryFp, ExpectedEntry, ExpectedTree, MoveCtx, SwapResult,
    VerifiedClusterTarget, VerifiedRepoData, audit_tree, check_distinct_mount_file,
    confirm_remote_file_readable, leftover_asides, mount_root_of, read_vfs_ref_commit,
    rename_exchange, stat_source_regular_verified, swap_one_using, sync_metadata_for_move,
    verify_local_store_links, verify_pre_import_canary,
};
#[cfg(debug_assertions)]
pub use crate::hfimport_move::{
    probe_canary_alias_only_for_test, set_before_move_swap_for_test,
    set_before_move_unlink_for_test, set_fail_sync_metadata_for_test, sync_metadata_calls_for_test,
};
use crate::import::{Entry, ImportProgress, import_entries_with_notes};
use crate::selector;
use nest_data::Vfs;
use nest_types::move_guard::protected_dir_inode_set;
use nest_types::{
    FileId, FileKind, GenState, Generation, NestError, NestResult, NodeId, ReplicaState, StoreId,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HfImportOptions {
    /// A hub cache directory (holds `models--*`), an `HF_HOME` (holds
    /// `hub/`), or one repo directory.
    pub src: PathBuf,
    /// Namespace hub directory, e.g. `/hub`.
    pub hub: String,
    /// The same hub on disk through this node's mount (for hf, and for the
    /// symlinks `--move` leaves behind).
    pub mount_hub: Option<PathBuf>,
    /// The `hf` program; `None` mirrors snapshots without asking the Hub.
    pub hf: Option<PathBuf>,
    /// Replace verified source cache/repos with symlinks to SparkNest's hub
    /// after metadata/liveness verification and pre-swap alias canary checks.
    #[serde(default)]
    pub r#move: bool,
    /// Copy blobs that are on another filesystem (else they are errors).
    #[serde(default = "yes")]
    pub copy: bool,
    /// Spread the blobs over the cluster: each goes to the host with the
    /// most free space (for caches larger than this host's disk). Blobs
    /// are copied here in batches and handed out while the next batch
    /// copies; the cluster's existing blobs are skipped.
    #[serde(default)]
    pub spread: bool,
    /// An archive store (by name) to put the blobs in, instead of hosts.
    /// This host must be one of its gateways.
    #[serde(default)]
    pub archive: Option<String>,
}

/// A spread import copies about this much here before handing it out.
const SPREAD_BATCH: u64 = 64 << 30;

fn yes() -> bool {
    true
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RepoOutcome {
    pub repo: String,
    /// `done`, `mirrored` (offline) or `failed`.
    pub status: String,
    pub note: String,
    pub moved: bool,
}

#[derive(Clone, Debug)]
enum SnapFile {
    /// A link to `blobs/<etag>` with its symlink fingerprint and raw target.
    Blob(String, (EntryFp, PathBuf)),
    /// A plain file in the snapshot (caches made without symlinks).
    Plain(PathBuf, EntryFp),
}

type SrcBlob = (PathBuf, EntryFp, Option<(EntryFp, PathBuf)>);

#[derive(Clone, Debug)]
struct SrcRepo {
    dir: PathBuf,
    /// `models--org--name`
    name: String,
    repo_id: String,
    repo_type: &'static str,
    /// etag → (real file, fingerprint, optional symlink (fp, target) in blobs/)
    blobs: std::collections::BTreeMap<String, SrcBlob>,
    /// commit → [(path in snapshot, file)]
    snapshots: Vec<(String, Vec<(String, SnapFile)>)>,
    /// (rel path under refs/, trimmed commit, fingerprint)
    refs: Vec<(String, String, EntryFp)>,
    /// Top-level `trees/<name>.json` files: `(filename, path, fingerprint)`.
    trees: Vec<(String, PathBuf, EntryFp)>,
    /// Read/stat errors observed while scanning (for fail-closed `--move`).
    scan_errors: Vec<String>,
}

fn repo_meta(name: &str) -> Option<(String, &'static str)> {
    let (t, rest) = [
        ("model", "models--"),
        ("dataset", "datasets--"),
        ("space", "spaces--"),
    ]
    .into_iter()
    .find_map(|(t, p)| name.strip_prefix(p).map(|r| (t, r)))?;
    Some((rest.replacen("--", "/", 1), t))
}

/// `(cache, repos, single)`: `single` when `src` is one repo directory.
fn find_repos(src: &Path) -> std::io::Result<(PathBuf, Vec<PathBuf>, bool)> {
    let name = src.file_name().and_then(|n| n.to_str()).unwrap_or("");
    if repo_meta(name).is_some() {
        let cache = src.parent().unwrap_or(src).to_path_buf();
        return Ok((cache, vec![src.to_path_buf()], true));
    }
    let cache = if src.join("hub").is_dir() && !has_repos(src) {
        src.join("hub")
    } else {
        src.to_path_buf()
    };
    let mut repos: Vec<PathBuf> = std::fs::read_dir(&cache)?
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter(|e| repo_meta(&e.file_name().to_string_lossy()).is_some())
        .map(|e| e.path())
        .collect();
    repos.sort();
    Ok((cache, repos, false))
}

fn has_repos(d: &Path) -> bool {
    std::fs::read_dir(d).is_ok_and(|rd| {
        rd.flatten()
            .any(|e| repo_meta(&e.file_name().to_string_lossy()).is_some())
    })
}

fn scan_repo(dir: &Path) -> std::io::Result<SrcRepo> {
    let name = dir
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let (repo_id, repo_type) = repo_meta(&name).expect("filtered");
    let mut blobs = std::collections::BTreeMap::new();
    let mut scan_errors = Vec::new();
    let blobs_dir = dir.join("blobs");
    match std::fs::read_dir(&blobs_dir) {
        Ok(rd) => {
            for e in rd.flatten() {
                let n = e.file_name().to_string_lossy().into_owned();
                if n.starts_with('.') || n.ends_with(".incomplete") || n.ends_with(".lock") {
                    continue;
                }
                let lmd = match e.path().symlink_metadata() {
                    Ok(m) => m,
                    Err(err) => {
                        scan_errors.push(format!("blobs/{n}: {err}"));
                        continue;
                    }
                };
                let link = lmd
                    .file_type()
                    .is_symlink()
                    .then(|| {
                        std::fs::read_link(e.path())
                            .ok()
                            .map(|t| (EntryFp::of_metadata(&lmd), t))
                    })
                    .flatten();
                // hf 2.0: a link into the shared store; follow it.
                if let Ok(real) = std::fs::canonicalize(e.path())
                    && let Ok(md) = std::fs::metadata(&real)
                    && md.is_file()
                {
                    blobs.insert(n, (real, EntryFp::of_metadata(&md), link));
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => scan_errors.push(format!("blobs: {e}")),
    }
    let mut snapshots = Vec::new();
    let snaps_dir = dir.join("snapshots");
    match std::fs::read_dir(&snaps_dir) {
        Ok(rd) => {
            for e in rd.flatten() {
                if !e.file_type().is_ok_and(|t| t.is_dir()) {
                    continue;
                }
                let commit = e.file_name().to_string_lossy().into_owned();
                let mut files = Vec::new();
                let mut stack = vec![(e.path(), String::new())];
                while let Some((d, prefix)) = stack.pop() {
                    let rd = match std::fs::read_dir(&d) {
                        Ok(rd) => rd,
                        Err(err) => {
                            scan_errors.push(format!("snapshots/{commit}/{prefix}: {err}"));
                            continue;
                        }
                    };
                    for f in rd.flatten() {
                        let n = f.file_name().to_string_lossy().into_owned();
                        let rel = if prefix.is_empty() {
                            n.clone()
                        } else {
                            format!("{prefix}/{n}")
                        };
                        let md = match f.path().symlink_metadata() {
                            Ok(m) => m,
                            Err(err) => {
                                scan_errors.push(format!("snapshots/{commit}/{rel}: {err}"));
                                continue;
                            }
                        };
                        if md.is_dir() {
                            stack.push((f.path(), rel));
                        } else if md.file_type().is_symlink() {
                            let t = std::fs::read_link(f.path()).unwrap_or_default();
                            let etag = t
                                .file_name()
                                .map(|x| x.to_string_lossy().into_owned())
                                .unwrap_or_default();
                            if blobs.contains_key(&etag) {
                                files.push((
                                    rel,
                                    SnapFile::Blob(etag, (EntryFp::of_metadata(&md), t)),
                                ));
                            }
                        } else if md.is_file() {
                            files.push((rel, SnapFile::Plain(f.path(), EntryFp::of_metadata(&md))));
                        }
                    }
                }
                files.sort_by(|a, b| a.0.cmp(&b.0));
                snapshots.push((commit, files));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => scan_errors.push(format!("snapshots: {e}")),
    }
    snapshots.sort_by(|a, b| a.0.cmp(&b.0));
    let mut refs = Vec::new();
    let refs_dir = dir.join("refs");
    let mut stack = vec![(refs_dir.clone(), String::new())];
    while let Some((d, prefix)) = stack.pop() {
        let rd = match std::fs::read_dir(&d) {
            Ok(rd) => rd,
            Err(err) if prefix.is_empty() && err.kind() == std::io::ErrorKind::NotFound => {
                continue;
            }
            Err(err) => {
                scan_errors.push(format!("refs/{prefix}: {err}"));
                continue;
            }
        };
        for f in rd.flatten() {
            let n = f.file_name().to_string_lossy().into_owned();
            let rel = if prefix.is_empty() {
                n
            } else {
                format!("{prefix}/{n}")
            };
            let md = match f.path().symlink_metadata() {
                Ok(m) => m,
                Err(err) => {
                    scan_errors.push(format!("refs/{rel}: {err}"));
                    continue;
                }
            };
            if md.is_dir() {
                stack.push((f.path(), rel));
            } else if md.is_file() {
                match std::fs::read_to_string(f.path()) {
                    Ok(c) => refs.push((rel, c.trim().to_string(), EntryFp::of_metadata(&md))),
                    Err(err) => scan_errors.push(format!("refs/{rel}: {err}")),
                }
            }
        }
    }
    refs.sort_by(|a, b| a.0.cmp(&b.0));
    let mut trees = Vec::new();
    let trees_dir = dir.join("trees");
    match std::fs::read_dir(&trees_dir) {
        Ok(rd) => {
            for e in rd.flatten() {
                let n = e.file_name().to_string_lossy().into_owned();
                if n.starts_with('.') || !n.ends_with(".json") {
                    continue;
                }
                let md = match e.path().symlink_metadata() {
                    Ok(m) => m,
                    Err(err) => {
                        scan_errors.push(format!("trees/{n}: {err}"));
                        continue;
                    }
                };
                if md.is_file() {
                    trees.push((n, e.path(), EntryFp::of_metadata(&md)));
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => scan_errors.push(format!("trees: {e}")),
    }
    trees.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(SrcRepo {
        dir: dir.to_path_buf(),
        name,
        repo_id,
        repo_type,
        blobs,
        snapshots,
        refs,
        trees,
        scan_errors,
    })
}

fn sql(e: rusqlite::Error) -> NestError {
    NestError::Io(format!("metadata: {e}"))
}

struct ResolvedRegular {
    file_id: FileId,
    generation: Generation,
    size: u64,
    live_stores: Vec<StoreId>,
    owner: Option<NodeId>,
    has_live: bool,
    has_local: bool,
}

/// Resolve a namespace path to a regular file, following symlinks.
/// When `require_stable` is true, requires `GenState::Stable` and at least one
/// `ReplicaState::Live` replica; when false (for freshly written `refs/*` or
/// `trees/*.json`), `GenState::Owned` with an active owner also counts as live.
fn resolve_regular_file(
    vfs: &Vfs,
    path: &str,
    require_stable: bool,
) -> NestResult<Option<ResolvedRegular>> {
    let me = vfs.data().id();
    vfs.data()
        .with_reader(|c| {
            let mut p = path.to_string();
            for _ in 0..8 {
                let Ok((id, dir)) = selector::resolve_path(c, &p) else {
                    return Ok(None);
                };
                let Some(a) = nest_meta::query::getattr(c, id)? else {
                    return Ok(None);
                };
                match a.kind {
                    FileKind::Regular => {
                        if a.nlink == 0 || (require_stable && a.gen_state != GenState::Stable) {
                            return Ok(None);
                        }
                        let live_stores: Vec<StoreId> = if a.gen_state == GenState::Stable {
                            nest_meta::query::replicas(c, id)?
                                .into_iter()
                                .filter(|r| {
                                    r.generation == a.generation && r.state == ReplicaState::Live
                                })
                                .map(|r| r.store)
                                .collect()
                        } else {
                            Vec::new()
                        };
                        let has_live = if a.gen_state == GenState::Stable {
                            !live_stores.is_empty()
                        } else {
                            a.owner.is_some()
                        };
                        let has_local = if a.gen_state == GenState::Stable {
                            live_stores
                                .iter()
                                .any(|&s| vfs.data().store_for(s).is_some())
                        } else {
                            a.owner == Some(me)
                        };
                        return Ok(Some(ResolvedRegular {
                            file_id: id,
                            generation: a.generation,
                            size: a.size,
                            live_stores,
                            owner: a.owner,
                            has_live,
                            has_local,
                        }));
                    }
                    FileKind::Symlink => {
                        let t = nest_meta::query::readlink(c, id)?.unwrap_or_default();
                        let t = String::from_utf8_lossy(&t).into_owned();
                        p = if t.starts_with('/') {
                            t
                        } else {
                            let base = nest_meta::query::path_of(c, dir)?
                                .map(|b| String::from_utf8_lossy(&b).into_owned())
                                .unwrap_or_default();
                            format!("{}/{t}", base.trim_end_matches('/'))
                        };
                    }
                    FileKind::Directory => return Ok(None),
                }
            }
            Ok(None)
        })
        .map_err(sql)
}

/// Resolve a namespace path to a settled regular file's size, following links.
fn settled_size(vfs: &Vfs, path: &str) -> NestResult<Option<u64>> {
    Ok(resolve_regular_file(vfs, path, true)?.map(|r| r.size))
}

async fn mkdirs(vfs: &Vfs, path: &str) -> NestResult<FileId> {
    let mut id = FileId::ROOT;
    for comp in path.split('/').filter(|c| !c.is_empty()) {
        let existing = vfs
            .data()
            .with_reader(|c| nest_meta::query::lookup(c, id, comp.as_bytes()))
            .map_err(sql)?;
        id = match existing {
            Some(i) => i,
            None => match vfs.mkdir(id, comp.as_bytes(), 0o755).await {
                Ok(a) => a.id,
                Err(NestError::Exists) => vfs
                    .data()
                    .with_reader(|c| nest_meta::query::lookup(c, id, comp.as_bytes()))
                    .map_err(sql)?
                    .ok_or(NestError::Exists)?,
                Err(e) => return Err(e),
            },
        };
    }
    Ok(id)
}

/// The source's snapshot links, exactly (offline finalization).
async fn mirror_snapshot(
    vfs: &Vfs,
    base: &str,
    commit: &str,
    files: &[(String, SnapFile)],
) -> NestResult<()> {
    for (rel, f) in files {
        let SnapFile::Blob(etag, _) = f else { continue };
        let (dir_rel, name) = rel
            .rsplit_once('/')
            .map_or(("", rel.as_str()), |(d, n)| (d, n));
        let dir = format!(
            "{base}/snapshots/{commit}{}{dir_rel}",
            if dir_rel.is_empty() { "" } else { "/" }
        );
        let parent = mkdirs(vfs, &dir).await?;
        let depth = 2 + rel.matches('/').count();
        let target = format!("{}blobs/{etag}", "../".repeat(depth));
        match vfs
            .symlink(parent, name.as_bytes(), target.as_bytes())
            .await
        {
            Ok(_) | Err(NestError::Exists) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

async fn write_small(vfs: &Vfs, path: &str, body: &[u8]) -> NestResult<bool> {
    let (dir, name) = path.rsplit_once('/').unwrap_or(("", path));
    let parent = mkdirs(vfs, dir).await?;
    match vfs
        .create(
            parent,
            name.as_bytes(),
            0o644,
            // Exclusive: another host may have just written this ref (hosts
            // import the same repos at once); never take over its file.
            nest_data::vfs::oflags::WRONLY | nest_data::vfs::oflags::EXCL,
        )
        .await
    {
        Ok((_, fh, _)) => {
            let mut r = vfs.write(fh, 0, body.to_vec()).await.map(|_| true);
            if r.is_ok()
                && let Err(e) = vfs.fsync(fh, false).await
            {
                r = Err(e);
            }
            vfs.release(fh, None).await;
            if r.is_err() {
                let _ = vfs.unlink(parent, name.as_bytes()).await;
            }
            r
        }
        Err(NestError::Exists) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Copy a mutable small repo metadata file (such as `trees/*.json`) into
/// SparkNest as an independent file via `Vfs::create(EXCL)`, streamed writes,
/// and `fsync` — NEVER hard-linking the user's file, so later hub mutations
/// never modify the user's source file.
async fn copy_small_file(vfs: &Vfs, src: &Path, path: &str) -> NestResult<bool> {
    let (dir, name) = path.rsplit_once('/').unwrap_or(("", path));
    let parent = mkdirs(vfs, dir).await?;
    match vfs
        .create(
            parent,
            name.as_bytes(),
            0o644,
            nest_data::vfs::oflags::WRONLY | nest_data::vfs::oflags::EXCL,
        )
        .await
    {
        Ok((_, fh, _)) => {
            let res = async {
                let src_p = src.to_path_buf();
                let mut f = tokio::task::spawn_blocking(move || std::fs::File::open(&src_p))
                    .await
                    .map_err(|e| NestError::Io(e.to_string()))?
                    .map_err(|e| NestError::Io(e.to_string()))?;
                let mut off = 0u64;
                loop {
                    let (f_back, chunk) =
                        tokio::task::spawn_blocking(move || -> std::io::Result<_> {
                            use std::io::Read;
                            let mut buf = vec![0u8; 1 << 20];
                            let n = f.read(&mut buf)?;
                            buf.truncate(n);
                            Ok((f, buf))
                        })
                        .await
                        .map_err(|e| NestError::Io(e.to_string()))?
                        .map_err(|e| NestError::Io(e.to_string()))?;
                    f = f_back;
                    if chunk.is_empty() {
                        break;
                    }
                    let n = chunk.len() as u64;
                    vfs.write(fh, off, chunk).await?;
                    off += n;
                }
                vfs.fsync(fh, false).await?;
                Ok(true)
            }
            .await;
            vfs.release(fh, None).await;
            if res.is_err() {
                let _ = vfs.unlink(parent, name.as_bytes()).await;
            }
            res
        }
        Err(NestError::Exists) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Let hf finish one revision against the mount; `Err` carries why not.
async fn hf_finalize(
    hf: &Path,
    mount_hub: &Path,
    repo: &SrcRepo,
    commit: &str,
    files: &[(String, SnapFile)],
) -> Result<(), String> {
    let names: Vec<&str> = files
        .iter()
        .filter(|(_, f)| matches!(f, SnapFile::Blob(..)))
        .map(|(r, _)| r.as_str())
        .collect();
    for chunk in names.chunks(200) {
        let mut cmd = tokio::process::Command::new(hf);
        cmd.arg("download")
            .arg(&repo.repo_id)
            .args(chunk)
            .args(["--revision", commit, "--repo-type", repo.repo_type])
            .env("HF_HUB_CACHE", mount_hub)
            .env("HF_HUB_DISABLE_PROGRESS_BARS", "1")
            .env("HF_HUB_DISABLE_TELEMETRY", "1")
            .kill_on_drop(true);
        let out = output(&mut cmd)
            .await
            .map_err(|e| format!("running {}: {e}", hf.display()))?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            let last = err
                .lines()
                .rev()
                .find(|l| !l.trim().is_empty())
                .unwrap_or("failed");
            return Err(last.trim().chars().take(240).collect());
        }
    }
    Ok(())
}

pub async fn run(
    vfs: Arc<Vfs>,
    opts: HfImportOptions,
    progress: Arc<Mutex<ImportProgress>>,
    outcomes: Arc<Mutex<Vec<RepoOutcome>>>,
    spread: Option<Arc<crate::placer::Placer>>,
) -> NestResult<()> {
    run_with_mountpoint(
        vfs,
        opts,
        None,
        progress,
        outcomes,
        Arc::new(Mutex::new(Vec::new())),
        spread,
    )
    .await
}

pub async fn run_with_mountpoint(
    vfs: Arc<Vfs>,
    opts: HfImportOptions,
    mountpoint: Option<&str>,
    progress: Arc<Mutex<ImportProgress>>,
    outcomes: Arc<Mutex<Vec<RepoOutcome>>>,
    notes: Arc<Mutex<Vec<String>>>,
    spread: Option<Arc<crate::placer::Placer>>,
) -> NestResult<()> {
    let mut protected_inodes = HashSet::new();
    let mut move_roots = Vec::new();
    let mut move_src = opts.src.clone();
    if opts.r#move {
        let mut roots = crate::import::protected_roots(&vfs, mountpoint);
        if let Some(mh) = &opts.mount_hub {
            roots.push(crate::import::ProtectedRoot::new(
                crate::import::ProtectedKind::Mountpoint,
                mh.clone(),
            ));
        }
        let check = opts.src.clone();
        let roots_for_scan = roots.clone();
        let (canon, inodes) = tokio::task::spawn_blocking(move || -> NestResult<_> {
            let canon =
                nest_types::move_guard::check_hf_import_move_source_with_roots(&check, &roots)?;
            let inodes = protected_dir_inode_set(&roots)?;
            Ok((canon, inodes))
        })
        .await
        .map_err(|e| NestError::Io(e.to_string()))??;
        move_src = canon;
        protected_inodes = inodes;
        move_roots = roots_for_scan;
        if opts.mount_hub.is_none() {
            return Err(NestError::Invalid(
                "--move leaves a link to sparknest's hub behind, so this node must have its mount"
                    .into(),
            ));
        }
    }
    let archive = match &opts.archive {
        Some(name) => Some(archive_here(&vfs, name)?),
        None => None,
    };
    if archive.is_some() && spread.is_some() {
        return Err(NestError::Invalid(
            "an import goes into an archive or is spread over hosts, not both".into(),
        ));
    }
    let hub = opts.hub.trim_end_matches('/').to_string();
    // A spread import's handing-out of the previous batch, running while
    // the next batch copies.
    let mut handing: Option<tokio::task::JoinHandle<NestResult<()>>> = None;
    let src_for_scan = if opts.r#move {
        move_src.clone()
    } else {
        opts.src.clone()
    };
    let mv_mode = opts.r#move;
    let mh_pre = opts.mount_hub.clone();
    let hub_pre = hub.clone();
    let inodes_pre = protected_inodes.clone();
    let vfs_pre = vfs.clone();
    let rt_pre = tokio::runtime::Handle::current();
    let (cache, repos, single, all_scanned, _active_move) =
        tokio::task::spawn_blocking(move || -> NestResult<_> {
            let (cache, dirs, single) = find_repos(&src_for_scan)
                .map_err(|e| NestError::Invalid(format!("{}: {e}", src_for_scan.display())))?;
            let active_move = if mv_mode {
                let check_dir = if single {
                    dirs.first().map(PathBuf::as_path).unwrap_or(&cache)
                } else {
                    cache.as_path()
                };
                let mut lock_paths: Vec<&Path> = Vec::with_capacity(dirs.len() + 1);
                lock_paths.push(check_dir);
                for d in &dirs {
                    lock_paths.push(d.as_path());
                }
                let guard = ActiveMoveGuard::acquire_all(&lock_paths)?;
                if let Some(mh) = &mh_pre {
                    let mount_root = mount_root_of(mh, &hub_pre);
                    let ctx = MoveCtx {
                        vfs: vfs_pre,
                        rt: rt_pre,
                        hub_ns: hub_pre,
                    };
                    verify_pre_import_canary(
                        check_dir,
                        mh,
                        mount_root.as_deref(),
                        &inodes_pre,
                        &ctx,
                    )?;
                }
                Some(guard)
            } else {
                None
            };
            let mut repos = Vec::with_capacity(dirs.len());
            let mut all_scanned = true;
            for d in &dirs {
                match scan_repo(d) {
                    Ok(r) => {
                        if mv_mode && !r.scan_errors.is_empty() {
                            return Err(NestError::Invalid(format!(
                                "refusing hf import --move: cannot inspect {} ({})",
                                r.dir.display(),
                                r.scan_errors[0]
                            )));
                        }
                        if mv_mode {
                            for etag in used_blobs(&r) {
                                let (real_path, _, _) = &r.blobs[etag];
                                crate::import::check_move_source_with_roots(
                                    real_path,
                                    &move_roots,
                                )?;
                            }
                        }
                        repos.push(r);
                    }
                    Err(e) if mv_mode => {
                        return Err(NestError::Invalid(format!(
                            "refusing hf import --move: cannot scan {}: {e}",
                            d.display()
                        )));
                    }
                    Err(_) => all_scanned = false,
                }
            }
            Ok((cache, repos, single, all_scanned, active_move))
        })
        .await
        .map_err(|e| NestError::Io(e.to_string()))??;
    if repos.is_empty() {
        return Err(NestError::Invalid(format!(
            "no models--*, datasets--* or spaces--* directories in {}",
            opts.src.display()
        )));
    }
    {
        let mut p = progress.lock();
        for r in &repos {
            let used = used_blobs(r);
            p.total_files += used.len() as u64 + plain_count(r);
            p.total_bytes += used.iter().map(|e| r.blobs[*e].1.size).sum::<u64>();
        }
    }
    let mut all_verified = all_scanned;
    // `(outcome_idx, repo_idx)` for every repo that passed Phase 3 import.
    let mut imported_repos: Vec<(usize, usize)> = Vec::new();
    // Verified repos whose blobs are on hosts: converted to the shared
    // store at the end (`share`).
    let mut shared_names = Vec::new();
    for (repo_idx, r) in repos.iter().enumerate() {
        if progress.lock().cancelled {
            all_verified = false;
            break;
        }
        let base = format!("{hub}/{}", r.name);
        let mut out = RepoOutcome {
            repo: r.repo_id.clone(),
            status: "done".into(),
            ..Default::default()
        };
        // 1. Blobs (and plain snapshot files) into place.
        let mut entries: Vec<Entry> = used_blobs(r)
            .into_iter()
            .map(|etag| Entry {
                src: r.blobs[etag].0.clone(),
                dst: format!("{base}/blobs/{etag}"),
                seal: true,
            })
            .collect();
        for (commit, files) in &r.snapshots {
            for (rel, f) in files {
                if let SnapFile::Plain(p, _) = f {
                    entries.push(Entry {
                        src: p.clone(),
                        dst: format!("{base}/snapshots/{commit}/{rel}"),
                        seal: true,
                    });
                }
            }
        }
        let errs_before = progress.lock().errors.len();
        // A repo that fails is reported and the import moves on.
        let placed = match &spread {
            None => {
                import_entries_with_notes(
                    &vfs,
                    entries,
                    false,
                    opts.copy,
                    archive.as_ref(),
                    &progress,
                    Some(&notes),
                )
                .await
            }
            Some(p) => {
                place_spread(&vfs, p, entries, opts.copy, &progress, &notes, &mut handing).await
            }
        };
        if let Err(e) = placed {
            out.status = "failed".into();
            out.note = format!("placing blobs: {e}");
            progress
                .lock()
                .errors
                .push(format!("{}: {}", out.repo, out.note));
            all_verified = false;
            outcomes.lock().push(out);
            continue;
        }
        if progress.lock().errors.len() > errs_before {
            out.status = "failed".into();
            out.note = "some blobs could not be placed (see errors)".into();
            all_verified = false;
            outcomes.lock().push(out);
            continue;
        }
        if progress.lock().cancelled {
            all_verified = false;
            break;
        }
        // 2. Snapshots: hf where possible, else the source's links.
        for (commit, files) in &r.snapshots {
            if progress.lock().cancelled {
                break;
            }
            let via_hf = match (&opts.hf, &opts.mount_hub, &archive) {
                (Some(hf), Some(mh), None) => hf_finalize(hf, mh, r, commit, files).await,
                _ => Err("offline".into()),
            };
            if progress.lock().cancelled {
                break;
            }
            if let Err(why) = via_hf {
                if why != "offline" {
                    tracing::info!(repo = %r.repo_id, %commit, %why, "hf could not finalize; mirroring the snapshot");
                    out.note = format!("hf: {why}; snapshot links mirrored");
                }
                out.status = "mirrored".into();
                if let Err(e) = mirror_snapshot(&vfs, &base, commit, files).await {
                    out.status = "failed".into();
                    out.note = format!("mirroring snapshot {commit}: {e}");
                }
            }
        }
        if progress.lock().cancelled {
            all_verified = false;
            break;
        }
        for (name, commit, _) in &r.refs {
            if progress.lock().cancelled {
                break;
            }
            if let Err(e) =
                write_small(&vfs, &format!("{base}/refs/{name}"), commit.as_bytes()).await
            {
                out.status = "failed".into();
                out.note = format!("writing refs/{name}: {e}");
            }
        }
        if progress.lock().cancelled {
            all_verified = false;
            break;
        }
        // Copy `trees/*.json` as independent mutable files (NEVER hard-linked).
        for (name, path, _) in &r.trees {
            if progress.lock().cancelled {
                break;
            }
            if let Err(e) = copy_small_file(&vfs, path, &format!("{base}/trees/{name}")).await {
                out.status = "failed".into();
                out.note = format!("copying trees/{name}: {e}");
            }
        }
        if progress.lock().cancelled {
            all_verified = false;
            break;
        }
        // 3. Verify every source snapshot file resolves to a settled file of
        //    the expected size.
        let mut bad = Vec::new();
        for (commit, files) in &r.snapshots {
            for (rel, f) in files {
                let want = match f {
                    SnapFile::Blob(e, _) => r.blobs[e].1.size,
                    SnapFile::Plain(_, fp) => fp.size,
                };
                if settled_size(&vfs, &format!("{base}/snapshots/{commit}/{rel}"))
                    .ok()
                    .flatten()
                    != Some(want)
                {
                    bad.push(rel.clone());
                }
            }
        }
        if bad.is_empty() && out.status != "failed" {
            // This host has the weights; give it its own copy of the repo's
            // small files other hosts wrote (refs, trees/*.json, configs), so
            // it counts as holding the whole model. Into an archive or when
            // spreading over hosts, the weights are not all kept here so small
            // files stay where they are.
            if archive.is_none() && spread.is_none() {
                fill_small_files(&vfs, &base, &progress).await;
            }
            // Snapshots were mirrored, not hf's: that is the expected path.
            if archive.is_some() && out.status == "mirrored" && out.note.is_empty() {
                out.status = "done".into();
            }
            let idx = {
                let mut o = outcomes.lock();
                o.push(out);
                o.len() - 1
            };
            imported_repos.push((idx, repo_idx));
            if archive.is_none() {
                shared_names.push(r.name.clone());
            }
        } else {
            all_verified = false;
            out.status = "failed".into();
            // A step before failed (its note says why): keep that note.
            if !bad.is_empty() {
                out.note = format!(
                    "{} file(s) did not verify, e.g. {}",
                    bad.len(),
                    bad.first().cloned().unwrap_or_default()
                );
            }
            progress
                .lock()
                .errors
                .push(format!("{}: {}", out.repo, out.note));
            outcomes.lock().push(out);
        }
    }
    #[cfg(debug_assertions)]
    {
        let hook = spread
            .as_ref()
            .and_then(|p| p.before_final_handoff.0.lock().unwrap().take());
        if let Some(h) = hook {
            tokio::task::spawn_blocking(h).await.expect("hook");
        }
    }
    finish_handoff(&mut handing, &progress).await;

    // 4. Fast metadata-only verification, durable sync_metadata(), and atomic
    //    move (only when `--move`, every repo imported cleanly, zero errors,
    //    and not cancelled). Zero file-content reads or SHA-256 hashing.
    let mut swapped = SwapResult::default();
    if opts.r#move
        && all_verified
        && !imported_repos.is_empty()
        && !progress.lock().cancelled
        && progress.lock().errors.is_empty()
        && let Some(mh) = &opts.mount_hub
    {
        let verified_repos = verify_all_for_move(
            &vfs,
            &hub,
            mh,
            archive.as_ref(),
            &repos,
            &imported_repos,
            &outcomes,
            &progress,
            &mut all_verified,
        )
        .await;
        if all_verified
            && !verified_repos.is_empty()
            && !progress.lock().cancelled
            && progress.lock().errors.is_empty()
            && let Err(e) = sync_metadata_for_move(&vfs).await
        {
            all_verified = false;
            progress
                .lock()
                .errors
                .push(format!("syncing metadata before move: {e}"));
        }
        if all_verified
            && !verified_repos.is_empty()
            && !progress.lock().cancelled
            && progress.lock().errors.is_empty()
        {
            let verified_dirs: Vec<(usize, PathBuf)> = verified_repos
                .iter()
                .map(|(idx, ri, _)| (*idx, repos[*ri].dir.clone()))
                .collect();
            let (try_whole, mount_root, mh2, cache2, prog, inodes2) = (
                !single,
                mount_root_of(mh, &hub),
                mh.clone(),
                cache.clone(),
                progress.clone(),
                protected_inodes.clone(),
            );
            let ctx = MoveCtx {
                vfs: vfs.clone(),
                rt: tokio::runtime::Handle::current(),
                hub_ns: hub.clone(),
            };
            let verified_src: Vec<(SrcRepo, VerifiedRepoData)> = verified_repos
                .into_iter()
                .map(|(_, ri, data)| (repos[ri].clone(), data))
                .collect();
            swapped = tokio::task::spawn_blocking(move || {
                swap_in_links(
                    &cache2,
                    &verified_src,
                    try_whole,
                    &mh2,
                    mount_root.as_deref(),
                    &inodes2,
                    Some(&ctx),
                    || prog.lock().cancelled,
                )
            })
            .await
            .expect("blocking task");
            record_swap(&outcomes, &verified_dirs, &swapped, &progress, &notes);
        }
    }

    // 5. Share: the blobs land in each repo's own blobs/ (the layout before
    // huggingface_hub 1.32); convert them to the hub's shared store, as an
    // hf ≥ 1.32 download would have left them. Renames on the mount: no
    // data moves. Needs this node's mount and hf; a repo hf cannot convert
    // keeps its blobs (`nest hf share` can retry it).
    if let Some(mh) = &opts.mount_hub
        && !shared_names.is_empty()
        && !progress.lock().cancelled
    {
        share_imported(opts.hf.as_deref(), mh, &shared_names, &outcomes, || {
            progress.lock().cancelled
        })
        .await;
    }
    if progress.lock().cancelled {
        return Err(NestError::Io(cancelled_message(&swapped, repos.len())));
    }
    Ok(())
}

fn local_store_devs(vfs: &Vfs, archive: Option<&Arc<nest_data::Archive>>) -> HashSet<u64> {
    let mut devs = HashSet::new();
    if let Ok(md) = std::fs::metadata(vfs.data().store().root()) {
        devs.insert(md.dev());
    }
    for d in vfs.data().disks() {
        if let Ok(md) = std::fs::metadata(d.store.root()) {
            devs.insert(md.dev());
        }
    }
    if let Some(a) = archive
        && let Ok(md) = std::fs::metadata(a.store.root())
    {
        devs.insert(md.dev());
    }
    devs
}

/// Fast metadata-only verification of EVERY snapshot file (blob or plain),
/// `trees/*.json`, and `refs/*` across all imported repos before `--move`
/// mutates any source. Checks names, sizes, `GenState::Stable`, live replica
/// existence, distinct mount inodes, source fingerprint invariance, and
/// `st_nlink >= 2` when sharing an inode with a local store object — with
/// ZERO file-content reads or SHA-256 hashing.
#[allow(clippy::too_many_arguments)]
async fn verify_all_for_move(
    vfs: &Arc<Vfs>,
    hub: &str,
    mount_hub: &Path,
    archive: Option<&Arc<nest_data::Archive>>,
    repos: &[SrcRepo],
    imported_repos: &[(usize, usize)],
    outcomes: &Mutex<Vec<RepoOutcome>>,
    progress: &Arc<Mutex<ImportProgress>>,
    all_verified: &mut bool,
) -> Vec<(usize, usize, VerifiedRepoData)> {
    if let Err(e) = vfs.data().meta().barrier().await {
        *all_verified = false;
        progress.lock().errors.push(format!(
            "verifying before move: metadata barrier failed: {e}"
        ));
        return Vec::new();
    }
    // Wait for any queued local `ObjOp::Delete` unlinks (e.g. retired
    // hard-linked staging copies evicted by `--spread`) to complete on disk
    // BEFORE capturing post-import `EntryFp` (`nlink`/`ctime`), so `audit_tree`
    // never observes a delayed `st_ctime` bump from our own eviction.
    vfs.data().drain_ops().await;
    let store_devs = local_store_devs(vfs, archive);
    let mut verified_repos = Vec::with_capacity(imported_repos.len());
    for &(outcome_idx, repo_idx) in imported_repos {
        if progress.lock().cancelled {
            *all_verified = false;
            break;
        }
        let r = &repos[repo_idx];
        let base = format!("{hub}/{}", r.name);
        let mut bad: Vec<String> = Vec::new();
        let mut data = VerifiedRepoData::default();
        let mut fp_cache: HashMap<(u64, u64, FileId), EntryFp> = HashMap::new();
        let mut remote_confirmed: HashSet<(FileId, Generation)> = HashSet::new();

        'snaps: for (commit, files) in &r.snapshots {
            for (rel, f) in files {
                if progress.lock().cancelled {
                    break 'snaps;
                }
                let (scan_fp, src_path, key) = match f {
                    SnapFile::Blob(etag, _) => (
                        r.blobs[etag].1,
                        r.blobs[etag].0.clone(),
                        PathBuf::from("blobs").join(etag),
                    ),
                    SnapFile::Plain(path, fp) => (
                        *fp,
                        path.clone(),
                        PathBuf::from(format!("snapshots/{commit}/{rel}")),
                    ),
                };
                let ns_path = format!("{base}/snapshots/{commit}/{rel}");
                let Some(resolved) = resolve_regular_file(vfs, &ns_path, true).ok().flatten()
                else {
                    bad.push(format!(
                        "{rel} (missing or unsettled in cluster at {ns_path})"
                    ));
                    continue;
                };
                if !resolved.has_live {
                    bad.push(format!("{rel} (no live replica in cluster at {ns_path})"));
                    continue;
                }
                if resolved.size != scan_fp.size {
                    bad.push(format!(
                        "{rel} (size mismatch at {ns_path}: source {}, cluster {})",
                        scan_fp.size, resolved.size
                    ));
                    continue;
                }
                let mount_file = mount_hub
                    .join(&r.name)
                    .join("snapshots")
                    .join(commit)
                    .join(rel);
                let cache_key = (scan_fp.dev, scan_fp.ino, resolved.file_id);
                if let Some(&cached_fp) = fp_cache.get(&cache_key) {
                    let dst_size = resolved.size;
                    let mount_check = tokio::task::spawn_blocking(move || {
                        check_distinct_mount_file(&mount_file, &cached_fp, dst_size)
                    })
                    .await
                    .map_err(|e| NestError::Io(e.to_string()));
                    match mount_check {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) | Err(e) => {
                            bad.push(format!("{rel} ({e})"));
                            continue;
                        }
                    }
                    data.files.insert(key, cached_fp);
                    data.targets.push(VerifiedClusterTarget {
                        ns_path,
                        file_id: resolved.file_id,
                        generation: resolved.generation,
                        size: resolved.size,
                        require_stable: true,
                    });
                    continue;
                }
                // Cross-device sources are never hard-linked into a local
                // store, so their `ctime` must also stay invariant.
                let require_strict = !store_devs.contains(&scan_fp.dev);
                let vfs_c = vfs.clone();
                let src_path_c = src_path.clone();
                let live_stores_check = resolved.live_stores.clone();
                let (fid, generation, dst_size) =
                    (resolved.file_id, resolved.generation, resolved.size);
                let check_res = tokio::task::spawn_blocking(move || -> NestResult<EntryFp> {
                    let cur_fp =
                        stat_source_regular_verified(&src_path_c, &scan_fp, require_strict)?;
                    if cur_fp.size != dst_size {
                        return Err(NestError::Invalid(format!(
                            "size changed during verification: {}, cluster {dst_size}",
                            cur_fp.size
                        )));
                    }
                    check_distinct_mount_file(&mount_file, &cur_fp, dst_size)?;
                    verify_local_store_links(
                        &vfs_c,
                        fid,
                        generation,
                        dst_size,
                        &live_stores_check,
                        &src_path_c,
                        &cur_fp,
                    )?;
                    Ok(cur_fp)
                })
                .await
                .map_err(|e| NestError::Io(e.to_string()));
                let cur_fp = match check_res {
                    Ok(Ok(fp)) => fp,
                    Ok(Err(e)) | Err(e) => {
                        bad.push(format!("{rel} ({e})"));
                        continue;
                    }
                };
                // If this host does not hold a local copy, confirm an online
                // remote holder actually answers with a 1-byte read (or peer
                // probe for 0-byte files) before touching any source.
                if !resolved.has_local && !remote_confirmed.contains(&(fid, generation)) {
                    if let Err(e) = confirm_remote_file_readable(
                        vfs,
                        fid,
                        dst_size,
                        &resolved.live_stores,
                        resolved.owner,
                    )
                    .await
                    {
                        bad.push(format!(
                            "{rel} at {ns_path} (no online reachable copy: {e})"
                        ));
                        continue;
                    }
                    remote_confirmed.insert((fid, generation));
                }
                fp_cache.insert(cache_key, cur_fp);
                data.files.insert(key, cur_fp);
                data.targets.push(VerifiedClusterTarget {
                    ns_path,
                    file_id: fid,
                    generation,
                    size: dst_size,
                    require_stable: true,
                });
            }
        }

        if !progress.lock().cancelled {
            for (name, tree_path, scan_fp) in &r.trees {
                if progress.lock().cancelled {
                    break;
                }
                let ns_path = format!("{base}/trees/{name}");
                let Some(resolved) = resolve_regular_file(vfs, &ns_path, false).ok().flatten()
                else {
                    bad.push(format!("trees/{name} (missing in cluster at {ns_path})"));
                    continue;
                };
                if !resolved.has_live {
                    bad.push(format!(
                        "trees/{name} (no live replica in cluster at {ns_path})"
                    ));
                    continue;
                }
                if resolved.size == 0 && scan_fp.size > 0 {
                    bad.push(format!(
                        "trees/{name} is empty in cluster at {ns_path} (source is {} bytes; remove the empty file in the hub and retry)",
                        scan_fp.size
                    ));
                    continue;
                }
                if resolved.size != scan_fp.size {
                    bad.push(format!(
                        "trees/{name} (size mismatch at {ns_path}: source {}, cluster {})",
                        scan_fp.size, resolved.size
                    ));
                    continue;
                }
                let mount_file = mount_hub.join(&r.name).join("trees").join(name);
                let vfs_c = vfs.clone();
                let tree_path_c = tree_path.clone();
                let scan_fp_c = *scan_fp;
                let live_stores_check = resolved.live_stores.clone();
                let (fid, generation, dst_size) =
                    (resolved.file_id, resolved.generation, resolved.size);
                let check_res = tokio::task::spawn_blocking(move || -> NestResult<EntryFp> {
                    // `trees/*.json` is always copied, never hard-linked -> strict match.
                    let cur_fp = stat_source_regular_verified(&tree_path_c, &scan_fp_c, true)?;
                    check_distinct_mount_file(&mount_file, &cur_fp, dst_size)?;
                    verify_local_store_links(
                        &vfs_c,
                        fid,
                        generation,
                        dst_size,
                        &live_stores_check,
                        &tree_path_c,
                        &cur_fp,
                    )?;
                    Ok(cur_fp)
                })
                .await
                .map_err(|e| NestError::Io(e.to_string()));
                let cur_fp = match check_res {
                    Ok(Ok(fp)) => fp,
                    Ok(Err(e)) | Err(e) => {
                        bad.push(format!("trees/{name} ({e})"));
                        continue;
                    }
                };
                if !resolved.has_local && !remote_confirmed.contains(&(fid, generation)) {
                    if let Err(e) = confirm_remote_file_readable(
                        vfs,
                        fid,
                        dst_size,
                        &resolved.live_stores,
                        resolved.owner,
                    )
                    .await
                    {
                        bad.push(format!(
                            "trees/{name} at {ns_path} (no online reachable copy: {e})"
                        ));
                        continue;
                    }
                    remote_confirmed.insert((fid, generation));
                }
                data.files
                    .insert(PathBuf::from(format!("trees/{name}")), cur_fp);
                data.targets.push(VerifiedClusterTarget {
                    ns_path,
                    file_id: fid,
                    generation,
                    size: dst_size,
                    require_stable: false,
                });
            }
        }

        if !progress.lock().cancelled {
            for (rel, commit, scan_fp) in &r.refs {
                if progress.lock().cancelled {
                    break;
                }
                let ns_path = format!("{base}/refs/{rel}");
                let Some(resolved) = resolve_regular_file(vfs, &ns_path, false).ok().flatten()
                else {
                    bad.push(format!("refs/{rel} (missing in cluster at {ns_path})"));
                    continue;
                };
                if !resolved.has_live {
                    bad.push(format!(
                        "refs/{rel} (no live replica in cluster at {ns_path})"
                    ));
                    continue;
                }
                if resolved.size == 0 && !commit.is_empty() {
                    bad.push(format!(
                        "refs/{rel} is empty in cluster at {ns_path} (expected {commit}; remove the empty file in the hub and retry)"
                    ));
                    continue;
                }
                let ref_path = r.dir.join("refs").join(rel);
                let mount_file = mount_hub.join(&r.name).join("refs").join(rel);
                let vfs_c = vfs.clone();
                let scan_fp_c = *scan_fp;
                let live_stores_check = resolved.live_stores.clone();
                let (fid, generation, dst_size) =
                    (resolved.file_id, resolved.generation, resolved.size);
                let check_res = tokio::task::spawn_blocking(move || -> NestResult<EntryFp> {
                    // `refs/*` is always copied, never hard-linked -> strict match.
                    let cur_fp = stat_source_regular_verified(&ref_path, &scan_fp_c, true)?;
                    check_distinct_mount_file(&mount_file, &cur_fp, dst_size)?;
                    verify_local_store_links(
                        &vfs_c,
                        fid,
                        generation,
                        dst_size,
                        &live_stores_check,
                        &ref_path,
                        &cur_fp,
                    )?;
                    Ok(cur_fp)
                })
                .await
                .map_err(|e| NestError::Io(e.to_string()));
                let cur_fp = match check_res {
                    Ok(Ok(fp)) => fp,
                    Ok(Err(e)) | Err(e) => {
                        bad.push(format!("refs/{rel} ({e})"));
                        continue;
                    }
                };
                // Compare the hub's tiny commit-ID string against the source's
                // ref (never silently drop a differing ref during `--move`).
                // Reading through `Vfs` also confirms remote reachability when
                // the ref lives on another host.
                let hub_commit = match read_vfs_ref_commit(vfs, fid, dst_size, &ns_path).await {
                    Ok(c) => c,
                    Err(e) => {
                        bad.push(format!("refs/{rel} at {ns_path} ({e})"));
                        continue;
                    }
                };
                if hub_commit != *commit {
                    bad.push(format!(
                        "refs/{rel} differs from cluster at {ns_path} (source: {commit}, cluster: {hub_commit})"
                    ));
                    continue;
                }
                if dst_size == 0
                    && !resolved.has_local
                    && !remote_confirmed.contains(&(fid, generation))
                {
                    if let Err(e) = confirm_remote_file_readable(
                        vfs,
                        fid,
                        0,
                        &resolved.live_stores,
                        resolved.owner,
                    )
                    .await
                    {
                        bad.push(format!(
                            "refs/{rel} at {ns_path} (no online reachable copy: {e})"
                        ));
                        continue;
                    }
                    remote_confirmed.insert((fid, generation));
                }
                data.files
                    .insert(PathBuf::from(format!("refs/{rel}")), cur_fp);
                data.targets.push(VerifiedClusterTarget {
                    ns_path,
                    file_id: fid,
                    generation,
                    size: dst_size,
                    require_stable: false,
                });
            }
        }

        if progress.lock().cancelled {
            *all_verified = false;
            break;
        }
        if bad.is_empty() {
            verified_repos.push((outcome_idx, repo_idx, data));
        } else {
            *all_verified = false;
            let note = format!("{} file(s) did not verify, e.g. {}", bad.len(), bad[0]);
            {
                let mut o = outcomes.lock();
                if let Some(x) = o.get_mut(outcome_idx) {
                    x.status = "failed".into();
                    x.note = note.clone();
                }
            }
            progress
                .lock()
                .errors
                .push(format!("{}: {note}", r.repo_id));
        }
    }
    verified_repos
}

/// Build the expected file/symlink/dir tree for a whole cache (`cache = Some`)
/// or a single repo (`cache = None`) from verified post-import fingerprints.
fn build_expected(cache: Option<&Path>, repos: &[(SrcRepo, VerifiedRepoData)]) -> ExpectedTree {
    let mut tree = ExpectedTree::default();
    let canon_cache = cache.and_then(|c| std::fs::canonicalize(c).ok());
    for (r, verified) in repos {
        tree.repo_names.insert(r.name.clone().into());
        tree.targets.extend(verified.targets.iter().cloned());
        let pfx = |p: PathBuf| {
            if cache.is_some() {
                PathBuf::from(&r.name).join(p)
            } else {
                p
            }
        };
        let canon_base = canon_cache
            .clone()
            .or_else(|| std::fs::canonicalize(&r.dir).ok());
        for etag in used_blobs(r) {
            let (real_path, _, link) = &r.blobs[etag];
            let rel = PathBuf::from("blobs").join(etag);
            let Some(&fp) = verified.files.get(&rel) else {
                tree.dirty
                    .push(format!("{} (missing verified entry)", pfx(rel).display()));
                continue;
            };
            let ef = ExpectedEntry::File { fp };
            match link {
                Some((link_fp, target)) => {
                    tree.insert(
                        pfx(rel),
                        ExpectedEntry::Link {
                            fp: *link_fp,
                            target: target.clone(),
                        },
                    );
                    if let Some(inner) = canon_base
                        .as_deref()
                        .and_then(|b| real_path.strip_prefix(b).ok())
                    {
                        tree.insert(inner.to_path_buf(), ef);
                    }
                }
                None => tree.insert(pfx(rel), ef),
            }
        }
        for (commit, files) in &r.snapshots {
            for (rel, f) in files {
                let sp = PathBuf::from(format!("snapshots/{commit}/{rel}"));
                let entry = match f {
                    SnapFile::Blob(_, (link_fp, target)) => ExpectedEntry::Link {
                        fp: *link_fp,
                        target: target.clone(),
                    },
                    SnapFile::Plain(..) => {
                        let Some(&fp) = verified.files.get(&sp) else {
                            tree.dirty
                                .push(format!("{} (missing verified entry)", pfx(sp).display()));
                            continue;
                        };
                        ExpectedEntry::File { fp }
                    }
                };
                tree.insert(pfx(sp), entry);
            }
        }
        for (name, _, _) in &r.trees {
            let tp = PathBuf::from(format!("trees/{name}"));
            let Some(&fp) = verified.files.get(&tp) else {
                tree.dirty
                    .push(format!("{} (missing verified entry)", pfx(tp).display()));
                continue;
            };
            tree.insert(pfx(tp), ExpectedEntry::File { fp });
        }
        for (rel, _, _) in &r.refs {
            let rp = PathBuf::from(format!("refs/{rel}"));
            let Some(&fp) = verified.files.get(&rp) else {
                tree.dirty
                    .push(format!("{} (missing verified ref)", pfx(rp).display()));
                continue;
            };
            tree.insert(pfx(rp), ExpectedEntry::File { fp });
        }
    }
    tree
}

/// Replace verified sources with links into sparknest's hub: whole cache when
/// `try_whole` and the entire cache tree passes pre-audit cleanly, else per
/// repo so private folders or repos with `.incomplete` files stay untouched in
/// place while clean repos are freed (#1512, #1524).
#[allow(clippy::too_many_arguments)]
fn swap_in_links(
    cache: &Path,
    repos: &[(SrcRepo, VerifiedRepoData)],
    try_whole: bool,
    mount_hub: &Path,
    mount_root: Option<&Path>,
    protected_inodes: &HashSet<(u64, u64)>,
    ctx: Option<&MoveCtx>,
    mut cancelled: impl FnMut() -> bool,
) -> SwapResult {
    let mut res = SwapResult::default();
    if repos.is_empty() || cancelled() {
        return res;
    }
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let whole_exp = try_whole
        .then(|| build_expected(Some(cache), repos))
        .filter(|exp| audit_tree(cache, exp, true, mount_hub, protected_inodes).is_ok());
    if let Some(expected) = whole_exp {
        if swap_one_using(
            cache,
            mount_hub,
            mount_hub,
            mount_root,
            stamp,
            true,
            &expected,
            protected_inodes,
            ctx,
            &mut res,
            rename_exchange,
        ) {
            res.whole_cache = true;
            res.moved = repos.iter().map(|(r, _)| r.dir.clone()).collect();
        }
    } else {
        res.leftovers.extend(leftover_asides(cache));
        for item in repos {
            if cancelled() {
                break;
            }
            let target = mount_hub.join(item.0.dir.file_name().unwrap_or_default());
            let expected = build_expected(None, std::slice::from_ref(item));
            if swap_one_using(
                &item.0.dir,
                &target,
                mount_hub,
                mount_root,
                stamp,
                false,
                &expected,
                protected_inodes,
                ctx,
                &mut res,
                rename_exchange,
            ) {
                res.moved.push(item.0.dir.clone());
            }
            if res.error.is_some() {
                break;
            }
        }
        let shared_blobs = cache.join("blobs");
        if try_whole
            && shared_blobs.symlink_metadata().is_ok_and(|m| m.is_dir())
            && !res.whole_cache
        {
            res.shared_blobs_left = Some(shared_blobs);
        }
    }
    res.leftovers.sort();
    res.leftovers.dedup();
    res
}

fn record_swap(
    outcomes: &Mutex<Vec<RepoOutcome>>,
    verified_dirs: &[(usize, PathBuf)],
    swapped: &SwapResult,
    progress: &Mutex<ImportProgress>,
    notes: &Mutex<Vec<String>>,
) {
    if !swapped.moved.is_empty() {
        let mut o = outcomes.lock();
        for d in &swapped.moved {
            for (idx, vd) in verified_dirs {
                if vd == d
                    && let Some(x) = o.get_mut(*idx)
                {
                    x.moved = true;
                }
            }
        }
    }
    let mut n = notes.lock();
    if let Some(aside) = &swapped.aside_left {
        tracing::warn!(aside = %aside.display(), "hf import: swap-back failed; original files preserved");
        n.push(format!(
            "original files preserved at {} (swap-back failed)",
            aside.display()
        ));
    }
    for (aside, summary) in &swapped.kept_asides {
        tracing::warn!(aside = %aside.display(), %summary, "hf import: kept source/set-aside tree");
        n.push(format!("kept {}: {summary}", aside.display()));
    }
    for (aside, err) in &swapped.unremoved_asides {
        tracing::warn!(aside = %aside.display(), error = %err, "hf import: old tree could not be removed");
        n.push(format!(
            "old tree left at {}: could not remove ({err})",
            aside.display()
        ));
    }
    if let Some(blobs) = &swapped.shared_blobs_left {
        n.push(format!(
            "shared blobs left at {} (whole cache not replaced)",
            blobs.display()
        ));
    }
    for left in &swapped.leftovers {
        n.push(format!("leftover from an earlier move: {}", left.display()));
    }
    drop(n);
    if let Some(e) = &swapped.error {
        progress.lock().errors.push(format!("moving: {e}"));
    }
}

/// Cancellation summary reflecting what really happened at the sources.
fn cancelled_message(swapped: &SwapResult, total_repos: usize) -> String {
    let mut msg = if swapped.whole_cache {
        "cancelled; repos already imported stay, source cache replaced by a link".into()
    } else if !swapped.moved.is_empty() {
        let names: Vec<String> = swapped
            .moved
            .iter()
            .map(|d| {
                let s = d
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned();
                repo_meta(&s).map_or(s, |(id, _)| id)
            })
            .collect();
        let tail = if swapped.moved.len() < total_repos && swapped.aside_left.is_none() {
            " (the rest left alone)"
        } else {
            ""
        };
        format!(
            "cancelled; repos already imported stay, sources replaced by links before it stopped: {}{tail}",
            names.join(", ")
        )
    } else if let Some(aside) = &swapped.aside_left {
        format!(
            "cancelled; repos already imported stay, source moved aside at {}",
            aside.display()
        )
    } else {
        "cancelled; repos already imported stay, sources untouched".into()
    };
    if !swapped.kept_asides.is_empty() {
        let paths: Vec<_> = swapped
            .kept_asides
            .iter()
            .map(|(p, _)| p.display().to_string())
            .collect();
        msg.push_str(&format!("; kept old tree at {}", paths.join(", ")));
    }
    if let Some(e) = &swapped.error {
        msg.push_str(&format!(" (moving: {e})"));
    }
    msg
}

/// The import's last step: `share` each repo in `names` (directory names),
/// noting on its outcome what moved into the shared store or why nothing
/// did. Never fails the import: the files are in place either way.
async fn share_imported(
    hf: Option<&Path>,
    mount_hub: &Path,
    names: &[String],
    outcomes: &Mutex<Vec<RepoOutcome>>,
    cancelled: impl Fn() -> bool,
) {
    for name in names {
        if cancelled() {
            break;
        }
        // Only repos still holding their own blobs (an hf ≥ 1.32 source,
        // or `hf download` finishing it, already shared them).
        let (mh, n) = (mount_hub.to_path_buf(), name.clone());
        let own = tokio::task::spawn_blocking(move || {
            std::fs::read_dir(mh.join(&n).join("blobs")).is_ok_and(|d| {
                d.flatten().any(|b| {
                    b.file_type().is_ok_and(|t| t.is_file())
                        && b.metadata().is_ok_and(|m| m.len() >= 1 << 20)
                })
            })
        })
        .await
        .unwrap_or(false);
        if !own {
            continue;
        }
        let note = match share(hf, mount_hub, name, false, false, |_| {}).await {
            Ok(o) if o.moved + o.linked > 0 => format!(
                "{} blob(s) into the shared store{}",
                o.moved + o.linked,
                if o.skipped.is_empty() {
                    String::new()
                } else {
                    format!(", {} kept in the repo", o.skipped.len())
                }
            ),
            Ok(o) if !o.skipped.is_empty() => format!(
                "blobs kept in the repo ({}); `nest hf share` retries",
                o.skipped[0]
            ),
            Ok(_) => continue,
            Err(e) => format!("blobs kept in the repo: {e}"),
        };
        tracing::info!(repo = %name, %note, "hf import: shared");
        if let Some((id, _)) = repo_meta(name) {
            for x in outcomes.lock().iter_mut().filter(|x| x.repo == id) {
                x.note = if x.note.is_empty() {
                    note.clone()
                } else {
                    format!("{}; {note}", x.note)
                };
            }
        }
    }
}

fn used_blobs(r: &SrcRepo) -> Vec<&String> {
    let mut v: Vec<&String> = r
        .snapshots
        .iter()
        .flat_map(|(_, f)| f.iter())
        .filter_map(|(_, f)| match f {
            SnapFile::Blob(e, _) => Some(e),
            _ => None,
        })
        .collect();
    v.sort();
    v.dedup();
    v
}

fn plain_count(r: &SrcRepo) -> u64 {
    r.snapshots
        .iter()
        .flat_map(|(_, f)| f.iter())
        .filter(|(_, f)| matches!(f, SnapFile::Plain(..)))
        .count() as u64
}

async fn finish_handoff(
    handing: &mut Option<tokio::task::JoinHandle<NestResult<()>>>,
    progress: &Mutex<ImportProgress>,
) {
    if let Some(h) = handing.take() {
        match h.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => progress
                .lock()
                .errors
                .push(format!("handing out blobs: {e}")),
            Err(e) => progress
                .lock()
                .errors
                .push(format!("handing out blobs: {e}")),
        }
    }
}

/// Copy onto this host the files under `base` it lacks that are small
/// (repo metadata another host wrote); large ones stay where they are.
async fn fill_small_files(vfs: &Arc<Vfs>, base: &str, progress: &Mutex<ImportProgress>) {
    const SMALL: u64 = 16 << 20;
    let (me, base) = (vfs.data().id(), base.to_string());
    let lacking = vfs.data().walk(move |c| {
        let mut m = crate::selector::resolve_tree(c, &base)?;
        // On any of this host's disks counts (ADR-073).
        m.entries.retain(|e| {
            e.stable
                && e.size <= SMALL
                && !nest_meta::query::host_holds(c, e.file, e.generation, me).unwrap_or(true)
        });
        let mut out = Vec::with_capacity(m.entries.len());
        for e in m.entries {
            let live_stores: Vec<StoreId> = nest_meta::query::replicas(c, e.file)
                .map_err(sql)?
                .into_iter()
                .filter(|r| r.generation == e.generation && r.state == ReplicaState::Live)
                .map(|r| r.store)
                .collect();
            out.push((e, live_stores));
        }
        Ok(out)
    });
    for (e, live_stores) in lacking.await.unwrap_or_default() {
        if progress.lock().cancelled {
            break;
        }
        // Skip files whose only holders are offline instead of waiting
        // `COPY_RECOVERY_WAIT` (120 s) per best-effort small file.
        if let Err(err) =
            confirm_remote_file_readable(vfs, e.file, e.size, &live_stores, None).await
        {
            tracing::debug!(path = %e.path, error = %err, "small file has no reachable holder; skipping fill");
            continue;
        }
        if let Err(err) = vfs.replicate_here(e.file).await {
            tracing::debug!(path = %e.path, error = %err, "could not copy a small file here");
        }
    }
}

/// Place `entries` in batches of about `SPREAD_BATCH`: each batch is copied
/// here, then handed to other hosts (`Placer::spread`) while the next one
/// copies. At most two batches are staged here at once.
async fn place_spread(
    vfs: &Arc<Vfs>,
    placer: &Arc<crate::placer::Placer>,
    entries: Vec<Entry>,
    copy: bool,
    progress: &Arc<Mutex<ImportProgress>>,
    notes: &Arc<Mutex<Vec<String>>>,
    handing: &mut Option<tokio::task::JoinHandle<NestResult<()>>>,
) -> NestResult<()> {
    let mut batch: Vec<Entry> = Vec::new();
    let mut bytes = 0u64;
    let mut rest = entries.into_iter().peekable();
    while let Some(e) = rest.next() {
        if progress.lock().cancelled {
            break;
        }
        bytes += std::fs::metadata(&e.src).map(|m| m.len()).unwrap_or(0);
        batch.push(e);
        if bytes < SPREAD_BATCH && rest.peek().is_some() {
            continue;
        }
        let this = std::mem::take(&mut batch);
        bytes = 0;
        import_entries_with_notes(vfs, this.clone(), false, copy, None, progress, Some(notes))
            .await?;
        if progress.lock().cancelled {
            break;
        }
        // The files this batch left on this host (new, or adopted here).
        let me = vfs.data().id().live_store();
        let files: Vec<(FileId, u64)> = vfs
            .data()
            .walk(move |c| {
                Ok(this
                    .iter()
                    .filter_map(|e| {
                        let (id, _) = crate::selector::resolve_path(c, &e.dst).ok()?;
                        let a = nest_meta::query::getattr(c, id).ok()??;
                        nest_meta::query::has_live_replica(c, id, a.generation, me)
                            .ok()?
                            .then_some((id, a.size))
                    })
                    .collect())
            })
            .await?;
        // Wait for the previous batch's hand-out before starting this one.
        finish_handoff(handing, progress).await;
        if progress.lock().cancelled {
            break;
        }
        let (p, prog) = (placer.clone(), progress.clone());
        *handing = Some(tokio::spawn(async move { p.spread(files, &prog).await }));
    }
    Ok(())
}

/// Archive store `name`, which this host must be a healthy gateway of.
pub fn archive_here(vfs: &Vfs, name: &str) -> NestResult<Arc<nest_data::Archive>> {
    let rows = vfs
        .data()
        .with_reader(nest_meta::query::stores)
        .map_err(sql)?;
    let row = rows
        .into_iter()
        .find(|r| r.name == name && nest_data::is_archive(r.id))
        .ok_or_else(|| NestError::Invalid(format!("no archive store named {name}")))?;
    let cfg: nest_data::ArchiveConfig = serde_json::from_str(&row.config)
        .map_err(|e| NestError::Io(format!("archive {name}: {e}")))?;
    if !cfg.gateways.contains(&vfs.data().id()) {
        return Err(NestError::Invalid(format!(
            "this host is not a gateway of archive {name}; run it on one of its gateways"
        )));
    }
    vfs.data().archive(row.id).ok_or_else(|| {
        NestError::Invalid(format!(
            "archive {name} is not healthy here (is {} mounted?)",
            cfg.path
        ))
    })
}

/// The `hf` program: on PATH, else where Homebrew or pip put it (the
/// daemon's system unit has a minimal PATH).
pub fn find_hf() -> Option<PathBuf> {
    let mut dirs: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|p| std::env::split_paths(&p).collect())
        .unwrap_or_default();
    dirs.push("/home/linuxbrew/.linuxbrew/bin".into());
    if let Some(home) = std::env::var_os("HOME") {
        dirs.push(PathBuf::from(home).join(".local/bin"));
    }
    dirs.into_iter().map(|d| d.join("hf")).find(|p| p.is_file())
}

/// A repo as people paste it: `org/name`, `org/name@branch`, `hf:...`, or
/// a huggingface.co link (`https://huggingface.co/org/name`,
/// `.../tree/<branch>`, `.../blob/<branch>/<file>`, `datasets/...`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepoRef {
    pub repo: String,
    /// The branch, tag or commit named, if any.
    pub revision: Option<String>,
    /// Named as a dataset (`hf-dataset:`, `datasets/` in a link).
    pub dataset: bool,
}

pub fn parse_repo_ref(s: &str) -> RepoRef {
    let mut t = s.trim();
    let mut dataset = false;
    for p in ["https://", "http://"] {
        t = t.strip_prefix(p).unwrap_or(t);
    }
    for p in ["huggingface.co/", "hf.co/", "hf:"] {
        t = t.strip_prefix(p).unwrap_or(t);
    }
    if let Some(r) = t.strip_prefix("hf-dataset:") {
        (t, dataset) = (r, true);
    }
    let t = t.split(['?', '#']).next().unwrap_or(t).trim_matches('/');
    let (t, mut revision) = match t.split_once('@') {
        Some((r, v)) => (r, Some(v.to_string())),
        None => (t, None),
    };
    let t = match t.strip_prefix("datasets/") {
        Some(r) => {
            dataset = true;
            r
        }
        None => t.strip_prefix("models/").unwrap_or(t),
    };
    let parts: Vec<&str> = t.split('/').collect();
    // org/name/tree/<branch>[/dir...], or a legacy name/tree/<branch>.
    let at = parts
        .iter()
        .position(|p| matches!(*p, "tree" | "blob" | "resolve"))
        .filter(|&i| i >= 1 && i + 1 < parts.len());
    let repo = parts[..at.unwrap_or(parts.len()).min(2)].join("/");
    if let Some(i) = at {
        // A branch with a / in it ("refs/pr/1") is only reachable as
        // repo@branch: a link cannot tell where it ends.
        revision = Some(parts[i + 1].replace("%2F", "/"));
    }
    RepoRef {
        repo,
        revision: revision.filter(|r| !r.is_empty()),
        dataset,
    }
}

/// `rm_target`, except that a target naming one revision
/// (`hf:org/m@3.0bpw`, a commit) removes only that revision: hf takes the
/// commit, which the cache's `refs/<branch>` gives for a branch. hf then
/// drops the snapshot, the refs pointing at it, and the blobs nothing else
/// uses. A branch the cache does not hold is an error, never the repo.
pub fn rm_target_in(mount_hub: &Path, t: &str) -> NestResult<String> {
    let r = parse_repo_ref(t);
    let Some(rev) = r.revision else {
        return Ok(rm_target(t));
    };
    if is_commit(&rev) {
        return Ok(rev);
    }
    let kind = if r.dataset || t.trim().starts_with("dataset/") {
        "dataset"
    } else {
        "model"
    };
    let repo = r
        .repo
        .trim_start_matches("model/")
        .trim_start_matches("dataset/");
    let dir = mount_hub.join(repo_dir(kind, repo));
    // A snapshot of that name is the revision itself (some caches name
    // snapshots by 64-hex ids no ref points at).
    if !rev.contains('/') && dir.join("snapshots").join(&rev).is_dir() {
        return Ok(rev);
    }
    let commit = std::fs::read_to_string(dir.join("refs").join(&rev)).unwrap_or_default();
    let commit = commit.trim();
    if !is_commit(commit) {
        return Err(NestError::NotFound);
    }
    Ok(commit.to_string())
}

fn is_commit(r: &str) -> bool {
    r.len() == 40 && r.bytes().all(|b| b.is_ascii_hexdigit())
}

/// A repo target for `hf cache rm`: `model/org/name`, `dataset/org/name`
/// (also accepts the selectors `hf:org/name` and `hf-dataset:org/name`,
/// `org/name`, `datasets/org/name`; a `@revision` is dropped: the repo
/// goes).
pub fn rm_target(t: &str) -> String {
    let t = t.trim();
    let t = t.split_once('@').map_or(t, |(r, _)| r);
    if let Some(rest) = t.strip_prefix("hf-dataset:") {
        return format!("dataset/{rest}");
    }
    let t = t.trim_start_matches("hf:");
    for (plural, single) in [
        ("models/", "model/"),
        ("datasets/", "dataset/"),
        ("spaces/", "space/"),
    ] {
        if let Some(rest) = t.strip_prefix(plural) {
            return format!("{single}{rest}");
        }
    }
    if ["model/", "dataset/", "space/"]
        .iter()
        .any(|p| t.starts_with(p))
    {
        t.to_string()
    } else {
        format!("model/{t}")
    }
}

/// What every hf run gets: the hub (through this node's mount) as its
/// cache and HF_HOME, and the user's token where hf found it before HF_HOME
/// moved into sparknest.
/// Start hf or the fetch driver at the default OOM score. The unit
/// protects the daemon (`OOMScoreAdjust=-500`: on a Spark, GPU memory is
/// not charged to the process holding it, so the kernel sees sparknestd as
/// the largest task) and children inherit it; a download is ordinary work
/// the kernel may stop first. Raising the score needs no privilege.
fn spawn(cmd: &mut tokio::process::Command) -> std::io::Result<tokio::process::Child> {
    let child = cmd.spawn()?;
    if let Some(pid) = child.id() {
        let _ = std::fs::write(format!("/proc/{pid}/oom_score_adj"), "0");
    }
    Ok(child)
}

/// `Command::output`, through [`spawn`].
async fn output(cmd: &mut tokio::process::Command) -> std::io::Result<std::process::Output> {
    use std::process::Stdio;
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    spawn(cmd)?.wait_with_output().await
}

fn hf_env(cmd: &mut tokio::process::Command, mount_hub: &Path) {
    if let Some(home) = mount_hub.parent() {
        cmd.env("HF_HOME", home);
    }
    cmd.env("HF_HUB_CACHE", mount_hub)
        .env("HF_HUB_DISABLE_TELEMETRY", "1")
        .env("HF_HUB_DISABLE_PROGRESS_BARS", "1");
    if std::env::var_os("HF_TOKEN_PATH").is_none()
        && let Some(home) = std::env::var_os("HOME")
    {
        let t = PathBuf::from(home).join(".cache/huggingface/token");
        if t.is_file() {
            cmd.env("HF_TOKEN_PATH", t);
        }
    }
}

/// Run hf; its last JSON line, or the error it printed.
async fn hf_json(mut cmd: tokio::process::Command, what: &str) -> NestResult<serde_json::Value> {
    let out = output(&mut cmd)
        .await
        .map_err(|e| NestError::Io(format!("running hf: {e}")))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        let msg = err
            .lines()
            .chain(stdout.lines())
            .rfind(|l| !l.trim().is_empty())
            .unwrap_or("failed");
        return Err(NestError::Invalid(format!("{what}: {}", msg.trim())));
    }
    Ok(stdout
        .lines()
        .rev()
        .find_map(|l| serde_json::from_str::<serde_json::Value>(l.trim()).ok())
        .unwrap_or(serde_json::Value::Null))
}

/// `model` or `dataset` for hf's --repo-type.
fn repo_type(kind: &str) -> &'static str {
    if kind.starts_with("dataset") {
        "dataset"
    } else {
        "model"
    }
}

/// Search the Hub (most downloaded first).
pub async fn search(hf: &Path, kind: &str, q: &str, limit: u32) -> NestResult<serde_json::Value> {
    let mut cmd = tokio::process::Command::new(hf);
    cmd.arg(if repo_type(kind) == "dataset" {
        "datasets"
    } else {
        "models"
    })
    .args([
        "ls",
        "--search",
        q,
        "--sort",
        "downloads",
        "--json",
        "--limit",
    ])
    .arg(limit.to_string())
    .env("HF_HUB_DISABLE_TELEMETRY", "1");
    hf_json(cmd, "hf search").await
}

/// "548.1M" (hf's human sizes, decimal) in bytes.
fn parse_size(s: &str) -> u64 {
    let s = s.trim();
    let (num, mult) = match s.chars().last() {
        Some('K') => (&s[..s.len() - 1], 1e3),
        Some('M') => (&s[..s.len() - 1], 1e6),
        Some('G') => (&s[..s.len() - 1], 1e9),
        Some('T') => (&s[..s.len() - 1], 1e12),
        Some('P') => (&s[..s.len() - 1], 1e15),
        _ => (s, 1.0),
    };
    (num.parse::<f64>().unwrap_or(0.0) * mult) as u64
}

/// Files and bytes a download of `repo` would fetch in all (hf's dry run).
/// A repo on the Hub against what the hub cache holds (hf's dry run).
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct DownloadSize {
    /// Files in the repo (at the revision).
    pub files: u64,
    /// Files and bytes hf would download: not in the cache anywhere in the
    /// cluster.
    pub missing_files: u64,
    pub missing_bytes: u64,
}

/// The hub directory of a repo: `models--org--name` or `datasets--org--name`.
pub fn repo_dir(kind: &str, repo: &str) -> String {
    format!(
        "{}s--{}",
        repo_type(kind),
        repo.split('@').next().unwrap_or(repo).replace('/', "--")
    )
}

/// The commit the hub cache's `refs/<branch>` names (`branch` may be nested,
/// `keep/x`), or none.
pub fn cached_ref(mount_hub: &Path, repo: &str, kind: &str, branch: &str) -> Option<String> {
    if branch
        .split('/')
        .any(|p| p.is_empty() || p == "." || p == "..")
    {
        return None;
    }
    let dir = repo_dir(kind, repo);
    let r = std::fs::read_to_string(mount_hub.join(dir).join("refs").join(branch)).ok()?;
    let r = r.trim();
    is_commit(r).then(|| r.to_string())
}

/// The revision the hub cache holds of `repo` (its `refs/main`), so that
/// finishing a download fetches the files of that snapshot, not a newer one.
pub fn cached_revision(mount_hub: &Path, repo: &str, kind: &str) -> Option<String> {
    cached_ref(mount_hub, repo, kind, "main")
}

/// What updating a branch does with the commit it named before (ADR-095).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Previous {
    /// Remove it (`hf cache rm`) once the new one is whole and the branch
    /// names it; blobs the new one shares stay.
    Replace,
    /// Keep it, named by `refs/keep/sparknest-<branch>-<sha7>`, a model row
    /// of its own.
    Keep,
}

impl std::str::FromStr for Previous {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "replace" => Ok(Previous::Replace),
            "keep" => Ok(Previous::Keep),
            _ => Err(format!("{s:?}: expected replace or keep")),
        }
    }
}

/// The ref that keeps `branch`'s previous commit `old` (relative to `refs/`).
pub fn keep_ref(branch: &str, old: &str) -> String {
    format!(
        "keep/sparknest-{}-{}",
        branch.replace('/', "-"),
        &old[..old.len().min(7)]
    )
}

/// The refs under `refs` (nested, as hf reads them) naming `commit`.
pub fn refs_naming(refs: &Path, commit: &str) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, commit: &str, out: &mut Vec<String>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(root, &p, commit, out);
            } else if std::fs::read_to_string(&p).is_ok_and(|c| c.trim() == commit)
                && let Ok(rel) = p.strip_prefix(root)
            {
                out.push(rel.to_string_lossy().into_owned());
            }
        }
    }
    let mut out = Vec::new();
    walk(refs, refs, commit, &mut out);
    out.sort();
    out
}

/// The revision a download or sizing of `repo` uses (ADR-095). A commit is
/// itself. Without `update`, a branch the hub caches is the commit its ref
/// names (finishing never jumps to a newer one, ADR-043), and no revision is
/// the cached main; anything else is resolved on the Hub. With `update`, the
/// branch (default main) is the Hub's: its newest commit.
pub fn resolve_revision(
    mount_hub: &Path,
    repo: &str,
    kind: &str,
    revision: Option<&str>,
    update: bool,
) -> Option<String> {
    match revision {
        Some(r) if is_commit(r) => Some(r.to_string()),
        Some(b) if update => Some(b.to_string()),
        None if update => Some("main".to_string()),
        Some(b) => cached_ref(mount_hub, repo, kind, b).or_else(|| Some(b.to_string())),
        None => cached_revision(mount_hub, repo, kind),
    }
}

pub async fn download_size(
    hf: &Path,
    mount_hub: &Path,
    repo: &str,
    kind: &str,
    revision: Option<&str>,
    update: bool,
) -> NestResult<DownloadSize> {
    let revision = resolve_revision(mount_hub, repo, kind, revision, update);
    // hf's dry run still writes refs/<branch> into the cache it reads, so
    // looking at a model left a repo of nothing but a ref (hf then ignores
    // it). Given a commit it writes nothing: resolve a branch on the Hub
    // first (repo_plan reads no cache).
    let commit = match revision.as_deref() {
        Some(r) if is_commit(r) => r.to_string(),
        r => repo_plan(None, mount_hub, repo, kind, r).await?.sha,
    };
    let mut cmd = tokio::process::Command::new(hf);
    cmd.args([
        "download",
        repo,
        "--repo-type",
        repo_type(kind),
        "--dry-run",
        "--json",
        "--revision",
        &commit,
    ])
    .arg("--cache-dir")
    .arg(mount_hub);
    hf_env(&mut cmd, mount_hub);
    let v = hf_json(cmd, "hf download --dry-run").await?;
    let files = v.as_array().cloned().unwrap_or_default();
    let mut s = DownloadSize {
        files: files.len() as u64,
        ..Default::default()
    };
    // A file the cache holds is listed with size "-".
    for f in &files {
        let size = f["size"].as_str().unwrap_or("0").trim();
        if size != "-" {
            s.missing_files += 1;
            s.missing_bytes += parse_size(size);
        }
    }
    Ok(s)
}

/// Run `hf download` into the hub through this node's mount (so the files
/// are written here first); `stop` is polled to cancel.
pub async fn download(
    hf: &Path,
    mount_hub: &Path,
    repo: &str,
    kind: &str,
    revision: Option<&str>,
    stop: impl Fn() -> bool,
) -> NestResult<()> {
    let revision = resolve_revision(mount_hub, repo, kind, revision, false);
    let mut cmd = tokio::process::Command::new(hf);
    cmd.args(["download", repo, "--repo-type", repo_type(kind)])
        .arg("--cache-dir")
        .arg(mount_hub)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if let Some(r) = &revision {
        cmd.args(["--revision", r]);
    }
    hf_env(&mut cmd, mount_hub);
    let mut child = spawn(&mut cmd).map_err(|e| NestError::Io(format!("running hf: {e}")))?;
    let mut stderr = child.stderr.take();
    let tail = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(e) = stderr.as_mut() {
            use tokio::io::AsyncReadExt;
            let _ = e.read_to_end(&mut buf).await;
        }
        buf
    });
    let status = loop {
        tokio::select! {
            s = child.wait() => break s.map_err(|e| NestError::Io(e.to_string()))?,
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {
                if stop() {
                    let _ = child.kill().await;
                    return Err(NestError::Io("cancelled; what finished stays".into()));
                }
            }
        }
    };
    let err = tail.await.unwrap_or_default();
    if status.success() {
        return Ok(());
    }
    let err = String::from_utf8_lossy(&err);
    let msg = err
        .lines()
        .rfind(|l| !l.trim().is_empty())
        .unwrap_or("failed");
    Err(NestError::Invalid(format!("hf download: {}", msg.trim())))
}

/// Run `hf cache rm` on sparknest's hub (through this node's mount, so the
/// files go on every host and archive), with HF_HOME pointing at it: hf
/// knows which of the hub's shared blobs other repos still use. Returns
/// hf's JSON summary.
pub async fn remove(
    hf: &Path,
    mount_hub: &Path,
    targets: &[String],
    dry_run: bool,
) -> NestResult<serde_json::Value> {
    let targets = targets
        .iter()
        .map(|t| rm_target_in(mount_hub, t))
        .collect::<NestResult<Vec<_>>>()?;
    let mut cmd = tokio::process::Command::new(hf);
    cmd.arg("cache")
        .arg("rm")
        .args(&targets)
        .arg("--cache-dir")
        .arg(mount_hub)
        .arg("--json")
        .arg(if dry_run { "--dry-run" } else { "--yes" });
    hf_env(&mut cmd, mount_hub);
    let out = output(&mut cmd)
        .await
        .map_err(|e| NestError::Io(format!("running {}: {e}", hf.display())))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let summary = stdout
        .lines()
        .rev()
        .find_map(|l| serde_json::from_str::<serde_json::Value>(l.trim()).ok());
    match (out.status.success(), summary) {
        (true, Some(v)) => Ok(v),
        (true, None) => Ok(serde_json::json!({ "output": stdout.trim() })),
        (false, _) => {
            let err = String::from_utf8_lossy(&out.stderr);
            let msg = err
                .lines()
                .chain(stdout.lines())
                .rfind(|l| !l.trim().is_empty())
                .unwrap_or("failed");
            Err(NestError::Invalid(format!("hf cache rm: {}", msg.trim())))
        }
    }
}

/// What `share` did (or, dry, would do) to one repo.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ShareOutcome {
    pub repo: String,
    /// Blobs moved into the shared store, linked to an identical one
    /// already there (this copy dropped), kept in the repo (files in git,
    /// as hf keeps them), and not converted (with why, per blob).
    pub moved: u64,
    pub linked: u64,
    pub kept: u64,
    pub skipped: Vec<String>,
    pub bytes: u64,
    pub freed: u64,
    pub warnings: Vec<String>,
}

/// Repos in `mount_hub` whose blobs are their own (the layout before
/// huggingface_hub 1.32): `models--org--name` directories with a regular
/// file of at least 1 MiB under `blobs/`.
pub fn unshared_repos(mount_hub: &Path) -> NestResult<Vec<String>> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(mount_hub).map_err(|e| NestError::Io(e.to_string()))? {
        let Ok(e) = e else { continue };
        let name = e.file_name().to_string_lossy().into_owned();
        if !(name.starts_with("models--") || name.starts_with("datasets--")) {
            continue;
        }
        let Ok(blobs) = std::fs::read_dir(e.path().join("blobs")) else {
            continue;
        };
        let own = blobs.flatten().any(|b| {
            b.file_type().is_ok_and(|t| t.is_file())
                && b.metadata().is_ok_and(|m| m.len() >= 1 << 20)
        });
        if own {
            out.push(name);
        }
    }
    out.sort();
    Ok(out)
}

/// Move `repo`'s own blobs into the hub's shared store with hf's own code
/// (its lock and `.refs` manifest), leaving relative symlinks: renames on
/// the mount, so no data moves and every copy stays where it is. `each`
/// sees every blob converted (its bytes).
pub async fn share(
    hf: Option<&Path>,
    mount_hub: &Path,
    repo: &str,
    dry_run: bool,
    verify: bool,
    mut each: impl FnMut(u64) + Send,
) -> NestResult<ShareOutcome> {
    use tokio::io::AsyncBufReadExt;
    let (py, drv) = driver(hf)?;
    let mut cmd = tokio::process::Command::new(py);
    cmd.arg(drv)
        .args(["share", repo, "--cache-dir"])
        .arg(mount_hub)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if dry_run {
        cmd.arg("--dry-run");
    }
    if verify {
        cmd.arg("--verify");
    }
    hf_env(&mut cmd, mount_hub);
    let mut child =
        spawn(&mut cmd).map_err(|e| NestError::Io(format!("running sparknest-hf-fetch: {e}")))?;
    let mut lines = tokio::io::BufReader::new(child.stdout.take().expect("piped")).lines();
    let mut o = ShareOutcome {
        repo: repo.to_string(),
        ..Default::default()
    };
    let mut done = false;
    while let Ok(Some(l)) = lines.next_line().await {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&l) else {
            continue;
        };
        if let Some(w) = v["warning"].as_str() {
            o.warnings.push(w.to_string());
        } else if v["done"].as_bool() == Some(true) {
            o.kept = v["kept"].as_u64().unwrap_or(0);
            o.freed = v["freed"].as_u64().unwrap_or(0);
            done = true;
        } else {
            let size = v["size"].as_u64().unwrap_or(0);
            match v["action"].as_str() {
                Some("move") => o.moved += 1,
                Some("link") => o.linked += 1,
                _ => {
                    o.skipped.push(format!(
                        "{}: {}",
                        v["name"].as_str().or(v["blob"].as_str()).unwrap_or("?"),
                        v["why"].as_str().unwrap_or("skipped")
                    ));
                    continue;
                }
            }
            o.bytes += size;
            each(size);
        }
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| NestError::Io(e.to_string()))?;
    if !out.status.success() || !done {
        let err = String::from_utf8_lossy(&out.stderr);
        let msg = err
            .lines()
            .rfind(|l| !l.trim().is_empty())
            .unwrap_or("failed");
        return Err(NestError::Io(format!("sharing {repo}: {}", msg.trim())));
    }
    Ok(o)
}

/// `hf cache prune` on the hub: revisions no ref points at (detached) and
/// incomplete downloads go, with any blob only they used; hf keeps what a
/// current snapshot or another repo still links. With `dry_run`, hf's own
/// report of what would go. Repos hf ignores (`repair`) are not seen.
pub async fn prune(hf: &Path, mount_hub: &Path, dry_run: bool) -> NestResult<serde_json::Value> {
    let mut cmd = tokio::process::Command::new(hf);
    cmd.args(["cache", "prune", "--cache-dir"])
        .arg(mount_hub)
        .arg("--json")
        .arg(if dry_run { "--dry-run" } else { "--yes" });
    hf_env(&mut cmd, mount_hub);
    let out = output(&mut cmd)
        .await
        .map_err(|e| NestError::Io(format!("running {}: {e}", hf.display())))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        let msg = err
            .lines()
            .chain(stdout.lines())
            .rfind(|l| !l.trim().is_empty())
            .unwrap_or("failed");
        return Err(NestError::Invalid(format!(
            "hf cache prune: {}",
            msg.trim()
        )));
    }
    Ok(stdout
        .lines()
        .rev()
        .find_map(|l| serde_json::from_str::<serde_json::Value>(l.trim()).ok())
        .unwrap_or_else(|| serde_json::json!({ "output": stdout.trim() })))
}

/// One change `repair` makes (or would make) to a repo hf ignores.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairStep {
    /// `models--org--name`.
    pub repo: String,
    /// "point" (a ref to the repo's only snapshot), "drop-ref" (a ref to a
    /// commit not held, beside a good one), "remove-repo" (no snapshot at
    /// all: only refs) or "report" (left alone: someone must decide).
    pub action: String,
    /// The ref changed or dropped, if any.
    #[serde(default)]
    pub r#ref: String,
    /// The commit it named, and the one it names after.
    #[serde(default)]
    pub from: String,
    #[serde(default)]
    pub to: String,
    pub why: String,
}

/// Repos hf ignores because a ref names a commit the hub has no snapshot
/// of, or the repo has no snapshots, and how to make each true again from
/// what the hub holds: never from the Hub (its main may have moved on
/// since the download). A ref to the repo's only snapshot when every ref
/// is stale; a stale ref dropped beside a good one; a repo of nothing but
/// refs removed; several snapshots and no good ref only reported. Model
/// files are never touched. With `apply`, makes the changes.
pub fn repair(mount_hub: &Path, apply: bool) -> NestResult<Vec<RepairStep>> {
    let mut out = Vec::new();
    let mut dirs: Vec<_> = std::fs::read_dir(mount_hub)
        .map_err(|e| NestError::Io(e.to_string()))?
        .flatten()
        .filter(|e| {
            let n = e.file_name();
            let n = n.to_string_lossy();
            (n.starts_with("models--") || n.starts_with("datasets--"))
                && e.file_type().is_ok_and(|t| t.is_dir())
        })
        .collect();
    dirs.sort_by_key(|e| e.file_name());
    let io = |e: std::io::Error| NestError::Io(e.to_string());
    for d in dirs {
        let repo = d.file_name().to_string_lossy().into_owned();
        let dir = d.path();
        let snaps: Vec<String> = std::fs::read_dir(dir.join("snapshots"))
            .map(|r| {
                r.flatten()
                    .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        let mut refs: Vec<(String, String)> = Vec::new();
        refs_under(&dir.join("refs"), "", &mut refs);
        refs.sort();
        let stale: Vec<&(String, String)> =
            refs.iter().filter(|(_, c)| !snaps.contains(c)).collect();
        let step = |action: &str, r: &str, from: &str, to: &str, why: String| RepairStep {
            repo: repo.clone(),
            action: action.into(),
            r#ref: r.into(),
            from: from.into(),
            to: to.into(),
            why,
        };
        // Only refs and nothing else: what a look at a model (hf's dry run)
        // or a download that fetched nothing left behind.
        if snaps.is_empty() {
            let only_refs = std::fs::read_dir(&dir).map_err(io)?.flatten().all(|e| {
                matches!(
                    e.file_name().to_str(),
                    Some("refs" | "snapshots" | ".locks")
                )
            });
            let blobs_empty = std::fs::read_dir(dir.join("blobs"))
                .map(|mut r| r.next().is_none())
                .unwrap_or(true);
            if !refs.is_empty() && only_refs && blobs_empty {
                out.push(step(
                    "remove-repo",
                    "",
                    "",
                    "",
                    "no snapshot: only refs, nothing downloaded".into(),
                ));
                if apply {
                    std::fs::remove_dir_all(&dir).map_err(io)?;
                }
            } else if !refs.is_empty() || !only_refs {
                out.push(step(
                    "report",
                    "",
                    "",
                    "",
                    "no snapshot, but more than refs: look at it".into(),
                ));
            }
            continue;
        }
        if stale.is_empty() {
            continue;
        }
        let good = refs.len() - stale.len();
        for (r, c) in stale {
            if good > 0 {
                out.push(step(
                    "drop-ref",
                    r,
                    c,
                    "",
                    format!("names {} which is not here; another ref is good", short(c)),
                ));
                if apply {
                    std::fs::remove_file(dir.join("refs").join(r)).map_err(io)?;
                }
            } else if snaps.len() == 1 {
                let to = &snaps[0];
                out.push(step(
                    "point",
                    r,
                    c,
                    to,
                    format!(
                        "names {} which is not here; the only snapshot is {}",
                        short(c),
                        short(to)
                    ),
                ));
                if apply {
                    let path = dir.join("refs").join(r);
                    let tmp = path.with_extension("repair.tmp");
                    std::fs::write(&tmp, to).map_err(io)?;
                    std::fs::rename(&tmp, &path).map_err(io)?;
                }
            } else {
                out.push(step(
                    "report",
                    r,
                    c,
                    "",
                    format!(
                        "names {} which is not here; {} snapshots to choose from",
                        short(c),
                        snaps.len()
                    ),
                ));
            }
        }
    }
    Ok(out)
}

/// Every ref under `refs/` (branch names may hold slashes): (name, commit).
fn refs_under(dir: &Path, prefix: &str, out: &mut Vec<(String, String)>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let name = format!("{prefix}{}", e.file_name().to_string_lossy());
        match e.file_type() {
            Ok(t) if t.is_dir() => refs_under(&e.path(), &format!("{name}/"), out),
            Ok(t) if t.is_file() => {
                if let Ok(c) = std::fs::read_to_string(e.path()) {
                    out.push((name, c.trim().to_string()));
                }
            }
            _ => {}
        }
    }
}

fn short(c: &str) -> &str {
    &c[..c.len().min(12)]
}

#[cfg(test)]
mod repair_tests {
    use super::*;

    fn repo(hub: &Path, name: &str, refs: &[(&str, &str)], snaps: &[&str]) -> PathBuf {
        let d = hub.join(name);
        std::fs::create_dir_all(d.join("refs")).unwrap();
        for (r, c) in refs {
            std::fs::write(d.join("refs").join(r), c).unwrap();
        }
        for s in snaps {
            std::fs::create_dir_all(d.join("snapshots").join(s)).unwrap();
            std::fs::write(d.join("snapshots").join(s).join("config.json"), "{}").unwrap();
            std::fs::create_dir_all(d.join("blobs")).unwrap();
        }
        d
    }

    #[test]
    fn stale_refs_are_made_true_from_what_the_hub_holds() {
        let t = tempfile::tempdir().unwrap();
        let hub = t.path();
        let (a, b, c) = ("a".repeat(40), "b".repeat(40), "c".repeat(40));
        // Finish rewrote main to the Hub's newer commit.
        let one = repo(hub, "models--o--one", &[("main", &b)], &[&a]);
        // A later download's main beside a good branch.
        let two = repo(hub, "models--o--two", &[("2bpw", &a), ("main", &b)], &[&a]);
        // A look at a model: only a ref.
        let three = repo(hub, "models--o--three", &[("main", &a)], &[]);
        // Several snapshots and none is main's: someone decides.
        let four = repo(hub, "models--o--four", &[("main", &c)], &[&a, &b]);
        // Healthy.
        repo(hub, "models--o--five", &[("main", &a)], &[&a]);
        let plan = repair(hub, false).unwrap();
        let got: Vec<(&str, &str, &str)> = plan
            .iter()
            .map(|s| (s.repo.as_str(), s.action.as_str(), s.r#ref.as_str()))
            .collect();
        assert_eq!(
            got,
            [
                ("models--o--four", "report", "main"),
                ("models--o--one", "point", "main"),
                ("models--o--three", "remove-repo", ""),
                ("models--o--two", "drop-ref", "main"),
            ]
        );
        // A dry run changes nothing.
        assert_eq!(std::fs::read_to_string(one.join("refs/main")).unwrap(), b);
        assert!(three.exists());

        repair(hub, true).unwrap();
        assert_eq!(std::fs::read_to_string(one.join("refs/main")).unwrap(), a);
        assert!(one.join("snapshots").join(&a).join("config.json").exists());
        assert!(!two.join("refs/main").exists());
        assert_eq!(std::fs::read_to_string(two.join("refs/2bpw")).unwrap(), a);
        assert!(!three.exists());
        assert_eq!(std::fs::read_to_string(four.join("refs/main")).unwrap(), c);
        // Nothing left to do but the report.
        let again = repair(hub, false).unwrap();
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].action, "report");
    }

    /// With hf and the Hub reachable: sizing a model by its branch (what
    /// the Download dialog does on every pick) leaves the hub as it was.
    /// hf's own dry run writes refs/<branch>, which left repos of nothing
    /// but a ref that hf then ignores.
    #[tokio::test]
    async fn sizing_a_model_writes_nothing_into_the_hub() {
        let Some(hf) = find_hf() else { return };
        if fetch_driver().is_none() && std::env::var_os("SPARKNEST_HF_FETCH").is_none() {
            return;
        }
        let t = tempfile::tempdir().unwrap();
        let r = download_size(
            &hf,
            t.path(),
            "hf-internal-testing/tiny-random-gpt2",
            "model",
            Some("main"),
            false,
        )
        .await;
        let Ok(s) = r else { return }; // offline
        assert!(s.files > 0 && s.missing_files == s.files, "{s:?}");
        let left: Vec<_> = std::fs::read_dir(t.path())
            .unwrap()
            .flatten()
            .map(|e| e.file_name())
            .filter(|n| n.to_string_lossy().starts_with("models--"))
            .collect();
        assert!(left.is_empty(), "sizing left {left:?} in the hub");
    }

    #[test]
    fn a_repo_without_snapshots_but_with_files_is_only_reported() {
        let t = tempfile::tempdir().unwrap();
        let d = repo(t.path(), "models--o--m", &[("main", &"a".repeat(40))], &[]);
        std::fs::create_dir_all(d.join("blobs")).unwrap();
        std::fs::write(d.join("blobs/x"), "data").unwrap();
        let plan = repair(t.path(), true).unwrap();
        assert_eq!(plan.len(), 1);
        assert_eq!(plan[0].action, "report");
        assert!(d.join("blobs/x").exists());
    }
}

#[cfg(test)]
mod rm_tests {
    /// With hf installed: a repo's own Xet blob moves into the shared store
    /// (a relative symlink left, the .refs manifest naming it), a file kept
    /// in git stays, and an identical blob in a second repo is linked to the
    /// store entry and its copy dropped.
    #[tokio::test]
    async fn share_moves_xet_blobs_into_the_store() {
        let Some(hf) = super::find_hf() else { return };
        if super::fetch_driver().is_none() && std::env::var_os("SPARKNEST_HF_FETCH").is_none() {
            // SAFETY: tests in this module set it once, before any thread
            // reads it.
            unsafe {
                std::env::set_var(
                    "SPARKNEST_HF_FETCH",
                    concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/../../tools/hf-fetch/sparknest-hf-fetch"
                    ),
                )
            };
        }
        let hub = std::env::temp_dir().join(format!("nest-hf-share-{}/hub", std::process::id()));
        let xet = "ab".repeat(32);
        let weights = vec![7u8; 2 << 20];
        // Its sha256, the blob's name (an LFS file's etag).
        let sha = "c406296b30d433e27c08e2989ad557c7e9ae7825d1bea14c42aa4ef53c9e8a9d";
        for (n, repo) in ["models--org--a", "models--org--b"].iter().enumerate() {
            let r = hub.join(repo);
            std::fs::create_dir_all(r.join("blobs")).unwrap();
            std::fs::create_dir_all(r.join("snapshots/c0ffee")).unwrap();
            std::fs::create_dir_all(r.join("trees")).unwrap();
            std::fs::write(r.join("blobs").join(sha), &weights).unwrap();
            std::fs::write(r.join("blobs/g1"), b"{}").unwrap();
            std::os::unix::fs::symlink(
                format!("../../blobs/{sha}"),
                r.join("snapshots/c0ffee/model.bin"),
            )
            .unwrap();
            let tree = serde_json::json!({"format_version": 1, "files": {
                "model.bin": {"size": weights.len(), "blob_id": "x", "lfs_sha256": sha, "xet_hash": xet},
                "config.json": {"size": 2, "blob_id": "g1"},
            }});
            std::fs::write(r.join(format!("trees/c0ffee{n}.json")), tree.to_string()).unwrap();
        }
        assert_eq!(
            super::unshared_repos(&hub).unwrap(),
            ["models--org--a", "models--org--b"]
        );
        let dry = super::share(Some(&hf), &hub, "models--org--a", true, false, |_| {})
            .await
            .unwrap();
        assert_eq!((dry.moved, dry.kept), (1, 1), "{dry:?}");
        assert!(
            !hub.join("models--org--a/blobs").join(sha).is_symlink(),
            "dry run changes nothing"
        );

        let a = super::share(Some(&hf), &hub, "models--org--a", false, true, |_| {})
            .await
            .unwrap();
        assert_eq!((a.moved, a.linked, a.kept), (1, 0, 1), "{a:?}");
        let store = hub.join("blobs").join(&xet[..2]).join(&xet);
        assert_eq!(std::fs::read(&store).unwrap(), weights);
        let link = hub.join("models--org--a/blobs").join(sha);
        assert_eq!(
            std::fs::read_link(&link).unwrap(),
            std::path::Path::new("../../blobs")
                .join(&xet[..2])
                .join(&xet)
        );
        assert!(
            !hub.join("models--org--a/blobs/g1").is_symlink(),
            "git files stay"
        );
        let refs = std::fs::read_to_string(store.with_file_name(format!("{xet}.refs"))).unwrap();
        assert!(
            refs.contains(&format!("models--org--a/blobs/{sha}")),
            "{refs}"
        );
        assert_eq!(
            std::fs::read(hub.join("models--org--a/snapshots/c0ffee/model.bin")).unwrap(),
            weights
        );

        let b = super::share(Some(&hf), &hub, "models--org--b", false, false, |_| {})
            .await
            .unwrap();
        assert_eq!(
            (b.moved, b.linked, b.freed),
            (0, 1, weights.len() as u64),
            "{b:?}"
        );
        assert!(hub.join("models--org--b/blobs").join(sha).is_symlink());
        assert!(super::unshared_repos(&hub).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(hub.parent().unwrap());
    }

    /// With hf installed: an import's last step shares each repo still
    /// holding its own blobs and says so on its outcome; a repo already
    /// shared (or holding only small files) is left without a note.
    #[tokio::test]
    async fn an_import_ends_by_sharing_its_repos() {
        let Some(_) = super::find_hf() else { return };
        let drv = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tools/hf-fetch/sparknest-hf-fetch"
        );
        if super::fetch_driver().is_none() && std::env::var_os("SPARKNEST_HF_FETCH").is_none() {
            // SAFETY: as in share_moves_xet_blobs_into_the_store.
            unsafe { std::env::set_var("SPARKNEST_HF_FETCH", drv) };
        }
        let t = tempfile::tempdir().unwrap();
        let hub = t.path().join("hub");
        let xet = "cd".repeat(32);
        let weights = vec![9u8; 2 << 20];
        let sha = "1a4d7e1a1ffa2b4d8f8d1d0b3c5a6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f";
        let r = hub.join("models--org--big");
        std::fs::create_dir_all(r.join("blobs")).unwrap();
        std::fs::create_dir_all(r.join("snapshots/c0ffee")).unwrap();
        std::fs::create_dir_all(r.join("trees")).unwrap();
        std::fs::write(r.join("blobs").join(sha), &weights).unwrap();
        std::os::unix::fs::symlink(
            format!("../../blobs/{sha}"),
            r.join("snapshots/c0ffee/model.bin"),
        )
        .unwrap();
        let tree = serde_json::json!({"format_version": 1, "files": {
            "model.bin": {"size": weights.len(), "blob_id": "x", "lfs_sha256": sha, "xet_hash": xet},
        }});
        std::fs::write(r.join("trees/c0ffee.json"), tree.to_string()).unwrap();
        let small = hub.join("models--org--small");
        std::fs::create_dir_all(small.join("blobs")).unwrap();
        std::fs::write(small.join("blobs/g1"), b"{}").unwrap();

        let outcomes = parking_lot::Mutex::new(
            ["org/big", "org/small"]
                .map(|r| super::RepoOutcome {
                    repo: r.into(),
                    status: "mirrored".into(),
                    ..Default::default()
                })
                .to_vec(),
        );
        let names = ["models--org--big".to_string(), "models--org--small".into()];
        super::share_imported(None, &hub, &names, &outcomes, || false).await;
        let o = outcomes.lock();
        assert_eq!(o[0].note, "1 blob(s) into the shared store", "{o:?}");
        assert!(o[1].note.is_empty(), "{o:?}");
        assert!(r.join("blobs").join(sha).is_symlink());
        assert_eq!(
            std::fs::read(hub.join("blobs").join(&xet[..2]).join(&xet)).unwrap(),
            weights
        );
        assert!(super::unshared_repos(&hub).unwrap().is_empty());
    }

    /// With hf installed: a dry run reports, a delete removes the repo.
    #[tokio::test]
    async fn hf_removes_a_repo_from_a_hub() {
        let Some(hf) = super::find_hf() else { return };
        let hub = std::env::temp_dir().join(format!("nest-hf-rm-{}/hub", std::process::id()));
        let r = hub.join("models--org--tiny");
        std::fs::create_dir_all(r.join("blobs")).unwrap();
        std::fs::create_dir_all(r.join("snapshots/abc")).unwrap();
        std::fs::create_dir_all(r.join("refs")).unwrap();
        std::fs::write(r.join("blobs/e1"), b"weights").unwrap();
        std::os::unix::fs::symlink("../../blobs/e1", r.join("snapshots/abc/model.bin")).unwrap();
        std::fs::write(r.join("refs/main"), b"abc").unwrap();
        let t = vec!["hf:org/tiny".to_string()];
        let d = super::remove(&hf, &hub, &t, true).await.unwrap();
        assert_eq!(d["repos"], 1, "{d}");
        assert!(r.exists());
        let v = super::remove(&hf, &hub, &t, false).await.unwrap();
        assert_eq!(v["repos_deleted"], 1, "{v}");
        assert!(!r.exists());
        let _ = std::fs::remove_dir_all(hub.parent().unwrap());
    }

    /// With hf installed: removing `repo@branch` removes that branch's
    /// snapshot and ref only; the other branch and its files stay.
    #[tokio::test]
    async fn hf_removes_one_branch() {
        let Some(hf) = super::find_hf() else { return };
        let hub = std::env::temp_dir().join(format!("nest-hf-rmb-{}/hub", std::process::id()));
        let r = hub.join("models--org--quants");
        let (a, b) = ("a".repeat(40), "b".repeat(40));
        for (sha, blob, body) in [(&a, "e1", "small"), (&b, "e2", "bigger")] {
            std::fs::create_dir_all(r.join("blobs")).unwrap();
            std::fs::create_dir_all(r.join(format!("snapshots/{sha}"))).unwrap();
            std::fs::write(r.join("blobs").join(blob), body).unwrap();
            std::os::unix::fs::symlink(
                format!("../../blobs/{blob}"),
                r.join(format!("snapshots/{sha}/model.safetensors")),
            )
            .unwrap();
        }
        std::fs::create_dir_all(r.join("refs")).unwrap();
        std::fs::write(r.join("refs/2bpw"), &a).unwrap();
        std::fs::write(r.join("refs/6bpw"), &b).unwrap();
        // A snapshot no ref names is removed by its directory name.
        let odd = "c".repeat(64);
        std::fs::create_dir_all(r.join(format!("snapshots/{odd}"))).unwrap();
        assert_eq!(
            super::rm_target_in(&hub, &format!("hf:org/quants@{odd}")).unwrap(),
            odd
        );
        std::fs::remove_dir(r.join(format!("snapshots/{odd}"))).unwrap();
        // A branch the cache does not have is refused, not the repo.
        let gone = vec!["hf:org/quants@4bpw".to_string()];
        assert!(super::remove(&hf, &hub, &gone, true).await.is_err());
        let t = vec!["hf:org/quants@2bpw".to_string()];
        let d = super::remove(&hf, &hub, &t, true).await.unwrap();
        assert_eq!(
            (d["repos"].as_u64(), d["revisions"].as_u64()),
            (Some(0), Some(1)),
            "{d}"
        );
        let v = super::remove(&hf, &hub, &t, false).await.unwrap();
        assert_eq!(v["revisions_deleted"], 1, "{v}");
        assert!(!r.join(format!("snapshots/{a}")).exists());
        assert!(!r.join("refs/2bpw").exists());
        assert!(!r.join("blobs/e1").exists());
        assert!(r.join(format!("snapshots/{b}/model.safetensors")).exists());
        assert!(r.join("refs/6bpw").exists());
        let _ = std::fs::remove_dir_all(hub.parent().unwrap());
    }

    /// ADR-095: a cached branch is finished at its cached commit unless
    /// updating; an update takes the branch (default main) from the Hub.
    #[test]
    fn a_cached_branch_resolves_to_its_commit_unless_updating() {
        use super::{Previous, keep_ref, refs_naming, resolve_revision};
        let t = tempfile::tempdir().unwrap();
        let (old, other) = ("a".repeat(40), "b".repeat(40));
        let refs = t.path().join("models--org--m/refs");
        std::fs::create_dir_all(refs.join("keep")).unwrap();
        std::fs::write(refs.join("main"), &old).unwrap();
        std::fs::write(refs.join("2.0bpw"), format!("{other}\n")).unwrap();
        std::fs::write(refs.join("keep/x"), &old).unwrap();
        let r = |rev: Option<&str>, up| resolve_revision(t.path(), "org/m", "model", rev, up);
        assert_eq!(r(None, false), Some(old.clone()));
        assert_eq!(r(Some("main"), false), Some(old.clone()));
        assert_eq!(r(Some("2.0bpw"), false), Some(other.clone()));
        assert_eq!(r(Some("keep/x"), false), Some(old.clone()));
        assert_eq!(r(Some("4.0bpw"), false), Some("4.0bpw".into()));
        assert_eq!(r(Some(&other), false), Some(other.clone()));
        assert_eq!(r(None, true), Some("main".into()));
        assert_eq!(r(Some("2.0bpw"), true), Some("2.0bpw".into()));
        assert_eq!(r(Some(&other), true), Some(other.clone()));
        assert_eq!(
            r(Some("../x"), false),
            Some("../x".into()),
            "never read outside refs/"
        );
        // A repo the hub lacks: the Hub's main.
        let none = resolve_revision(t.path(), "org/new", "model", None, false);
        assert_eq!(none, None);
        // Every ref naming a commit, nested ones too.
        assert_eq!(refs_naming(&refs, &old), vec!["keep/x", "main"]);
        assert_eq!(refs_naming(&refs, &other), vec!["2.0bpw"]);
        assert_eq!(keep_ref("main", &old), "keep/sparknest-main-aaaaaaa");
        assert_eq!(keep_ref("a/b", &old), "keep/sparknest-a-b-aaaaaaa");
        assert_eq!("keep".parse::<Previous>(), Ok(Previous::Keep));
        assert!("drop".parse::<Previous>().is_err());
        assert_eq!(
            serde_json::from_str::<Previous>("\"replace\"").unwrap(),
            Previous::Replace
        );
    }

    #[test]
    fn hf_sizes_parse() {
        assert_eq!(super::parse_size("548.1M"), 548_100_000);
        assert_eq!(super::parse_size("445.0"), 445);
        assert_eq!(super::parse_size("8.1K"), 8_100);
        assert_eq!(super::parse_size("1.5T"), 1_500_000_000_000);
    }

    #[test]
    fn targets_are_what_hf_expects() {
        use super::rm_target;
        assert_eq!(rm_target("hf:Qwen/Qwen3-8B"), "model/Qwen/Qwen3-8B");
        assert_eq!(rm_target("Qwen/Qwen3-8B"), "model/Qwen/Qwen3-8B");
        assert_eq!(rm_target("gpt2"), "model/gpt2");
        assert_eq!(rm_target("datasets/cais/mmlu"), "dataset/cais/mmlu");
        assert_eq!(rm_target("dataset/cais/mmlu"), "dataset/cais/mmlu");
        assert_eq!(rm_target("hf-dataset:cais/mmlu"), "dataset/cais/mmlu");
        assert_eq!(rm_target("hf:org/m@main"), "model/org/m");
    }

    #[test]
    fn repo_refs_parse_from_ids_and_links() {
        use super::{RepoRef, parse_repo_ref as p};
        let r = |repo: &str, v: Option<&str>, dataset: bool| RepoRef {
            repo: repo.into(),
            revision: v.map(str::to_string),
            dataset,
        };
        let q = "turboderp/Qwen3-0.6B-exl3";
        assert_eq!(p(q), r(q, None, false));
        assert_eq!(p("hf:org/m@3.0bpw"), r("org/m", Some("3.0bpw"), false));
        assert_eq!(
            p("https://huggingface.co/turboderp/Qwen3-0.6B-exl3/tree/2.75bpw_H5"),
            r(q, Some("2.75bpw_H5"), false)
        );
        assert_eq!(
            p("https://huggingface.co/turboderp/Qwen3-0.6B-exl3/tree/3.0bpw/sub/dir?x=1"),
            r(q, Some("3.0bpw"), false)
        );
        assert_eq!(
            p("huggingface.co/org/m/blob/main/config.json"),
            r("org/m", Some("main"), false)
        );
        assert_eq!(p("https://huggingface.co/org/m/"), r("org/m", None, false));
        assert_eq!(
            p("https://huggingface.co/datasets/cais/mmlu/tree/v2"),
            r("cais/mmlu", Some("v2"), true)
        );
        assert_eq!(
            p("hf-dataset:cais/mmlu@v2"),
            r("cais/mmlu", Some("v2"), true)
        );
        assert_eq!(p("gpt2"), r("gpt2", None, false));
        assert_eq!(
            p("https://huggingface.co/gpt2/tree/main"),
            r("gpt2", Some("main"), false)
        );
        assert_eq!(p("org/m@"), r("org/m", None, false));
        // A repo whose name is "tree" is still a repo.
        assert_eq!(p("org/tree"), r("org/tree", None, false));
    }
}

// ------------------------------------------------------------ fetch driver
//
// Downloads go through `sparknest-hf-fetch` (tools/hf-fetch), a small
// Python program run with the interpreter of the `hf` command, so it uses
// the same huggingface_hub and hf_xet. It plans a repo (its files and sizes
// at one commit) and fetches a list of files one after another, reporting
// bytes as they arrive. The host that runs it writes the files through its
// mount, so that is where their first copy lands.

/// The Python interpreter of the `hf` command (from its `#!` line).
pub fn hf_python(hf: &Path) -> Option<PathBuf> {
    let head = std::fs::read(hf).ok()?;
    let line = head.split(|b| *b == b'\n').next()?;
    let line = std::str::from_utf8(line).ok()?.strip_prefix("#!")?.trim();
    // `#!/usr/bin/env python3` names the interpreter after env.
    let mut words = line.split_whitespace();
    let first = words.next()?;
    let py = if first.ends_with("/env") {
        words.next()?
    } else {
        first
    };
    let p = PathBuf::from(py);
    if p.is_absolute() {
        p.is_file().then_some(p)
    } else {
        std::env::var_os("PATH").and_then(|path| {
            std::env::split_paths(&path)
                .map(|d| d.join(py))
                .find(|c| c.is_file())
        })
    }
}

/// The driver: `$SPARKNEST_HF_FETCH`, beside this executable, or in
/// `../libexec/sparknest/` (the Homebrew layout). Beside the path the
/// daemon was started by, too: `current_exe` resolves Homebrew's
/// `opt/sparknest` link to the versioned keg, which an upgrade deletes
/// while the old daemon still runs; the unresolved path follows the link
/// to the new keg.
pub fn fetch_driver() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("SPARKNEST_HF_FETCH") {
        let p = PathBuf::from(p);
        return p.is_file().then_some(p);
    }
    let started = std::env::args_os()
        .next()
        .map(PathBuf::from)
        .filter(|p| p.is_absolute());
    std::env::current_exe()
        .ok()
        .into_iter()
        .chain(started)
        .filter_map(|exe| exe.parent().map(Path::to_path_buf))
        .flat_map(|dir| {
            [
                dir.join("sparknest-hf-fetch"),
                dir.join("../libexec/sparknest/sparknest-hf-fetch"),
            ]
        })
        .find(|p| p.is_file())
}

/// The interpreter and driver to run, or why there are none.
pub fn driver(hf: Option<&Path>) -> NestResult<(PathBuf, PathBuf)> {
    let hf = hf
        .map(Path::to_path_buf)
        .filter(|p| p.is_file())
        .or_else(find_hf)
        .ok_or_else(|| NestError::Invalid("hf is not installed on this host".into()))?;
    let py = hf_python(&hf).ok_or_else(|| {
        NestError::Invalid(format!("cannot tell which Python runs {}", hf.display()))
    })?;
    let drv = fetch_driver().ok_or_else(|| {
        NestError::Invalid("sparknest-hf-fetch is not installed beside sparknestd".into())
    })?;
    Ok((py, drv))
}

/// Hub downloads running from one node, by (kind, repo, commit).
#[derive(Default)]
pub struct Running(std::collections::HashMap<(String, String, String), u64>);

impl Running {
    /// The job for `key`: the one already running (`live` says whether it
    /// still is), joined, or a new id from `next`. True when joined.
    pub fn claim(
        &mut self,
        key: &(String, String, String),
        live: impl FnOnce(u64) -> bool,
        next: impl FnOnce() -> u64,
    ) -> (u64, bool) {
        if let Some(&j) = self.0.get(key)
            && live(j)
        {
            return (j, true);
        }
        let j = next();
        self.0.insert(key.clone(), j);
        (j, false)
    }

    /// `job` ended; forget it unless a later one took its key.
    pub fn release(&mut self, key: &(String, String, String), job: u64) {
        if self.0.get(key) == Some(&job) {
            self.0.remove(key);
        }
    }
}

/// A repo at one commit: its files and their sizes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepoPlan {
    pub sha: String,
    pub files: Vec<PlanFile>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlanFile {
    pub name: String,
    pub size: u64,
    /// Its blob's name in a repo's `blobs/` (an LFS file's sha256, else its
    /// git blob id): a file whose blob the hub already has (another revision
    /// shares it) is only linked, never fetched. Absent from older drivers.
    #[serde(default)]
    pub blob: Option<String>,
}

/// List `repo` at `revision` (default: its main branch) on the Hub.
pub async fn repo_plan(
    hf: Option<&Path>,
    mount_hub: &Path,
    repo: &str,
    kind: &str,
    revision: Option<&str>,
) -> NestResult<RepoPlan> {
    let (py, drv) = driver(hf)?;
    let mut cmd = tokio::process::Command::new(py);
    cmd.arg(drv)
        .args(["plan", repo, "--repo-type", repo_type(kind)]);
    if let Some(r) = revision {
        cmd.args(["--revision", r]);
    }
    hf_env(&mut cmd, mount_hub);
    let v = hf_json(cmd, "sparknest-hf-fetch plan").await?;
    serde_json::from_value(v).map_err(|e| NestError::Io(format!("unexpected plan: {e}")))
}

/// A repo's branches and tags on the Hub, each with its commit.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RepoRefs {
    pub branches: Vec<HubRef>,
    pub tags: Vec<HubRef>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HubRef {
    pub name: String,
    pub sha: String,
}

/// List `repo`'s branches and tags on the Hub.
pub async fn repo_refs(mount_hub: &Path, repo: &str, kind: &str) -> NestResult<RepoRefs> {
    let (py, drv) = driver(None)?;
    let mut cmd = tokio::process::Command::new(py);
    cmd.arg(drv)
        .args(["refs", repo, "--repo-type", repo_type(kind)]);
    hf_env(&mut cmd, mount_hub);
    let v = hf_json(cmd, "sparknest-hf-fetch refs").await?;
    serde_json::from_value(v).map_err(|e| NestError::Io(format!("unexpected refs: {e}")))
}

/// One host's share of a download, as it goes.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FetchProgress {
    pub files: Vec<FetchFile>,
    pub finished: bool,
    pub cancelled: bool,
    /// The driver itself failed (not one file).
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FetchFile {
    pub name: String,
    pub size: u64,
    pub done: u64,
    pub state: FetchState,
    pub error: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FetchState {
    #[default]
    Queued,
    Running,
    Done,
    Failed,
}

impl FetchProgress {
    pub fn new(files: &[(String, u64)]) -> FetchProgress {
        FetchProgress {
            files: files
                .iter()
                .map(|(name, size)| FetchFile {
                    name: name.clone(),
                    size: *size,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    /// Apply one line the driver printed; false if it was not one of its
    /// reports.
    pub fn apply(&mut self, line: &str) -> bool {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
            return false;
        };
        let Some(name) = v["file"].as_str() else {
            return false;
        };
        let Some(f) = self.files.iter_mut().find(|f| f.name == name) else {
            return false;
        };
        if let Some(e) = v["error"].as_str() {
            f.state = FetchState::Failed;
            f.error = e.to_string();
        } else if v["ok"].as_bool() == Some(true) {
            f.state = FetchState::Done;
            f.done = f.size.max(f.done);
        } else if let Some(d) = v["done"].as_u64() {
            f.state = FetchState::Running;
            f.done = d;
            if let Some(t) = v["total"].as_u64().filter(|t| *t > 0) {
                f.size = t;
            }
        }
        true
    }

    pub fn done_bytes(&self) -> u64 {
        self.files.iter().map(|f| f.done.min(f.size)).sum()
    }
}

/// Fetch `progress`'s files of `repo` at commit `sha` into the hub through
/// this host's mount, one after another, until done or cancelled.
pub async fn fetch_files(
    hf: Option<&Path>,
    mount_hub: &Path,
    repo: &str,
    kind: &str,
    sha: &str,
    progress: Arc<Mutex<FetchProgress>>,
) -> NestResult<()> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let (py, drv) = driver(hf)?;
    let mut cmd = tokio::process::Command::new(py);
    cmd.arg(drv)
        .args([
            "fetch",
            repo,
            "--repo-type",
            repo_type(kind),
            "--revision",
            sha,
        ])
        .arg("--cache-dir")
        .arg(mount_hub)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    hf_env(&mut cmd, mount_hub);
    let mut child =
        spawn(&mut cmd).map_err(|e| NestError::Io(format!("running sparknest-hf-fetch: {e}")))?;
    let names: String = progress
        .lock()
        .files
        .iter()
        .map(|f| format!("{}\n", f.name))
        .collect();
    let mut stdin = child.stdin.take().expect("piped");
    stdin
        .write_all(names.as_bytes())
        .await
        .map_err(|e| NestError::Io(e.to_string()))?;
    drop(stdin);
    let mut stderr = child.stderr.take().expect("piped");
    let tail = tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf).await;
        buf
    });
    let mut lines = tokio::io::BufReader::new(child.stdout.take().expect("piped")).lines();
    loop {
        tokio::select! {
            l = lines.next_line() => match l {
                Ok(Some(l)) => { progress.lock().apply(&l); }
                _ => break,
            },
            _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => {}
        }
        if progress.lock().cancelled {
            let _ = child.kill().await;
            return Err(NestError::Io("cancelled".into()));
        }
    }
    let status = child
        .wait()
        .await
        .map_err(|e| NestError::Io(e.to_string()))?;
    if !status.success() {
        let err = tail.await.unwrap_or_default();
        let err = String::from_utf8_lossy(&err);
        let msg = err
            .lines()
            .rfind(|l| !l.trim().is_empty())
            .unwrap_or("failed")
            .to_string();
        return Err(NestError::Io(format!("sparknest-hf-fetch: {msg}")));
    }
    Ok(())
}

/// Hosts to fetch files on, each with room to fill (free space above its
/// margin) and what it was given so far.
#[derive(Clone, Debug)]
pub struct FetchHost {
    pub name: String,
    pub room: u64,
}

/// Assign files to hosts: largest first, each to the host with the least
/// assigned so far that has room for it. Returns host indexes per file (in
/// the order given), or None for a file no host has room for.
pub fn assign_files(files: &[(String, u64)], hosts: &[FetchHost]) -> Vec<Option<usize>> {
    let mut order: Vec<usize> = (0..files.len()).collect();
    order.sort_by(|&a, &b| {
        files[b]
            .1
            .cmp(&files[a].1)
            .then(files[a].0.cmp(&files[b].0))
    });
    let mut given = vec![0u64; hosts.len()];
    let mut out = vec![None; files.len()];
    for i in order {
        let size = files[i].1;
        let best = (0..hosts.len())
            .filter(|&h| hosts[h].room.saturating_sub(given[h]) >= size)
            .min_by_key(|&h| (given[h], h));
        if let Some(h) = best {
            given[h] += size;
            out[i] = Some(h);
        }
    }
    out
}

/// Which host fetches which file next: batches per host (a big file
/// alone, a host's small files together), retries, and hosts that keep
/// failing. A failed file is retried once on its host, then on another; a
/// host that fails twice in a row (it cannot reach the Hub, say) gets no
/// more files and its queued ones move to the others at once.
pub struct Schedule {
    pub hosts: Vec<FetchHost>,
    /// Bytes and files each host is to hold (assigned, plus moved in,
    /// minus moved out).
    pub given: Vec<u64>,
    pub given_files: Vec<u64>,
    pub bad: Vec<bool>,
    strikes: Vec<u32>,
    queue: std::collections::VecDeque<(usize, Vec<(String, u64)>)>,
    attempts: std::collections::HashMap<String, u32>,
    /// Files given up on.
    pub failed: Vec<String>,
    /// What people should know (hosts dropped).
    pub notes: Vec<String>,
}

/// Files below this go in one batch per host.
const SMALL_FILE: u64 = 64 << 20;
/// Failures in a row that drop a host.
const STRIKES: u32 = 2;

impl Schedule {
    pub fn new(
        hosts: Vec<FetchHost>,
        files: &[(String, u64)],
        assigned: &[Option<usize>],
    ) -> Schedule {
        let n = hosts.len();
        let mut given = vec![0u64; n];
        let mut given_files = vec![0u64; n];
        let mut small: std::collections::BTreeMap<usize, Vec<(String, u64)>> = Default::default();
        let mut big: Vec<(usize, (String, u64))> = Vec::new();
        for (f, a) in files.iter().zip(assigned) {
            let Some(h) = *a else { continue };
            given[h] += f.1;
            given_files[h] += 1;
            if f.1 >= SMALL_FILE {
                big.push((h, f.clone()));
            } else {
                small.entry(h).or_default().push(f.clone());
            }
        }
        big.sort_by_key(|b| std::cmp::Reverse(b.1.1));
        let mut queue: std::collections::VecDeque<_> = small.into_iter().collect();
        queue.extend(big.into_iter().map(|(h, f)| (h, vec![f])));
        Schedule {
            hosts,
            given,
            given_files,
            bad: vec![false; n],
            strikes: vec![0; n],
            queue,
            attempts: Default::default(),
            failed: Vec::new(),
            notes: Vec::new(),
        }
    }

    /// The next batch to start, never on a dropped host.
    pub fn next_batch(&mut self) -> Option<(usize, Vec<(String, u64)>)> {
        while let Some((h, files)) = self.queue.pop_front() {
            if !self.bad[h] {
                return Some((h, files));
            }
            for f in files {
                self.move_away(h, f);
            }
        }
        None
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn done(&mut self, host: usize) {
        self.strikes[host] = 0;
    }

    /// `file` failed on `host` (or the host could not be asked).
    pub fn failed(&mut self, host: usize, file: (String, u64), why: &str) {
        let n = {
            let a = self.attempts.entry(file.0.clone()).or_default();
            *a += 1;
            *a
        };
        self.strikes[host] += 1;
        if self.strikes[host] >= STRIKES && !self.bad[host] {
            self.bad[host] = true;
            self.notes.push(format!(
                "{}: {} fetches failed in a row ({why}); its files go to other hosts",
                self.hosts[host].name, self.strikes[host]
            ));
            // Its queued files move now, not when their turn comes.
            let mine: Vec<_> = self
                .queue
                .iter()
                .filter(|(h, _)| *h == host)
                .cloned()
                .collect();
            self.queue.retain(|(h, _)| *h != host);
            for (_, fs) in mine {
                for f in fs {
                    self.move_away(host, f);
                }
            }
        }
        if n >= 3 {
            self.failed.push(file.0);
        } else if n == 1 && !self.bad[host] {
            self.queue.push_back((host, vec![file]));
        } else {
            self.move_away(host, file);
        }
    }

    /// Give `file` to the least loaded other good host with room.
    fn move_away(&mut self, from: usize, file: (String, u64)) {
        let to = (0..self.hosts.len())
            .filter(|&h| h != from && !self.bad[h])
            .filter(|&h| self.hosts[h].room.saturating_sub(self.given[h]) >= file.1)
            .min_by_key(|&h| self.given[h]);
        match to {
            Some(to) => {
                self.given[from] = self.given[from].saturating_sub(file.1);
                self.given[to] += file.1;
                self.given_files[from] = self.given_files[from].saturating_sub(1);
                self.given_files[to] += 1;
                self.queue.push_back((to, vec![file]));
            }
            None => self.failed.push(file.0),
        }
    }
}

#[cfg(test)]
mod fetch_tests {
    use super::*;

    #[test]
    fn files_are_spread_evenly_largest_first_within_room() {
        let gb = 1u64 << 30;
        let files: Vec<(String, u64)> = (0..6)
            .map(|i| (format!("model-{i}.safetensors"), 5 * gb))
            .chain([("config.json".to_string(), 1000)])
            .collect();
        let hosts = vec![
            FetchHost {
                name: "a".into(),
                room: 100 * gb,
            },
            FetchHost {
                name: "b".into(),
                room: 100 * gb,
            },
            FetchHost {
                name: "c".into(),
                room: 7 * gb,
            },
        ];
        let got = assign_files(&files, &hosts);
        let per = |h| got.iter().filter(|g| **g == Some(h)).count();
        // c has room for one shard; a and b share the rest evenly.
        assert_eq!(per(2), 2, "{got:?}"); // one shard and the config
        assert_eq!(per(0) + per(1), 5);
        assert!(per(0).abs_diff(per(1)) <= 1);
        // Nobody has room: unplaced.
        let none = assign_files(&[("huge".into(), 500 * gb)], &hosts);
        assert_eq!(none, vec![None]);
    }

    #[test]
    fn driver_lines_update_progress() {
        let mut p = FetchProgress::new(&[("a".into(), 100), ("b".into(), 50)]);
        assert!(p.apply(r#"{"file": "a", "done": 40, "total": 100}"#));
        assert_eq!(p.files[0].state, FetchState::Running);
        assert!(p.apply(r#"{"file": "a", "ok": true}"#));
        assert!(p.apply(r#"{"file": "b", "error": "HTTPError: 404"}"#));
        assert!(!p.apply("warning: something"));
        assert!(!p.apply(r#"{"file": "zzz", "ok": true}"#));
        assert_eq!(p.done_bytes(), 100);
        assert_eq!(p.files[1].state, FetchState::Failed);
        assert_eq!(p.files[1].error, "HTTPError: 404");
    }

    #[test]
    fn asking_again_for_a_running_download_joins_it() {
        let k = |sha: &str| ("model".to_string(), "org/a".to_string(), sha.to_string());
        let mut r = Running::default();
        assert_eq!(r.claim(&k("s1"), |_| true, || 7), (7, false));
        assert_eq!(r.claim(&k("s1"), |j| j == 7, || 8), (7, true));
        // Another commit of the same repo is its own download.
        assert_eq!(r.claim(&k("s2"), |_| true, || 9), (9, false));
        // A cancelled or finished one is not joined; a new one starts.
        assert_eq!(r.claim(&k("s1"), |_| false, || 10), (10, false));
        // The old job ending does not forget the new one.
        r.release(&k("s1"), 7);
        assert_eq!(r.claim(&k("s1"), |j| j == 10, || 11), (10, true));
        r.release(&k("s1"), 10);
        assert_eq!(r.claim(&k("s1"), |_| true, || 12), (12, false));
    }

    fn hosts(n: usize) -> Vec<FetchHost> {
        (0..n)
            .map(|i| FetchHost {
                name: format!("h{i}"),
                room: 1 << 40,
            })
            .collect()
    }

    #[test]
    fn a_host_that_keeps_failing_is_dropped_and_its_files_move() {
        let gb = 1u64 << 30;
        let files: Vec<(String, u64)> = (0..6).map(|i| (format!("f{i}"), gb)).collect();
        let assigned: Vec<Option<usize>> = (0..6).map(|i| Some(i % 2)).collect();
        let mut s = Schedule::new(hosts(2), &files, &assigned);
        // Host 1 cannot reach the Hub: its first file fails twice.
        let mut on = std::collections::HashMap::new();
        while let Some((h, fs)) = s.next_batch() {
            for f in fs {
                *on.entry(h).or_insert(0) += 1;
                if h == 1 {
                    s.failed(h, f, "LocalEntryNotFoundError");
                } else {
                    s.done(h);
                }
            }
        }
        assert!(s.bad[1] && !s.bad[0]);
        assert!(
            s.failed.is_empty(),
            "everything ended up on host 0: {:?}",
            s.failed
        );
        assert_eq!(on[&0], 6, "{on:?}");
        assert_eq!(on[&1], 2, "host 1 was tried twice, then dropped");
        assert_eq!(s.given, vec![6 * gb, 0]);
        assert_eq!(s.given_files, vec![6, 0]);
        assert!(s.notes[0].starts_with("h1: 2 fetches failed"));
    }

    #[test]
    fn one_failure_retries_on_the_same_host_and_all_bad_gives_up() {
        let mut s = Schedule::new(hosts(2), &[("a".into(), 100 << 20)], &[Some(0)]);
        let (h, fs) = s.next_batch().unwrap();
        s.failed(h, fs[0].clone(), "timeout");
        assert_eq!(
            s.next_batch().unwrap().0,
            0,
            "a single failure stays on its host"
        );
        // Both hosts fail: given up after three tries, not lost silently.
        let mut s = Schedule::new(hosts(2), &[("a".into(), 100 << 20)], &[Some(0)]);
        while let Some((h, fs)) = s.next_batch() {
            for f in fs {
                s.failed(h, f, "down");
            }
        }
        assert_eq!(s.failed, vec!["a".to_string()]);
    }
}

#[cfg(test)]
mod move_cancel_and_record_tests {
    use super::*;

    #[test]
    fn move_option_deserializes_and_cancelled_message_reflects_actual_state() {
        let opts: HfImportOptions = serde_json::from_value(serde_json::json!({
            "src": "/tmp/hf",
            "hub": "/hub",
            "move": true,
        }))
        .unwrap();
        assert!(opts.r#move);

        let untouched = SwapResult::default();
        assert_eq!(
            cancelled_message(&untouched, 2),
            "cancelled; repos already imported stay, sources untouched"
        );

        let partial = SwapResult {
            moved: vec![PathBuf::from("/cache/models--org--a")],
            ..Default::default()
        };
        let msg = cancelled_message(&partial, 2);
        assert!(
            msg.contains("org/a") && msg.contains("(the rest left alone)"),
            "{msg}"
        );

        let aside_only = SwapResult {
            aside_left: Some(PathBuf::from("/home/.hub.sparknest-moved-7")),
            error: Some(std::io::Error::other("swap-back failed")),
            ..Default::default()
        };
        let msg = cancelled_message(&aside_only, 1);
        assert!(msg.contains("/home/.hub.sparknest-moved-7"), "{msg}");
    }

    #[test]
    fn record_swap_reports_aside_left_kept_unremoved_and_shared_blobs() {
        let outcomes = Mutex::new(vec![RepoOutcome {
            repo: "org/a".into(),
            status: "done".into(),
            ..Default::default()
        }]);
        let progress = Mutex::new(ImportProgress::default());
        let notes = Mutex::new(Vec::new());
        let swapped = SwapResult {
            aside_left: Some(PathBuf::from("/home/.hub.sparknest-moved-7")),
            kept_asides: vec![(
                PathBuf::from("/home/hub/models--org--b"),
                "1 unimported".into(),
            )],
            unremoved_asides: vec![(PathBuf::from("/home/.a.sparknest-moved-7"), "EACCES".into())],
            shared_blobs_left: Some(PathBuf::from("/home/hub/blobs")),
            leftovers: vec![PathBuf::from("/home/.hub.sparknest-moved-1")],
            error: Some(std::io::Error::other(
                "restore from /home/.hub.sparknest-moved-7 failed",
            )),
            ..Default::default()
        };
        record_swap(
            &outcomes,
            &[(0, PathBuf::from("/home/hub/models--org--a"))],
            &swapped,
            &progress,
            &notes,
        );
        let n = notes.lock();
        assert!(
            n.iter()
                .any(|s| s.contains("original files preserved at /home/.hub.sparknest-moved-7")),
            "{n:?}"
        );
        assert!(
            n.iter()
                .any(|s| s.contains("kept /home/hub/models--org--b")),
            "{n:?}"
        );
        assert!(
            n.iter()
                .any(|s| s.contains("old tree left at /home/.a.sparknest-moved-7")),
            "{n:?}"
        );
        assert!(
            n.iter()
                .any(|s| s.contains("shared blobs left at /home/hub/blobs")),
            "{n:?}"
        );
        assert!(
            n.iter()
                .any(|s| s.contains("leftover from an earlier move")),
            "{n:?}"
        );
        assert!(
            progress
                .lock()
                .errors
                .iter()
                .any(|e| e.contains("/home/.hub.sparknest-moved-7"))
        );
    }
}
