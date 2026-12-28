//! Import a local directory tree into the namespace without copying data
//! (runs on the node that holds the source).
//!
//! Per batch of regular files: reserve file ids, hard-link each source into
//! the object store under its final id, commit the entries (STABLE,
//! generation 1, one live copy here), then with `move` unlink the sources.
//! A crash leaves at most an extra link (deleted by reconciliation) or a
//! source that was already imported (re-running skips it). Directories and
//! symlinks (targets verbatim, so Hugging Face's relative links keep
//! working) are recreated; other file types are skipped.
//!
//! When a source is on another filesystem than the store and `copy` is set,
//! the file is copied straight into the store instead of linked (one pass,
//! no FUSE round trips); smaller batches keep the metadata close behind.
//! `import_entries` imports an explicit list of files to namespace paths
//! (used by `nest hf import` to put blobs where huggingface_hub looks),
//! into this host's store or, as its gateway, into an archive store
//! (ADR-055): the object goes into the archive's objects, and the entry is
//! committed together with the archive's copy and without one here.

use crate::selector;
use nest_data::{Archive, Claim, Found, Vfs};
use nest_meta::{Command, Reply, SealPolicy, query};
use nest_store::ObjectKey;
pub use nest_types::move_guard::{
    ProtectedKind, ProtectedRoot, check_hf_import_move_with_roots, check_move_source_with_roots,
    check_move_tree_with_roots, check_not_fuse_path,
};
use nest_types::{FileId, FileKind, NestError, NestResult, StoreId, Timestamp};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SealMode {
    None,
    All,
    /// Seal files below a directory named `blobs` (Hugging Face blobs;
    /// `refs/` and `trees/` stay writable, as huggingface_hub rewrites them).
    Blobs,
    /// Follow the destination's seal policy: `blobs` under
    /// rename-from-incomplete, `all` under on-finalize, else none.
    Auto,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImportOptions {
    pub src: PathBuf,
    /// Namespace directory to import into (created if missing).
    pub dst: String,
    #[serde(default)]
    pub r#move: bool,
    #[serde(default = "auto")]
    pub seal: SealMode,
    /// Copy files that cannot be hard-linked (another filesystem).
    #[serde(default)]
    pub copy: bool,
}

fn auto() -> SealMode {
    SealMode::Auto
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ImportProgress {
    pub files: u64,
    pub bytes: u64,
    /// Blobs the namespace already had: this node's file became a copy of
    /// them (hard link, nothing copied).
    #[serde(default)]
    pub adopted: u64,
    #[serde(default)]
    pub adopted_bytes: u64,
    pub dirs: u64,
    pub symlinks: u64,
    pub skipped: u64,
    pub errors: Vec<String>,
    pub finished: bool,
    /// Regular files and bytes found under the source before starting.
    #[serde(default)]
    pub total_files: u64,
    #[serde(default)]
    pub total_bytes: u64,
    /// Stop at the next file; what was imported stays.
    #[serde(default)]
    pub cancelled: bool,
    /// Bytes copied (not linked) so far, counted as they are written.
    #[serde(default)]
    pub copied_bytes: u64,
    /// Spread imports: files and bytes handed to other hosts (their copy
    /// live, this host's staging copy gone), and those kept here.
    #[serde(default)]
    pub spread_files: u64,
    #[serde(default)]
    pub spread_bytes: u64,
    #[serde(default)]
    pub kept_files: u64,
}

impl ImportProgress {
    /// Files and bytes dealt with so far (imported, adopted or skipped).
    pub fn done(&self) -> (u64, u64) {
        (
            self.files + self.adopted + self.skipped,
            self.bytes + self.adopted_bytes + self.copied_bytes,
        )
    }
}

/// Count regular files and bytes under `dir` (for progress).
fn scan(dir: &std::path::Path) -> (u64, u64) {
    let (mut files, mut bytes) = (0, 0);
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in rd.flatten() {
            let Ok(md) = e.path().symlink_metadata() else {
                continue;
            };
            if md.is_dir() {
                stack.push(e.path());
            } else if md.is_file() {
                files += 1;
                bytes += md.len();
            }
        }
    }
    (files, bytes)
}

const BATCH: usize = 256;
/// Flush a batch of copies once this many bytes are waiting.
const COPY_BATCH_BYTES: u64 = 4 << 30;

/// Files under `blobs/` that are not content: the shared-blob layout's
/// `.refs` hints and marker, which huggingface_hub rewrites in place.
fn mutable_blob_sidecar(name: &[u8]) -> bool {
    name.starts_with(b".") || name.ends_with(b".refs")
}

struct Pending {
    src: PathBuf,
    parent: FileId,
    name: Vec<u8>,
    perm: u32,
    size: u64,
    mtime: Timestamp,
    seal: bool,
}

fn sql(e: rusqlite::Error) -> NestError {
    NestError::Io(format!("metadata: {e}"))
}

async fn ensure_dir(vfs: &Vfs, parent: FileId, name: &[u8]) -> NestResult<(FileId, bool)> {
    let existing = vfs
        .data()
        .with_reader(|c| query::lookup(c, parent, name))
        .map_err(sql)?;
    if let Some(id) = existing {
        return Ok((id, false));
    }
    match vfs.mkdir(parent, name, 0o755).await {
        Ok(a) => Ok((a.id, true)),
        Err(NestError::Exists) => {
            let id = vfs
                .data()
                .with_reader(|c| query::lookup(c, parent, name))
                .map_err(sql)?;
            id.map(|i| (i, false)).ok_or(NestError::Exists)
        }
        Err(e) => Err(e),
    }
}

/// The file that `file`, a repo's blob in directory `dir`, stands for:
/// itself, or the one in the hub's shared store when it is a link as
/// huggingface_hub ≥ 1.32 leaves them (`<hub>/<repo>/blobs/<etag>` →
/// `<hub>/blobs/xx/<xet>`, ADR-010). A link to anything else is an error.
fn stored_blob(vfs: &Vfs, dir: FileId, file: FileId) -> NestResult<FileId> {
    let bad = |target: &str, why: &str| {
        NestError::Invalid(format!("its blob in the hub is a link to {target}, {why}"))
    };
    vfs.data()
        .with_reader(|c| {
            let Some(target) = query::readlink(c, file)? else {
                return Ok(Ok(file));
            };
            let target = String::from_utf8_lossy(&target).into_owned();
            // hf writes relative links only.
            if target.starts_with('/') {
                return Ok(Err(bad(&target, "an absolute path")));
            }
            let dir = query::path_of(c, dir)?.unwrap_or_default();
            let dir = String::from_utf8_lossy(&dir).into_owned();
            let Ok((id, mut at)) = selector::resolve_path(c, &format!("{dir}/{target}")) else {
                return Ok(Err(bad(&target, "which is not found")));
            };
            let shared = dir
                .strip_suffix("/blobs")
                .and_then(|repo| repo.rsplit_once('/'))
                .and_then(|(hub, _)| selector::resolve_path(c, &format!("{hub}/blobs")).ok())
                .map(|(id, _)| id);
            let is_file = query::getattr(c, id)?.is_some_and(|a| a.kind == FileKind::Regular);
            while is_file && Some(at) != shared {
                match query::dir_parent(c, at)? {
                    Some(up) if up != at => at = up,
                    _ => break,
                }
            }
            Ok(if is_file && Some(at) == shared {
                Ok(id)
            } else {
                Err(bad(&target, "not to a file in the hub's shared store"))
            })
        })
        .map_err(sql)?
}

/// Gather every SparkNest-owned filesystem root on this host that
/// `import --move` must never move from, move inside, or move a parent of:
/// `state_dir`, split `data_dir`, local disk stores, gateway archive stores,
/// and the configured mountpoint (even if currently unmounted).
pub fn protected_roots(vfs: &Vfs, mountpoint: Option<&str>) -> Vec<ProtectedRoot> {
    let data = vfs.data();
    let state_dir = data.state_dir().to_path_buf();
    let mut roots = vec![ProtectedRoot::new(
        ProtectedKind::StateDir,
        state_dir.clone(),
    )];
    let data_dir = data.store().root().to_path_buf();
    if data_dir != state_dir {
        roots.push(ProtectedRoot::new(ProtectedKind::DataDir, data_dir));
    }
    for (_id, name, path) in data.disk_rows() {
        roots.push(ProtectedRoot::new(
            ProtectedKind::DiskStore(name),
            PathBuf::from(path),
        ));
    }
    for (_id, name, path) in data.gateway_archive_rows() {
        roots.push(ProtectedRoot::new(
            ProtectedKind::ArchiveStore(name),
            PathBuf::from(path),
        ));
    }
    if let Some(mp) = mountpoint.filter(|m| !m.is_empty()) {
        roots.push(ProtectedRoot::new(
            ProtectedKind::Mountpoint,
            PathBuf::from(mp),
        ));
    }
    roots
}

/// Fail closed unless `path` can be resolved and confirmed not to lie on a
/// FUSE filesystem or carry SparkNest store markers (catching the SparkNest
/// mount itself, symlinks to it, bind mounts of it, and marked store dirs).
pub fn check_move_source(path: &Path) -> NestResult<PathBuf> {
    check_move_source_with_roots(path, &[])
}

/// Fail closed unless `path` can be resolved and confirmed not to overlap this
/// daemon's state/data/disk/archive folders, configured mountpoint, active
/// FUSE mounts, bind mounts of protected roots, or FUSE filesystems (#1530).
pub fn check_move_source_for_vfs(
    path: &Path,
    vfs: &Vfs,
    mountpoint: Option<&str>,
) -> NestResult<PathBuf> {
    let roots = protected_roots(vfs, mountpoint);
    check_move_source_with_roots(path, &roots)
}

pub async fn run(
    vfs: Arc<Vfs>,
    opts: ImportOptions,
    progress: Arc<Mutex<ImportProgress>>,
) -> NestResult<()> {
    run_with_mountpoint(vfs, opts, None, progress).await
}

pub async fn run_with_mountpoint(
    vfs: Arc<Vfs>,
    opts: ImportOptions,
    mountpoint: Option<&str>,
    progress: Arc<Mutex<ImportProgress>>,
) -> NestResult<()> {
    let src = if opts.r#move {
        let roots = protected_roots(&vfs, mountpoint);
        let check_src = opts.src.clone();
        tokio::task::spawn_blocking(move || {
            let real = check_move_source_with_roots(&check_src, &roots)?;
            let root_md = std::fs::metadata(&real)
                .map_err(|e| NestError::Invalid(format!("{}: {e}", real.display())))?;
            if !root_md.is_dir() {
                return Err(NestError::Invalid(
                    "import source must be a directory".into(),
                ));
            }
            check_move_tree_with_roots(&real, root_md.dev(), &roots)?;
            Ok::<_, NestError>(real)
        })
        .await
        .map_err(|e| NestError::Io(e.to_string()))??
    } else {
        let src_md = std::fs::metadata(&opts.src)
            .map_err(|e| NestError::Invalid(format!("{}: {e}", opts.src.display())))?;
        if !src_md.is_dir() {
            return Err(NestError::Invalid(
                "import source must be a directory".into(),
            ));
        }
        opts.src.clone()
    };
    run_checked(vfs, src, opts, progress).await
}

/// Internal import used exclusively by `Node::mount_with_rescue` (ADR-027) to
/// move files rescued from a bare mountpoint out of
/// `<state_dir>/unmounted-<stamp>` into `/.lost+found/`.
///
/// Strictly requires `opts.src` to be a direct child of `state_dir` whose name
/// starts with `unmounted-`, while still enforcing FUSE and non-state-dir
/// store/mount protections.
pub async fn run_rescued(
    vfs: Arc<Vfs>,
    opts: ImportOptions,
    mountpoint: Option<&str>,
    progress: Arc<Mutex<ImportProgress>>,
) -> NestResult<()> {
    let state_dir = vfs.data().state_dir().to_path_buf();
    let other_roots: Vec<ProtectedRoot> = protected_roots(&vfs, mountpoint)
        .into_iter()
        .filter(|r| r.kind != ProtectedKind::StateDir)
        .collect();
    let check_src = opts.src.clone();
    let src = tokio::task::spawn_blocking(move || {
        let state_real = std::fs::canonicalize(&state_dir).map_err(|e| {
            NestError::Invalid(format!(
                "cannot verify rescue state_dir {}: {e}",
                state_dir.display()
            ))
        })?;
        let real = std::fs::canonicalize(&check_src).map_err(|e| {
            NestError::Invalid(format!(
                "cannot verify rescued import source {}: {e}",
                check_src.display()
            ))
        })?;
        let valid_rescue_child = real.parent() == Some(state_real.as_path())
            && real
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("unmounted-"));
        if !valid_rescue_child {
            return Err(NestError::Invalid(format!(
                "refusing rescued import from {}: expected direct <state_dir>/unmounted-* child",
                real.display()
            )));
        }
        let root_md = std::fs::metadata(&real)
            .map_err(|e| NestError::Invalid(format!("{}: {e}", real.display())))?;
        if !root_md.is_dir() {
            return Err(NestError::Invalid(
                "rescued import source must be a directory".into(),
            ));
        }
        // Validate against FUSE, mountpoints, split data_dir, disks, archives
        // (without triggering on state_dir's own `.sparknest-host` ancestor).
        check_not_fuse_path(&real)?;
        check_move_tree_with_roots(&real, root_md.dev(), &other_roots)?;
        Ok::<_, NestError>(real)
    })
    .await
    .map_err(|e| NestError::Io(e.to_string()))??;
    run_checked(vfs, src, opts, progress).await
}

async fn run_checked(
    vfs: Arc<Vfs>,
    src: PathBuf,
    opts: ImportOptions,
    progress: Arc<Mutex<ImportProgress>>,
) -> NestResult<()> {
    let scan_src = src.clone();
    let (tf, tb) = tokio::task::spawn_blocking(move || scan(&scan_src))
        .await
        .unwrap_or((0, 0));
    {
        let mut p = progress.lock();
        p.total_files = tf;
        p.total_bytes = tb;
    }
    // Destination: create along the path.
    let mut dst = FileId::ROOT;
    for comp in opts.dst.split('/').filter(|c| !c.is_empty()) {
        dst = ensure_dir(&vfs, dst, comp.as_bytes()).await?.0;
    }
    let policy = vfs
        .data()
        .with_reader(|c| query::effective_seal_policy(c, dst))
        .map_err(sql)?;
    let seal_mode = match opts.seal {
        SealMode::Auto => match policy {
            SealPolicy::RenameFromIncomplete => SealMode::Blobs,
            SealPolicy::OnFinalize => SealMode::All,
            _ => SealMode::None,
        },
        m => m,
    };
    let mut stack: Vec<(PathBuf, FileId, bool)> = vec![(src, dst, false)];
    let mut pending: Vec<Pending> = Vec::new();
    let mut dirs_seen: Vec<PathBuf> = Vec::new();
    while let Some((dir, id, in_blobs)) = stack.pop() {
        if progress.lock().cancelled {
            break;
        }
        dirs_seen.push(dir.clone());
        let entries = match std::fs::read_dir(&dir) {
            Ok(e) => e,
            Err(e) => {
                progress
                    .lock()
                    .errors
                    .push(format!("{}: {e}", dir.display()));
                continue;
            }
        };
        for e in entries.flatten() {
            if progress.lock().cancelled {
                break;
            }
            let path = e.path();
            let name = e.file_name().as_bytes().to_vec();
            let Ok(md) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            let ft = md.file_type();
            if ft.is_dir() {
                match ensure_dir(&vfs, id, &name).await {
                    Ok((child, created)) => {
                        if created {
                            progress.lock().dirs += 1;
                        }
                        stack.push((path, child, in_blobs || name == b"blobs"));
                    }
                    Err(err) => progress
                        .lock()
                        .errors
                        .push(format!("{}: {err}", path.display())),
                }
            } else if ft.is_symlink() {
                let target = std::fs::read_link(&path).map(|t| t.as_os_str().as_bytes().to_vec());
                let r = match target {
                    Ok(t) => vfs.symlink(id, &name, &t).await,
                    Err(err) => Err(NestError::Io(err.to_string())),
                };
                match r {
                    Ok(_) => {
                        progress.lock().symlinks += 1;
                        if opts.r#move {
                            let _ = std::fs::remove_file(&path);
                        }
                    }
                    Err(NestError::Exists) => progress.lock().skipped += 1,
                    Err(err) => progress
                        .lock()
                        .errors
                        .push(format!("{}: {err}", path.display())),
                }
            } else if ft.is_file() {
                if name.ends_with(b".incomplete") || name.ends_with(b".lock") {
                    progress.lock().skipped += 1; // interrupted downloads, stale locks
                    continue;
                }
                // Content-addressed blobs (named by their hash) that the
                // namespace already has: adopt this file as a local copy.
                let blob = in_blobs && !mutable_blob_sidecar(&name);
                if blob {
                    let existing = vfs
                        .data()
                        .with_reader(|c| query::lookup(c, id, &name))
                        .map_err(sql)?;
                    if let Some(file) = existing {
                        let r = match stored_blob(&vfs, id, file) {
                            Ok(file) => vfs.adopt_local(file, &path, md.len()).await,
                            Err(e) => Err(e),
                        };
                        match r {
                            Ok(adopted) => {
                                let mut p = progress.lock();
                                if adopted {
                                    p.adopted += 1;
                                    p.adopted_bytes += md.len();
                                } else {
                                    p.skipped += 1;
                                }
                                drop(p);
                                if opts.r#move {
                                    let _ = std::fs::remove_file(&path);
                                }
                            }
                            Err(err) => progress
                                .lock()
                                .errors
                                .push(format!("{}: {err}", path.display())),
                        }
                        continue;
                    }
                }
                pending.push(Pending {
                    src: path,
                    parent: id,
                    name,
                    perm: md.mode() & 0o7777,
                    size: md.len(),
                    mtime: Timestamp(md.mtime() * 1_000_000_000 + md.mtime_nsec()),
                    seal: match seal_mode {
                        SealMode::All => true,
                        SealMode::Blobs => blob,
                        _ => false,
                    },
                });
                if full(&pending) {
                    flush(&vfs, &mut pending, opts.r#move, opts.copy, None, &progress).await?;
                }
            } else {
                progress.lock().skipped += 1;
            }
        }
    }
    flush(&vfs, &mut pending, opts.r#move, opts.copy, None, &progress).await?;
    if progress.lock().cancelled {
        return Err(NestError::Io(
            "cancelled; what was imported stays, the rest of the source is untouched".into(),
        ));
    }
    if opts.r#move {
        // Remove now-empty source directories, deepest first.
        dirs_seen.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
        for d in dirs_seen {
            let _ = std::fs::remove_dir(&d);
        }
    }
    Ok(())
}

fn full(pending: &[Pending]) -> bool {
    pending.len() >= BATCH || pending.iter().map(|p| p.size).sum::<u64>() >= COPY_BATCH_BYTES
}

/// One file into whichever of `stores` (a host's own: primary, then its
/// disks) can link it, else with `copy` a copy into `stores[copy_into]`.
/// Returns the index of the store that took it and whether it was copied.
fn place_any(
    stores: &[Arc<nest_store::ObjectStore>],
    copy_into: usize,
    src: &std::path::Path,
    key: ObjectKey,
    copy: bool,
    progress: &Mutex<ImportProgress>,
) -> Result<(usize, bool), String> {
    // A hard link where one can be made (the store on the source's own
    // filesystem), then a clone (another subvolume of the same btrfs).
    for clone in [false, true] {
        for (i, st) in stores.iter().enumerate() {
            let r = if clone {
                st.reflink_from(src, key)
            } else {
                st.hard_link_from(src, key)
            };
            match r {
                Ok(_) => return Ok((i, false)),
                // Another filesystem, or one that does not clone.
                Err(e)
                    if matches!(
                        e.raw_os_error(),
                        Some(libc::EXDEV | libc::EOPNOTSUPP | libc::EINVAL)
                    ) && (clone || e.raw_os_error() == Some(libc::EXDEV)) =>
                {
                    continue;
                }
                Err(e) => return Err(format!("{}: {e}", src.display())),
            }
        }
    }
    place(&stores[copy_into], src, key, copy, progress).map(|c| (copy_into, c))
}

/// One file into the store under `key`: a hard link, or with `copy` (and
/// only when linking is impossible across filesystems) a copy. Returns
/// whether it was copied.
fn place(
    store: &nest_store::ObjectStore,
    src: &std::path::Path,
    key: ObjectKey,
    copy: bool,
    progress: &Mutex<ImportProgress>,
) -> Result<bool, String> {
    match store.link_from(src, key) {
        Ok(_) => Ok(false),
        Err(e) if e.raw_os_error() == Some(18) && copy => {
            let run = || -> std::io::Result<()> {
                let mut from = std::fs::File::open(src)?;
                let len = from.metadata()?.len();
                store.reserve_room(len)?;
                let st = store.begin_staging(key)?;
                st.presize(len)?;
                // Whole 4 MiB chunks (aligned offsets), written directly
                // through io_uring with the store's window in flight; the
                // source is read once and its pages dropped.
                const CHUNK: usize = 4 << 20;
                let mut off = 0u64;
                loop {
                    let mut buf = nest_store::uring::AlignedBuf::new(CHUNK);
                    let mut n = 0;
                    while n < CHUNK {
                        let got = std::io::Read::read(&mut from, &mut buf.as_mut_slice()[n..])?;
                        if got == 0 {
                            break;
                        }
                        n += got;
                    }
                    if n == 0 {
                        break;
                    }
                    buf.truncate(n);
                    st.write_blocking(buf, off)?;
                    off += n as u64;
                    if off % (256 << 20) < n as u64 {
                        nest_store::drop_cached(&from);
                    }
                    let mut p = progress.lock();
                    p.copied_bytes += n as u64;
                    if p.cancelled {
                        return Err(std::io::Error::other("cancelled"));
                    }
                    if n < CHUNK {
                        break;
                    }
                }
                nest_store::drop_cached(&from);
                st.flushed_blocking()?;
                st.file().set_len(off)?;
                store.commit_staging(st)?;
                Ok(())
            };
            run()
                .map(|_| true)
                .map_err(|e| format!("{}: copying: {e}", src.display()))
        }
        Err(e) => Err(match e.raw_os_error() {
            Some(18) => format!(
                "{}: not on the same filesystem as the sparknest store (import links; pass --copy to copy)",
                src.display()
            ),
            _ => format!("{}: {e}", src.display()),
        }),
    }
}

async fn flush(
    vfs: &Vfs,
    pending: &mut Vec<Pending>,
    mv: bool,
    copy: bool,
    archive: Option<&Arc<Archive>>,
    progress: &Arc<Mutex<ImportProgress>>,
) -> NestResult<()> {
    if pending.is_empty() {
        return Ok(());
    }
    let batch: Vec<Pending> = std::mem::take(pending);
    let meta = vfs.data().meta().clone();
    let first = match meta
        .propose(Command::ReserveFileIds {
            count: batch.len() as u64,
        })
        .await?
    {
        Reply::FileIds(f) => f,
        other => return Err(NestError::Io(format!("unexpected {other:?}"))),
    };
    let me = vfs.data().id();
    // Where the files can go: an archive's objects, or this host's own
    // stores, each file linked into whichever shares its filesystem (a
    // quant written on a disk links into that disk's store, ADR-077).
    let (stores, ids): (Vec<Arc<nest_store::ObjectStore>>, Vec<StoreId>) = match archive {
        Some(a) => (vec![a.store.clone()], vec![a.id]),
        None => {
            let d = vfs.data();
            std::iter::once((d.store().clone(), me.live_store()))
                .chain(d.disks().into_iter().map(|x| (x.store.clone(), x.id)))
                .unzip()
        }
    };
    // Files that must be copied go where new files go.
    let copy_into = match archive {
        Some(_) => 0,
        None => {
            let d = vfs.data().clone();
            let pick = tokio::task::spawn_blocking(move || d.pick_new_store())
                .await
                .expect("blocking task");
            ids.iter().position(|s| *s == pick).unwrap_or(0)
        }
    };
    let srcs: Vec<PathBuf> = batch.iter().map(|p| p.src.clone()).collect();
    let pr = progress.clone();
    let (sts, d, on) = (stores, vfs.data().clone(), ids.clone());
    type Linked = Result<(usize, bool, Arc<Claim>), String>;
    let linked: Vec<Linked> = tokio::task::spawn_blocking(move || {
        srcs.iter()
            .enumerate()
            .map(|(i, s)| {
                let key = ObjectKey::new(FileId(first.0 + i as u64), nest_types::Generation(1));
                let mut claims: Vec<Claim> = on
                    .iter()
                    .zip(&sts)
                    .map(|(id, st)| d.try_claim(*id, st, key).expect("a new file id"))
                    .collect();
                let (into, copied) = place_any(&sts, copy_into, s, key, copy, &pr)?;
                let claim = claims.swap_remove(into);
                claim.installed();
                Ok((into, copied, Arc::new(claim)))
            })
            .collect()
    })
    .await
    .expect("blocking task");
    let now = Timestamp::now();
    let mut cmds = Vec::new();
    let mut idx = Vec::new();
    for (i, (p, l)) in batch.iter().zip(&linked).enumerate() {
        match l {
            Ok((into, _, claim)) => {
                let file = FileId(first.0 + i as u64);
                let into = ids[*into];
                let import = Command::Import {
                    parent: p.parent,
                    name: p.name.clone(),
                    file,
                    perm: p.perm,
                    size: p.size,
                    mtime: p.mtime,
                    node: me,
                    sealed: p.seal,
                    now,
                };
                let cmd = if into == me.live_store() {
                    import
                } else {
                    // Import records a copy on this host's primary; in the
                    // same step the copy where the file really is (an
                    // archive's objects, or one of this host's disks)
                    // replaces it, so the entry is never without its one
                    // real copy. Existing commands only: hosts of any
                    // version apply it.
                    Command::Batch(vec![
                        import,
                        Command::PublishReplica {
                            file,
                            generation: nest_types::Generation(1),
                            store: into,
                        },
                        Command::RetireReplica {
                            file,
                            generation: nest_types::Generation(1),
                            store: me.live_store(),
                            allow_last: false,
                        },
                    ])
                };
                cmds.push((claim.clone(), cmd));
                idx.push(i);
            }
            Err(e) => progress.lock().errors.push(e.clone()),
        }
    }
    if cmds.is_empty() {
        return Ok(());
    }
    // Refused ones are deleted; without an answer all stay, since the
    // commit may still come.
    let results = vfs.data().publish(cmds).await?;
    let mut to_unlink = Vec::new();
    {
        let mut pr = progress.lock();
        for (r, i) in results.into_iter().zip(idx) {
            let p = &batch[i];
            let copied = matches!(linked[i], Ok((_, true, _)));
            match r {
                Ok(_) => {
                    pr.files += 1;
                    // Copies were counted as they were written.
                    if !copied {
                        pr.bytes += p.size;
                    }
                    if mv {
                        to_unlink.push(p.src.clone());
                    }
                }
                Err(NestError::Exists) => pr.skipped += 1,
                Err(e) => pr.errors.push(format!("{}: {e}", p.src.display())),
            }
        }
    }
    tokio::task::spawn_blocking(move || {
        for s in to_unlink {
            let _ = std::fs::remove_file(s);
        }
    })
    .await
    .expect("blocking task");
    Ok(())
}

/// `adopt_local` for an archive: `src` becomes the archive's copy of
/// `file` (linked from the archive's filesystem, else copied with `copy`).
/// Ok(false) when the archive already has it. An object left there by an
/// earlier run is replaced, unless another gateway may have written it.
async fn adopt_archive(
    vfs: &Vfs,
    a: &Arc<Archive>,
    file: FileId,
    src: &std::path::Path,
    size: u64,
    copy: bool,
    progress: &Arc<Mutex<ImportProgress>>,
) -> NestResult<bool> {
    let attr = vfs
        .data()
        .with_reader(|c| query::getattr(c, file))
        .map_err(sql)?
        .ok_or(NestError::NotFound)?;
    if attr.kind != nest_types::FileKind::Regular || attr.gen_state != nest_types::GenState::Stable
    {
        return Ok(false);
    }
    if attr.size != size {
        return Err(NestError::Invalid(format!(
            "{} bytes here but {} in the cluster; left alone",
            size, attr.size
        )));
    }
    let key = ObjectKey::new(file, attr.generation);
    let claim = Arc::new(vfs.data().claim(a.id, &a.store, key).await);
    match vfs.data().look(&claim, true).await? {
        Found::Listed => return Ok(false),
        Found::Unanswered => {}
        Found::Nothing => {
            let (c, src, pr) = (claim.clone(), src.to_path_buf(), progress.clone());
            tokio::task::spawn_blocking(move || {
                place(c.dest(), &src, key, copy, &pr)?;
                c.installed();
                Ok(())
            })
            .await
            .map_err(|e| NestError::Io(e.to_string()))?
            .map_err(NestError::Io)?;
        }
    }
    vfs.data().publish_copy(claim).await?;
    Ok(true)
}

/// One regular file to import to an exact namespace path.
#[derive(Clone, Debug)]
pub struct Entry {
    /// A regular file, or a symlink to one (followed).
    pub src: PathBuf,
    /// Absolute namespace path.
    pub dst: String,
    pub seal: bool,
}

/// Import `entries` to their namespace paths, creating directories. A
/// destination that already exists is left alone (counted as skipped).
pub async fn import_entries(
    vfs: &Arc<Vfs>,
    entries: Vec<Entry>,
    mv: bool,
    copy: bool,
    archive: Option<&Arc<Archive>>,
    progress: &Arc<Mutex<ImportProgress>>,
) -> NestResult<()> {
    if mv {
        let mut roots = protected_roots(vfs, None);
        if let Some(a) = archive {
            roots.push(ProtectedRoot::new(
                ProtectedKind::ArchiveStore(a.name.clone()),
                a.store.root().to_path_buf(),
            ));
        }
        let srcs: Vec<PathBuf> = entries.iter().map(|e| e.src.clone()).collect();
        tokio::task::spawn_blocking(move || {
            for s in &srcs {
                check_move_source_with_roots(s, &roots)?;
            }
            Ok::<_, NestError>(())
        })
        .await
        .map_err(|e| NestError::Io(e.to_string()))??;
    }
    let mut dirs: std::collections::HashMap<String, FileId> = std::collections::HashMap::new();
    let mut pending: Vec<Pending> = Vec::new();
    for e in entries {
        if progress.lock().cancelled {
            break;
        }
        let Some((parent_path, name)) = e.dst.rsplit_once('/') else {
            continue;
        };
        let parent = match dirs.get(parent_path) {
            Some(id) => *id,
            None => {
                let mut id = FileId::ROOT;
                let mut created = 0;
                for comp in parent_path.split('/').filter(|c| !c.is_empty()) {
                    let (i, c) = ensure_dir(vfs, id, comp.as_bytes()).await?;
                    id = i;
                    created += c as u64;
                }
                progress.lock().dirs += created;
                dirs.insert(parent_path.to_string(), id);
                id
            }
        };
        let existing = vfs
            .data()
            .with_reader(|c| query::lookup(c, parent, name.as_bytes()))
            .map_err(sql)?;
        let real = match std::fs::canonicalize(&e.src) {
            Ok(r) => r,
            Err(err) => {
                progress
                    .lock()
                    .errors
                    .push(format!("{}: {err}", e.src.display()));
                continue;
            }
        };
        let Ok(md) = std::fs::metadata(&real) else {
            continue;
        };
        if let Some(file) = existing {
            // Content-addressed blobs the cluster already has: this host's
            // (or the archive's) file becomes its copy (a hard link,
            // nothing transferred).
            let r = match (e.seal, stored_blob(vfs, parent, file), archive) {
                (false, ..) => Ok(false),
                (true, Err(e), _) => Err(e),
                (true, Ok(file), None) => vfs.adopt_local(file, &real, md.len()).await,
                (true, Ok(file), Some(a)) => {
                    adopt_archive(vfs, a, file, &real, md.len(), copy, progress).await
                }
            };
            let mut p = progress.lock();
            match r {
                Ok(true) => p.adopted += 1,
                // Same name, other size (or a link to something else): not
                // the same blob; a person decides.
                Err(NestError::Invalid(m)) => p.errors.push(format!("{}: {m}", e.src.display())),
                // Already a copy here, or another filesystem: nothing to do.
                _ => p.skipped += 1,
            }
            p.adopted_bytes += md.len();
            continue;
        }
        pending.push(Pending {
            src: real,
            parent,
            name: name.as_bytes().to_vec(),
            perm: md.mode() & 0o7777,
            size: md.len(),
            mtime: Timestamp(md.mtime() * 1_000_000_000 + md.mtime_nsec()),
            seal: e.seal,
        });
        if full(&pending) {
            flush(vfs, &mut pending, mv, copy, archive, progress).await?;
        }
    }
    flush(vfs, &mut pending, mv, copy, archive, progress).await
}

#[cfg(test)]
mod move_fuse_guard_tests {
    use super::*;
    use nest_types::move_guard::is_fuse_magic;

    #[test]
    fn fuse_magic_classification_and_missing_path_fails_closed() {
        assert!(is_fuse_magic(0x6573_5546));
        assert!(!is_fuse_magic(0xef53)); // ext4
        assert!(!is_fuse_magic(0x0102_1994)); // tmpfs
        assert!(!is_fuse_magic(0x9123_683e)); // btrfs

        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("does-not-exist");
        assert!(matches!(
            check_move_source(&missing),
            Err(NestError::Invalid(_))
        ));
    }
}
