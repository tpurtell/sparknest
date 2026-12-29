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
use nest_types::move_guard::{HOST_MARKER, STORE_MARKER, is_fuse_magic, protected_dir_inode_set};
pub use nest_types::move_guard::{
    ProtectedKind, ProtectedRoot, check_hf_import_move_with_roots, check_move_source_with_roots,
    check_move_tree_with_roots, check_not_fuse_path,
};
use nest_types::{FileId, FileKind, NestError, NestResult, StoreId, Timestamp};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString, OsString};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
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
    /// Remove source files and empty directories once imported. Do not modify
    /// or rename files in the source tree while `--move` is running.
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
/// Maximum concurrent `fsync` workers per import batch (bounded so NVMe
/// bandwidth/queues are not starved for concurrent RDMA reads).
const IMPORT_FSYNC_THREADS: usize = 24;

/// Files under `blobs/` that are not content: the shared-blob layout's
/// `.refs` hints and marker, which huggingface_hub rewrites in place.
fn mutable_blob_sidecar(name: &[u8]) -> bool {
    name.starts_with(b".") || name.ends_with(b".refs")
}

/// Open, verified directory descriptor (`O_RDONLY | O_DIRECTORY | O_CLOEXEC`,
/// with `O_NOFOLLOW` on every child hop and on `--move` roots) carrying its
/// `fstat` `(st_dev, st_ino)` identity so mid-walk symlink swaps or mounts
/// appearing over queued directories cannot redirect reads or unlinks (#1530).
struct VerifiedDir {
    fd: Arc<OwnedFd>,
    dev: u64,
    ino: u64,
}

impl VerifiedDir {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

/// A regular file anchored to a verified parent directory descriptor and its
/// expected `(st_dev, st_ino)` observed during enumeration.
#[derive(Clone)]
struct AnchoredFile {
    dir: Arc<VerifiedDir>,
    name: CString,
    dev: u64,
    ino: u64,
}

struct Pending {
    src: PathBuf,
    anchored: Option<AnchoredFile>,
    parent: FileId,
    name: Vec<u8>,
    perm: u32,
    size: u64,
    mtime: Timestamp,
    seal: bool,
    dev_ino: (u64, u64),
    nlink: u64,
    already_seen_inode: bool,
}

#[derive(Default)]
struct ImportSummaryStats {
    /// Already-existing destination entries matching the local store object
    /// inode (or exact symlink target) and removed on an `import --move` retry.
    retry_unlinked: u64,
    /// Skipped `--move` source entries left behind (destination did not match
    /// a live local store inode, symlink target differed, or entry type was
    /// skipped).
    skipped_sources_left: u64,
    /// Shared-inode files copied to separate store objects on a non-reflink
    /// store (duplicate inode in this import or already a store object).
    alias_copied_files: u64,
    alias_copied_bytes: u64,
    /// Store objects kept as hard links for unseen `st_nlink > 1` files on a
    /// non-reflink store; checked at note-emission time (after all `--move`
    /// source unlinks finish) so only objects that STILL have external hard
    /// links (`st_nlink > 1`) trigger the warning.
    external_shared_candidates: Vec<(Arc<nest_store::ObjectStore>, ObjectKey)>,
}

impl ImportSummaryStats {
    async fn emit_notes(
        &self,
        mv: bool,
        src: Option<&Path>,
        notes: Option<&Arc<Mutex<Vec<String>>>>,
    ) {
        let external_shared_links = if self.external_shared_candidates.is_empty() {
            0
        } else {
            let candidates = self.external_shared_candidates.clone();
            tokio::task::spawn_blocking(move || {
                candidates
                    .iter()
                    .filter(|(st, key)| {
                        std::fs::symlink_metadata(st.path(*key)).is_ok_and(|m| m.nlink() > 1)
                    })
                    .count() as u64
            })
            .await
            .unwrap_or(0)
        };
        let push = |warn: bool, msg: String| {
            if warn {
                tracing::warn!("{msg}");
            } else {
                tracing::info!("{msg}");
            }
            if let Some(notes) = notes {
                notes.lock().push(msg);
            }
        };
        if mv && self.retry_unlinked > 0 {
            let noun = if self.retry_unlinked == 1 {
                "entry"
            } else {
                "entries"
            };
            push(
                false,
                format!(
                    "removed {} already-imported source {noun} (same file as the store object)",
                    self.retry_unlinked
                ),
            );
        }
        if mv && self.skipped_sources_left > 0 {
            let noun = if self.skipped_sources_left == 1 {
                "entry"
            } else {
                "entries"
            };
            let where_str = src
                .map(|p| format!(" in {}", p.display()))
                .unwrap_or_default();
            push(
                true,
                format!(
                    "left {} skipped source {noun}{where_str} (destination already existed and is not provably the same file, content not compared, or entry type was skipped)",
                    self.skipped_sources_left
                ),
            );
        }
        if self.alias_copied_files > 0 {
            let noun = if self.alias_copied_files == 1 {
                "file"
            } else {
                "files"
            };
            push(
                false,
                format!(
                    "copied {} shared-inode {noun} ({} bytes) to separate store objects on non-reflink store",
                    self.alias_copied_files, self.alias_copied_bytes
                ),
            );
        }
        if external_shared_links > 0 {
            let noun = if external_shared_links == 1 {
                "file"
            } else {
                "files"
            };
            push(
                true,
                format!(
                    "warning: kept hard link for {} {noun} with external hard links (st_nlink > 1) on non-reflink store; editing an external link will affect the stored copy",
                    external_shared_links
                ),
            );
        }
    }
}

/// Lazily-scanned `(st_dev, d_ino)` inventory of existing objects in a local
/// store, populated at most once per store root AND ONLY when an import
/// encounters an unseen `st_nlink > 1` source file on a filesystem that does
/// not support reflinks (so btrfs/XFS and `st_nlink == 1` imports pay zero
/// scan cost).
#[derive(Default)]
struct StoreInodeCache {
    by_root: HashMap<PathBuf, (u64, Option<HashSet<u64>>)>,
}

impl StoreInodeCache {
    fn contains_inode(&mut self, store: &nest_store::ObjectStore, dev: u64, ino: u64) -> bool {
        let root = store.root();
        let objects = root.join("objects");
        let entry = self.by_root.entry(root.to_path_buf()).or_insert_with(|| {
            let store_dev = std::fs::symlink_metadata(&objects)
                .map(|m| m.dev())
                .unwrap_or(0);
            (store_dev, None)
        });
        if entry.0 == 0 || entry.0 != dev {
            return false;
        }
        let inos = entry.1.get_or_insert_with(|| {
            let mut set = HashSet::new();
            scan_store_object_inos(&objects, &mut set);
            set
        });
        inos.contains(&ino)
    }
}

fn scan_store_object_inos(objects_dir: &Path, out: &mut HashSet<u64>) {
    use std::os::unix::fs::DirEntryExt;
    for shard in 0..=255u8 {
        let dir = objects_dir.join(format!("{shard:02x}"));
        let Ok(rd) = std::fs::read_dir(dir) else {
            continue;
        };
        for entry in rd.flatten() {
            out.insert(entry.ino());
        }
    }
}

/// Run `f` across `items` using at most `max_threads` scoped worker threads
/// (running inline without spawning when `items.len() <= 1`), preserving exact
/// per-item error attribution.
fn parallel_run<T: Sync, E: Send>(
    items: &[T],
    max_threads: usize,
    f: impl Fn(&T) -> Result<(), E> + Sync,
) -> Vec<Option<E>> {
    if items.is_empty() {
        return Vec::new();
    }
    let workers = items.len().min(max_threads.max(1));
    if workers == 1 {
        return items.iter().map(|it| f(it).err()).collect();
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let errs: Vec<Mutex<Option<E>>> = (0..items.len()).map(|_| Mutex::new(None)).collect();
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let idx = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if idx >= items.len() {
                        break;
                    }
                    if let Err(e) = f(&items[idx]) {
                        *errs[idx].lock() = Some(e);
                    }
                }
            });
        }
    });
    errs.into_iter().map(|m| m.into_inner()).collect()
}

/// Source entry already committed into the namespace (symlink, adopted blob, or
/// imported regular file) queued to share the batch `sync_metadata()` barrier
/// and parent-dir `StageDir` unlink during `import --move`.
struct DeferredUnlink {
    path: PathBuf,
    anchored: Option<AnchoredFile>,
    mode_type: libc::mode_t,
}

fn cstring_bytes(bytes: &[u8], label: &Path) -> NestResult<CString> {
    CString::new(bytes).map_err(|_| {
        NestError::Invalid(format!(
            "cannot verify import --move source {}: path contains NUL byte",
            label.display()
        ))
    })
}

fn fstat_fd(fd: RawFd) -> std::io::Result<libc::stat> {
    let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `fd` is a valid open descriptor and `st` points to writable
    // `libc::stat` storage for the duration of the call.
    let rc = unsafe { libc::fstat(fd, st.as_mut_ptr()) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fstat` returned 0, so `st` is initialized.
    Ok(unsafe { st.assume_init() })
}

fn fstatfs_not_fuse(fd: RawFd, label: &Path) -> NestResult<()> {
    let mut st = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: `fd` is a valid open descriptor and `st` points to writable
    // `libc::statfs` storage for the duration of the call.
    let rc = unsafe { libc::fstatfs(fd, st.as_mut_ptr()) };
    if rc != 0 {
        let e = std::io::Error::last_os_error();
        return Err(NestError::Invalid(format!(
            "cannot verify import --move source {}: fstatfs failed: {e}",
            label.display()
        )));
    }
    // SAFETY: `fstatfs` returned 0, so `st` is initialized.
    let f_type = unsafe { st.assume_init().f_type };
    #[allow(clippy::unnecessary_cast)]
    if is_fuse_magic(f_type as i64) {
        return Err(NestError::Invalid(format!(
            "refusing import --move from FUSE filesystem ({}): moving from a FUSE mount (such as SparkNest, a symlink to it, or a bind mount of it) could delete cluster data",
            label.display()
        )));
    }
    Ok(())
}

fn dir_has_sparknest_marker_at(dirfd: RawFd) -> Option<&'static str> {
    for (marker, c_name) in [
        (HOST_MARKER, c".sparknest-host"),
        (STORE_MARKER, c".sparknest-store"),
    ] {
        let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: `dirfd` is a valid directory fd, `c_name` is a static C
        // string, and `st` points to writable `libc::stat` storage.
        let rc = unsafe {
            libc::fstatat(
                dirfd,
                c_name.as_ptr(),
                st.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if rc == 0 {
            // SAFETY: `fstatat` returned 0, so `st` is initialized.
            let st = unsafe { st.assume_init() };
            if (st.st_mode & libc::S_IFMT) == libc::S_IFREG {
                return Some(marker);
            }
        }
    }
    None
}

fn verify_opened_dir(
    fd: OwnedFd,
    display_path: &Path,
    expect: Option<(u64, u64)>,
    check_move: bool,
    protected_inodes: &HashSet<(u64, u64)>,
) -> NestResult<VerifiedDir> {
    let st = fstat_fd(fd.as_raw_fd()).map_err(|e| {
        NestError::Invalid(format!("{}: fstat failed: {e}", display_path.display()))
    })?;
    if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR {
        return Err(NestError::Invalid(
            "import source must be a directory".into(),
        ));
    }
    #[allow(clippy::unnecessary_cast)]
    let (dev, ino) = (st.st_dev as u64, st.st_ino as u64);
    if let Some((edev, eino)) = expect
        && (dev, ino) != (edev, eino)
    {
        return Err(NestError::Invalid(format!(
            "refusing import --move: source directory {} identity changed during move (expected {edev}:{eino}, got {dev}:{ino})",
            display_path.display()
        )));
    }
    if check_move {
        fstatfs_not_fuse(fd.as_raw_fd(), display_path)?;
        if protected_inodes.contains(&(dev, ino)) {
            return Err(NestError::Invalid(format!(
                "refusing import --move: source directory {} resolves to a protected SparkNest directory",
                display_path.display()
            )));
        }
        if let Some(marker) = dir_has_sparknest_marker_at(fd.as_raw_fd()) {
            return Err(NestError::Invalid(format!(
                "refusing import --move: source directory {} carries SparkNest store marker {marker}",
                display_path.display()
            )));
        }
    }
    Ok(VerifiedDir {
        fd: Arc::new(fd),
        dev,
        ino,
    })
}

fn open_dir_path(
    path: &Path,
    nofollow: bool,
    expect: Option<(u64, u64)>,
    check_move: bool,
    protected_inodes: &HashSet<(u64, u64)>,
) -> NestResult<VerifiedDir> {
    let c = cstring_bytes(path.as_os_str().as_bytes(), path)?;
    let mut flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC;
    if nofollow {
        flags |= libc::O_NOFOLLOW;
    }
    // SAFETY: `c` is a valid NUL-terminated path and `flags` requests a
    // read-only directory descriptor.
    let raw = unsafe { libc::open(c.as_ptr(), flags) };
    if raw < 0 {
        let e = std::io::Error::last_os_error();
        return Err(match e.raw_os_error() {
            Some(libc::ENOTDIR) => NestError::Invalid("import source must be a directory".into()),
            Some(libc::ELOOP) => NestError::Invalid(format!(
                "refusing import --move: {} is a symbolic link",
                path.display()
            )),
            _ => NestError::Invalid(format!("{}: {e}", path.display())),
        });
    }
    // SAFETY: `raw >= 0` is a freshly opened descriptor owned exclusively here.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    verify_opened_dir(fd, path, expect, check_move, protected_inodes)
}

fn open_child_dir(
    parent: &VerifiedDir,
    name: &CStr,
    display_path: &Path,
    expect: Option<(u64, u64)>,
    check_move: bool,
    protected_inodes: &HashSet<(u64, u64)>,
) -> NestResult<VerifiedDir> {
    // SAFETY: `parent.as_raw_fd()` is a valid directory fd and `name` is a
    // NUL-terminated single path component; `O_NOFOLLOW | O_DIRECTORY` refuses
    // symlinks (`ELOOP`) and non-directories (`ENOTDIR`).
    let raw = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        let e = std::io::Error::last_os_error();
        return Err(match e.raw_os_error() {
            Some(libc::ELOOP | libc::ENOTDIR) => NestError::Invalid(format!(
                "refusing import --move: source directory {} changed during move (replaced by symlink or non-directory: {e})",
                display_path.display()
            )),
            _ => NestError::Io(format!("{}: {e}", display_path.display())),
        });
    }
    // SAFETY: `raw >= 0` is a freshly opened descriptor owned exclusively here.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    verify_opened_dir(fd, display_path, expect, check_move, protected_inodes)
}

/// One verified directory step `(entry_name, st_dev, st_ino)` relative to `root_dir`.
type DirHop = (CString, u64, u64);

fn open_verified_chain(
    root: &Arc<VerifiedDir>,
    chain: &[DirHop],
    display_path: &Path,
    check_move: bool,
    protected_inodes: &HashSet<(u64, u64)>,
) -> NestResult<Arc<VerifiedDir>> {
    if chain.is_empty() {
        if check_move {
            fstatfs_not_fuse(root.as_raw_fd(), display_path)?;
        }
        return Ok(root.clone());
    }
    let mut cur = open_child_dir(
        root,
        &chain[0].0,
        display_path,
        Some((chain[0].1, chain[0].2)),
        check_move,
        protected_inodes,
    )?;
    for (name, dev, ino) in &chain[1..] {
        cur = open_child_dir(
            &cur,
            name,
            display_path,
            Some((*dev, *ino)),
            check_move,
            protected_inodes,
        )?;
    }
    Ok(Arc::new(cur))
}

fn fstatat_nofollow(parent: &VerifiedDir, name: &CStr) -> std::io::Result<libc::stat> {
    let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `parent.as_raw_fd()` is a valid directory fd, `name` is
    // NUL-terminated, and `st` points to writable `libc::stat` storage.
    let rc = unsafe {
        libc::fstatat(
            parent.as_raw_fd(),
            name.as_ptr(),
            st.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fstatat` returned 0, so `st` is initialized.
    Ok(unsafe { st.assume_init() })
}

struct DirStreamGuard(*mut libc::DIR);

impl Drop for DirStreamGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was returned by `fdopendir` and is closed once here.
            unsafe {
                libc::closedir(self.0);
            }
        }
    }
}

fn read_dir_entries(dir: &VerifiedDir) -> std::io::Result<Vec<(OsString, CString, libc::stat)>> {
    // Duplicate `dir`'s fd so `fdopendir`/`closedir` does not close `dir.fd`.
    // SAFETY: `dir.as_raw_fd()` is a valid open directory descriptor.
    let dup = unsafe { libc::fcntl(dir.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
    if dup < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // Reset directory stream offset on the shared open file description.
    // SAFETY: `dup` is a valid directory fd.
    unsafe {
        libc::lseek(dup, 0, libc::SEEK_SET);
    }
    // SAFETY: `dup` is an owned directory fd; `fdopendir` takes ownership on success.
    let dirp = unsafe { libc::fdopendir(dup) };
    if dirp.is_null() {
        let e = std::io::Error::last_os_error();
        // SAFETY: `fdopendir` failed, so we still own `dup` and must close it.
        unsafe {
            libc::close(dup);
        }
        return Err(e);
    }
    let _guard = DirStreamGuard(dirp);
    let mut entries = Vec::new();
    loop {
        // SAFETY: clearing errno before `readdir` distinguishes EOF (NULL with
        // errno == 0) from error (NULL with errno != 0).
        unsafe {
            *libc::__errno_location() = 0;
        }
        // SAFETY: `dirp` is a valid open `DIR*` stream owned by `_guard`.
        let ent = unsafe { libc::readdir(dirp) };
        if ent.is_null() {
            // SAFETY: reading thread-local errno set by `readdir`.
            let err = unsafe { *libc::__errno_location() };
            if err != 0 {
                return Err(std::io::Error::from_raw_os_error(err));
            }
            break;
        }
        // SAFETY: `ent` is non-null and `d_name` is NUL-terminated.
        let c_name = unsafe { CStr::from_ptr((*ent).d_name.as_ptr()) };
        let bytes = c_name.to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        let Ok(st) = fstatat_nofollow(dir, c_name) else {
            continue;
        };
        entries.push((OsString::from_vec(bytes.to_vec()), c_name.to_owned(), st));
    }
    Ok(entries)
}

fn readlink_at(parent: &VerifiedDir, name: &CStr) -> std::io::Result<Vec<u8>> {
    let mut buf = vec![0u8; 4096];
    loop {
        // SAFETY: `parent.as_raw_fd()` is a valid directory fd, `name` is
        // NUL-terminated, and `buf` has `buf.len()` writable bytes.
        let n = unsafe {
            libc::readlinkat(
                parent.as_raw_fd(),
                name.as_ptr(),
                buf.as_mut_ptr().cast::<libc::c_char>(),
                buf.len(),
            )
        };
        if n < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let n = n as usize;
        if n < buf.len() {
            buf.truncate(n);
            return Ok(buf);
        }
        buf.resize(buf.len() * 2, 0);
    }
}

static STAGE_UNLINK_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn fstatat_nofollow_raw(dirfd: RawFd, name: &CStr) -> std::io::Result<libc::stat> {
    let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `dirfd` is a valid directory fd, `name` is NUL-terminated, and
    // `st` points to writable `libc::stat` storage.
    let rc = unsafe {
        libc::fstatat(
            dirfd,
            name.as_ptr(),
            st.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fstatat` returned 0, so `st` is initialized.
    Ok(unsafe { st.assume_init() })
}

/// Private `0700` staging directory created inside a verified source directory
/// so each source entry is atomically isolated via `renameat2(..., RENAME_NOREPLACE)`,
/// re-verified by `(st_dev, st_ino)` away from concurrent directory renames,
/// and only then unlinked (or restored untouched on mismatch) (#1530).
struct StageDir {
    parent: Arc<VerifiedDir>,
    name: CString,
    fd: Option<OwnedFd>,
}

impl Drop for StageDir {
    fn drop(&mut self) {
        drop(self.fd.take());
        // SAFETY: `self.parent` keeps the parent directory fd open, and
        // `self.name` is a NUL-terminated single entry name; `AT_REMOVEDIR`
        // removes the staging directory only if empty.
        unsafe {
            libc::unlinkat(
                self.parent.as_raw_fd(),
                self.name.as_ptr(),
                libc::AT_REMOVEDIR,
            );
        }
    }
}

impl StageDir {
    fn create_in(parent: Arc<VerifiedDir>) -> std::io::Result<Self> {
        let pid = std::process::id();
        for _ in 0..32 {
            let seq = STAGE_UNLINK_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let nonce: u64 = rand::random();
            let raw_name = format!(".sparknest-unlink.{pid}.{seq}.{nonce:016x}");
            let name = CString::new(raw_name).expect("ASCII name has no NUL");
            // SAFETY: `parent.as_raw_fd()` is a valid directory fd and `name`
            // is a NUL-terminated single entry name.
            let rc = unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o700) };
            if rc != 0 {
                let e = std::io::Error::last_os_error();
                if e.kind() == std::io::ErrorKind::AlreadyExists {
                    continue;
                }
                return Err(e);
            }
            // SAFETY: `parent.as_raw_fd()` is a valid directory fd and `name`
            // is NUL-terminated; `O_NOFOLLOW | O_DIRECTORY` opens only the dir
            // we just created.
            let raw = unsafe {
                libc::openat(
                    parent.as_raw_fd(),
                    name.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if raw < 0 {
                let e = std::io::Error::last_os_error();
                unsafe {
                    libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR);
                }
                return Err(e);
            }
            // SAFETY: `raw >= 0` is a freshly opened descriptor owned here.
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            let st = match fstat_fd(fd.as_raw_fd()) {
                Ok(st) => st,
                Err(e) => {
                    drop(fd);
                    unsafe {
                        libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR);
                    }
                    return Err(e);
                }
            };
            if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR || (st.st_mode & 0o777) != 0o700 {
                drop(fd);
                unsafe {
                    libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR);
                }
                return Err(std::io::Error::other(
                    "staging unlink directory did not match expected private mode",
                ));
            }
            return Ok(Self {
                parent,
                name,
                fd: Some(fd),
            });
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "could not allocate unique staging unlink directory",
        ))
    }

    fn stage_fd(&self) -> RawFd {
        self.fd.as_ref().expect("StageDir open").as_raw_fd()
    }

    fn restore_entry(&self, slot: &CStr, orig_name: &CStr) -> String {
        // First try putting the mismatched entry straight back at its original
        // name without overwriting anything (`RENAME_NOREPLACE`).
        // SAFETY: both fds are valid open directories and both names are NUL-terminated.
        let rc = unsafe {
            libc::renameat2(
                self.stage_fd(),
                slot.as_ptr(),
                self.parent.as_raw_fd(),
                orig_name.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        if rc == 0 {
            return "restored to original name".to_string();
        }
        // If another writer already created `orig_name`, preserve the isolated
        // file under a unique sibling name rather than overwriting or dropping it.
        let base = orig_name.to_bytes();
        for _ in 0..16 {
            let nonce: u64 = rand::random();
            let mut candidate = base.to_vec();
            candidate.extend_from_slice(format!(".sparknest-kept.{nonce:016x}").as_bytes());
            if let Ok(c_cand) = CString::new(candidate.clone()) {
                // SAFETY: valid directory fds and NUL-terminated single names.
                let rc = unsafe {
                    libc::renameat2(
                        self.stage_fd(),
                        slot.as_ptr(),
                        self.parent.as_raw_fd(),
                        c_cand.as_ptr(),
                        libc::RENAME_NOREPLACE,
                    )
                };
                if rc == 0 {
                    return format!(
                        "preserved as {} in parent directory",
                        String::from_utf8_lossy(&candidate)
                    );
                }
            }
        }
        format!(
            "left in staging directory {}/0",
            self.name.to_string_lossy()
        )
    }

    fn unlink_verified(
        &self,
        name: &CStr,
        display_path: &Path,
        expect_dev: u64,
        expect_ino: u64,
        expect_mode_type: libc::mode_t,
    ) -> NestResult<()> {
        match fstatat_nofollow(&self.parent, name) {
            Ok(st) => {
                #[allow(clippy::unnecessary_cast)]
                let (dev, ino) = (st.st_dev as u64, st.st_ino as u64);
                if (st.st_mode & libc::S_IFMT) != expect_mode_type
                    || (dev, ino) != (expect_dev, expect_ino)
                {
                    return Err(NestError::Invalid(format!(
                        "refusing import --move: source entry {} changed before unlink",
                        display_path.display()
                    )));
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => {
                return Err(NestError::Invalid(format!(
                    "refusing import --move: cannot verify {} before unlink: {e}",
                    display_path.display()
                )));
            }
        }

        let slot = c"0";
        // Atomically move the entry into our private staging dir so concurrent
        // renames in `self.parent` can no longer swap what `slot` names.
        // SAFETY: both fds are valid directory fds and both names are NUL-terminated.
        let rc = unsafe {
            libc::renameat2(
                self.parent.as_raw_fd(),
                name.as_ptr(),
                self.stage_fd(),
                slot.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            if e.kind() == std::io::ErrorKind::NotFound {
                return Ok(());
            }
            return Err(NestError::Io(format!(
                "staging {} for unlink: {e}",
                display_path.display()
            )));
        }

        // Re-verify the isolated entry inside the private staging directory.
        let st = match fstatat_nofollow_raw(self.stage_fd(), slot) {
            Ok(st) => st,
            Err(e) => {
                let where_kept = self.restore_entry(slot, name);
                return Err(NestError::Invalid(format!(
                    "refusing import --move: cannot verify staged {}: {e} ({where_kept})",
                    display_path.display()
                )));
            }
        };
        #[allow(clippy::unnecessary_cast)]
        let (dev, ino) = (st.st_dev as u64, st.st_ino as u64);
        if (st.st_mode & libc::S_IFMT) != expect_mode_type || (dev, ino) != (expect_dev, expect_ino)
        {
            let where_kept = self.restore_entry(slot, name);
            return Err(NestError::Invalid(format!(
                "refusing import --move: source entry {} changed before unlink ({where_kept})",
                display_path.display()
            )));
        }

        // SAFETY: `self.stage_fd()` is our private staging dir and `slot` has
        // been verified to hold the exact `(expect_dev, expect_ino)` entry.
        let rc = unsafe { libc::unlinkat(self.stage_fd(), slot.as_ptr(), 0) };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            if e.kind() != std::io::ErrorKind::NotFound {
                let where_kept = self.restore_entry(slot, name);
                return Err(NestError::Io(format!(
                    "unlinking {}: {e} ({where_kept})",
                    display_path.display()
                )));
            }
        }
        Ok(())
    }
}

fn rmdir_verified_entry(
    parent: &VerifiedDir,
    name: &CStr,
    display_path: &Path,
    expect_dev: u64,
    expect_ino: u64,
) -> NestResult<()> {
    match fstatat_nofollow(parent, name) {
        Ok(st) => {
            #[allow(clippy::unnecessary_cast)]
            let (dev, ino) = (st.st_dev as u64, st.st_ino as u64);
            if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR
                || (dev, ino) != (expect_dev, expect_ino)
            {
                return Err(NestError::Invalid(format!(
                    "refusing import --move: source directory {} changed before removal",
                    display_path.display()
                )));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(NestError::Invalid(format!(
                "refusing import --move: cannot verify {} before removal: {e}",
                display_path.display()
            )));
        }
    }
    // SAFETY: `parent.as_raw_fd()` is a verified directory fd and `name` is a
    // NUL-terminated single entry name; `AT_REMOVEDIR` removes only an empty dir.
    let rc = unsafe { libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR) };
    if rc != 0 {
        let e = std::io::Error::last_os_error();
        match e.raw_os_error() {
            Some(libc::ENOTEMPTY | libc::EEXIST | libc::ENOENT) => {}
            Some(libc::ENOTDIR | libc::ELOOP) => {
                return Err(NestError::Invalid(format!(
                    "refusing import --move: source directory {} changed before removal: {e}",
                    display_path.display()
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

fn open_root_parent_for_removal(
    root_path: &Path,
    root_dev: u64,
    root_ino: u64,
) -> NestResult<Option<(VerifiedDir, CString, u64, u64)>> {
    let (Some(parent), Some(name)) = (root_path.parent(), root_path.file_name()) else {
        return Ok(None);
    };
    if parent.as_os_str().is_empty() {
        return Ok(None);
    }
    let empty = HashSet::new();
    let parent_fd = match open_dir_path(parent, false, None, false, &empty) {
        Ok(fd) => fd,
        // Parent dir may not be readable (e.g. restricted container/home parent):
        // skip root `rmdir` at the end rather than failing the import.
        Err(_) => return Ok(None),
    };
    let name_c = cstring_bytes(name.as_bytes(), root_path)?;
    let st = match fstatat_nofollow(&parent_fd, &name_c) {
        Ok(st) => st,
        Err(_) => return Ok(None),
    };
    #[allow(clippy::unnecessary_cast)]
    let (dev, ino) = (st.st_dev as u64, st.st_ino as u64);
    if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR || (dev, ino) != (root_dev, root_ino) {
        return Err(NestError::Invalid(format!(
            "refusing import --move: source directory {} identity changed during verification",
            root_path.display()
        )));
    }
    Ok(Some((parent_fd, name_c, root_dev, root_ino)))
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

struct RunContext {
    src: PathBuf,
    root_dir: Arc<VerifiedDir>,
    root_parent: Option<(VerifiedDir, CString, u64, u64)>,
    protected_inodes: Arc<HashSet<(u64, u64)>>,
}

pub async fn run_with_mountpoint(
    vfs: Arc<Vfs>,
    opts: ImportOptions,
    mountpoint: Option<&str>,
    progress: Arc<Mutex<ImportProgress>>,
) -> NestResult<()> {
    run_with_notes(vfs, opts, mountpoint, progress, Arc::default()).await
}

pub async fn run_with_notes(
    vfs: Arc<Vfs>,
    opts: ImportOptions,
    mountpoint: Option<&str>,
    progress: Arc<Mutex<ImportProgress>>,
    notes: Arc<Mutex<Vec<String>>>,
) -> NestResult<()> {
    let ctx = if opts.r#move {
        let roots = protected_roots(&vfs, mountpoint);
        let check_src = opts.src.clone();
        tokio::task::spawn_blocking(move || {
            let real = check_move_source_with_roots(&check_src, &roots)?;
            let protected_inodes = protected_dir_inode_set(&roots)?;
            let root_dir = open_dir_path(&real, true, None, true, &protected_inodes)?;
            // Re-verify the live kernel path of the already-opened `root_dir` fd
            // so a path swap between check and open cannot bypass containment.
            let opened = std::fs::read_link(format!("/proc/self/fd/{}", root_dir.as_raw_fd()))
                .map_err(|e| {
                    NestError::Invalid(format!(
                        "cannot verify opened import --move source {}: {e}",
                        real.display()
                    ))
                })?;
            let verified = check_move_source_with_roots(&opened, &roots)?;
            let vmd = std::fs::metadata(&verified).map_err(|e| {
                NestError::Invalid(format!(
                    "cannot verify opened import --move source {}: {e}",
                    verified.display()
                ))
            })?;
            if (vmd.dev(), vmd.ino()) != (root_dir.dev, root_dir.ino) {
                return Err(NestError::Invalid(format!(
                    "refusing import --move: source directory {} identity changed during open",
                    real.display()
                )));
            }
            check_move_tree_with_roots(&verified, root_dir.dev, &roots)?;
            let root_parent = open_root_parent_for_removal(&verified, root_dir.dev, root_dir.ino)?;
            Ok::<_, NestError>(RunContext {
                src: verified,
                root_dir: Arc::new(root_dir),
                root_parent,
                protected_inodes: Arc::new(protected_inodes),
            })
        })
        .await
        .map_err(|e| NestError::Io(e.to_string()))??
    } else {
        let src_path = opts.src.clone();
        tokio::task::spawn_blocking(move || {
            let empty = HashSet::new();
            let root_dir = open_dir_path(&src_path, false, None, false, &empty)?;
            Ok::<_, NestError>(RunContext {
                src: src_path,
                root_dir: Arc::new(root_dir),
                root_parent: None,
                protected_inodes: Arc::new(empty),
            })
        })
        .await
        .map_err(|e| NestError::Io(e.to_string()))??
    };
    run_checked(vfs, ctx, opts, progress, Some(notes)).await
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
    let ctx = tokio::task::spawn_blocking(move || {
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
        // Validate against FUSE, mountpoints, split data_dir, disks, archives
        // (without triggering on state_dir's own `.sparknest-host` ancestor).
        let protected_inodes = protected_dir_inode_set(&other_roots)?;
        let root_dir = open_dir_path(&real, true, None, true, &protected_inodes)?;
        check_not_fuse_path(&real)?;
        check_move_tree_with_roots(&real, root_dir.dev, &other_roots)?;
        let root_parent = open_root_parent_for_removal(&real, root_dir.dev, root_dir.ino)?;
        Ok::<_, NestError>(RunContext {
            src: real,
            root_dir: Arc::new(root_dir),
            root_parent,
            protected_inodes: Arc::new(protected_inodes),
        })
    })
    .await
    .map_err(|e| NestError::Io(e.to_string()))??;
    run_checked(vfs, ctx, opts, progress, None).await
}

struct QueuedDir {
    path: PathBuf,
    chain: Vec<DirHop>,
    id: FileId,
    in_blobs: bool,
}

fn existing_symlink_matches(
    vfs: &Vfs,
    parent: FileId,
    name: &[u8],
    expect_target: &[u8],
) -> NestResult<bool> {
    vfs.data()
        .with_reader(|c| {
            let Some(id) = query::lookup(c, parent, name)? else {
                return Ok(false);
            };
            Ok(query::readlink(c, id)?.as_deref() == Some(expect_target))
        })
        .map_err(sql)
}

/// Confirm in O(1) whether an already-existing regular file `existing` in the
/// namespace is backed by the exact same local inode as `anchored`:
/// - `existing` must be `Regular`, `GenState::Stable`, with matching size and
///   a live replica of its current generation on this host (or `archive`).
/// - The local store object must exist on disk as a regular file of the same
///   size with `st_nlink >= 2` and matching `(st_dev, st_ino)`, and `anchored`
///   must still resolve to that same `(st_dev, st_ino)` regular file.
/// - Never compares file contents; any destination file whose inode does not
///   match our live local store object stays untouched.
async fn verify_existing_regular_matches(
    vfs: &Vfs,
    existing: FileId,
    anchored: &AnchoredFile,
    size: u64,
    archive: Option<&Arc<Archive>>,
) -> NestResult<bool> {
    let me = vfs.data().id();
    let (attr, replicas) = vfs
        .data()
        .with_reader(|c| Ok((query::getattr(c, existing)?, query::replicas(c, existing)?)))
        .map_err(sql)?;
    let Some(attr) = attr else {
        return Ok(false);
    };
    if attr.kind != FileKind::Regular
        || attr.gen_state != nest_types::GenState::Stable
        || attr.size != size
    {
        return Ok(false);
    }
    let key = ObjectKey::new(existing, attr.generation);
    let candidate_stores: Vec<Arc<nest_store::ObjectStore>> = match archive {
        Some(a) => {
            let live = replicas.iter().any(|r| {
                r.generation == attr.generation
                    && r.state == nest_types::ReplicaState::Live
                    && r.store == a.id
            });
            if live {
                vec![a.store.clone()]
            } else {
                Vec::new()
            }
        }
        None => {
            let d = vfs.data();
            replicas
                .iter()
                .filter(|r| {
                    r.generation == attr.generation
                        && r.state == nest_types::ReplicaState::Live
                        && r.store.host() == Some(me)
                })
                .filter_map(|r| d.store_for(r.store))
                .collect()
        }
    };
    if candidate_stores.is_empty() {
        return Ok(false);
    }
    let anchored = anchored.clone();
    tokio::task::spawn_blocking(move || {
        for st in candidate_stores {
            let obj_path = st.path(key);
            let Ok(obj_md) = std::fs::symlink_metadata(&obj_path) else {
                continue;
            };
            if !obj_md.file_type().is_file() || obj_md.len() != size || obj_md.nlink() < 2 {
                continue;
            }
            if (obj_md.dev(), obj_md.ino()) == (anchored.dev, anchored.ino) {
                let Ok(src_st) = fstatat_nofollow(&anchored.dir, &anchored.name) else {
                    return Ok(false);
                };
                #[allow(clippy::unnecessary_cast)]
                let same_src = (src_st.st_mode & libc::S_IFMT) == libc::S_IFREG
                    && src_st.st_size.max(0) as u64 == size
                    && (src_st.st_nlink as u64) >= 2
                    && (src_st.st_dev as u64, src_st.st_ino as u64) == (anchored.dev, anchored.ino);
                return Ok(same_src);
            }
        }
        Ok::<_, NestError>(false)
    })
    .await
    .map_err(|e| NestError::Io(e.to_string()))?
}

async fn run_checked(
    vfs: Arc<Vfs>,
    ctx: RunContext,
    opts: ImportOptions,
    progress: Arc<Mutex<ImportProgress>>,
    notes: Option<Arc<Mutex<Vec<String>>>>,
) -> NestResult<()> {
    let src = ctx.src.clone();
    let mv = opts.r#move;
    let mut summary = ImportSummaryStats::default();
    let res = run_checked_body(vfs, ctx, opts, progress, &mut summary).await;
    summary.emit_notes(mv, Some(&src), notes.as_ref()).await;
    res
}

async fn run_checked_body(
    vfs: Arc<Vfs>,
    ctx: RunContext,
    opts: ImportOptions,
    progress: Arc<Mutex<ImportProgress>>,
    summary: &mut ImportSummaryStats,
) -> NestResult<()> {
    let RunContext {
        src,
        root_dir,
        root_parent,
        protected_inodes,
    } = ctx;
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
    let mut stack: Vec<QueuedDir> = vec![QueuedDir {
        path: src.clone(),
        chain: Vec::new(),
        id: dst,
        in_blobs: false,
    }];
    let mut pending: Vec<Pending> = Vec::new();
    let mut deferred_unlinks: Vec<DeferredUnlink> = Vec::new();
    let mut child_dirs_seen: Vec<(PathBuf, Vec<DirHop>)> = Vec::new();
    let mut seen_inodes: HashSet<(u64, u64)> = HashSet::new();
    let store_inodes = Arc::new(Mutex::new(StoreInodeCache::default()));
    // Tracks whether a `sync_metadata()` barrier has completed after the most
    // recent directory/symlink/adopt/import metadata commit, avoiding a
    // redundant barrier before rmdir while still syncing empty-dir moves.
    let mut synced_since_last_walk_meta = false;
    while let Some(item) = stack.pop() {
        if progress.lock().cancelled {
            break;
        }
        let open_root = root_dir.clone();
        let open_chain = item.chain.clone();
        let open_path = item.path.clone();
        let open_inodes = protected_inodes.clone();
        let check_move = opts.r#move;
        let listed = tokio::task::spawn_blocking(move || {
            let dir_fd = open_verified_chain(
                &open_root,
                &open_chain,
                &open_path,
                check_move,
                &open_inodes,
            )?;
            let entries = read_dir_entries(&dir_fd)
                .map_err(|e| NestError::Io(format!("{}: {e}", open_path.display())))?;
            Ok::<_, NestError>((dir_fd, entries))
        })
        .await
        .map_err(|e| NestError::Io(e.to_string()))?;

        let (dir_fd, entries) = match listed {
            Ok(v) => v,
            Err(e @ NestError::Invalid(_)) if opts.r#move => return Err(e),
            Err(e) => {
                progress.lock().errors.push(e.to_string());
                continue;
            }
        };

        for (os_name, name_c, st) in entries {
            if progress.lock().cancelled {
                break;
            }
            let path = item.path.join(&os_name);
            let name = os_name.as_bytes().to_vec();
            let ftype = st.st_mode & libc::S_IFMT;
            #[allow(clippy::unnecessary_cast)]
            let (edev, eino) = (st.st_dev as u64, st.st_ino as u64);
            if ftype == libc::S_IFDIR {
                if opts.r#move && edev != root_dir.dev {
                    // Cross-device child (e.g. a mount appearing mid-walk):
                    // verify it via `openat(O_NOFOLLOW | O_DIRECTORY)` + `fstatfs`
                    // immediately before queuing. Abort on tamper/FUSE (`Invalid`),
                    // skip on benign I/O error.
                    let (p_fd, n_c, p_path, p_inodes) = (
                        dir_fd.clone(),
                        name_c.clone(),
                        path.clone(),
                        protected_inodes.clone(),
                    );
                    let checked = tokio::task::spawn_blocking(move || {
                        open_child_dir(&p_fd, &n_c, &p_path, Some((edev, eino)), true, &p_inodes)
                            .map(|_| ())
                    })
                    .await
                    .map_err(|e| NestError::Io(e.to_string()))?;
                    match checked {
                        Ok(()) => {}
                        Err(e @ NestError::Invalid(_)) => return Err(e),
                        Err(e) => {
                            progress.lock().errors.push(e.to_string());
                            continue;
                        }
                    }
                }
                match ensure_dir(&vfs, item.id, &name).await {
                    Ok((child, created)) => {
                        synced_since_last_walk_meta = false;
                        if created {
                            progress.lock().dirs += 1;
                        }
                        let mut child_chain = item.chain.clone();
                        child_chain.push((name_c, edev, eino));
                        child_dirs_seen.push((path.clone(), child_chain.clone()));
                        stack.push(QueuedDir {
                            path,
                            chain: child_chain,
                            id: child,
                            in_blobs: item.in_blobs || name == b"blobs",
                        });
                    }
                    Err(err) => progress
                        .lock()
                        .errors
                        .push(format!("{}: {err}", path.display())),
                }
            } else if ftype == libc::S_IFLNK {
                let (p_fd, n_c) = (dir_fd.clone(), name_c.clone());
                let target = tokio::task::spawn_blocking(move || readlink_at(&p_fd, &n_c))
                    .await
                    .map_err(|e| NestError::Io(e.to_string()))?;
                let (r, target_bytes) = match target {
                    Ok(t) => {
                        let r = vfs.symlink(item.id, &name, &t).await;
                        (r, Some(t))
                    }
                    Err(err) => (Err(NestError::Io(err.to_string())), None),
                };
                match r {
                    Ok(_) => {
                        synced_since_last_walk_meta = false;
                        progress.lock().symlinks += 1;
                        if opts.r#move {
                            deferred_unlinks.push(DeferredUnlink {
                                path,
                                anchored: Some(AnchoredFile {
                                    dir: dir_fd.clone(),
                                    name: name_c,
                                    dev: edev,
                                    ino: eino,
                                }),
                                mode_type: libc::S_IFLNK,
                            });
                            if full(&pending, deferred_unlinks.len())
                                && flush(
                                    &vfs,
                                    &mut pending,
                                    &mut deferred_unlinks,
                                    FlushOpts {
                                        mv: opts.r#move,
                                        copy: opts.copy,
                                        archive: None,
                                        store_inodes: &store_inodes,
                                    },
                                    &progress,
                                    summary,
                                )
                                .await?
                            {
                                synced_since_last_walk_meta = true;
                            }
                        }
                    }
                    Err(NestError::Exists) => {
                        progress.lock().skipped += 1;
                        if opts.r#move {
                            let same = match target_bytes.as_deref() {
                                Some(t) => existing_symlink_matches(&vfs, item.id, &name, t)?,
                                None => false,
                            };
                            if same {
                                summary.retry_unlinked += 1;
                                deferred_unlinks.push(DeferredUnlink {
                                    path,
                                    anchored: Some(AnchoredFile {
                                        dir: dir_fd.clone(),
                                        name: name_c,
                                        dev: edev,
                                        ino: eino,
                                    }),
                                    mode_type: libc::S_IFLNK,
                                });
                                if full(&pending, deferred_unlinks.len())
                                    && flush(
                                        &vfs,
                                        &mut pending,
                                        &mut deferred_unlinks,
                                        FlushOpts {
                                            mv: opts.r#move,
                                            copy: opts.copy,
                                            archive: None,
                                            store_inodes: &store_inodes,
                                        },
                                        &progress,
                                        summary,
                                    )
                                    .await?
                                {
                                    synced_since_last_walk_meta = true;
                                }
                            } else {
                                summary.skipped_sources_left += 1;
                            }
                        }
                    }
                    Err(err) => progress
                        .lock()
                        .errors
                        .push(format!("{}: {err}", path.display())),
                }
            } else if ftype == libc::S_IFREG {
                if name.ends_with(b".incomplete") || name.ends_with(b".lock") {
                    progress.lock().skipped += 1; // interrupted downloads, stale locks
                    if opts.r#move {
                        summary.skipped_sources_left += 1;
                    }
                    continue;
                }
                let size = st.st_size.max(0) as u64;
                #[allow(clippy::unnecessary_cast)]
                let nlink = st.st_nlink as u64;
                let anchored = AnchoredFile {
                    dir: dir_fd.clone(),
                    name: name_c.clone(),
                    dev: edev,
                    ino: eino,
                };
                // Content-addressed blobs (named by their hash) that the
                // namespace already has: adopt this file as a local copy.
                let blob = item.in_blobs && !mutable_blob_sidecar(&name);
                let existing = vfs
                    .data()
                    .with_reader(|c| query::lookup(c, item.id, &name))
                    .map_err(sql)?;
                if blob {
                    if let Some(file) = existing {
                        let r = match stored_blob(&vfs, item.id, file) {
                            Ok(file) => {
                                vfs.adopt_local_at(
                                    file,
                                    dir_fd.fd.clone(),
                                    name_c.clone(),
                                    Some((edev, eino)),
                                    size,
                                )
                                .await
                            }
                            Err(e) => Err(e),
                        };
                        match r {
                            Ok(adopted) => {
                                synced_since_last_walk_meta = false;
                                seen_inodes.insert((edev, eino));
                                {
                                    let mut p = progress.lock();
                                    if adopted {
                                        p.adopted += 1;
                                        p.adopted_bytes += size;
                                    } else {
                                        p.skipped += 1;
                                    }
                                }
                                if opts.r#move {
                                    deferred_unlinks.push(DeferredUnlink {
                                        path,
                                        anchored: Some(anchored),
                                        mode_type: libc::S_IFREG,
                                    });
                                    if full(&pending, deferred_unlinks.len())
                                        && flush(
                                            &vfs,
                                            &mut pending,
                                            &mut deferred_unlinks,
                                            FlushOpts {
                                                mv: opts.r#move,
                                                copy: opts.copy,
                                                archive: None,
                                                store_inodes: &store_inodes,
                                            },
                                            &progress,
                                            summary,
                                        )
                                        .await?
                                    {
                                        synced_since_last_walk_meta = true;
                                    }
                                }
                            }
                            Err(err) => progress
                                .lock()
                                .errors
                                .push(format!("{}: {err}", path.display())),
                        }
                        continue;
                    }
                } else if let Some(existing_id) = existing {
                    progress.lock().skipped += 1;
                    if opts.r#move {
                        if verify_existing_regular_matches(&vfs, existing_id, &anchored, size, None)
                            .await?
                        {
                            seen_inodes.insert((edev, eino));
                            summary.retry_unlinked += 1;
                            deferred_unlinks.push(DeferredUnlink {
                                path,
                                anchored: Some(anchored),
                                mode_type: libc::S_IFREG,
                            });
                            if full(&pending, deferred_unlinks.len())
                                && flush(
                                    &vfs,
                                    &mut pending,
                                    &mut deferred_unlinks,
                                    FlushOpts {
                                        mv: opts.r#move,
                                        copy: opts.copy,
                                        archive: None,
                                        store_inodes: &store_inodes,
                                    },
                                    &progress,
                                    summary,
                                )
                                .await?
                            {
                                synced_since_last_walk_meta = true;
                            }
                        } else {
                            summary.skipped_sources_left += 1;
                        }
                    }
                    continue;
                }
                #[allow(clippy::unnecessary_cast)]
                let perm = (st.st_mode as u32) & 0o7777;
                #[allow(clippy::unnecessary_cast)]
                let mtime = Timestamp(st.st_mtime as i64 * 1_000_000_000 + st.st_mtime_nsec as i64);
                let already_seen_inode = !seen_inodes.insert((edev, eino));
                pending.push(Pending {
                    src: path,
                    anchored: Some(anchored),
                    parent: item.id,
                    name,
                    perm,
                    size,
                    mtime,
                    seal: match seal_mode {
                        SealMode::All => true,
                        SealMode::Blobs => blob,
                        _ => false,
                    },
                    dev_ino: (edev, eino),
                    nlink,
                    already_seen_inode,
                });
                if full(&pending, deferred_unlinks.len())
                    && flush(
                        &vfs,
                        &mut pending,
                        &mut deferred_unlinks,
                        FlushOpts {
                            mv: opts.r#move,
                            copy: opts.copy,
                            archive: None,
                            store_inodes: &store_inodes,
                        },
                        &progress,
                        summary,
                    )
                    .await?
                {
                    synced_since_last_walk_meta = true;
                }
            } else {
                progress.lock().skipped += 1;
                if opts.r#move {
                    summary.skipped_sources_left += 1;
                }
            }
        }
    }
    if flush(
        &vfs,
        &mut pending,
        &mut deferred_unlinks,
        FlushOpts {
            mv: opts.r#move,
            copy: opts.copy,
            archive: None,
            store_inodes: &store_inodes,
        },
        &progress,
        summary,
    )
    .await?
    {
        synced_since_last_walk_meta = true;
    }
    if progress.lock().cancelled {
        return Err(NestError::Io(
            "cancelled; what was imported stays, the rest of the source is untouched".into(),
        ));
    }
    if opts.r#move {
        if !synced_since_last_walk_meta && (!child_dirs_seen.is_empty() || root_parent.is_some()) {
            vfs.sync_metadata().await?;
        }
        // Remove now-empty source directories deepest-first, verifying each
        // directory chain from `root_dir` and removing via `unlinkat(AT_REMOVEDIR)`.
        // Abort on tamper/identity-mismatch (`NestError::Invalid`), but ignore
        // benign I/O errors removing leftover directories after a finished move.
        child_dirs_seen.sort_by_key(|(_, chain)| std::cmp::Reverse(chain.len()));
        let rmdir_src = src.clone();
        tokio::task::spawn_blocking(move || {
            for (path, chain) in child_dirs_seen {
                let Some(((child_name, cdev, cino), parent_chain)) = chain.split_last() else {
                    continue;
                };
                let parent_fd = match open_verified_chain(
                    &root_dir,
                    parent_chain,
                    &path,
                    true,
                    &protected_inodes,
                ) {
                    Ok(fd) => fd,
                    Err(e @ NestError::Invalid(_)) => return Err(e),
                    Err(_) => continue,
                };
                if let Err(e @ NestError::Invalid(_)) =
                    rmdir_verified_entry(&parent_fd, child_name, &path, *cdev, *cino)
                {
                    return Err(e);
                }
            }
            drop(root_dir);
            if let Some((parent_fd, root_name, rdev, rino)) = root_parent
                && let Err(e @ NestError::Invalid(_)) =
                    rmdir_verified_entry(&parent_fd, &root_name, &rmdir_src, rdev, rino)
            {
                return Err(e);
            }
            Ok::<_, NestError>(())
        })
        .await
        .map_err(|e| NestError::Io(e.to_string()))??;
    }
    Ok(())
}

fn full(pending: &[Pending], deferred_unlinks: usize) -> bool {
    pending.len() + deferred_unlinks >= BATCH
        || pending.iter().map(|p| p.size).sum::<u64>() >= COPY_BATCH_BYTES
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PlaceKind {
    /// Linked or reflinked without syncing; batch flush must fsync the object
    /// file and then its deduplicated parent shard directory in parallel
    /// before publishing metadata.
    NeedsSync,
    /// Same as `NeedsSync`, and kept a hard link for an unseen external
    /// `st_nlink > 1` file on a non-reflink store (caller records warning).
    NeedsSyncExternalShared,
    /// Copied via `commit_staging` (`--copy` across filesystems; object and
    /// shard dir already synced).
    Copied,
    /// Copied via `commit_staging` to separate a shared inode on a non-reflink
    /// store (duplicate inode in this import or already a store object; object
    /// and shard dir already synced).
    AliasCopied,
}

impl PlaceKind {
    fn needs_sync(self) -> bool {
        matches!(self, Self::NeedsSync | Self::NeedsSyncExternalShared)
    }

    fn is_copied(self) -> bool {
        matches!(self, Self::Copied | Self::AliasCopied)
    }
}

struct BatchPlaceItem {
    src: PathBuf,
    anchored: Option<AnchoredFile>,
    size: u64,
    seal: bool,
    dev_ino: (u64, u64),
    nlink: u64,
    already_seen_inode: bool,
}

struct PlaceEnv<'a> {
    stores: &'a [Arc<nest_store::ObjectStore>],
    store_devs: &'a [u64],
    copy_into: usize,
    mv: bool,
    copy: bool,
    store_inodes: &'a Mutex<StoreInodeCache>,
    copied_by_store: &'a mut [u64],
    progress: &'a Mutex<ImportProgress>,
}

fn check_copy_room(
    store: &nest_store::ObjectStore,
    bytes: u64,
    already_copied_in_store: u64,
) -> std::io::Result<()> {
    let cap = store.capacity()?;
    let need = bytes
        .saturating_add(store.reserve())
        .saturating_add(already_copied_in_store);
    if cap.free < need {
        return Err(std::io::Error::from_raw_os_error(libc::ENOSPC));
    }
    Ok(())
}

fn open_anchored_regular(a: &AnchoredFile, display_src: &Path) -> std::io::Result<std::fs::File> {
    // SAFETY: `a.dir` is a valid directory fd and `a.name` is
    // NUL-terminated; `O_NOFOLLOW` never follows symlinks.
    let fd = unsafe {
        libc::openat(
            a.dir.as_raw_fd(),
            a.name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fd >= 0` is a freshly opened descriptor owned exclusively here.
    let from = std::fs::File::from(unsafe { OwnedFd::from_raw_fd(fd) });
    let st = fstat_fd(from.as_raw_fd())?;
    #[allow(clippy::unnecessary_cast)]
    let actual = (st.st_dev as u64, st.st_ino as u64);
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG || actual != (a.dev, a.ino) {
        return Err(std::io::Error::other(format!(
            "source file {} changed during move",
            display_src.display()
        )));
    }
    Ok(from)
}

fn copy_source(
    store: &nest_store::ObjectStore,
    src: &Path,
    anchored: Option<&AnchoredFile>,
    key: ObjectKey,
    size: u64,
    already_copied_in_store: u64,
    progress: &Mutex<ImportProgress>,
) -> Result<(), String> {
    check_copy_room(store, size, already_copied_in_store)
        .map_err(|e| format!("{}: copying: {e}", src.display()))?;
    let run = || -> std::io::Result<()> {
        let from = match anchored {
            Some(a) => open_anchored_regular(a, src)?,
            None => std::fs::File::open(src)?,
        };
        copy_open_file(store, from, key, progress)
    };
    run().map_err(|e| format!("{}: copying: {e}", src.display()))
}

fn try_hard_link_no_sync(
    store: &nest_store::ObjectStore,
    src: &Path,
    anchored: Option<&AnchoredFile>,
    key: ObjectKey,
) -> std::io::Result<u64> {
    match anchored {
        Some(a) => {
            store.hard_link_from_at_no_sync(a.dir.as_raw_fd(), &a.name, Some((a.dev, a.ino)), key)
        }
        None => store.hard_link_from_no_sync(src, key),
    }
}

fn try_reflink_no_sync(
    store: &nest_store::ObjectStore,
    src: &Path,
    anchored: Option<&AnchoredFile>,
    key: ObjectKey,
) -> std::io::Result<u64> {
    match anchored {
        Some(a) => {
            store.reflink_from_at_no_sync(a.dir.as_raw_fd(), &a.name, Some((a.dev, a.ino)), key)
        }
        None => store.reflink_from_no_sync(src, key),
    }
}

fn inode_in_matching_stores(env: &PlaceEnv<'_>, dev_ino: (u64, u64)) -> bool {
    let mut cache = env.store_inodes.lock();
    env.store_devs.iter().enumerate().any(|(i, &d)| {
        d != 0 && d == dev_ino.0 && cache.contains_inode(&env.stores[i], dev_ino.0, dev_ino.1)
    })
}

/// One file into whichever of `env.stores` (a host's own: primary, then its
/// disks) can link or CoW-clone it without syncing inline; batch flush fsyncs
/// linked/cloned objects and deduplicated shard dirs in parallel before
/// publishing metadata.
///
/// Shared-inode isolation (#1606) & ADR-096 preservation:
/// - For sealed non-`--move` imports (`!env.mv && p.seal`), hard-link first so
///   ADR-096 `user.sparknest.backing` names the source's own inode with
///   `nlink >= 2` (including externally hard-linked HF staging files). Clone
///   (reflink) or separate ONLY if the inode was already seen in this import
///   OR already belongs to an existing store object.
/// - On reflink-capable filesystems (btrfs, XFS), any duplicate inode in this
///   import, any `st_nlink > 1` file on `--move`, or any unsealed non-`--move`
///   file uses an O(1) CoW reflink so each store object owns a private inode.
/// - On non-reflink filesystems, we never silently full-copy every external
///   `st_nlink > 1` file; we check free space and copy ONLY when the inode was
///   already seen in this import OR already belongs to an existing store
///   object. Unseen external `st_nlink > 1` files keep their hard link with a
///   warning if the resulting store object still has `st_nlink > 1` after the
///   import finishes.
fn place_any(
    env: &mut PlaceEnv<'_>,
    p: &BatchPlaceItem,
    key: ObjectKey,
) -> Result<(usize, PlaceKind), String> {
    let sealed_keep = !env.mv && p.seal;
    let mut known_in_store: Option<bool> = None;
    let prefer_reflink = if p.already_seen_inode || (!env.mv && !p.seal) {
        true
    } else if p.nlink > 1 {
        if sealed_keep {
            let in_st = inode_in_matching_stores(env, p.dev_ino);
            known_in_store = Some(in_st);
            in_st
        } else {
            true
        }
    } else {
        false
    };

    if !prefer_reflink {
        // Fast path: single-link `--move` file (becomes private inode after
        // unlink) or sealed non-`--move` file whose inode is neither duplicated
        // in this import nor already in a store (ADR-096).
        for (i, st) in env.stores.iter().enumerate() {
            match try_hard_link_no_sync(st, &p.src, p.anchored.as_ref(), key) {
                Ok(_) => return Ok((i, PlaceKind::NeedsSync)),
                Err(e) if e.raw_os_error() == Some(libc::EXDEV) => continue,
                Err(e) => return Err(format!("{}: {e}", p.src.display())),
            }
        }
        // Different btrfs subvolume on the same disk refuses hard link with
        // EXDEV but shares extents via reflink.
        for (i, st) in env.stores.iter().enumerate() {
            match try_reflink_no_sync(st, &p.src, p.anchored.as_ref(), key) {
                Ok(_) => return Ok((i, PlaceKind::NeedsSync)),
                Err(e)
                    if matches!(
                        e.raw_os_error(),
                        Some(libc::EXDEV | libc::EOPNOTSUPP | libc::EINVAL)
                    ) =>
                {
                    continue;
                }
                Err(e) => return Err(format!("{}: {e}", p.src.display())),
            }
        }
    } else {
        // Prefer O(1) CoW clone (reflink) on every store first.
        for (i, st) in env.stores.iter().enumerate() {
            match try_reflink_no_sync(st, &p.src, p.anchored.as_ref(), key) {
                Ok(_) => return Ok((i, PlaceKind::NeedsSync)),
                Err(e)
                    if matches!(
                        e.raw_os_error(),
                        Some(libc::EXDEV | libc::EOPNOTSUPP | libc::EINVAL)
                    ) =>
                {
                    continue;
                }
                Err(e) => return Err(format!("{}: {e}", p.src.display())),
            }
        }
        // No store could reflink. Check if any store shares the source's
        // filesystem (`st_dev`) — i.e., a non-reflink filesystem like ext4/tmpfs.
        let matching: Vec<usize> = env
            .store_devs
            .iter()
            .enumerate()
            .filter_map(|(i, &d)| (d != 0 && d == p.dev_ino.0).then_some(i))
            .collect();
        if !matching.is_empty() {
            let in_store = match known_in_store {
                Some(v) => v,
                None => {
                    !p.already_seen_inode
                        && p.nlink > 1
                        && matching.iter().any(|&i| {
                            env.store_inodes.lock().contains_inode(
                                &env.stores[i],
                                p.dev_ino.0,
                                p.dev_ino.1,
                            )
                        })
                }
            };
            if p.already_seen_inode || in_store {
                let store_idx = matching[0];
                copy_source(
                    &env.stores[store_idx],
                    &p.src,
                    p.anchored.as_ref(),
                    key,
                    p.size,
                    env.copied_by_store[store_idx],
                    env.progress,
                )
                .map_err(|e| {
                    format!("{e} (needed to separate shared inode on non-reflink store)")
                })?;
                env.copied_by_store[store_idx] =
                    env.copied_by_store[store_idx].saturating_add(p.size);
                return Ok((store_idx, PlaceKind::AliasCopied));
            }
            for store_idx in matching {
                match try_hard_link_no_sync(
                    &env.stores[store_idx],
                    &p.src,
                    p.anchored.as_ref(),
                    key,
                ) {
                    Ok(_) => {
                        let kind = if p.nlink > 1 {
                            PlaceKind::NeedsSyncExternalShared
                        } else {
                            PlaceKind::NeedsSync
                        };
                        return Ok((store_idx, kind));
                    }
                    Err(e) if e.raw_os_error() == Some(libc::EXDEV) => continue,
                    Err(e) => return Err(format!("{}: {e}", p.src.display())),
                }
            }
        }
    }

    if env.copy {
        copy_source(
            &env.stores[env.copy_into],
            &p.src,
            p.anchored.as_ref(),
            key,
            p.size,
            env.copied_by_store[env.copy_into],
            env.progress,
        )?;
        env.copied_by_store[env.copy_into] =
            env.copied_by_store[env.copy_into].saturating_add(p.size);
        Ok((env.copy_into, PlaceKind::Copied))
    } else {
        Err(format!(
            "{}: not on the same filesystem as the sparknest store (import links; pass --copy to copy)",
            p.src.display()
        ))
    }
}

fn copy_open_file(
    store: &nest_store::ObjectStore,
    mut from: std::fs::File,
    key: ObjectKey,
    progress: &Mutex<ImportProgress>,
) -> std::io::Result<()> {
    let len = from.metadata()?.len();
    store.reserve_room(len)?;
    let st = store.begin_staging(key)?;
    st.presize(len)?;
    // Whole 4 MiB chunks (aligned offsets), written directly through io_uring
    // with the store's window in flight; the source is read once and its pages
    // dropped.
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
        Err(e) if e.raw_os_error() == Some(libc::EXDEV) && copy => {
            let run = || -> std::io::Result<()> {
                let from = std::fs::File::open(src)?;
                copy_open_file(store, from, key, progress)
            };
            run()
                .map(|_| true)
                .map_err(|e| format!("{}: copying: {e}", src.display()))
        }
        Err(e) => Err(match e.raw_os_error() {
            Some(libc::EXDEV) => format!(
                "{}: not on the same filesystem as the sparknest store (import links; pass --copy to copy)",
                src.display()
            ),
            _ => format!("{}: {e}", src.display()),
        }),
    }
}

struct FlushOpts<'a> {
    mv: bool,
    copy: bool,
    archive: Option<&'a Arc<Archive>>,
    store_inodes: &'a Arc<Mutex<StoreInodeCache>>,
}

/// Flush pending regular-file imports and any queued symlink/adopted-blob
/// source unlinks. Returns `Ok(true)` if a `sync_metadata()` barrier ran.
async fn flush(
    vfs: &Vfs,
    pending: &mut Vec<Pending>,
    deferred_unlinks: &mut Vec<DeferredUnlink>,
    opts: FlushOpts<'_>,
    progress: &Arc<Mutex<ImportProgress>>,
    summary: &mut ImportSummaryStats,
) -> NestResult<bool> {
    let FlushOpts {
        mv,
        copy,
        archive,
        store_inodes,
    } = opts;
    if pending.is_empty() && deferred_unlinks.is_empty() {
        return Ok(false);
    }
    let mut to_unlink: Vec<DeferredUnlink> = Vec::new();
    if !pending.is_empty() {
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
        let items: Vec<BatchPlaceItem> = batch
            .iter()
            .map(|p| BatchPlaceItem {
                src: p.src.clone(),
                anchored: p.anchored.clone(),
                size: p.size,
                seal: p.seal,
                dev_ino: p.dev_ino,
                nlink: p.nlink,
                already_seen_inode: p.already_seen_inode,
            })
            .collect();
        let pr = progress.clone();
        let (sts, d, on, ino_cache) = (
            stores.clone(),
            vfs.data().clone(),
            ids.clone(),
            store_inodes.clone(),
        );
        type Linked = Result<(usize, PlaceKind, Arc<Claim>), String>;
        let linked: Vec<Linked> = tokio::task::spawn_blocking(move || {
            let store_devs: Vec<u64> = sts
                .iter()
                .map(|st| {
                    std::fs::symlink_metadata(st.root().join("objects"))
                        .map(|m| m.dev())
                        .unwrap_or(0)
                })
                .collect();
            let mut copied_by_store = vec![0u64; sts.len()];
            let mut out: Vec<Linked> = Vec::with_capacity(items.len());
            let mut files_to_sync: Vec<(usize, usize, ObjectKey)> = Vec::new();
            let mut env = PlaceEnv {
                stores: &sts,
                store_devs: &store_devs,
                copy_into,
                mv,
                copy,
                store_inodes: &ino_cache,
                copied_by_store: &mut copied_by_store,
                progress: &pr,
            };
            // 1. Link/clone/stage all files in the batch without syncing linked
            //    or cloned files inline.
            for (i, item) in items.iter().enumerate() {
                let key = ObjectKey::new(FileId(first.0 + i as u64), nest_types::Generation(1));
                let mut claims: Vec<Claim> = on
                    .iter()
                    .zip(&sts)
                    .map(|(id, st)| d.try_claim(*id, st, key).expect("a new file id"))
                    .collect();
                match place_any(&mut env, item, key) {
                    Ok((into, kind)) => {
                        let claim = claims.swap_remove(into);
                        claim.installed();
                        if kind.needs_sync() {
                            files_to_sync.push((i, into, key));
                        }
                        out.push(Ok((into, kind, Arc::new(claim))));
                    }
                    Err(e) => out.push(Err(e)),
                }
            }
            // 2. Fsync linked/cloned files in parallel with a bounded worker
            //    pool (`IMPORT_FSYNC_THREADS = 24`) so NVMe queues are not
            //    starved for concurrent RDMA reads (ADR-123).
            let file_errs =
                parallel_run(&files_to_sync, IMPORT_FSYNC_THREADS, |&(_, into, key)| {
                    sts[into].sync_object(key)
                });
            let mut dirs_set: std::collections::BTreeSet<(usize, u8)> =
                std::collections::BTreeSet::new();
            for (&(i, into, key), err) in files_to_sync.iter().zip(file_errs) {
                if let Some(e) = err {
                    let _ = sts[into].delete(key);
                    out[i] = Err(format!("{}: syncing object: {e}", items[i].src.display()));
                } else {
                    dirs_set.insert((into, (key.file.0 & 0xff) as u8));
                }
            }
            // 3. Fsync every touched object parent shard directory ONCE per
            //    batch (deduplicated; never `syncfs`) in parallel strictly
            //    before publishing metadata or unlinking sources (ADR-123).
            let dirs_to_sync: Vec<(usize, u8)> = dirs_set.into_iter().collect();
            let dir_errs = parallel_run(
                &dirs_to_sync,
                IMPORT_FSYNC_THREADS,
                |&(store_idx, shard)| sts[store_idx].sync_shard_dir(shard),
            );
            for (&(store_idx, shard), err) in dirs_to_sync.iter().zip(dir_errs) {
                if let Some(e) = err {
                    for (i, item) in out.iter_mut().enumerate() {
                        let key =
                            ObjectKey::new(FileId(first.0 + i as u64), nest_types::Generation(1));
                        let key_shard = (key.file.0 & 0xff) as u8;
                        if matches!(
                            item,
                            Ok((into, kind, _))
                                if *into == store_idx && kind.needs_sync() && key_shard == shard
                        ) {
                            let _ = sts[store_idx].delete(key);
                            *item = Err(format!(
                                "{}: syncing object directory: {e}",
                                items[i].src.display()
                            ));
                        }
                    }
                }
            }
            out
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
        if !cmds.is_empty() {
            // Refused ones are deleted; without an answer all stay, since the
            // commit may still come.
            let results = vfs.data().publish(cmds).await?;
            let mut exists_to_check: Vec<usize> = Vec::new();
            {
                let mut pr = progress.lock();
                for (r, i) in results.into_iter().zip(idx) {
                    let p = &batch[i];
                    let (into, kind) = match linked[i] {
                        Ok((into, k, _)) => (into, k),
                        Err(_) => continue,
                    };
                    match r {
                        Ok(_) => {
                            pr.files += 1;
                            // Copies were counted as they were written.
                            if !kind.is_copied() {
                                pr.bytes += p.size;
                            }
                            if kind == PlaceKind::AliasCopied {
                                summary.alias_copied_files += 1;
                                summary.alias_copied_bytes += p.size;
                            } else if kind == PlaceKind::NeedsSyncExternalShared {
                                let key = ObjectKey::new(
                                    FileId(first.0 + i as u64),
                                    nest_types::Generation(1),
                                );
                                summary
                                    .external_shared_candidates
                                    .push((stores[into].clone(), key));
                            }
                            if mv {
                                to_unlink.push(DeferredUnlink {
                                    path: p.src.clone(),
                                    anchored: p.anchored.clone(),
                                    mode_type: libc::S_IFREG,
                                });
                            }
                        }
                        Err(NestError::Exists) => {
                            pr.skipped += 1;
                            if mv {
                                exists_to_check.push(i);
                            }
                        }
                        Err(e) => pr.errors.push(format!("{}: {e}", p.src.display())),
                    }
                }
            }
            for i in exists_to_check {
                let p = &batch[i];
                let existing = vfs
                    .data()
                    .with_reader(|c| query::lookup(c, p.parent, &p.name))
                    .map_err(sql)?;
                let matched = match (existing, p.anchored.as_ref()) {
                    (Some(existing_id), Some(a)) => {
                        verify_existing_regular_matches(vfs, existing_id, a, p.size, archive)
                            .await?
                    }
                    _ => false,
                };
                if matched {
                    summary.retry_unlinked += 1;
                    to_unlink.push(DeferredUnlink {
                        path: p.src.clone(),
                        anchored: p.anchored.clone(),
                        mode_type: libc::S_IFREG,
                    });
                } else {
                    summary.skipped_sources_left += 1;
                }
            }
        }
    }
    if mv {
        to_unlink.extend(std::mem::take(deferred_unlinks));
    } else {
        deferred_unlinks.clear();
    }
    if to_unlink.is_empty() {
        return Ok(false);
    }
    // Make imported regular-file, symlink, and adopted-blob metadata durable in
    // `meta.sqlite` and `raft.sqlite` across a majority of voters via ONE
    // barrier per batch before unlinking any `--move` sources (ADR-123).
    vfs.sync_metadata().await?;
    tokio::task::spawn_blocking(move || {
        // Group by parent `VerifiedDir` fd so each directory gets one
        // short-lived private `StageDir` (at most one extra fd open at a
        // time), then drop it immediately after unlinking that dir's entries.
        type UnlinkGroup = (Arc<VerifiedDir>, Vec<(PathBuf, AnchoredFile, libc::mode_t)>);
        let mut by_dir: Vec<UnlinkGroup> = Vec::new();
        let mut dir_idx: HashMap<RawFd, usize> = HashMap::new();
        for item in to_unlink {
            let Some(a) = item.anchored else {
                return Err(NestError::Invalid(format!(
                    "refusing import --move: missing verified directory fd for {}",
                    item.path.display()
                )));
            };
            let raw = a.dir.as_raw_fd();
            if let Some(&idx) = dir_idx.get(&raw) {
                by_dir[idx].1.push((item.path, a, item.mode_type));
            } else {
                dir_idx.insert(raw, by_dir.len());
                by_dir.push((a.dir.clone(), vec![(item.path, a, item.mode_type)]));
            }
        }
        for (dir, items) in by_dir {
            let stage = StageDir::create_in(dir)
                .map_err(|e| NestError::Io(format!("creating unlink staging dir: {e}")))?;
            for (s, a, mode_type) in items {
                stage.unlink_verified(&a.name, &s, a.dev, a.ino, mode_type)?;
            }
        }
        Ok::<_, NestError>(())
    })
    .await
    .map_err(|e| NestError::Io(e.to_string()))??;
    Ok(true)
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
    import_entries_with_notes(vfs, entries, mv, copy, archive, progress, None).await
}

/// Like [`import_entries`], surfacing copy and shared-inode summary notes into
/// `notes` (on success, cancel, and error paths).
pub async fn import_entries_with_notes(
    vfs: &Arc<Vfs>,
    entries: Vec<Entry>,
    mv: bool,
    copy: bool,
    archive: Option<&Arc<Archive>>,
    progress: &Arc<Mutex<ImportProgress>>,
    notes: Option<&Arc<Mutex<Vec<String>>>>,
) -> NestResult<()> {
    let mut summary = ImportSummaryStats::default();
    let res = import_entries_body(vfs, entries, mv, copy, archive, progress, &mut summary).await;
    summary.emit_notes(mv, None, notes).await;
    res
}

async fn import_entries_body(
    vfs: &Arc<Vfs>,
    entries: Vec<Entry>,
    mv: bool,
    copy: bool,
    archive: Option<&Arc<Archive>>,
    progress: &Arc<Mutex<ImportProgress>>,
    summary: &mut ImportSummaryStats,
) -> NestResult<()> {
    let mut anchored_entries: Vec<Option<(PathBuf, AnchoredFile)>> = if mv {
        let mut roots = protected_roots(vfs, None);
        if let Some(a) = archive {
            roots.push(ProtectedRoot::new(
                ProtectedKind::ArchiveStore(a.name.clone()),
                a.store.root().to_path_buf(),
            ));
        }
        let srcs: Vec<PathBuf> = entries.iter().map(|e| e.src.clone()).collect();
        tokio::task::spawn_blocking(move || {
            let protected_inodes = protected_dir_inode_set(&roots)?;
            let mut dir_cache: HashMap<PathBuf, Arc<VerifiedDir>> = HashMap::new();
            let mut out = Vec::with_capacity(srcs.len());
            for s in &srcs {
                let real = check_move_source_with_roots(s, &roots)?;
                let (Some(parent), Some(fname)) = (real.parent(), real.file_name()) else {
                    return Err(NestError::Invalid(format!(
                        "cannot verify import --move source {}",
                        real.display()
                    )));
                };
                let dir_fd = match dir_cache.get(parent) {
                    Some(d) => d.clone(),
                    None => {
                        let d =
                            Arc::new(open_dir_path(parent, true, None, true, &protected_inodes)?);
                        dir_cache.insert(parent.to_path_buf(), d.clone());
                        d
                    }
                };
                let name_c = cstring_bytes(fname.as_bytes(), &real)?;
                let st = fstatat_nofollow(&dir_fd, &name_c).map_err(|e| {
                    NestError::Invalid(format!(
                        "cannot verify import --move source {}: {e}",
                        real.display()
                    ))
                })?;
                if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
                    return Err(NestError::Invalid(format!(
                        "import --move source {} must be a regular file",
                        real.display()
                    )));
                }
                #[allow(clippy::unnecessary_cast)]
                let anchored = AnchoredFile {
                    dir: dir_fd,
                    name: name_c,
                    dev: st.st_dev as u64,
                    ino: st.st_ino as u64,
                };
                out.push(Some((real, anchored)));
            }
            Ok::<_, NestError>(out)
        })
        .await
        .map_err(|e| NestError::Io(e.to_string()))??
    } else {
        vec![None; entries.len()]
    };
    let mut dirs: std::collections::HashMap<String, FileId> = std::collections::HashMap::new();
    let mut pending: Vec<Pending> = Vec::new();
    let mut seen_inodes: HashSet<(u64, u64)> = HashSet::new();
    let store_inodes = Arc::new(Mutex::new(StoreInodeCache::default()));
    for (e, pre_anchored) in entries.into_iter().zip(anchored_entries.drain(..)) {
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
        let (real, anchored) = match pre_anchored {
            Some((r, a)) => (r, Some(a)),
            None => match std::fs::canonicalize(&e.src) {
                Ok(r) => (r, None),
                Err(err) => {
                    progress
                        .lock()
                        .errors
                        .push(format!("{}: {err}", e.src.display()));
                    continue;
                }
            },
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
                Ok(true) => {
                    seen_inodes.insert((md.dev(), md.ino()));
                    p.adopted += 1;
                }
                // Same name, other size (or a link to something else): not
                // the same blob; a person decides.
                Err(NestError::Invalid(m)) => p.errors.push(format!("{}: {m}", e.src.display())),
                // Already a copy here, or another filesystem: nothing to do.
                _ => p.skipped += 1,
            }
            p.adopted_bytes += md.len();
            continue;
        }
        let dev_ino = (md.dev(), md.ino());
        let already_seen_inode = !seen_inodes.insert(dev_ino);
        pending.push(Pending {
            src: real,
            anchored,
            parent,
            name: name.as_bytes().to_vec(),
            perm: md.mode() & 0o7777,
            size: md.len(),
            mtime: Timestamp(md.mtime() * 1_000_000_000 + md.mtime_nsec()),
            seal: e.seal,
            dev_ino,
            nlink: md.nlink(),
            already_seen_inode,
        });
        if full(&pending, 0) {
            let mut empty_unlinks = Vec::new();
            flush(
                vfs,
                &mut pending,
                &mut empty_unlinks,
                FlushOpts {
                    mv,
                    copy,
                    archive,
                    store_inodes: &store_inodes,
                },
                progress,
                summary,
            )
            .await?;
        }
    }
    let mut empty_unlinks = Vec::new();
    flush(
        vfs,
        &mut pending,
        &mut empty_unlinks,
        FlushOpts {
            mv,
            copy,
            archive,
            store_inodes: &store_inodes,
        },
        progress,
        summary,
    )
    .await?;
    Ok(())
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
