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
    run_checked(vfs, ctx, opts, progress).await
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
    run_checked(vfs, ctx, opts, progress).await
}

struct QueuedDir {
    path: PathBuf,
    chain: Vec<DirHop>,
    id: FileId,
    in_blobs: bool,
}

async fn run_checked(
    vfs: Arc<Vfs>,
    ctx: RunContext,
    opts: ImportOptions,
    progress: Arc<Mutex<ImportProgress>>,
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
                let r = match target {
                    Ok(t) => vfs.symlink(item.id, &name, &t).await,
                    Err(err) => Err(NestError::Io(err.to_string())),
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
                                    opts.r#move,
                                    opts.copy,
                                    None,
                                    &progress,
                                )
                                .await?
                            {
                                synced_since_last_walk_meta = true;
                            }
                        }
                    }
                    Err(NestError::Exists) => progress.lock().skipped += 1,
                    Err(err) => progress
                        .lock()
                        .errors
                        .push(format!("{}: {err}", path.display())),
                }
            } else if ftype == libc::S_IFREG {
                if name.ends_with(b".incomplete") || name.ends_with(b".lock") {
                    progress.lock().skipped += 1; // interrupted downloads, stale locks
                    continue;
                }
                let size = st.st_size.max(0) as u64;
                // Content-addressed blobs (named by their hash) that the
                // namespace already has: adopt this file as a local copy.
                let blob = item.in_blobs && !mutable_blob_sidecar(&name);
                if blob {
                    let existing = vfs
                        .data()
                        .with_reader(|c| query::lookup(c, item.id, &name))
                        .map_err(sql)?;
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
                                        anchored: Some(AnchoredFile {
                                            dir: dir_fd.clone(),
                                            name: name_c,
                                            dev: edev,
                                            ino: eino,
                                        }),
                                        mode_type: libc::S_IFREG,
                                    });
                                    if full(&pending, deferred_unlinks.len())
                                        && flush(
                                            &vfs,
                                            &mut pending,
                                            &mut deferred_unlinks,
                                            opts.r#move,
                                            opts.copy,
                                            None,
                                            &progress,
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
                }
                #[allow(clippy::unnecessary_cast)]
                let perm = (st.st_mode as u32) & 0o7777;
                #[allow(clippy::unnecessary_cast)]
                let mtime = Timestamp(st.st_mtime as i64 * 1_000_000_000 + st.st_mtime_nsec as i64);
                pending.push(Pending {
                    src: path,
                    anchored: Some(AnchoredFile {
                        dir: dir_fd.clone(),
                        name: name_c,
                        dev: edev,
                        ino: eino,
                    }),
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
                });
                if full(&pending, deferred_unlinks.len())
                    && flush(
                        &vfs,
                        &mut pending,
                        &mut deferred_unlinks,
                        opts.r#move,
                        opts.copy,
                        None,
                        &progress,
                    )
                    .await?
                {
                    synced_since_last_walk_meta = true;
                }
            } else {
                progress.lock().skipped += 1;
            }
        }
    }
    if flush(
        &vfs,
        &mut pending,
        &mut deferred_unlinks,
        opts.r#move,
        opts.copy,
        None,
        &progress,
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
                    rmdir_verified_entry(&parent_fd, &root_name, &src, rdev, rino)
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
    /// Linked or reflinked with file data/inode already fsynced; caller must
    /// fsync the deduplicated touched object shard directory once per batch
    /// before publishing metadata.
    NeedsDirSync,
    /// Copied via `commit_staging` (both object file and shard dir synced).
    Copied,
    /// Linked via fallback path (both object file and shard dir synced).
    SyncedLink,
}

/// One file into whichever of `stores` (a host's own: primary, then its
/// disks) can link it, else with `copy` a copy into `stores[copy_into]`.
/// Returns the index of the store that took it and how it was placed.
fn place_any(
    stores: &[Arc<nest_store::ObjectStore>],
    copy_into: usize,
    src: &std::path::Path,
    anchored: Option<&AnchoredFile>,
    key: ObjectKey,
    copy: bool,
    progress: &Mutex<ImportProgress>,
) -> Result<(usize, PlaceKind), String> {
    // A hard link where one can be made (the store on the source's own
    // filesystem), then a clone (another subvolume of the same btrfs).
    // Each linked/cloned file is fsynced immediately; the batch caller fsyncs
    // each touched object shard directory once per batch before publishing.
    for clone in [false, true] {
        for (i, st) in stores.iter().enumerate() {
            let r = match (clone, anchored) {
                (false, Some(a)) => st.hard_link_from_at_no_dir_sync(
                    a.dir.as_raw_fd(),
                    &a.name,
                    Some((a.dev, a.ino)),
                    key,
                ),
                (true, Some(a)) => st.reflink_from_at_no_dir_sync(
                    a.dir.as_raw_fd(),
                    &a.name,
                    Some((a.dev, a.ino)),
                    key,
                ),
                (false, None) => st.hard_link_from_no_dir_sync(src, key),
                (true, None) => st.reflink_from_no_dir_sync(src, key),
            };
            match r {
                Ok(_) => return Ok((i, PlaceKind::NeedsDirSync)),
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
    match anchored {
        Some(a) => place_at(&stores[copy_into], a, src, key, copy, progress).map(|c| {
            (
                copy_into,
                if c {
                    PlaceKind::Copied
                } else {
                    PlaceKind::SyncedLink
                },
            )
        }),
        None => place(&stores[copy_into], src, key, copy, progress).map(|c| {
            (
                copy_into,
                if c {
                    PlaceKind::Copied
                } else {
                    PlaceKind::SyncedLink
                },
            )
        }),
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

fn place_at(
    store: &nest_store::ObjectStore,
    a: &AnchoredFile,
    display_src: &std::path::Path,
    key: ObjectKey,
    copy: bool,
    progress: &Mutex<ImportProgress>,
) -> Result<bool, String> {
    match store.link_from_at(a.dir.as_raw_fd(), &a.name, Some((a.dev, a.ino)), key) {
        Ok(_) => Ok(false),
        Err(e) if e.raw_os_error() == Some(libc::EXDEV) && copy => {
            let run = || -> std::io::Result<()> {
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
                copy_open_file(store, from, key, progress)
            };
            run()
                .map(|_| true)
                .map_err(|e| format!("{}: copying: {e}", display_src.display()))
        }
        Err(e) => Err(match e.raw_os_error() {
            Some(libc::EXDEV) => format!(
                "{}: not on the same filesystem as the sparknest store (import links; pass --copy to copy)",
                display_src.display()
            ),
            _ => format!("{}: {e}", display_src.display()),
        }),
    }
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

/// Flush pending regular-file imports and any queued symlink/adopted-blob
/// source unlinks. Returns `Ok(true)` if a `sync_metadata()` barrier ran.
async fn flush(
    vfs: &Vfs,
    pending: &mut Vec<Pending>,
    deferred_unlinks: &mut Vec<DeferredUnlink>,
    mv: bool,
    copy: bool,
    archive: Option<&Arc<Archive>>,
    progress: &Arc<Mutex<ImportProgress>>,
) -> NestResult<bool> {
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
        let srcs: Vec<(PathBuf, Option<AnchoredFile>)> = batch
            .iter()
            .map(|p| (p.src.clone(), p.anchored.clone()))
            .collect();
        let pr = progress.clone();
        let (sts, d, on) = (stores, vfs.data().clone(), ids.clone());
        type Linked = Result<(usize, PlaceKind, Arc<Claim>), String>;
        let linked: Vec<Linked> = tokio::task::spawn_blocking(move || {
            let mut out: Vec<Linked> = Vec::with_capacity(srcs.len());
            let mut dirs_to_sync: std::collections::BTreeSet<(usize, u8)> =
                std::collections::BTreeSet::new();
            for (i, (s, anchored)) in srcs.iter().enumerate() {
                let key = ObjectKey::new(FileId(first.0 + i as u64), nest_types::Generation(1));
                let mut claims: Vec<Claim> = on
                    .iter()
                    .zip(&sts)
                    .map(|(id, st)| d.try_claim(*id, st, key).expect("a new file id"))
                    .collect();
                match place_any(&sts, copy_into, s, anchored.as_ref(), key, copy, &pr) {
                    Ok((into, kind)) => {
                        let claim = claims.swap_remove(into);
                        claim.installed();
                        if kind == PlaceKind::NeedsDirSync {
                            dirs_to_sync.insert((into, (key.file.0 & 0xff) as u8));
                        }
                        out.push(Ok((into, kind, Arc::new(claim))));
                    }
                    Err(e) => out.push(Err(e)),
                }
            }
            // Fsync every touched object parent shard directory ONCE per batch
            // (deduplicated; never `syncfs`) strictly before publishing
            // metadata or unlinking sources (ADR-123).
            for (store_idx, shard) in dirs_to_sync {
                if let Err(e) = sts[store_idx].sync_shard_dir(shard) {
                    for (i, item) in out.iter_mut().enumerate() {
                        let key_shard = ((first.0 + i as u64) & 0xff) as u8;
                        if matches!(
                            item,
                            Ok((into, PlaceKind::NeedsDirSync, _))
                                if *into == store_idx && key_shard == shard
                        ) {
                            *item = Err(format!(
                                "{}: syncing object directory: {e}",
                                srcs[i].0.display()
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
            let mut pr = progress.lock();
            for (r, i) in results.into_iter().zip(idx) {
                let p = &batch[i];
                let copied = matches!(linked[i], Ok((_, PlaceKind::Copied, _)));
                match r {
                    Ok(_) => {
                        pr.files += 1;
                        // Copies were counted as they were written.
                        if !copied {
                            pr.bytes += p.size;
                        }
                        if mv {
                            to_unlink.push(DeferredUnlink {
                                path: p.src.clone(),
                                anchored: p.anchored.clone(),
                                mode_type: libc::S_IFREG,
                            });
                        }
                    }
                    Err(NestError::Exists) => pr.skipped += 1,
                    Err(e) => pr.errors.push(format!("{}: {e}", p.src.display())),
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
            anchored,
            parent,
            name: name.as_bytes().to_vec(),
            perm: md.mode() & 0o7777,
            size: md.len(),
            mtime: Timestamp(md.mtime() * 1_000_000_000 + md.mtime_nsec()),
            seal: e.seal,
        });
        if full(&pending, 0) {
            let mut empty_unlinks = Vec::new();
            flush(
                vfs,
                &mut pending,
                &mut empty_unlinks,
                mv,
                copy,
                archive,
                progress,
            )
            .await?;
        }
    }
    let mut empty_unlinks = Vec::new();
    flush(
        vfs,
        &mut pending,
        &mut empty_unlinks,
        mv,
        copy,
        archive,
        progress,
    )
    .await
    .map(|_| ())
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
