//! Fail-closed structural safety primitives for `nest hf import --move` (#1512, #1524).
//!
//! Zero content hashing / zero SHA-256 reads. Enforces instant (<1 ms)
//! structural invariants before mutating or symlinking any source Hugging Face
//! cache directory:
//! 1. **Pre-swap bidirectional hub/alias canary probe** (RAII-guarded): proves
//!    the SparkNest mount target reflects this cluster's live namespace AND is
//!    completely disjoint from the source path (catching FUSE aliases, second
//!    host mounts, cluster symlinks, bind mounts, network shares, and nested
//!    hub directories before any rename or unlink).
//! 2. **Single-filesystem (`st_dev`), `openat2(RESOLVE_NO_XDEV | RESOLVE_NO_SYMLINKS | RESOLVE_BENEATH)`,
//!    and `statx` mount-ID enforcement**: refuses cross-device and same-device
//!    bind mounts on both directories and single files, and fails closed if
//!    neither `openat2` nor `statx` mount-ID is supported by the kernel.
//! 3. **Metadata & liveness verification**: checks distinct mount inodes,
//!    `st_nlink >= 2` whenever a source shares `(st_dev, st_ino)` with a local
//!    store object, durable `sync_metadata()`, and linearizable cluster target
//!    liveness right before swap AND right before source unlinks.
//! 4. **FD-anchored audit & staged unlinking**: records full `EntryFp` for
//!    every regular file, symlink, and strict HF housekeeping file; removes
//!    only verified entries isolated through a private `0700` `StageDir` via
//!    `renameat2(RENAME_NOREPLACE)` + `fstatat` re-check + `unlinkat`.

use crate::selector;
use nest_data::Vfs;
use nest_store::ObjectKey;
use nest_types::move_guard::{HOST_MARKER, STORE_MARKER, is_fuse_magic};
use nest_types::{
    FileId, FileKind, GenState, Generation, NestError, NestResult, NodeId, ReplicaState, StoreId,
};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ffi::{CStr, CString, OsStr, OsString};
use std::io::Read;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

const CACHEDIR_TAG_SIG: &[u8] = b"Signature: 8a477f597d28d172789f06886806bc55";
const STATX_MNT_ID_UNIQUE: libc::c_uint = 0x4000;
const RESOLVE_NO_XDEV: u64 = 0x01;
const RESOLVE_NO_SYMLINKS: u64 = 0x04;
const RESOLVE_BENEATH: u64 = 0x08;

static STAGE_SEQ: AtomicU64 = AtomicU64::new(0);
static ACTIVE_CANARIES: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);
static ACTIVE_MOVES: LazyLock<Mutex<HashSet<(u64, u64)>>> = LazyLock::new(Default::default);

#[cfg(debug_assertions)]
#[derive(Default)]
struct MoveTestHooks {
    sync_metadata_calls: HashMap<usize, u64>,
    fail_sync_metadata: HashSet<usize>,
    before_move_swap: HashMap<usize, Box<dyn FnOnce() + Send>>,
    before_move_unlink: HashMap<usize, Box<dyn FnOnce() + Send>>,
}

#[cfg(debug_assertions)]
static MOVE_TEST_HOOKS: LazyLock<Mutex<MoveTestHooks>> = LazyLock::new(Default::default);

#[cfg(debug_assertions)]
pub fn sync_metadata_calls_for_test(vfs: &Arc<Vfs>) -> u64 {
    MOVE_TEST_HOOKS
        .lock()
        .sync_metadata_calls
        .get(&(Arc::as_ptr(vfs) as usize))
        .copied()
        .unwrap_or(0)
}

#[cfg(debug_assertions)]
pub fn set_fail_sync_metadata_for_test(vfs: &Arc<Vfs>, fail: bool) {
    let key = Arc::as_ptr(vfs) as usize;
    let mut hooks = MOVE_TEST_HOOKS.lock();
    if fail {
        hooks.fail_sync_metadata.insert(key);
    } else {
        hooks.fail_sync_metadata.remove(&key);
    }
}

#[cfg(debug_assertions)]
pub fn set_before_move_swap_for_test(vfs: &Arc<Vfs>, hook: Option<Box<dyn FnOnce() + Send>>) {
    let key = Arc::as_ptr(vfs) as usize;
    let mut hooks = MOVE_TEST_HOOKS.lock();
    match hook {
        Some(h) => {
            hooks.before_move_swap.insert(key, h);
        }
        None => {
            hooks.before_move_swap.remove(&key);
        }
    }
}

#[cfg(debug_assertions)]
pub fn set_before_move_unlink_for_test(vfs: &Arc<Vfs>, hook: Option<Box<dyn FnOnce() + Send>>) {
    let key = Arc::as_ptr(vfs) as usize;
    let mut hooks = MOVE_TEST_HOOKS.lock();
    match hook {
        Some(h) => {
            hooks.before_move_unlink.insert(key, h);
        }
        None => {
            hooks.before_move_unlink.remove(&key);
        }
    }
}

/// Durably fsync committed Raft metadata before any `--move` swap or unlink.
pub(crate) async fn sync_metadata_for_move(vfs: &Arc<Vfs>) -> NestResult<()> {
    #[cfg(debug_assertions)]
    {
        let key = Arc::as_ptr(vfs) as usize;
        let mut hooks = MOVE_TEST_HOOKS.lock();
        *hooks.sync_metadata_calls.entry(key).or_insert(0) += 1;
        if hooks.fail_sync_metadata.contains(&key) {
            return Err(NestError::Io("injected sync_metadata failure".into()));
        }
    }
    vfs.sync_metadata().await
}

#[repr(C)]
struct OpenHow {
    flags: u64,
    mode: u64,
    resolve: u64,
}

#[cfg(test)]
#[derive(Clone, Debug, Default)]
struct MountFault {
    /// Entry name whose `statx` reports a different mount ID (bind mount).
    statx_bind_name: Option<OsString>,
    /// Entry name whose `openat2(RESOLVE_NO_XDEV)` returns `EXDEV` (bind mount).
    openat2_bind_name: Option<OsString>,
    /// Simulate a kernel where `statx` does not report mount IDs (`Ok(None)`).
    statx_no_mnt_id: bool,
    /// Simulate a kernel where `openat2` returns `ENOSYS`.
    openat2_nosys: bool,
}

#[cfg(test)]
std::thread_local! {
    static MOUNT_FAULT: std::cell::RefCell<Option<MountFault>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
struct MountFaultGuard;

#[cfg(test)]
impl MountFaultGuard {
    fn install(fault: MountFault) -> Self {
        MOUNT_FAULT.with(|slot| *slot.borrow_mut() = Some(fault));
        Self
    }
}

#[cfg(test)]
impl Drop for MountFaultGuard {
    fn drop(&mut self) {
        MOUNT_FAULT.with(|slot| *slot.borrow_mut() = None);
    }
}

/// Process-local exclusion guard preventing two concurrent `hf import --move`
/// runs in the same daemon from racing on the same or overlapping source
/// directory inodes (whole cache vs whole cache, or whole cache vs single repo).
pub(crate) struct ActiveMoveGuard {
    keys: Vec<(u64, u64)>,
}

impl ActiveMoveGuard {
    #[cfg(test)]
    pub fn acquire(path: &Path) -> NestResult<Self> {
        Self::acquire_all(&[path])
    }

    pub fn acquire_all(paths: &[&Path]) -> NestResult<Self> {
        let mut pairs: Vec<((u64, u64), &Path)> = Vec::with_capacity(paths.len());
        for &p in paths {
            let md = std::fs::symlink_metadata(p)
                .map_err(|e| NestError::Invalid(format!("{}: {e}", p.display())))?;
            let key = (md.dev(), md.ino());
            if !pairs.iter().any(|(k, _)| *k == key) {
                pairs.push((key, p));
            }
        }
        let mut active = ACTIVE_MOVES.lock();
        for &(key, p) in &pairs {
            if active.contains(&key) {
                return Err(NestError::Busy(format!(
                    "another hf import --move is already running on {}",
                    p.display()
                )));
            }
        }
        let mut keys = Vec::with_capacity(pairs.len());
        for (key, _) in pairs {
            active.insert(key);
            keys.push(key);
        }
        Ok(Self { keys })
    }
}

impl Drop for ActiveMoveGuard {
    fn drop(&mut self) {
        let mut active = ACTIVE_MOVES.lock();
        for key in &self.keys {
            active.remove(key);
        }
    }
}

/// Complete stat fingerprint for any regular file or symlink entry audited for
/// `hf import --move`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct EntryFp {
    pub mode_type: libc::mode_t,
    pub dev: u64,
    pub ino: u64,
    pub size: u64,
    pub mtime: (i64, i64),
    pub ctime: (i64, i64),
    pub nlink: u64,
}

impl EntryFp {
    pub fn of_stat(st: &libc::stat) -> Self {
        #[allow(clippy::unnecessary_cast)]
        Self {
            mode_type: st.st_mode & libc::S_IFMT,
            dev: st.st_dev as u64,
            ino: st.st_ino as u64,
            size: st.st_size as u64,
            mtime: (st.st_mtime as i64, st.st_mtime_nsec as i64),
            ctime: (st.st_ctime as i64, st.st_ctime_nsec as i64),
            nlink: st.st_nlink as u64,
        }
    }

    pub fn of_metadata(md: &std::fs::Metadata) -> Self {
        Self {
            mode_type: md.mode() & libc::S_IFMT,
            dev: md.dev(),
            ino: md.ino(),
            size: md.len(),
            mtime: (md.mtime(), md.mtime_nsec()),
            ctime: (md.ctime(), md.ctime_nsec()),
            nlink: md.nlink(),
        }
    }

    /// Match a same-filesystem blob between initial scan and post-import
    /// verification: `import_entries` / `--spread` may have hard-linked (and
    /// later retired) the source in SparkNest's store (advancing `nlink` and
    /// `ctime`), while identity, size, and `mtime` must remain unchanged.
    pub fn matches_scan(&self, cur: &Self) -> bool {
        self.mode_type == cur.mode_type
            && self.dev == cur.dev
            && self.ino == cur.ino
            && self.size == cur.size
            && self.mtime == cur.mtime
    }

    /// Strict match: no legitimate operation alters `ctime` either (used after
    /// verification settles, and for copied files that are never hard-linked).
    pub fn matches_strict(&self, cur: &Self) -> bool {
        self.mode_type == cur.mode_type
            && self.dev == cur.dev
            && self.ino == cur.ino
            && self.size == cur.size
            && self.mtime == cur.mtime
            && self.ctime == cur.ctime
    }

    /// Match immediately before staged unlink: exact `matches_strict`, except
    /// when this cleanup pass itself already unlinked another hardlink to the
    /// exact same regular-file inode (which decrements `nlink` and advances
    /// `ctime` without altering `size` or `mtime`).
    pub fn matches_for_unlink(&self, cur: &Self, inode_already_unlinked: bool) -> bool {
        if self.matches_strict(cur) {
            return true;
        }
        inode_already_unlinked
            && self.mode_type == libc::S_IFREG
            && cur.mode_type == libc::S_IFREG
            && self.dev == cur.dev
            && self.ino == cur.ino
            && self.size == cur.size
            && self.mtime == cur.mtime
            && cur.nlink < self.nlink
    }

    /// Match inside `StageDir` after `renameat2(parent -> stage)`: moving a
    /// directory entry across directories updates `st_ctime` on Linux, while
    /// never altering `mode_type`, `dev`, `ino`, `size`, or `mtime`.
    pub fn matches_staged(&self, cur: &Self, inode_already_unlinked: bool) -> bool {
        self.mode_type == cur.mode_type
            && self.dev == cur.dev
            && self.ino == cur.ino
            && self.size == cur.size
            && self.mtime == cur.mtime
            && (cur.nlink == self.nlink
                || (inode_already_unlinked
                    && self.mode_type == libc::S_IFREG
                    && cur.nlink < self.nlink))
    }
}

/// Exact cluster object identity recorded during metadata verification so
/// linearizable liveness is re-confirmed right before swap AND right before
/// source unlinks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VerifiedClusterTarget {
    pub ns_path: String,
    pub file_id: FileId,
    pub generation: Generation,
    pub size: u64,
    pub require_stable: bool,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct VerifiedRepoData {
    /// Relative path inside repo (`blobs/<etag>`, `snapshots/<c>/<rel>`,
    /// `trees/<name>.json`, or `refs/<rel>`) -> post-import verified `EntryFp`.
    pub files: HashMap<PathBuf, EntryFp>,
    /// Every cluster target verified for this repo (re-checked before swap & unlink).
    pub targets: Vec<VerifiedClusterTarget>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ExpectedEntry {
    File { fp: EntryFp },
    Link { fp: EntryFp, target: PathBuf },
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ExpectedTree {
    pub entries: BTreeMap<PathBuf, ExpectedEntry>,
    pub dirs: BTreeSet<PathBuf>,
    pub repo_names: HashSet<OsString>,
    pub targets: Vec<VerifiedClusterTarget>,
    pub dirty: Vec<String>,
}

impl ExpectedTree {
    pub fn insert(&mut self, rel: PathBuf, entry: ExpectedEntry) {
        let mut p = rel.parent();
        while let Some(d) = p.filter(|d| !d.as_os_str().is_empty()) {
            self.dirs.insert(d.to_path_buf());
            p = d.parent();
        }
        if let Some(prev) = self.entries.insert(rel.clone(), entry.clone())
            && prev != entry
        {
            self.dirty
                .push(format!("{} (changed during scan)", rel.display()));
        }
    }
}

pub(crate) struct MoveCtx {
    pub vfs: Arc<Vfs>,
    pub rt: tokio::runtime::Handle,
    pub hub_ns: String,
}

/// Open, verified directory descriptor pinned by `(st_dev, st_ino)` and
/// kernel mount ID (`statx` `STATX_MNT_ID_UNIQUE` / `STATX_MNT_ID`).
pub(crate) struct VerifiedDir {
    pub fd: Arc<OwnedFd>,
    pub dev: u64,
    pub ino: u64,
    pub mnt_id: Option<u64>,
}

impl VerifiedDir {
    pub fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

fn cstring_bytes(bytes: &[u8], label: &Path) -> std::io::Result<CString> {
    CString::new(bytes).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("path {} contains NUL byte", label.display()),
        )
    })
}

pub(crate) fn fstat_fd(fd: RawFd) -> std::io::Result<libc::stat> {
    let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `fd` is a valid open descriptor and `st` points to writable `libc::stat`.
    let rc = unsafe { libc::fstat(fd, st.as_mut_ptr()) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fstat` succeeded.
    Ok(unsafe { st.assume_init() })
}

fn fstatat_nofollow_raw(dirfd: RawFd, name: &CStr) -> std::io::Result<libc::stat> {
    let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `dirfd` is a valid directory fd and `name` is NUL-terminated.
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
    // SAFETY: `fstatat` succeeded.
    Ok(unsafe { st.assume_init() })
}

fn statfs_is_fuse_fd(fd: RawFd) -> std::io::Result<bool> {
    let mut st = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: `fd` is an open descriptor and `st` points to writable `libc::statfs`.
    let rc = unsafe { libc::fstatfs(fd, st.as_mut_ptr()) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fstatfs` succeeded.
    let f_type = unsafe { st.assume_init().f_type };
    #[allow(clippy::unnecessary_cast)]
    Ok(is_fuse_magic(f_type as i64))
}

fn statfs_is_fuse_path(path: &Path) -> std::io::Result<bool> {
    let c = cstring_bytes(path.as_os_str().as_bytes(), path)?;
    let mut st = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: `c` is NUL-terminated and `st` points to writable `libc::statfs`.
    let rc = unsafe { libc::statfs(c.as_ptr(), st.as_mut_ptr()) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `statfs` succeeded.
    let f_type = unsafe { st.assume_init().f_type };
    #[allow(clippy::unnecessary_cast)]
    Ok(is_fuse_magic(f_type as i64))
}

fn dir_has_sparknest_marker_at(dirfd: RawFd) -> Option<&'static str> {
    for (marker, c_name) in [
        (HOST_MARKER, c".sparknest-host"),
        (STORE_MARKER, c".sparknest-store"),
    ] {
        if let Ok(st) = fstatat_nofollow_raw(dirfd, c_name)
            && (st.st_mode & libc::S_IFMT) == libc::S_IFREG
        {
            return Some(marker);
        }
    }
    None
}

fn no_same_mount_support_err() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "refusing hf import --move: kernel supports neither openat2(RESOLVE_NO_XDEV) nor statx mount-ID; cannot verify same-mount safety",
    )
}

fn sys_statx_mnt_id(
    dirfd: RawFd,
    name: &CStr,
    flags: libc::c_int,
    display_hint: Option<&OsStr>,
) -> std::io::Result<Option<u64>> {
    #[cfg(test)]
    let (inject_no_mnt, inject_bind) = MOUNT_FAULT.with(|slot| {
        let borrow = slot.borrow();
        let Some(f) = borrow.as_ref() else {
            return (false, false);
        };
        let name_match = f.statx_bind_name.as_deref().is_some_and(|target| {
            let candidate = if !name.to_bytes().is_empty() {
                OsStr::from_bytes(name.to_bytes())
            } else {
                display_hint.unwrap_or_default()
            };
            candidate == target
        });
        (f.statx_no_mnt_id, name_match)
    });
    #[cfg(test)]
    if inject_no_mnt {
        return Ok(None);
    }

    for mask in [STATX_MNT_ID_UNIQUE, libc::STATX_MNT_ID] {
        let mut stx = std::mem::MaybeUninit::<libc::statx>::zeroed();
        // SAFETY: `dirfd` is a valid fd, `name` is NUL-terminated, and `stx`
        // points to writable `libc::statx` storage.
        let rc = unsafe { libc::statx(dirfd, name.as_ptr(), flags, mask, stx.as_mut_ptr()) };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            if e.raw_os_error() == Some(libc::ENOSYS) {
                return Ok(None);
            }
            return Err(e);
        }
        // SAFETY: `statx` succeeded.
        let stx = unsafe { stx.assume_init() };
        if (stx.stx_mask & mask) != 0 {
            let id = stx.stx_mnt_id;
            #[cfg(test)]
            if inject_bind {
                return Ok(Some(id ^ 0x55AA_55AA));
            }
            return Ok(Some(id));
        }
    }
    let _ = display_hint;
    Ok(None)
}

fn statx_mnt_id_fd(fd: RawFd, display_path: &Path) -> std::io::Result<Option<u64>> {
    sys_statx_mnt_id(fd, c"", libc::AT_EMPTY_PATH, display_path.file_name())
}

fn sys_openat2(
    parent_fd: RawFd,
    name: &CStr,
    flags: u64,
    resolve: u64,
) -> std::io::Result<OwnedFd> {
    #[cfg(test)]
    {
        let fault = MOUNT_FAULT.with(|slot| slot.borrow().clone());
        if let Some(f) = fault {
            if f.openat2_nosys {
                return Err(std::io::Error::from_raw_os_error(libc::ENOSYS));
            }
            if f.openat2_bind_name
                .as_deref()
                .is_some_and(|target| target == OsStr::from_bytes(name.to_bytes()))
            {
                return Err(std::io::Error::from_raw_os_error(libc::EXDEV));
            }
        }
    }
    let how = OpenHow {
        flags,
        mode: 0,
        resolve,
    };
    // SAFETY: Linux `SYS_openat2` takes `(dirfd, pathname, &open_how, sizeof(open_how))`.
    let raw = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            parent_fd,
            name.as_ptr(),
            (&how as *const OpenHow).cast::<libc::c_void>(),
            std::mem::size_of::<OpenHow>(),
        )
    };
    if raw >= 0 {
        // SAFETY: `raw >= 0` is a freshly opened descriptor owned here.
        return Ok(unsafe { OwnedFd::from_raw_fd(raw as RawFd) });
    }
    Err(std::io::Error::last_os_error())
}

fn check_same_mount_id(
    expect_mnt_id: Option<u64>,
    actual_mnt_id: Option<u64>,
    display_path: &Path,
) -> std::io::Result<()> {
    if let Some(em) = expect_mnt_id
        && actual_mnt_id != Some(em)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "refusing hf import --move: {} is on a different mount (bind mount or nested mount, mnt_id {:?} != {em})",
                display_path.display(),
                actual_mnt_id
            ),
        ));
    }
    Ok(())
}

/// Enforce same-mount for any non-symlink child entry (directory OR regular
/// file, catching single-file bind mounts) via BOTH `statx` mount-ID and
/// `openat2(RESOLVE_NO_XDEV | RESOLVE_NO_SYMLINKS | RESOLVE_BENEATH)`.
/// Fails closed if neither mechanism is supported by the kernel.
fn verify_same_mount_entry(
    parent_fd: RawFd,
    name: &CStr,
    expect_mnt_id: Option<u64>,
    display_path: &Path,
) -> std::io::Result<()> {
    if let Some(em) = expect_mnt_id {
        let actual = sys_statx_mnt_id(
            parent_fd,
            name,
            libc::AT_SYMLINK_NOFOLLOW,
            display_path.file_name(),
        )?;
        check_same_mount_id(Some(em), actual, display_path)?;
    }
    match sys_openat2(
        parent_fd,
        name,
        (libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC) as u64,
        RESOLVE_NO_XDEV | RESOLVE_NO_SYMLINKS | RESOLVE_BENEATH,
    ) {
        Ok(_fd) => Ok(()),
        Err(e) if e.raw_os_error() == Some(libc::EXDEV) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "refusing hf import --move: {} crosses a mountpoint (bind mount or nested mount)",
                display_path.display()
            ),
        )),
        Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => {
            if expect_mnt_id.is_some() {
                // `statx` mount-ID above already verified same mount.
                Ok(())
            } else {
                Err(no_same_mount_support_err())
            }
        }
        Err(e) => Err(e),
    }
}

fn open_child_raw_no_xdev(
    parent_fd: RawFd,
    name: &CStr,
    expect_mnt_id: Option<u64>,
) -> std::io::Result<OwnedFd> {
    match sys_openat2(
        parent_fd,
        name,
        (libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC) as u64,
        RESOLVE_NO_XDEV | RESOLVE_NO_SYMLINKS | RESOLVE_BENEATH,
    ) {
        Ok(fd) => Ok(fd),
        Err(e) if e.raw_os_error() == Some(libc::EXDEV) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "crosses a mountpoint (bind mount or nested mount)",
        )),
        Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => {
            if expect_mnt_id.is_none() {
                return Err(no_same_mount_support_err());
            }
            // Pre-5.6 fallback: allowed ONLY when `statx` mount-ID is enforced
            // on the opened directory by `verify_opened_dir`.
            // SAFETY: `parent_fd` is valid and `name` is NUL-terminated.
            let raw = unsafe {
                libc::openat(
                    parent_fd,
                    name.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if raw < 0 {
                return Err(std::io::Error::last_os_error());
            }
            // SAFETY: `raw >= 0` is owned here.
            Ok(unsafe { OwnedFd::from_raw_fd(raw) })
        }
        Err(e) => Err(e),
    }
}

fn verify_opened_dir(
    fd: OwnedFd,
    display_path: &Path,
    expect_dev: Option<u64>,
    expect_mnt_id: Option<u64>,
    check_move: bool,
    protected_inodes: &HashSet<(u64, u64)>,
) -> std::io::Result<VerifiedDir> {
    let st = fstat_fd(fd.as_raw_fd())?;
    if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{}: not a real directory", display_path.display()),
        ));
    }
    #[allow(clippy::unnecessary_cast)]
    let (dev, ino) = (st.st_dev as u64, st.st_ino as u64);
    if let Some(edev) = expect_dev
        && dev != edev
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "refusing hf import --move: {} is on a different filesystem (mountpoint, dev {dev} != {edev})",
                display_path.display()
            ),
        ));
    }
    let mnt_id = statx_mnt_id_fd(fd.as_raw_fd(), display_path)?;
    check_same_mount_id(expect_mnt_id, mnt_id, display_path)?;
    if check_move && mnt_id.is_none() {
        // Fail closed immediately if neither `statx` mount-ID nor `openat2`
        // `RESOLVE_NO_XDEV` is available on this kernel.
        match sys_openat2(
            fd.as_raw_fd(),
            c".",
            (libc::O_PATH | libc::O_CLOEXEC) as u64,
            RESOLVE_NO_XDEV | RESOLVE_NO_SYMLINKS | RESOLVE_BENEATH,
        ) {
            Ok(_probe) => {}
            Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => {
                return Err(no_same_mount_support_err());
            }
            Err(e) => return Err(e),
        }
    }
    if check_move {
        if statfs_is_fuse_fd(fd.as_raw_fd())? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing import --move from FUSE filesystem ({}): moving from a FUSE mount could delete cluster data",
                    display_path.display()
                ),
            ));
        }
        if protected_inodes.contains(&(dev, ino)) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing import --move: {} resolves to a protected SparkNest directory",
                    display_path.display()
                ),
            ));
        }
        if let Some(marker) = dir_has_sparknest_marker_at(fd.as_raw_fd()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing import --move: {} carries SparkNest store marker {marker}",
                    display_path.display()
                ),
            ));
        }
    }
    Ok(VerifiedDir {
        fd: Arc::new(fd),
        dev,
        ino,
        mnt_id,
    })
}

pub(crate) fn open_dir_nofollow(
    path: &Path,
    check_move: bool,
    protected_inodes: &HashSet<(u64, u64)>,
) -> std::io::Result<VerifiedDir> {
    let c = cstring_bytes(path.as_os_str().as_bytes(), path)?;
    // SAFETY: `c` is NUL-terminated; `O_DIRECTORY | O_NOFOLLOW` opens only a real directory.
    let raw = unsafe {
        libc::open(
            c.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() == Some(libc::ELOOP)
            || (e.raw_os_error() == Some(libc::ENOTDIR)
                && std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink()))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing hf import --move: {} is a symbolic link, not a real directory",
                    path.display()
                ),
            ));
        }
        return Err(e);
    }
    // SAFETY: `raw >= 0` is a freshly opened descriptor owned here.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    verify_opened_dir(fd, path, None, None, check_move, protected_inodes)
}

fn open_dir_follow(path: &Path) -> std::io::Result<VerifiedDir> {
    let c = cstring_bytes(path.as_os_str().as_bytes(), path)?;
    // SAFETY: `c` is NUL-terminated.
    let raw = unsafe {
        libc::open(
            c.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `raw >= 0` is owned here.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let empty = HashSet::new();
    verify_opened_dir(fd, path, None, None, false, &empty)
}

fn open_child_dir(
    parent: &VerifiedDir,
    name: &CStr,
    display_path: &Path,
    expect_dev: u64,
    expect_mnt_id: Option<u64>,
    check_move: bool,
    protected_inodes: &HashSet<(u64, u64)>,
) -> std::io::Result<VerifiedDir> {
    let fd = open_child_raw_no_xdev(parent.as_raw_fd(), name, expect_mnt_id)?;
    verify_opened_dir(
        fd,
        display_path,
        Some(expect_dev),
        expect_mnt_id,
        check_move,
        protected_inodes,
    )
}

struct DirStreamGuard(*mut libc::DIR);

impl Drop for DirStreamGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was returned by `fdopendir`.
            unsafe {
                libc::closedir(self.0);
            }
        }
    }
}

fn read_dir_entries(
    dir: &VerifiedDir,
) -> std::io::Result<Vec<(OsString, CString, std::io::Result<libc::stat>)>> {
    // SAFETY: `dir.as_raw_fd()` is a valid open directory descriptor.
    let dup = unsafe { libc::fcntl(dir.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
    if dup < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `dup` is a valid directory fd.
    unsafe {
        libc::lseek(dup, 0, libc::SEEK_SET);
    }
    // SAFETY: `dup` is transferred to `fdopendir` on success.
    let dirp = unsafe { libc::fdopendir(dup) };
    if dirp.is_null() {
        let e = std::io::Error::last_os_error();
        // SAFETY: `fdopendir` failed, so we still own `dup`.
        unsafe {
            libc::close(dup);
        }
        return Err(e);
    }
    let _guard = DirStreamGuard(dirp);
    let mut entries = Vec::new();
    loop {
        // SAFETY: clear errno before `readdir` to distinguish EOF from error.
        unsafe {
            *libc::__errno_location() = 0;
        }
        // SAFETY: `dirp` is a live `DIR*` owned by `_guard`.
        let ent = unsafe { libc::readdir(dirp) };
        if ent.is_null() {
            // SAFETY: read thread-local errno set by `readdir`.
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
        let st = fstatat_nofollow_raw(dir.as_raw_fd(), c_name);
        entries.push((OsString::from_vec(bytes.to_vec()), c_name.to_owned(), st));
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(entries)
}

fn readlink_at(parent: &VerifiedDir, name: &CStr) -> std::io::Result<PathBuf> {
    let mut buf = vec![0u8; 4096];
    loop {
        // SAFETY: `parent.as_raw_fd()` is a valid directory fd and `name` is NUL-terminated.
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
            return Ok(PathBuf::from(OsString::from_vec(buf)));
        }
        buf.resize(buf.len() * 2, 0);
    }
}

fn open_reg_nofollow_at(parent: &VerifiedDir, name: &CStr) -> std::io::Result<std::fs::File> {
    // SAFETY: `parent.as_raw_fd()` is a valid directory fd and `name` is NUL-terminated.
    let raw = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `raw >= 0` is a freshly opened descriptor owned here.
    let f = unsafe { std::fs::File::from_raw_fd(raw) };
    let st = fstat_fd(f.as_raw_fd())?;
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "expected regular file",
        ));
    }
    Ok(f)
}

/// Fail closed unless the entire source tree at `root` is a real directory
/// residing strictly on a single non-FUSE mount (`st_dev == root_dev`,
/// same `statx` mount-ID / `openat2(RESOLVE_NO_XDEV)`), with no disconnected
/// mounts, no protected SparkNest directories, no store markers, and no
/// unreadable subdirectories (#1512, #1524).
pub(crate) fn check_source_tree_single_dev(
    root: &Path,
    protected_inodes: &HashSet<(u64, u64)>,
) -> NestResult<u64> {
    let root_dir = open_dir_nofollow(root, true, protected_inodes)
        .map_err(|e| NestError::Invalid(format!("{}: {e}", root.display())))?;
    let root_dev = root_dir.dev;
    let root_mnt_id = root_dir.mnt_id;
    let mut stack = vec![(Arc::new(root_dir), PathBuf::new())];
    while let Some((dir, rel_dir)) = stack.pop() {
        let entries = read_dir_entries(&dir).map_err(|e| {
            NestError::Invalid(format!(
                "refusing hf import --move: cannot read directory {}: {e}",
                root.join(&rel_dir).display()
            ))
        })?;
        for (os_name, name_c, st_res) in entries {
            let rel = rel_dir.join(&os_name);
            let abs = root.join(&rel);
            let st = match st_res {
                Ok(st) => st,
                Err(e) if e.raw_os_error() == Some(libc::ENOTCONN) => {
                    return Err(NestError::Invalid(format!(
                        "refusing import --move from {} (contains disconnected FUSE mount {}): moving from a FUSE mount could delete cluster data",
                        root.display(),
                        abs.display()
                    )));
                }
                Err(e) => {
                    return Err(NestError::Invalid(format!(
                        "refusing hf import --move: cannot stat {}: {e}",
                        abs.display()
                    )));
                }
            };
            let ftype = st.st_mode & libc::S_IFMT;
            if ftype == libc::S_IFLNK {
                // Symlinks are never followed during swap/audit/delete.
                continue;
            }
            #[allow(clippy::unnecessary_cast)]
            let edev = st.st_dev as u64;
            if edev != root_dev {
                return Err(NestError::Invalid(format!(
                    "refusing hf import --move: {} is on a different filesystem (mountpoint, dev {edev} != {root_dev})",
                    abs.display()
                )));
            }
            // Catch same-filesystem bind mounts on BOTH directories AND single files.
            verify_same_mount_entry(dir.as_raw_fd(), &name_c, root_mnt_id, &abs)
                .map_err(|e| NestError::Invalid(e.to_string()))?;
            if ftype == libc::S_IFDIR {
                let child = open_child_dir(
                    &dir,
                    &name_c,
                    &abs,
                    root_dev,
                    root_mnt_id,
                    true,
                    protected_inodes,
                )
                .map_err(|e| NestError::Invalid(e.to_string()))?;
                stack.push((Arc::new(child), rel));
            }
        }
    }
    Ok(root_dev)
}

/// Stat a source regular file cleanly (metadata-only, zero content reads) and
/// verify it still matches its scan fingerprint. When `require_strict` is true
/// (cross-device files, `trees/*.json`, `refs/*`), `ctime` must also match.
pub(crate) fn stat_source_regular_verified(
    path: &Path,
    expected_scan_fp: &EntryFp,
    require_strict: bool,
) -> NestResult<EntryFp> {
    let md = std::fs::metadata(path)
        .map_err(|e| NestError::Io(format!("stat {}: {e}", path.display())))?;
    let cur = EntryFp::of_metadata(&md);
    if cur.mode_type != libc::S_IFREG {
        return Err(NestError::Invalid(format!(
            "{}: not a regular file",
            path.display()
        )));
    }
    let unchanged = if require_strict {
        expected_scan_fp.matches_strict(&cur)
    } else {
        expected_scan_fp.matches_scan(&cur)
    };
    if !unchanged {
        return Err(NestError::Invalid(format!(
            "{}: changed during import",
            path.display()
        )));
    }
    Ok(cur)
}

/// Verify that the destination file exposed on the SparkNest mount is a
/// distinct regular file (`(st_dev, st_ino)` differs from the source file) of
/// `expected_size` (metadata `stat` only, zero content reads).
pub(crate) fn check_distinct_mount_file(
    mount_file: &Path,
    src_fp: &EntryFp,
    expected_size: u64,
) -> NestResult<()> {
    let md = std::fs::metadata(mount_file).map_err(|e| {
        NestError::Invalid(format!(
            "destination {} is not readable on SparkNest mount: {e}",
            mount_file.display()
        ))
    })?;
    if !md.is_file() || md.len() != expected_size {
        return Err(NestError::Invalid(format!(
            "destination {} on mount does not match expected regular file size {expected_size}",
            mount_file.display(),
        )));
    }
    if (md.dev(), md.ino()) == (src_fp.dev, src_fp.ino) {
        return Err(NestError::Invalid(format!(
            "refusing hf import --move: destination {} shares the same inode ({}:{}) as source",
            mount_file.display(),
            src_fp.dev,
            src_fp.ino
        )));
    }
    Ok(())
}

/// Pure metadata check on one local store backing object against `src_fp`:
/// confirms the store object is a regular file of `expected_size`, and if
/// `src_fp` shares `(st_dev, st_ino)` with it, requires `st_nlink >= 2` on
/// both and distinct paths so unlinking the source cannot drop the store copy.
pub(crate) fn check_store_object_link(
    obj_path: &Path,
    expected_size: u64,
    src_path: &Path,
    src_fp: &EntryFp,
) -> NestResult<()> {
    let md = std::fs::symlink_metadata(obj_path).map_err(|e| {
        NestError::Invalid(format!(
            "local store object {} is missing or unreadable: {e}",
            obj_path.display()
        ))
    })?;
    if !md.is_file() || md.len() != expected_size {
        return Err(NestError::Invalid(format!(
            "local store object {} does not match expected regular file size {expected_size}",
            obj_path.display()
        )));
    }
    if (md.dev(), md.ino()) == (src_fp.dev, src_fp.ino)
        && (src_fp.nlink < 2 || md.nlink() < 2 || obj_path == src_path)
    {
        return Err(NestError::Invalid(format!(
            "refusing hf import --move: source {} shares inode {}:{} with local store object {} without an independent hard link (nlink={}/{})",
            src_path.display(),
            src_fp.dev,
            src_fp.ino,
            obj_path.display(),
            src_fp.nlink,
            md.nlink()
        )));
    }
    Ok(())
}

/// Fast metadata-only check across every live replica of `(fid, generation)`
/// residing in a store local to this host (primary live store, extra disks, or
/// gateway archive stores). Zero file content reads.
pub(crate) fn verify_local_store_links(
    vfs: &Vfs,
    fid: FileId,
    generation: Generation,
    expected_size: u64,
    replica_stores: &[StoreId],
    src_path: &Path,
    src_fp: &EntryFp,
) -> NestResult<()> {
    let key = ObjectKey::new(fid, generation);
    for &store_id in replica_stores {
        if let Some(store) = vfs.data().store_for(store_id) {
            let obj_path = store.path(key);
            check_store_object_link(&obj_path, expected_size, src_path, src_fp)?;
        }
    }
    Ok(())
}

/// RAII cleanup guard for temporary canary symlinks created in VFS metadata.
/// Must only be used on a blocking thread (outside async worker threads).
struct VfsCanaryGuard {
    vfs: Arc<Vfs>,
    rt: tokio::runtime::Handle,
    entries: Vec<(FileId, String)>,
}

impl VfsCanaryGuard {
    fn new(ctx: &MoveCtx) -> Self {
        Self {
            vfs: ctx.vfs.clone(),
            rt: ctx.rt.clone(),
            entries: Vec::new(),
        }
    }

    fn create(&mut self, parent: FileId, name: &str, token: &str) -> std::io::Result<()> {
        ACTIVE_CANARIES.lock().insert(name.to_string());
        if let Err(e) =
            self.rt
                .block_on(self.vfs.symlink(parent, name.as_bytes(), token.as_bytes()))
        {
            ACTIVE_CANARIES.lock().remove(name);
            return Err(std::io::Error::other(format!("creating VFS canary: {e}")));
        }
        self.entries.push((parent, name.to_string()));
        Ok(())
    }

    /// Unlink every created VFS canary explicitly and surface any non-ENOENT
    /// unlink failure instead of silently ignoring it.
    fn cleanup(mut self) -> std::io::Result<()> {
        let mut first_err: Option<std::io::Error> = None;
        for (parent, name) in self.entries.drain(..).rev() {
            let res = self.rt.block_on(self.vfs.unlink(parent, name.as_bytes()));
            ACTIVE_CANARIES.lock().remove(&name);
            match res {
                Ok(()) | Err(NestError::NotFound) => {}
                Err(e) => {
                    tracing::warn!(canary = %name, error = %e, "hf import --move: failed to unlink hub canary");
                    first_err.get_or_insert_with(|| {
                        std::io::Error::other(format!("failed to unlink hub canary {name}: {e}"))
                    });
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl Drop for VfsCanaryGuard {
    fn drop(&mut self) {
        for (parent, name) in self.entries.drain(..).rev() {
            let res = self.rt.block_on(self.vfs.unlink(parent, name.as_bytes()));
            ACTIVE_CANARIES.lock().remove(&name);
            if let Err(e) = res
                && !matches!(e, NestError::NotFound)
            {
                tracing::warn!(canary = %name, error = %e, "hf import --move: failed to unlink hub canary on drop");
            }
        }
    }
}

/// RAII cleanup guard for temporary canary symlinks created on the local OS
/// filesystem via `symlinkat` and removed via `unlinkat`.
struct FdCanaryGuard {
    entries: Vec<(Arc<OwnedFd>, CString, String)>,
}

impl FdCanaryGuard {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    fn create(&mut self, dir: &VerifiedDir, name: &str, token: &str) -> std::io::Result<()> {
        let c_name = CString::new(name).expect("ASCII canary name has no NUL");
        let c_tok = CString::new(token).expect("ASCII canary token has no NUL");
        ACTIVE_CANARIES.lock().insert(name.to_string());
        // SAFETY: `dir.as_raw_fd()` is a valid directory fd and both strings are NUL-terminated.
        let rc = unsafe { libc::symlinkat(c_tok.as_ptr(), dir.as_raw_fd(), c_name.as_ptr()) };
        if rc != 0 {
            ACTIVE_CANARIES.lock().remove(name);
            return Err(std::io::Error::last_os_error());
        }
        self.entries
            .push((dir.fd.clone(), c_name, name.to_string()));
        Ok(())
    }

    fn cleanup(mut self) -> std::io::Result<()> {
        let mut first_err: Option<std::io::Error> = None;
        for (dir_fd, c_name, name) in self.entries.drain(..).rev() {
            // SAFETY: `dir_fd` is kept open by `Arc<OwnedFd>` and `c_name` is NUL-terminated.
            let rc = unsafe { libc::unlinkat(dir_fd.as_raw_fd(), c_name.as_ptr(), 0) };
            ACTIVE_CANARIES.lock().remove(&name);
            if rc != 0 {
                let e = std::io::Error::last_os_error();
                if e.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(canary = %name, error = %e, "hf import --move: failed to unlink source canary");
                    first_err.get_or_insert(e);
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl Drop for FdCanaryGuard {
    fn drop(&mut self) {
        for (dir_fd, c_name, name) in self.entries.drain(..).rev() {
            // SAFETY: `dir_fd` is kept open by `Arc<OwnedFd>` and `c_name` is NUL-terminated.
            let rc = unsafe { libc::unlinkat(dir_fd.as_raw_fd(), c_name.as_ptr(), 0) };
            ACTIVE_CANARIES.lock().remove(&name);
            if rc != 0 {
                let e = std::io::Error::last_os_error();
                if e.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(canary = %name, error = %e, "hf import --move: failed to unlink source canary on drop");
                }
            }
        }
    }
}

fn fresh_canary(prefix: &str) -> (String, String) {
    let pid = std::process::id();
    let n1: u128 = rand::random();
    let n2: u128 = rand::random();
    (
        format!(".sparknest-{prefix}-{pid}-{n1:032x}"),
        format!("sparknest-canary-{n2:032x}"),
    )
}

pub(crate) fn is_real_dir(p: &Path) -> bool {
    let clean = p.components().as_path();
    std::fs::symlink_metadata(clean).is_ok_and(|m| m.is_dir())
        && std::fs::metadata(clean).is_ok_and(|m| m.is_dir())
}

pub(crate) fn mount_root_of(mount_hub: &Path, hub: &str) -> Option<PathBuf> {
    let depth = hub
        .split('/')
        .filter(|c| !c.is_empty() && *c != ".")
        .count();
    let mut root = mount_hub;
    for _ in 0..depth {
        root = root.parent().filter(|p| !p.as_os_str().is_empty())?;
    }
    (root != Path::new("/")).then(|| root.to_path_buf())
}

fn resolve_ns_dir(ctx: &MoveCtx, ns_path: &str) -> std::io::Result<FileId> {
    ctx.rt
        .block_on(ctx.vfs.data().meta().barrier())
        .map_err(|e| std::io::Error::other(format!("VFS barrier failed: {e}")))?;
    let res = ctx
        .vfs
        .data()
        .with_reader(|c| {
            let Ok((id, _)) = selector::resolve_path(c, ns_path) else {
                return Ok(None);
            };
            Ok(nest_meta::query::getattr(c, id)?
                .is_some_and(|a| a.kind == FileKind::Directory)
                .then_some(id))
        })
        .map_err(|e| std::io::Error::other(format!("metadata: {e}")))?;
    res.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("SparkNest namespace directory {ns_path} is not a real directory"),
        )
    })
}

fn vfs_has_entry(ctx: &MoveCtx, parent: FileId, name: &str) -> std::io::Result<bool> {
    ctx.vfs
        .data()
        .with_reader(|c| Ok(nest_meta::query::lookup(c, parent, name.as_bytes())?.is_some()))
        .map_err(|e| std::io::Error::other(format!("metadata: {e}")))
}

/// Ensure `canary_names` do NOT appear in `dir`, in any ancestor of `dir`, or
/// in any subdirectory inside `dir` (walking via `VerifiedDir` without crossing
/// `st_dev` / mount boundaries or following symlinks).
fn assert_canaries_absent_from_source(
    dir_path: &Path,
    dir: &Arc<VerifiedDir>,
    canary_names: &[&str],
    protected_inodes: &HashSet<(u64, u64)>,
    check_move: bool,
) -> std::io::Result<()> {
    let c_names: Vec<(&str, CString)> = canary_names
        .iter()
        .map(|s| (*s, CString::new(*s).expect("ASCII canary")))
        .collect();

    // Check every ancestor of `dir_path` (catches source nested inside target/mount).
    for anc in dir_path.ancestors().skip(1) {
        for (name, _) in &c_names {
            let probe = anc.join(name);
            match std::fs::symlink_metadata(&probe) {
                Ok(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!(
                            "refusing hf import --move: source {} is inside or aliases SparkNest mount/hub (canary {} appeared at {})",
                            dir_path.display(),
                            name,
                            probe.display()
                        ),
                    ));
                }
                Err(e) if e.raw_os_error() == Some(libc::ENOTCONN) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!(
                            "refusing hf import --move: ancestor {} is a disconnected FUSE mount",
                            anc.display()
                        ),
                    ));
                }
                Err(_) => {}
            }
        }
    }

    // Walk `dir` itself and every subdirectory inside `dir` (catches equal dir,
    // bind mount of target inside source, nested mount, etc.).
    let root_dev = dir.dev;
    let root_mnt_id = dir.mnt_id;
    let mut stack = vec![(dir.clone(), PathBuf::new())];
    while let Some((cur, rel_dir)) = stack.pop() {
        for (name, c_name) in &c_names {
            match fstatat_nofollow_raw(cur.as_raw_fd(), c_name) {
                Ok(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!(
                            "refusing hf import --move: source {} aliases or contains SparkNest mount/hub (canary {} appeared under {})",
                            dir_path.display(),
                            name,
                            dir_path.join(&rel_dir).display()
                        ),
                    ));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!(
                            "refusing hf import --move: canary check failed in {}: {e}",
                            dir_path.join(&rel_dir).display()
                        ),
                    ));
                }
            }
        }
        let entries = read_dir_entries(&cur)?;
        for (os_name, name_c, st_res) in entries {
            let rel = rel_dir.join(&os_name);
            let abs = dir_path.join(&rel);
            let st = st_res?;
            let ftype = st.st_mode & libc::S_IFMT;
            if ftype == libc::S_IFLNK {
                continue;
            }
            #[allow(clippy::unnecessary_cast)]
            let edev = st.st_dev as u64;
            if edev != root_dev {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "refusing hf import --move: {} is on a different filesystem (mountpoint, dev {edev} != {root_dev})",
                        abs.display()
                    ),
                ));
            }
            verify_same_mount_entry(cur.as_raw_fd(), &name_c, root_mnt_id, &abs)?;
            if ftype == libc::S_IFDIR {
                let child = open_child_dir(
                    &cur,
                    &name_c,
                    &abs,
                    root_dev,
                    root_mnt_id,
                    check_move,
                    protected_inodes,
                )?;
                stack.push((Arc::new(child), rel));
            }
        }
    }
    Ok(())
}

/// Verify `(st_dev, st_ino)` separation between `dir` and target/mount paths
/// (in both ancestor directions).
fn assert_distinct_dir_inodes(
    dir: &Path,
    dir_id: (u64, u64),
    target: &Path,
    mount_hub: &Path,
    mount_root: Option<&Path>,
) -> std::io::Result<()> {
    let mut target_ids: Vec<((u64, u64), &Path)> = Vec::new();
    for p in [Some(target), Some(mount_hub), mount_root]
        .into_iter()
        .flatten()
    {
        if let Ok(md) = std::fs::metadata(p)
            && md.is_dir()
        {
            target_ids.push(((md.dev(), md.ino()), p));
        }
    }
    for anc in dir.ancestors() {
        if let Ok(md) = std::fs::metadata(anc)
            && md.is_dir()
        {
            let id = (md.dev(), md.ino());
            if let Some((_, tp)) = target_ids.iter().find(|(tid, _)| *tid == id) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "refusing hf import --move: source {} (at {}) resolves to the same directory inode ({}:{}) as SparkNest target {}",
                        dir.display(),
                        anc.display(),
                        id.0,
                        id.1,
                        tp.display()
                    ),
                ));
            }
        }
    }
    for anc in target.ancestors() {
        if let Ok(md) = std::fs::metadata(anc)
            && md.is_dir()
            && (md.dev(), md.ino()) == dir_id
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing hf import --move: source {} is an ancestor directory (inode {}:{}) of SparkNest target {}",
                    dir.display(),
                    dir_id.0,
                    dir_id.1,
                    target.display()
                ),
            ));
        }
    }
    Ok(())
}

/// Pre-swap bidirectional hub/alias canary probe (#1524).
///
/// Must be called on a blocking thread (never an async worker). Unconditionally
/// cleans up every temporary canary file via RAII guards before returning.
#[allow(clippy::too_many_arguments)]
pub(crate) fn verify_canary_no_alias(
    dir: &Path,
    target: &Path,
    mount_hub: &Path,
    mount_root: Option<&Path>,
    whole: bool,
    protected_inodes: &HashSet<(u64, u64)>,
    ctx: Option<&MoveCtx>,
) -> std::io::Result<()> {
    verify_canary_no_alias_inner(
        dir,
        target,
        mount_hub,
        mount_root,
        whole,
        protected_inodes,
        ctx,
        true,
        true,
        true,
        None,
    )
}

/// Debug/test entry point exercising ONLY the bidirectional canary probe
/// against an alias that bypasses FUSE-magic checks (simulating an NFS/SMB
/// re-export of the SparkNest mount).
#[cfg(debug_assertions)]
#[allow(clippy::too_many_arguments)]
pub fn probe_canary_alias_only_for_test(
    dir: &Path,
    target: &Path,
    mount_hub: &Path,
    mount_root: Option<&Path>,
    whole: bool,
    vfs: Arc<Vfs>,
    hub_ns: String,
    check_target_canary: bool,
    check_source_canary: bool,
    after_target_canary: Option<Box<dyn FnOnce() + Send>>,
) -> std::io::Result<()> {
    let ctx = MoveCtx {
        vfs,
        rt: tokio::runtime::Handle::current(),
        hub_ns,
    };
    let empty = HashSet::new();
    verify_canary_no_alias_inner(
        dir,
        target,
        mount_hub,
        mount_root,
        whole,
        &empty,
        Some(&ctx),
        false,
        check_target_canary,
        check_source_canary,
        after_target_canary,
    )
}

#[allow(clippy::too_many_arguments)]
fn verify_canary_no_alias_inner(
    dir: &Path,
    target: &Path,
    mount_hub: &Path,
    mount_root: Option<&Path>,
    whole: bool,
    protected_inodes: &HashSet<(u64, u64)>,
    ctx: Option<&MoveCtx>,
    check_source_not_fuse: bool,
    check_target_canary: bool,
    check_source_canary: bool,
    after_target_canary: Option<Box<dyn FnOnce() + Send>>,
) -> std::io::Result<()> {
    let dir_v = Arc::new(open_dir_nofollow(
        dir,
        check_source_not_fuse,
        protected_inodes,
    )?);
    let parent_path = dir.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "refusing hf import --move: {} has no parent directory",
                dir.display()
            ),
        )
    })?;
    let parent_v = open_dir_follow(parent_path)?;

    if !is_real_dir(target) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!(
                "refusing hf import --move: target {} is not a mounted directory",
                target.display()
            ),
        ));
    }
    let target_md = std::fs::metadata(target)?;
    assert_distinct_dir_inodes(dir, (dir_v.dev, dir_v.ino), target, mount_hub, mount_root)?;

    let mut vfs_guard = ctx.map(VfsCanaryGuard::new);
    let mut fd_guard = FdCanaryGuard::new();

    // 1. Target-side canary(ies): prove `target` is live-mounted to this
    //    cluster's namespace AND that none of the canaries appear anywhere
    //    above, at, or inside `dir`.
    let (c_target_name, c_target_tok) = fresh_canary("move-canary");
    let mut target_canaries: Vec<String> = vec![c_target_name.clone()];
    let mut vfs_check_dirs: Vec<(FileId, String)> = Vec::new();

    if let Some(c) = ctx {
        if !statfs_is_fuse_path(target)? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing hf import --move: target {} is not on a FUSE mount",
                    target.display()
                ),
            ));
        }
        if dir_v.dev == target_md.dev() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing hf import --move: source {} and target {} share the same filesystem device ({})",
                    dir.display(),
                    target.display(),
                    dir_v.dev
                ),
            ));
        }
        let target_ns = if whole {
            c.hub_ns.clone()
        } else {
            format!(
                "{}/{}",
                c.hub_ns,
                dir.file_name().unwrap_or_default().to_string_lossy()
            )
        };
        let target_fid = resolve_ns_dir(c, &target_ns)?;
        let hub_fid = resolve_ns_dir(c, &c.hub_ns)?;
        vfs_check_dirs.push((target_fid, target_ns.clone()));
        if hub_fid != target_fid {
            vfs_check_dirs.push((hub_fid, c.hub_ns.clone()));
        }
        if let Some((hp, _)) = c.hub_ns.trim_end_matches('/').rsplit_once('/')
            && !hp.is_empty()
            && let Ok(hp_fid) = resolve_ns_dir(c, hp)
        {
            vfs_check_dirs.push((hp_fid, hp.to_string()));
        }
        vfs_check_dirs.push((FileId::ROOT, "/".to_string()));

        let vg = vfs_guard.as_mut().expect("ctx implies guard");
        vg.create(target_fid, &c_target_name, &c_target_tok)?;
        let seen = std::fs::read_link(target.join(&c_target_name)).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!(
                    "refusing hf import --move: target {} does not reflect SparkNest namespace {} ({e})",
                    target.display(),
                    target_ns
                ),
            )
        })?;
        if seen != Path::new(&c_target_tok) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing hf import --move: target {} canary token mismatch for {}",
                    target.display(),
                    target_ns
                ),
            ));
        }
        if !whole {
            let (c_hub_name, c_hub_tok) = fresh_canary("hub-canary");
            vg.create(hub_fid, &c_hub_name, &c_hub_tok)?;
            let hub_seen = std::fs::read_link(mount_hub.join(&c_hub_name)).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!(
                        "refusing hf import --move: mount hub {} does not reflect SparkNest namespace {} ({e})",
                        mount_hub.display(),
                        c.hub_ns
                    ),
                )
            })?;
            if hub_seen != Path::new(&c_hub_tok) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "refusing hf import --move: mount hub {} canary token mismatch",
                        mount_hub.display()
                    ),
                ));
            }
            target_canaries.push(c_hub_name);
        }
    } else {
        let empty = HashSet::new();
        let target_v = open_dir_nofollow(target, false, &empty)?;
        fd_guard.create(&target_v, &c_target_name, &c_target_tok)?;
    }

    if let Some(hook) = after_target_canary {
        hook();
    }

    if check_target_canary {
        let canary_refs: Vec<&str> = target_canaries.iter().map(String::as_str).collect();
        assert_canaries_absent_from_source(
            dir,
            &dir_v,
            &canary_refs,
            protected_inodes,
            check_source_not_fuse,
        )?;
    }

    // 2. Source-side canaries (inside `dir` and beside `dir` in `dir.parent()`):
    //    must NOT appear under target/mount_hub/mount_root or anywhere in VFS.
    if check_source_canary {
        let (s_dir_name, s_dir_tok) = fresh_canary("src-canary");
        let (s_parent_name, s_parent_tok) = fresh_canary("src-parent-canary");
        fd_guard.create(&dir_v, &s_dir_name, &s_dir_tok)?;
        fd_guard.create(&parent_v, &s_parent_name, &s_parent_tok)?;

        if let Some(c) = ctx {
            c.rt.block_on(c.vfs.data().meta().barrier())
                .map_err(|e| std::io::Error::other(format!("VFS barrier failed: {e}")))?;
            for (fid, ns_label) in &vfs_check_dirs {
                for cname in [&s_dir_name, &s_parent_name] {
                    if vfs_has_entry(c, *fid, cname)? {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            format!(
                                "refusing hf import --move: source {} aliases SparkNest namespace {} (source canary {} appeared in VFS)",
                                dir.display(),
                                ns_label,
                                cname
                            ),
                        ));
                    }
                }
            }
        }

        let mut os_check_dirs: Vec<&Path> = vec![target, mount_hub];
        if let Some(mr) = mount_root {
            os_check_dirs.push(mr);
        }
        if ctx.is_some() {
            if let Some(tp) = target.parent()
                && statfs_is_fuse_path(tp).unwrap_or(false)
            {
                os_check_dirs.push(tp);
            }
            if let Some(mhp) = mount_hub.parent()
                && statfs_is_fuse_path(mhp).unwrap_or(false)
            {
                os_check_dirs.push(mhp);
            }
        }
        for tdir in os_check_dirs {
            for cname in [&s_dir_name, &s_parent_name] {
                let probe = tdir.join(cname);
                if std::fs::symlink_metadata(&probe).is_ok() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!(
                            "refusing hf import --move: source {} aliases SparkNest target {} (source canary {} appeared at {})",
                            dir.display(),
                            tdir.display(),
                            cname,
                            probe.display()
                        ),
                    ));
                }
            }
        }
    }

    fd_guard.cleanup()?;
    if let Some(vg) = vfs_guard {
        vg.cleanup()?;
    }
    Ok(())
}

/// Fast-fail pre-import canary probe run BEFORE importing any blobs so an
/// aliased source or unmounted target fails immediately with zero work.
pub(crate) fn verify_pre_import_canary(
    check_dir: &Path,
    mount_hub: &Path,
    mount_root: Option<&Path>,
    protected_inodes: &HashSet<(u64, u64)>,
    ctx: &MoveCtx,
) -> NestResult<()> {
    check_source_tree_single_dev(check_dir, protected_inodes)?;

    if is_real_dir(mount_hub) {
        return verify_canary_no_alias(
            check_dir,
            mount_hub,
            mount_hub,
            mount_root,
            true,
            protected_inodes,
            Some(ctx),
        )
        .map_err(|e| NestError::Invalid(e.to_string()));
    }

    // Fresh cluster where `/hub` does not exist yet: verify `mount_root` is a
    // live FUSE mount of this exact cluster and disjoint from `check_dir`.
    let Some(mr) = mount_root.filter(|p| is_real_dir(p)) else {
        return Err(NestError::Invalid(format!(
            "refusing hf import --move: mount {} is not a mounted SparkNest directory",
            mount_hub.display()
        )));
    };
    let check_fn = || -> std::io::Result<()> {
        if !statfs_is_fuse_path(mr)? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing hf import --move: mount {} is not on a FUSE mount",
                    mr.display()
                ),
            ));
        }
        let dir_v = Arc::new(open_dir_nofollow(check_dir, true, protected_inodes)?);
        let parent_path = check_dir.parent().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing hf import --move: {} has no parent directory",
                    check_dir.display()
                ),
            )
        })?;
        let parent_v = open_dir_follow(parent_path)?;
        assert_distinct_dir_inodes(check_dir, (dir_v.dev, dir_v.ino), mr, mount_hub, Some(mr))?;

        let mut vfs_guard = VfsCanaryGuard::new(ctx);
        let mut fd_guard = FdCanaryGuard::new();
        let (c_root_name, c_root_tok) = fresh_canary("root-canary");
        vfs_guard.create(FileId::ROOT, &c_root_name, &c_root_tok)?;
        let seen = std::fs::read_link(mr.join(&c_root_name)).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!(
                    "refusing hf import --move: mount {} does not reflect this SparkNest cluster ({e})",
                    mr.display()
                ),
            )
        })?;
        if seen != Path::new(&c_root_tok) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "refusing hf import --move: mount {} canary token mismatch",
                    mr.display()
                ),
            ));
        }
        assert_canaries_absent_from_source(
            check_dir,
            &dir_v,
            &[c_root_name.as_str()],
            protected_inodes,
            true,
        )?;

        let (s_dir_name, s_dir_tok) = fresh_canary("src-canary");
        let (s_parent_name, s_parent_tok) = fresh_canary("src-parent-canary");
        fd_guard.create(&dir_v, &s_dir_name, &s_dir_tok)?;
        fd_guard.create(&parent_v, &s_parent_name, &s_parent_tok)?;
        ctx.rt
            .block_on(ctx.vfs.data().meta().barrier())
            .map_err(|e| std::io::Error::other(format!("VFS barrier failed: {e}")))?;
        for cname in [&s_dir_name, &s_parent_name] {
            if vfs_has_entry(ctx, FileId::ROOT, cname)?
                || std::fs::symlink_metadata(mr.join(cname)).is_ok()
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "refusing hf import --move: source {} aliases SparkNest mount {} (canary {})",
                        check_dir.display(),
                        mr.display(),
                        cname
                    ),
                ));
            }
        }
        fd_guard.cleanup()?;
        vfs_guard.cleanup()?;
        Ok(())
    };
    check_fn().map_err(|e| NestError::Invalid(e.to_string()))
}

/// Confirm that a file with NO local copy on this host is actually readable
/// right now from an online remote holder (or remote archive gateway), with
/// zero content hashing:
/// - For non-empty files (`size > 0`), reads 1 byte at `size - 1` through `Vfs`.
/// - For 0-byte files (`size == 0`), where `Vfs::read` short-circuits locally
///   at EOF without contacting any holder, pings holder host(s) via
///   `AdminReq::Info` to confirm at least one holder is online.
pub(crate) async fn confirm_remote_file_readable(
    vfs: &Arc<Vfs>,
    fid: FileId,
    size: u64,
    live_stores: &[StoreId],
    owner: Option<NodeId>,
) -> NestResult<()> {
    if size > 0 {
        let (fh, _) = vfs.open(fid, 0).await?;
        let res = vfs.read(fh, size - 1, 1).await;
        vfs.release(fh, None).await;
        let got = res?;
        if got.len() != 1 {
            return Err(NestError::Unavailable(format!(
                "remote copy returned {} byte(s) at offset {} (expected 1)",
                got.len(),
                size - 1
            )));
        }
        return Ok(());
    }

    let me = vfs.data().id();
    let mut hosts = Vec::new();
    for &store in live_stores {
        match store.host() {
            Some(h) if h != me && !hosts.contains(&h) => hosts.push(h),
            Some(_) => {}
            None => {
                if let Some((_, cfg)) = vfs.data().archive_row(store) {
                    for h in cfg.gateways {
                        if h != me && !hosts.contains(&h) {
                            hosts.push(h);
                        }
                    }
                }
            }
        }
    }
    if let Some(h) = owner
        && h != me
        && !hosts.contains(&h)
    {
        hosts.push(h);
    }
    if hosts.is_empty() {
        return Err(NestError::Unavailable(
            "no reachable holder for 0-byte file".into(),
        ));
    }
    let rpc = vfs.data().meta().rpc();
    for host in &hosts {
        if crate::admin::call(
            rpc,
            *host,
            &crate::admin::AdminReq::Info,
            std::time::Duration::from_secs(3),
        )
        .await
        .is_ok()
        {
            return Ok(());
        }
    }
    Err(NestError::Unavailable(format!(
        "every host holding this file is unreachable: {hosts:?}"
    )))
}

/// Read the trimmed commit ID string of a tiny Hugging Face `refs/*` file
/// through `Vfs` (max 4 KiB). Also confirms remote reachability when the ref
/// lives on another host.
pub(crate) async fn read_vfs_ref_commit(
    vfs: &Arc<Vfs>,
    fid: FileId,
    size: u64,
    ns_path: &str,
) -> NestResult<String> {
    const MAX_REF_BYTES: u64 = 4096;
    if size > MAX_REF_BYTES {
        return Err(NestError::Invalid(format!(
            "ref file at {ns_path} is unexpectedly large ({size} bytes)"
        )));
    }
    if size == 0 {
        return Ok(String::new());
    }
    let (fh, _) = vfs.open(fid, 0).await?;
    let res: NestResult<Vec<u8>> = async {
        let mut out = Vec::with_capacity(size as usize);
        while (out.len() as u64) < size {
            let want = (size - out.len() as u64).min(MAX_REF_BYTES) as u32;
            let got = vfs.read(fh, out.len() as u64, want).await?;
            if got.is_empty() {
                break;
            }
            out.extend_from_slice(&got);
        }
        Ok(out)
    }
    .await;
    vfs.release(fh, None).await;
    let bytes = res?;
    let text = String::from_utf8(bytes)
        .map_err(|_| NestError::Invalid(format!("ref file at {ns_path} is not valid UTF-8")))?;
    Ok(text.trim().to_string())
}

/// Linearizable check that every verified file/tree/ref still resolves in the
/// cluster namespace to the exact `(FileId, generation, size)` verified before
/// swap, still holds at least one live replica (or active owner if mutable),
/// and for any file with no local copy on this host, is still readable from an
/// online remote holder.
pub(crate) fn verify_cluster_targets_live(
    ctx: &MoveCtx,
    targets: &[VerifiedClusterTarget],
) -> std::io::Result<()> {
    if targets.is_empty() {
        return Ok(());
    }
    ctx.rt
        .block_on(ctx.vfs.data().meta().barrier())
        .map_err(|e| std::io::Error::other(format!("VFS barrier failed: {e}")))?;
    let me = ctx.vfs.data().id();
    type RemoteTarget = (
        String,
        FileId,
        Generation,
        u64,
        Vec<StoreId>,
        Option<NodeId>,
    );
    let check: Result<Vec<RemoteTarget>, String> = ctx
        .vfs
        .data()
        .with_reader(|c| {
            let mut remote_only = Vec::new();
            for t in targets {
                let mut p = t.ns_path.clone();
                let mut resolved = None;
                for _ in 0..8 {
                    let Ok((id, dir)) = selector::resolve_path(c, &p) else {
                        break;
                    };
                    let Some(a) = nest_meta::query::getattr(c, id)? else {
                        break;
                    };
                    match a.kind {
                        FileKind::Regular => {
                            resolved = Some((id, a));
                            break;
                        }
                        FileKind::Symlink => {
                            let Some(raw) = nest_meta::query::readlink(c, id)? else {
                                break;
                            };
                            let target = String::from_utf8_lossy(&raw).into_owned();
                            p = if target.starts_with('/') {
                                target
                            } else {
                                let base = nest_meta::query::path_of(c, dir)?
                                    .map(|b| String::from_utf8_lossy(&b).into_owned())
                                    .unwrap_or_default();
                                format!("{}/{target}", base.trim_end_matches('/'))
                            };
                        }
                        FileKind::Directory => break,
                    }
                }
                let Some((id, a)) = resolved else {
                    return Ok(Err(format!(
                        "{} disappeared from the cluster before source cleanup",
                        t.ns_path
                    )));
                };
                if id != t.file_id || a.generation != t.generation || a.size != t.size || a.nlink == 0
                {
                    return Ok(Err(format!(
                        "{} changed in the cluster before source cleanup (expected id={}/gen={}/size={}, got id={}/gen={}/size={}/nlink={})",
                        t.ns_path,
                        t.file_id.0,
                        t.generation.0,
                        t.size,
                        id.0,
                        a.generation.0,
                        a.size,
                        a.nlink
                    )));
                }
                if t.require_stable && a.gen_state != GenState::Stable {
                    return Ok(Err(format!(
                        "{} is no longer settled in the cluster",
                        t.ns_path
                    )));
                }
                let live_stores: Vec<StoreId> = if a.gen_state == GenState::Stable {
                    nest_meta::query::replicas(c, id)?
                        .into_iter()
                        .filter(|r| r.generation == t.generation && r.state == ReplicaState::Live)
                        .map(|r| r.store)
                        .collect()
                } else {
                    Vec::new()
                };
                let live = if a.gen_state == GenState::Stable {
                    !live_stores.is_empty()
                } else {
                    a.owner.is_some()
                };
                if !live {
                    return Ok(Err(format!(
                        "{} has no live replica in the cluster",
                        t.ns_path
                    )));
                }
                let has_local = if a.gen_state == GenState::Stable {
                    live_stores
                        .iter()
                        .any(|&s| ctx.vfs.data().store_for(s).is_some())
                } else {
                    a.owner == Some(me)
                };
                if !has_local {
                    remote_only.push((
                        t.ns_path.clone(),
                        id,
                        a.generation,
                        a.size,
                        live_stores,
                        a.owner,
                    ));
                }
            }
            Ok(Ok(remote_only))
        })
        .map_err(|e| std::io::Error::other(format!("metadata: {e}")))?;
    let remote_only = match check {
        Ok(list) => list,
        Err(why) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("refusing hf import --move: {why}"),
            ));
        }
    };
    let mut probed: HashSet<(FileId, Generation)> = HashSet::new();
    for (ns_path, fid, generation, size, live_stores, owner) in remote_only {
        if !probed.insert((fid, generation)) {
            continue;
        }
        if let Err(e) = ctx.rt.block_on(confirm_remote_file_readable(
            &ctx.vfs,
            fid,
            size,
            &live_stores,
            owner,
        )) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("refusing hf import --move: {ns_path} has no online reachable copy ({e})"),
            ));
        }
    }
    Ok(())
}

/// Linearizable check that namespace path `ns_path` is still a real directory.
pub(crate) async fn verify_ns_dir(vfs: &Vfs, ns_path: &str) -> bool {
    if vfs.data().meta().barrier().await.is_err() {
        return false;
    }
    vfs.data()
        .with_reader(|c| {
            let Ok((id, _)) = selector::resolve_path(c, ns_path) else {
                return Ok(false);
            };
            Ok(nest_meta::query::getattr(c, id)?.is_some_and(|a| a.kind == FileKind::Directory))
        })
        .unwrap_or(false)
}

pub(crate) fn leftover_asides(dir: &Path) -> Vec<PathBuf> {
    let clean = dir.components().as_path();
    let (Some(parent), Some(base)) = (clean.parent(), clean.file_name()) else {
        return Vec::new();
    };
    let prefix = format!(".{}.sparknest-moved-", base.to_string_lossy());
    let mut out: Vec<PathBuf> = std::fs::read_dir(parent)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
        .map(|e| e.path())
        .collect();
    out.sort();
    out
}

fn is_two_hex(s: &str) -> bool {
    s.len() == 2 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_repo_dir_name(name: &str) -> bool {
    name.starts_with("models--") || name.starts_with("datasets--") || name.starts_with("spaces--")
}

fn resolve_path_simple(path: &Path) -> PathBuf {
    let clean = path.components().as_path();
    if let Ok(c) = std::fs::canonicalize(clean) {
        return c;
    }
    if let Ok(t) = std::fs::read_link(clean) {
        let abs = if t.is_absolute() {
            t
        } else {
            clean.parent().unwrap_or(Path::new("/")).join(t)
        };
        return std::fs::canonicalize(&abs).unwrap_or_else(|_| abs.components().as_path().into());
    }
    clean.to_path_buf()
}

fn is_moved_repo_link(root: &Path, name: &str, target: &Path, mount_hub: &Path) -> bool {
    if !is_repo_dir_name(name) {
        return false;
    }
    let expected = mount_hub.join(name);
    let abs = if target.is_absolute() {
        target.to_path_buf()
    } else {
        root.join(target)
    };
    abs.components().as_path() == expected.components().as_path()
        || resolve_path_simple(&abs) == resolve_path_simple(&expected)
}

fn file_prefix_matches(dir: &VerifiedDir, name: &CStr, prefix: &[u8]) -> bool {
    let Ok(mut f) = open_reg_nofollow_at(dir, name) else {
        return false;
    };
    let mut buf = vec![0u8; prefix.len()];
    f.read_exact(&mut buf).is_ok() && buf == prefix
}

fn is_hf_housekeeping_dir(rel: &Path, whole: bool, repo_names: &HashSet<OsString>) -> bool {
    let Some(comps) = rel
        .components()
        .map(|c| match c {
            Component::Normal(s) => s.to_str(),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    let repo_ok = |c: &[&str]| {
        matches!(
            c,
            ["blobs" | "snapshots" | "refs" | "trees" | ".no_exist"] | [".no_exist", ..]
        )
    };
    if !whole {
        return repo_ok(&comps);
    }
    match comps.as_slice() {
        [".locks", ..] => true,
        ["blobs"] => true,
        ["blobs", sub] if is_two_hex(sub) => true,
        [first, rest @ ..] if repo_names.contains(OsStr::new(first)) => repo_ok(rest),
        _ => false,
    }
}

/// True when `os_name` / `target` is a stale temporary canary symlink left
/// behind by a killed previous `hf import --move` run (strictly a symlink with
/// a bare non-path token target, never currently in `ACTIVE_CANARIES`, and
/// never pointing at an existing file or directory).
fn is_stale_canary_symlink(dir: &VerifiedDir, os_name: &OsStr, target: &Path) -> bool {
    let Some(name) = os_name.to_str() else {
        return false;
    };
    let rest = [
        ".sparknest-src-canary-",
        ".sparknest-src-parent-canary-",
        ".sparknest-move-canary-",
        ".sparknest-hub-canary-",
        ".sparknest-root-canary-",
    ]
    .into_iter()
    .find_map(|p| name.strip_prefix(p));
    let Some(rest) = rest else {
        return false;
    };
    let Some((pid_s, hex_s)) = rest.split_once('-') else {
        return false;
    };
    if pid_s.is_empty()
        || !pid_s.bytes().all(|b| b.is_ascii_digit())
        || hex_s.is_empty()
        || !hex_s.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return false;
    }
    if ACTIVE_CANARIES.lock().contains(name) {
        return false;
    }
    let Some(tok) = target.to_str() else {
        return false;
    };
    if tok.is_empty() || tok.contains('/') || tok == "." || tok == ".." {
        return false;
    }
    if let Ok(c_tok) = CString::new(tok)
        && fstatat_nofollow_raw(dir.as_raw_fd(), &c_tok).is_ok()
    {
        return false;
    }
    true
}

/// Verify an hf 2.0 `blobs/<2-hex>/<xet>.refs` sidecar before allowing cleanup:
/// 1. `blobs/<2-hex>/<xet>` itself MUST be a verified blob in `expected.entries`.
/// 2. Size must be `<= 64 KiB` and valid UTF-8.
/// 3. Every non-empty line MUST name `<repo>/blobs/<etag>` where `<repo>` is a
///    verified repo in `expected.repo_names` (or an already-moved repo symlink
///    pointing to `mount_hub/<repo>`).
#[allow(clippy::too_many_arguments)]
fn is_verified_shared_refs_file(
    root: &Path,
    sub: &str,
    fname: &str,
    expected: &ExpectedTree,
    mount_hub: &Path,
    dir: &VerifiedDir,
    name: &CStr,
    fp: &EntryFp,
) -> bool {
    let Some(xet) = fname.strip_suffix(".refs") else {
        return false;
    };
    if xet.is_empty() || fp.size > (64 << 10) {
        return false;
    }
    let blob_rel = PathBuf::from("blobs").join(sub).join(xet);
    if !matches!(
        expected.entries.get(&blob_rel),
        Some(ExpectedEntry::File { .. })
    ) {
        return false;
    }
    let Ok(mut f) = open_reg_nofollow_at(dir, name) else {
        return false;
    };
    let mut bytes = Vec::new();
    if f.read_to_end(&mut bytes).is_err() || bytes.len() as u64 != fp.size {
        return false;
    }
    let Ok(text) = std::str::from_utf8(&bytes) else {
        return false;
    };
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let parts: Vec<&str> = line.split('/').collect();
        if parts.len() != 3 || parts[1] != "blobs" || parts[2].is_empty() {
            return false;
        }
        let repo = parts[0];
        let known = expected.repo_names.contains(OsStr::new(repo))
            || std::fs::read_link(root.join(repo))
                .is_ok_and(|t| is_moved_repo_link(root, repo, &t, mount_hub));
        if !known {
            return false;
        }
    }
    true
}

/// Strictly match only Hugging Face's own housekeeping files (so arbitrary
/// user data dropped into `trees/`, `.no_exist/`, `.locks/`, or `blobs/` is
/// never silently deleted).
///
/// Note: `trees/*.json` files are NOT deleted as housekeeping — they are
/// imported as small copies and verified via `ExpectedEntry::File`.
#[allow(clippy::too_many_arguments)]
fn is_hf_housekeeping_file(
    root: &Path,
    rel: &Path,
    whole: bool,
    expected: &ExpectedTree,
    mount_hub: &Path,
    dir: &VerifiedDir,
    name: &CStr,
    fp: &EntryFp,
) -> bool {
    if fp.mode_type != libc::S_IFREG {
        return false;
    }
    let Some(comps) = rel
        .components()
        .map(|c| match c {
            Component::Normal(s) => s.to_str(),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    let repo_ok = |c: &[&str]| match c {
        ["trees", fname] => fname.ends_with(".lock") && fp.size == 0,
        [".no_exist", _commit, ..] => fp.size == 0,
        ["blobs", fname] => {
            (*fname == ".huggingface-shared-blobs" && fp.size <= 256)
                || (fname.ends_with(".lock") && fp.size == 0)
        }
        _ => false,
    };
    if !whole {
        return repo_ok(&comps);
    }
    match comps.as_slice() {
        ["CACHEDIR.TAG"] => {
            fp.size == 0 || (fp.size <= 4096 && file_prefix_matches(dir, name, CACHEDIR_TAG_SIG))
        }
        [".locks", .., fname] => fname.ends_with(".lock") && fp.size == 0,
        ["blobs", fname] => {
            (*fname == ".huggingface-shared-blobs" && fp.size <= 256)
                || (fname.ends_with(".lock") && fp.size == 0)
        }
        ["blobs", sub, fname] if is_two_hex(sub) => {
            (fname.ends_with(".lock") && fp.size == 0)
                || is_verified_shared_refs_file(
                    root, sub, fname, expected, mount_hub, dir, name, fp,
                )
        }
        [first, rest @ ..] if expected.repo_names.contains(OsStr::new(first)) => repo_ok(rest),
        _ => false,
    }
}

pub(crate) struct AuditedDir {
    dir: Arc<VerifiedDir>,
    parent_idx: Option<usize>,
    name: Option<CString>,
    depth: usize,
}

pub(crate) struct AuditedEntry {
    dir_idx: usize,
    name: CString,
    fp: EntryFp,
}

/// Exact fd-anchored list of audited files/symlinks (every single one carrying
/// its full [`EntryFp`]) and verified directories to remove bottom-up.
pub(crate) struct AuditedTree {
    dirs: Vec<AuditedDir>,
    entries: Vec<AuditedEntry>,
}

/// Walk `root` strictly via `VerifiedDir` (never following symlinks and never
/// crossing filesystem/mount boundaries), verifying every entry by metadata
/// fingerprint (`EntryFp::matches_strict`), strict HF housekeeping patterns,
/// stale canaries, or (at cache root) already-moved repo links.
pub(crate) fn audit_tree(
    root: &Path,
    expected: &ExpectedTree,
    whole: bool,
    mount_hub: &Path,
    protected_inodes: &HashSet<(u64, u64)>,
) -> Result<AuditedTree, Vec<String>> {
    let root_dir = match open_dir_nofollow(root, true, protected_inodes) {
        Ok(d) => Arc::new(d),
        Err(e) => return Err(vec![format!("cannot open set-aside directory ({e})")]),
    };
    let root_dev = root_dir.dev;
    let root_mnt_id = root_dir.mnt_id;
    let mut problems = expected.dirty.clone();
    let mut dirs = vec![AuditedDir {
        dir: root_dir.clone(),
        parent_idx: None,
        name: None,
        depth: 0,
    }];
    let mut entries = Vec::new();
    let mut stack = vec![(0usize, PathBuf::new(), 0usize)];

    while let Some((dir_idx, rel_dir, depth)) = stack.pop() {
        let cur = dirs[dir_idx].dir.clone();
        let listed = match read_dir_entries(&cur) {
            Ok(v) => v,
            Err(e) => {
                problems.push(format!("{}: could not read ({e})", rel_dir.display()));
                continue;
            }
        };
        for (os_name, name_c, st_res) in listed {
            let rel = rel_dir.join(&os_name);
            let abs = root.join(&rel);
            let st = match st_res {
                Ok(st) => st,
                Err(e) => {
                    problems.push(format!("{}: could not stat ({e})", rel.display()));
                    continue;
                }
            };
            let actual = EntryFp::of_stat(&st);
            if actual.mode_type != libc::S_IFLNK {
                if actual.dev != root_dev {
                    problems.push(format!(
                        "{} (on a different filesystem / mountpoint)",
                        rel.display()
                    ));
                    continue;
                }
                if let Err(e) = verify_same_mount_entry(cur.as_raw_fd(), &name_c, root_mnt_id, &abs)
                {
                    problems.push(format!("{} ({e})", rel.display()));
                    continue;
                }
            }
            match actual.mode_type {
                libc::S_IFDIR => {
                    if expected.dirs.contains(&rel)
                        || is_hf_housekeeping_dir(&rel, whole, &expected.repo_names)
                    {
                        match open_child_dir(
                            &cur,
                            &name_c,
                            &abs,
                            root_dev,
                            root_mnt_id,
                            true,
                            protected_inodes,
                        ) {
                            Ok(child) => {
                                let child_idx = dirs.len();
                                dirs.push(AuditedDir {
                                    dir: Arc::new(child),
                                    parent_idx: Some(dir_idx),
                                    name: Some(name_c),
                                    depth: depth + 1,
                                });
                                stack.push((child_idx, rel, depth + 1));
                            }
                            Err(e) => {
                                problems.push(format!("{} ({e})", rel.display()));
                            }
                        }
                    } else {
                        problems.push(format!("{}/ (not imported)", rel.display()));
                    }
                }
                libc::S_IFREG => match expected.entries.get(&rel) {
                    Some(ExpectedEntry::File { fp }) if fp.matches_strict(&actual) => {
                        entries.push(AuditedEntry {
                            dir_idx,
                            name: name_c,
                            fp: actual,
                        });
                    }
                    Some(_) => {
                        problems.push(format!("{} (changed during import)", rel.display()));
                    }
                    None if is_hf_housekeeping_file(
                        root, &rel, whole, expected, mount_hub, &cur, &name_c, &actual,
                    ) =>
                    {
                        entries.push(AuditedEntry {
                            dir_idx,
                            name: name_c,
                            fp: actual,
                        });
                    }
                    None => problems.push(format!("{} (not imported)", rel.display())),
                },
                libc::S_IFLNK => match (readlink_at(&cur, &name_c), expected.entries.get(&rel)) {
                    (Ok(t), Some(ExpectedEntry::Link { fp, target }))
                        if fp.matches_strict(&actual) && t == *target =>
                    {
                        entries.push(AuditedEntry {
                            dir_idx,
                            name: name_c,
                            fp: actual,
                        });
                    }
                    (Ok(_), Some(_)) => {
                        problems.push(format!("{} (changed during import)", rel.display()));
                    }
                    (Ok(t), None)
                        if whole
                            && rel_dir.as_os_str().is_empty()
                            && is_moved_repo_link(
                                root,
                                &os_name.to_string_lossy(),
                                &t,
                                mount_hub,
                            ) =>
                    {
                        entries.push(AuditedEntry {
                            dir_idx,
                            name: name_c,
                            fp: actual,
                        });
                    }
                    (Ok(t), None) if is_stale_canary_symlink(&cur, &os_name, &t) => {
                        entries.push(AuditedEntry {
                            dir_idx,
                            name: name_c,
                            fp: actual,
                        });
                    }
                    (Ok(_), None) => problems.push(format!("{} (not imported)", rel.display())),
                    (Err(e), _) => problems.push(format!("{}: readlink ({e})", rel.display())),
                },
                _ => problems.push(format!("{} (unsupported entry type)", rel.display())),
            }
        }
    }

    if problems.is_empty() {
        Ok(AuditedTree { dirs, entries })
    } else {
        problems.sort();
        problems.dedup();
        Err(problems)
    }
}

pub(crate) fn format_audit_problems(problems: &[String]) -> String {
    let shown: Vec<&str> = problems.iter().take(3).map(String::as_str).collect();
    match problems.len() {
        1 => format!("1 unimported or changed entry: {}", shown[0]),
        n if n <= 3 => format!("{n} unimported or changed entries: {}", shown.join(", ")),
        n => format!(
            "{n} unimported or changed entries (e.g. {}, and {} more)",
            shown.join(", "),
            n - 3
        ),
    }
}

/// Private `0700` staging directory inside a verified parent directory so each
/// audited entry is atomically isolated via `renameat2(..., RENAME_NOREPLACE)`,
/// re-verified by full [`EntryFp`] away from concurrent renames, and only then
/// unlinked (or restored untouched on mismatch).
struct StageDir {
    parent: Arc<VerifiedDir>,
    name: CString,
    fd: Option<OwnedFd>,
}

impl Drop for StageDir {
    fn drop(&mut self) {
        drop(self.fd.take());
        // SAFETY: `self.parent` stays open and `self.name` is NUL-terminated.
        unsafe {
            libc::unlinkat(
                self.parent.as_raw_fd(),
                self.name.as_ptr(),
                libc::AT_REMOVEDIR,
            );
        }
    }
}

enum UnlinkOutcome {
    Removed,
    ChangedOrMissing,
    IoErr(std::io::Error),
}

impl StageDir {
    fn create_in(parent: Arc<VerifiedDir>) -> std::io::Result<Self> {
        let pid = std::process::id();
        for _ in 0..32 {
            let seq = STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
            let nonce: u64 = rand::random();
            let raw_name = format!(".sparknest-hf-unlink.{pid}.{seq}.{nonce:016x}");
            let name = CString::new(raw_name).expect("ASCII name has no NUL");
            // SAFETY: `parent.as_raw_fd()` is a valid directory fd.
            let rc = unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o700) };
            if rc != 0 {
                let e = std::io::Error::last_os_error();
                if e.kind() == std::io::ErrorKind::AlreadyExists {
                    continue;
                }
                return Err(e);
            }
            // SAFETY: `O_NOFOLLOW | O_DIRECTORY` opens only our newly-created dir.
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
            // SAFETY: `raw >= 0` is owned here.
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

    fn restore_entry(&self, slot: &CStr, orig_name: &CStr) {
        // SAFETY: valid directory fds and NUL-terminated names.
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
            return;
        }
        let base = orig_name.to_bytes();
        for _ in 0..16 {
            let nonce: u64 = rand::random();
            let mut candidate = base.to_vec();
            candidate.extend_from_slice(format!(".sparknest-kept.{nonce:016x}").as_bytes());
            if let Ok(c_cand) = CString::new(candidate) {
                // SAFETY: valid directory fds and NUL-terminated names.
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
                    return;
                }
            }
        }
    }

    fn unlink_verified_fp(
        &self,
        name: &CStr,
        expected: &EntryFp,
        inode_already_unlinked: bool,
    ) -> UnlinkOutcome {
        match fstatat_nofollow_raw(self.parent.as_raw_fd(), name) {
            Ok(st) => {
                let actual = EntryFp::of_stat(&st);
                if !expected.matches_for_unlink(&actual, inode_already_unlinked) {
                    return UnlinkOutcome::ChangedOrMissing;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return UnlinkOutcome::ChangedOrMissing;
            }
            Err(e) => return UnlinkOutcome::IoErr(e),
        }

        let slot = c"0";
        // SAFETY: valid directory fds and NUL-terminated names.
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
                return UnlinkOutcome::ChangedOrMissing;
            }
            return UnlinkOutcome::IoErr(e);
        }

        let st = match fstatat_nofollow_raw(self.stage_fd(), slot) {
            Ok(st) => st,
            Err(e) => {
                self.restore_entry(slot, name);
                return UnlinkOutcome::IoErr(e);
            }
        };
        let actual = EntryFp::of_stat(&st);
        if !expected.matches_staged(&actual, inode_already_unlinked) {
            self.restore_entry(slot, name);
            return UnlinkOutcome::ChangedOrMissing;
        }

        // SAFETY: `self.stage_fd()` is private and `slot` verified to match `expected`.
        let rc = unsafe { libc::unlinkat(self.stage_fd(), slot.as_ptr(), 0) };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            if e.kind() != std::io::ErrorKind::NotFound {
                self.restore_entry(slot, name);
                return UnlinkOutcome::IoErr(e);
            }
        }
        UnlinkOutcome::Removed
    }
}

#[derive(Debug, Default)]
pub(crate) struct SwapResult {
    pub whole_cache: bool,
    pub moved: Vec<PathBuf>,
    pub aside_left: Option<PathBuf>,
    pub kept_asides: Vec<(PathBuf, String)>,
    pub unremoved_asides: Vec<(PathBuf, String)>,
    pub shared_blobs_left: Option<PathBuf>,
    pub leftovers: Vec<PathBuf>,
    pub error: Option<std::io::Error>,
}

/// Remove ONLY the audited files/symlinks (every single entry re-verified via
/// `StageDir` + exact [`EntryFp`]), then remove verified empty directories
/// bottom-up via `unlinkat(..., AT_REMOVEDIR)`.
pub(crate) fn remove_audited_tree(aside: &Path, audited: &AuditedTree, res: &mut SwapResult) {
    let (mut left_by_writer, mut io_err) = (false, None::<std::io::Error>);

    let mut by_dir: BTreeMap<usize, Vec<&AuditedEntry>> = BTreeMap::new();
    for entry in &audited.entries {
        by_dir.entry(entry.dir_idx).or_default().push(entry);
    }
    let mut unlinked_inodes: HashSet<(u64, u64)> = HashSet::new();
    for (dir_idx, items) in by_dir {
        let dir = audited.dirs[dir_idx].dir.clone();
        let stage = match StageDir::create_in(dir) {
            Ok(s) => s,
            Err(e) => {
                io_err.get_or_insert(e);
                continue;
            }
        };
        for item in items {
            let already = unlinked_inodes.contains(&(item.fp.dev, item.fp.ino));
            match stage.unlink_verified_fp(&item.name, &item.fp, already) {
                UnlinkOutcome::Removed => {
                    if item.fp.mode_type == libc::S_IFREG {
                        unlinked_inodes.insert((item.fp.dev, item.fp.ino));
                    }
                }
                UnlinkOutcome::ChangedOrMissing => {
                    left_by_writer = true;
                }
                UnlinkOutcome::IoErr(e) => {
                    io_err.get_or_insert(e);
                }
            }
        }
    }

    // Remove verified directories bottom-up (deepest first).
    let mut dir_indices: Vec<usize> = (0..audited.dirs.len()).collect();
    dir_indices.sort_by_key(|&i| std::cmp::Reverse(audited.dirs[i].depth));
    for idx in dir_indices {
        let d = &audited.dirs[idx];
        let (parent_fd, name_c) = match (d.parent_idx, &d.name) {
            (Some(pidx), Some(name)) => (audited.dirs[pidx].dir.clone(), name.clone()),
            _ => {
                let (Some(parent), Some(fname)) = (aside.parent(), aside.file_name()) else {
                    continue;
                };
                let pv = match open_dir_follow(parent) {
                    Ok(pv) => pv,
                    Err(e) => {
                        io_err.get_or_insert(e);
                        continue;
                    }
                };
                let nc = match cstring_bytes(fname.as_bytes(), aside) {
                    Ok(nc) => nc,
                    Err(e) => {
                        io_err.get_or_insert(e);
                        continue;
                    }
                };
                (Arc::new(pv), nc)
            }
        };
        match fstatat_nofollow_raw(parent_fd.as_raw_fd(), &name_c) {
            Ok(st) => {
                #[allow(clippy::unnecessary_cast)]
                let (dev, ino) = (st.st_dev as u64, st.st_ino as u64);
                if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR
                    || (dev, ino) != (d.dir.dev, d.dir.ino)
                {
                    left_by_writer = true;
                    continue;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                io_err.get_or_insert(e);
                continue;
            }
        }
        // SAFETY: `parent_fd` is a verified open directory fd and `name_c` is NUL-terminated.
        let rc =
            unsafe { libc::unlinkat(parent_fd.as_raw_fd(), name_c.as_ptr(), libc::AT_REMOVEDIR) };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            match e.raw_os_error() {
                Some(libc::ENOENT) => {}
                Some(libc::ENOTEMPTY | libc::EEXIST) => left_by_writer = true,
                _ => {
                    io_err.get_or_insert(e);
                }
            }
        }
    }

    if let Some(e) = io_err {
        let raw = e.to_string();
        res.unremoved_asides
            .push((aside.to_path_buf(), raw.clone()));
        res.error = Some(std::io::Error::new(
            e.kind(),
            format!("could not remove old tree {}: {raw}", aside.display()),
        ));
    } else if left_by_writer && aside.symlink_metadata().is_ok() {
        res.kept_asides.push((
            aside.to_path_buf(),
            "entries written or changed during cleanup".into(),
        ));
    }
}

fn is_exchange_unsupported(e: &std::io::Error) -> bool {
    matches!(
        e.raw_os_error(),
        Some(libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP | libc::EXDEV)
    )
}

pub(crate) fn rename_exchange(a: &Path, b: &Path) -> std::io::Result<()> {
    let ca = cstring_bytes(a.as_os_str().as_bytes(), a)?;
    let cb = cstring_bytes(b.as_os_str().as_bytes(), b)?;
    // SAFETY: `ca` and `cb` are valid NUL-terminated paths.
    let rc = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            ca.as_ptr(),
            libc::AT_FDCWD,
            cb.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

fn swap_back(dir: &Path, aside: &Path) -> std::io::Result<()> {
    match rename_exchange(dir, aside) {
        Ok(()) => {
            let _ = std::fs::remove_file(aside);
            Ok(())
        }
        Err(e) if is_exchange_unsupported(&e) => {
            std::fs::remove_file(dir)?;
            std::fs::rename(aside, dir)
        }
        Err(e) => Err(e),
    }
}

/// Atomically exchange `dir` with a sibling symlink pointing to `target`,
/// falling back to `rename` + `symlink` with rollback when `RENAME_EXCHANGE`
/// is unsupported on the filesystem.
pub(crate) fn swap_dir_with_symlink_using(
    dir: &Path,
    target: &Path,
    stamp: u64,
    exchange: impl FnOnce(&Path, &Path) -> std::io::Result<()>,
) -> Result<PathBuf, (Option<PathBuf>, std::io::Error)> {
    let base = dir.file_name().unwrap_or_default().to_string_lossy();
    let aside = (0..1000u32)
        .find_map(|i| {
            let sfx = if i == 0 {
                String::new()
            } else {
                format!("-{i}")
            };
            let cand = dir.with_file_name(format!(".{base}.sparknest-moved-{stamp}{sfx}"));
            match std::os::unix::fs::symlink(target, &cand) {
                Ok(()) => Some(Ok(cand)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                Err(e) => Some(Err((None, e))),
            }
        })
        .unwrap_or_else(|| {
            Err((
                None,
                std::io::Error::new(std::io::ErrorKind::AlreadyExists, "no free staging name"),
            ))
        })?;
    match exchange(&aside, dir) {
        Ok(()) => Ok(aside),
        Err(e) if is_exchange_unsupported(&e) => {
            std::fs::remove_file(&aside).map_err(|rm| (None, rm))?;
            std::fs::rename(dir, &aside).map_err(|re| (None, re))?;
            if let Err(se) = std::os::unix::fs::symlink(target, dir) {
                return Err(match std::fs::rename(&aside, dir) {
                    Ok(()) => (None, se),
                    Err(r) => (
                        Some(aside.clone()),
                        std::io::Error::new(
                            se.kind(),
                            format!(
                                "{se} (restore from {} failed: {r} — original files remain at {})",
                                aside.display(),
                                aside.display()
                            ),
                        ),
                    ),
                });
            }
            Ok(aside)
        }
        Err(e) => {
            let _ = std::fs::remove_file(&aside);
            Err((None, e))
        }
    }
}

/// Replace `dir` with a symlink to `target`:
/// 1. Run the bidirectional pre-swap canary probe BEFORE any mutation.
/// 2. Pre-audit `dir` BEFORE swapping so unimported/modified files stay right
///    at their original path untouched.
/// 3. Re-check linearizable cluster target liveness right before swapping.
/// 4. Atomically exchange `dir` with a symlink to `target`.
/// 5. Post-swap defense-in-depth verify that `aside` and `target` (plus VFS
///    linearizable check) are still real directories; swap back on failure.
/// 6. Post-swap audit `aside`, re-check cluster target liveness again right
///    before unlinks (restoring via `swap_back` on failure), and remove ONLY
///    audited entries via fd-anchored `StageDir`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn swap_one_using(
    dir: &Path,
    target: &Path,
    mount_hub: &Path,
    mount_root: Option<&Path>,
    stamp: u64,
    whole: bool,
    expected: &ExpectedTree,
    protected_inodes: &HashSet<(u64, u64)>,
    ctx: Option<&MoveCtx>,
    res: &mut SwapResult,
    exchange: impl FnOnce(&Path, &Path) -> std::io::Result<()>,
) -> bool {
    let (dir, target) = (dir.components().as_path(), target.components().as_path());
    if let Err(e) = verify_canary_no_alias(
        dir,
        target,
        mount_hub,
        mount_root,
        whole,
        protected_inodes,
        ctx,
    ) {
        res.error = Some(e);
        return false;
    }
    res.leftovers.extend(leftover_asides(dir));

    if let Err(problems) = audit_tree(dir, expected, whole, mount_hub, protected_inodes) {
        res.kept_asides
            .push((dir.to_path_buf(), format_audit_problems(&problems)));
        return false;
    }

    #[cfg(debug_assertions)]
    if let Some(c) = ctx
        && let Some(h) = MOVE_TEST_HOOKS
            .lock()
            .before_move_swap
            .remove(&(Arc::as_ptr(&c.vfs) as usize))
    {
        h();
    }

    if let Some(c) = ctx
        && let Err(e) = verify_cluster_targets_live(c, &expected.targets)
    {
        res.error = Some(e);
        return false;
    }

    let aside = match swap_dir_with_symlink_using(dir, target, stamp, exchange) {
        Ok(aside) => aside,
        Err((aside_left, e)) => {
            res.aside_left = res.aside_left.take().or(aside_left);
            res.error = Some(e);
            return false;
        }
    };
    let aside_ok = std::fs::symlink_metadata(&aside).is_ok_and(|m| m.is_dir());
    let target_ok = is_real_dir(target)
        && ctx.is_none_or(|c| {
            let ns = if whole {
                c.hub_ns.clone()
            } else {
                format!(
                    "{}/{}",
                    c.hub_ns,
                    dir.file_name().unwrap_or_default().to_string_lossy()
                )
            };
            c.rt.block_on(verify_ns_dir(&c.vfs, &ns))
        });
    if !aside_ok || !target_ok {
        let why = if !aside_ok {
            "source stopped being a real directory during swap"
        } else {
            "target is no longer a real directory after swap (same hub via another mount?)"
        };
        match swap_back(dir, &aside) {
            Ok(()) => {
                res.error = Some(std::io::Error::other(format!("{why}; restored source")));
            }
            Err(e) => {
                res.aside_left = Some(aside.clone());
                res.error = Some(std::io::Error::other(format!(
                    "{why}; restore from {} failed ({e}) — original files remain intact at {}",
                    aside.display(),
                    aside.display()
                )));
            }
        }
        return false;
    }
    match audit_tree(&aside, expected, whole, mount_hub, protected_inodes) {
        Ok(audited) => {
            #[cfg(debug_assertions)]
            if let Some(c) = ctx
                && let Some(h) = MOVE_TEST_HOOKS
                    .lock()
                    .before_move_unlink
                    .remove(&(Arc::as_ptr(&c.vfs) as usize))
            {
                h();
            }
            if let Some(c) = ctx
                && let Err(live_err) = verify_cluster_targets_live(c, &expected.targets)
            {
                match swap_back(dir, &aside) {
                    Ok(()) => {
                        res.error = Some(std::io::Error::other(format!(
                            "{live_err}; restored source"
                        )));
                    }
                    Err(e) => {
                        res.aside_left = Some(aside.clone());
                        res.error = Some(std::io::Error::other(format!(
                            "{live_err}; restore from {} failed ({e}) — original files remain intact at {}",
                            aside.display(),
                            aside.display()
                        )));
                    }
                }
                return false;
            }
            remove_audited_tree(&aside, &audited, res);
        }
        Err(problems) => res
            .kept_asides
            .push((aside, format_audit_problems(&problems))),
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    fn make_unit_repo(cache: &Path, n: usize) -> (PathBuf, ExpectedTree) {
        let d = cache.join("models--org--a");
        std::fs::create_dir_all(d.join("blobs")).unwrap();
        std::fs::create_dir_all(d.join("snapshots/c1")).unwrap();
        std::fs::create_dir_all(d.join("refs")).unwrap();
        let mut exp = ExpectedTree::default();
        exp.repo_names.insert("models--org--a".into());
        for i in 0..n {
            let body = format!("payload-{i}");
            let blob = d.join(format!("blobs/e{i}"));
            std::fs::write(&blob, body.as_bytes()).unwrap();
            let bmd = std::fs::symlink_metadata(&blob).unwrap();
            exp.insert(
                PathBuf::from(format!("models--org--a/blobs/e{i}")),
                ExpectedEntry::File {
                    fp: EntryFp::of_metadata(&bmd),
                },
            );
            let snap = d.join(format!("snapshots/c1/f{i}"));
            let target = PathBuf::from(format!("../../blobs/e{i}"));
            symlink(&target, &snap).unwrap();
            let smd = std::fs::symlink_metadata(&snap).unwrap();
            exp.insert(
                PathBuf::from(format!("models--org--a/snapshots/c1/f{i}")),
                ExpectedEntry::Link {
                    fp: EntryFp::of_metadata(&smd),
                    target,
                },
            );
        }
        let ref_p = d.join("refs/main");
        std::fs::write(&ref_p, b"c1").unwrap();
        let rmd = std::fs::symlink_metadata(&ref_p).unwrap();
        exp.insert(
            PathBuf::from("models--org--a/refs/main"),
            ExpectedEntry::File {
                fp: EntryFp::of_metadata(&rmd),
            },
        );
        (d, exp)
    }

    #[test]
    fn canary_refuses_aliases_and_cleans_up_probes() {
        let t = tempfile::tempdir().unwrap();
        let base = t.path().canonicalize().unwrap();
        let src = base.join("src-parent/hub");
        let dst = base.join("dst-parent/hub");
        std::fs::create_dir_all(src.join("models--org--a")).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        let empty = HashSet::new();

        verify_canary_no_alias(&src, &dst, &dst, None, true, &empty, None).unwrap();
        for dir in [&src, src.parent().unwrap(), &dst, dst.parent().unwrap()] {
            let leftover: Vec<_> = std::fs::read_dir(dir)
                .unwrap()
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().contains("canary"))
                .collect();
            assert!(
                leftover.is_empty(),
                "leftover canary in {}: {leftover:?}",
                dir.display()
            );
        }

        // Same directory, descendant, ancestor, and symlink alias are all refused.
        assert!(verify_canary_no_alias(&dst, &dst, &dst, None, true, &empty, None).is_err());
        let inside = dst.join("models--org--a");
        std::fs::create_dir_all(&inside).unwrap();
        assert!(verify_canary_no_alias(&inside, &dst, &dst, None, false, &empty, None).is_err());
        assert!(
            verify_canary_no_alias(dst.parent().unwrap(), &dst, &dst, None, true, &empty, None)
                .is_err()
        );
        let sym = base.join("src-parent/sym-hub");
        symlink(&dst, &sym).unwrap();
        let err = verify_canary_no_alias(&sym, &dst, &dst, None, true, &empty, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("symbolic link"), "{err}");

        for dir in [
            &src,
            src.parent().unwrap(),
            &dst,
            dst.parent().unwrap(),
            &inside,
        ] {
            let leftover: Vec<_> = std::fs::read_dir(dir)
                .unwrap()
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().contains("canary"))
                .collect();
            assert!(
                leftover.is_empty(),
                "leftover canary in {}: {leftover:?}",
                dir.display()
            );
        }
    }

    /// Genuinely effective bind-mount enforcement test exercising real
    /// `check_source_tree_single_dev`, `audit_tree`, and `swap_one_using` on a
    /// single-`st_dev` directory tree:
    /// - Control (no bind mount): all three succeed.
    /// - Same-`st_dev` bind-mounted directory via `statx` mount-ID mismatch
    ///   (even when `openat2` returns `ENOSYS`): all three refuse, source untouched.
    /// - Same-`st_dev` bind-mounted directory via `openat2(EXDEV)` (even when
    ///   `statx` reports no mount-ID): all three refuse, source untouched.
    /// - Same-`st_dev` single-file bind mount (`blobs/e0`) via `statx` OR
    ///   `openat2(EXDEV)`: all three refuse, source untouched.
    /// - Kernel supporting NEITHER `openat2` NOR `statx` mount-ID: fails closed
    ///   (refuses instead of silently falling back to `st_dev` alone).
    #[test]
    fn bind_mount_enforcement_via_statx_openat2_and_fail_closed_when_unsupported() {
        let empty = HashSet::new();

        // 0. Real Linux kernel sanity: statx reports mount-ID and openat2 rejects symlinks/`..`.
        {
            let t = tempfile::tempdir().unwrap();
            let child = t.path().join("child");
            std::fs::create_dir_all(&child).unwrap();
            symlink(&child, t.path().join("sym")).unwrap();
            let root_v = open_dir_nofollow(t.path(), true, &empty).unwrap();
            assert!(
                root_v.mnt_id.is_some(),
                "Linux statx should report a mount ID"
            );
            assert!(open_child_raw_no_xdev(root_v.as_raw_fd(), c"sym", root_v.mnt_id).is_err());
            assert!(open_child_raw_no_xdev(root_v.as_raw_fd(), c"..", root_v.mnt_id).is_err());
        }

        // 1. Control: clean single-mount tree passes scan, audit, and swap cleanly.
        {
            let t = tempfile::tempdir().unwrap();
            let cache = t.path().join("src/hub");
            let mh = t.path().join("mnt/hub");
            std::fs::create_dir_all(&mh).unwrap();
            let (_, exp) = make_unit_repo(&cache, 1);
            check_source_tree_single_dev(&cache, &empty).unwrap();
            assert!(audit_tree(&cache, &exp, true, &mh, &empty).is_ok());
            let mut res = SwapResult::default();
            assert!(swap_one_using(
                &cache,
                &mh,
                &mh,
                None,
                1,
                true,
                &exp,
                &empty,
                None,
                &mut res,
                rename_exchange,
            ));
            assert!(res.error.is_none(), "{res:?}");
            assert!(cache.symlink_metadata().unwrap().file_type().is_symlink());
        }

        // 2. Adversarial bind-mount & unsupported-kernel matrix (all on ONE `st_dev`!):
        let cases: &[(&str, MountFault, &str)] = &[
            (
                "dir-bind-statx-with-openat2-nosys",
                MountFault {
                    statx_bind_name: Some("blobs".into()),
                    openat2_nosys: true,
                    ..Default::default()
                },
                "different mount",
            ),
            (
                "dir-bind-openat2-exdev-without-statx",
                MountFault {
                    openat2_bind_name: Some("blobs".into()),
                    statx_no_mnt_id: true,
                    ..Default::default()
                },
                "crosses a mountpoint",
            ),
            (
                "file-bind-statx-with-openat2-nosys",
                MountFault {
                    statx_bind_name: Some("e0".into()),
                    openat2_nosys: true,
                    ..Default::default()
                },
                "different mount",
            ),
            (
                "file-bind-openat2-exdev-without-statx",
                MountFault {
                    openat2_bind_name: Some("e0".into()),
                    statx_no_mnt_id: true,
                    ..Default::default()
                },
                "crosses a mountpoint",
            ),
            (
                "neither-openat2-nor-statx-fails-closed",
                MountFault {
                    statx_no_mnt_id: true,
                    openat2_nosys: true,
                    ..Default::default()
                },
                "neither openat2",
            ),
        ];

        for (label, fault, expect_substr) in cases {
            let t = tempfile::tempdir().unwrap();
            let cache = t.path().join("src/hub");
            let mh = t.path().join("mnt/hub");
            std::fs::create_dir_all(&mh).unwrap();
            let (_, exp) = make_unit_repo(&cache, 1);

            let _guard = MountFaultGuard::install(fault.clone());

            let scan_err = check_source_tree_single_dev(&cache, &empty)
                .expect_err(&format!("{label}: scan must refuse"))
                .to_string();
            assert!(
                scan_err.contains(expect_substr),
                "{label}: scan error={scan_err}"
            );

            let audit_errs = audit_tree(&cache, &exp, true, &mh, &empty)
                .err()
                .unwrap_or_else(|| panic!("{label}: audit_tree must refuse"));
            assert!(
                audit_errs.iter().any(|e| e.contains(expect_substr)),
                "{label}: audit errors={audit_errs:?}"
            );

            let mut res = SwapResult::default();
            let ok = swap_one_using(
                &cache,
                &mh,
                &mh,
                None,
                1,
                true,
                &exp,
                &empty,
                None,
                &mut res,
                rename_exchange,
            );
            assert!(!ok, "{label}: swap_one_using must refuse");
            assert!(
                res.error
                    .as_ref()
                    .is_some_and(|e| e.to_string().contains(expect_substr))
                    || res
                        .kept_asides
                        .iter()
                        .any(|(_, why)| why.contains(expect_substr)),
                "{label}: expected refusal containing '{expect_substr}', got {res:?}"
            );
            // Source directory and payload must remain completely untouched!
            assert!(cache.symlink_metadata().unwrap().is_dir());
            assert_eq!(
                std::fs::read(cache.join("models--org--a/blobs/e0")).unwrap(),
                b"payload-0"
            );
        }
    }

    #[test]
    fn store_object_nlink_guard_refuses_single_link_alias_and_allows_independent_hardlink() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("src.bin");
        let obj = t.path().join("obj.bin");
        let copy = t.path().join("copy.bin");
        std::fs::write(&src, b"weights").unwrap();
        std::fs::write(&copy, b"weights").unwrap();
        let src_fp = EntryFp::of_metadata(&std::fs::metadata(&src).unwrap());

        // Missing store object -> refused.
        assert!(check_store_object_link(&obj, 7, &src, &src_fp).is_err());
        // Source IS the store object with nlink == 1 -> refused!
        let err = check_store_object_link(&src, 7, &src, &src_fp)
            .unwrap_err()
            .to_string();
        assert!(err.contains("nlink"), "{err}");
        // Separate copy (distinct inode, matching size) -> OK.
        check_store_object_link(&copy, 7, &src, &src_fp).unwrap();
        // Wrong size -> refused.
        assert!(check_store_object_link(&copy, 8, &src, &src_fp).is_err());
        // Hard-linked store object (`nlink == 2`, distinct path) -> OK.
        std::fs::hard_link(&src, &obj).unwrap();
        let linked_fp = EntryFp::of_metadata(&std::fs::metadata(&src).unwrap());
        assert_eq!(linked_fp.nlink, 2);
        check_store_object_link(&obj, 7, &src, &linked_fp).unwrap();
        // Even with `nlink == 2`, identical path (`obj == src`) -> refused!
        assert!(check_store_object_link(&src, 7, &src, &linked_fp).is_err());
    }

    #[test]
    fn r3_after_audit_preserves_link_to_file_lock_to_data_rewrite_and_replace() {
        for how in ["link->file", "lock->data", "rewrite", "replace"] {
            let t = tempfile::tempdir().unwrap();
            let cache = t.path().join("hub");
            let (_, exp) = make_unit_repo(&cache, 1);
            std::fs::create_dir_all(cache.join(".locks")).unwrap();
            std::fs::write(cache.join(".locks/a.lock"), b"").unwrap();
            let aside = t.path().join("aside");
            std::fs::rename(&cache, &aside).unwrap();
            let empty = HashSet::new();
            let audited =
                audit_tree(&aside, &exp, true, Path::new("/nonexistent-r3"), &empty).unwrap();

            let target_rel = match how {
                "link->file" => "models--org--a/snapshots/c1/f0",
                "lock->data" => ".locks/a.lock",
                _ => "models--org--a/blobs/e0",
            };
            let f = aside.join(target_rel);
            std::thread::sleep(std::time::Duration::from_millis(20));
            match how {
                "rewrite" => std::fs::write(&f, b"only copy!").unwrap(),
                _ => {
                    std::fs::write(t.path().join("new"), b"only copy!").unwrap();
                    std::fs::rename(t.path().join("new"), &f).unwrap();
                }
            }

            let mut res = SwapResult::default();
            remove_audited_tree(&aside, &audited, &mut res);
            assert!(
                f.symlink_metadata().is_ok(),
                "after-audit case {how}: modified/replaced entry must NOT be deleted"
            );
            assert_eq!(
                std::fs::read(&f).unwrap(),
                b"only copy!",
                "after-audit case {how}: contents must survive intact"
            );
            assert!(
                !res.kept_asides.is_empty(),
                "after-audit case {how}: kept_asides must report preserved tree: {res:?}"
            );
        }
    }

    #[test]
    fn housekeeping_accepts_hf_patterns_and_rejects_user_data() {
        let empty = HashSet::new();
        {
            let t = tempfile::tempdir().unwrap();
            let cache = t.path().join("hub");
            let (repo_dir, mut exp) = make_unit_repo(&cache, 1);
            std::fs::write(cache.join("CACHEDIR.TAG"), CACHEDIR_TAG_SIG).unwrap();
            std::fs::create_dir_all(cache.join(".locks/models--org--a")).unwrap();
            std::fs::write(cache.join(".locks/models--org--a/e0.lock"), b"").unwrap();
            std::fs::create_dir_all(repo_dir.join("trees")).unwrap();
            std::fs::write(repo_dir.join("trees/c1.lock"), b"").unwrap();
            let tree_path = repo_dir.join("trees/c1.json");
            std::fs::write(&tree_path, b"{\"format_version\":1}").unwrap();
            let tmd = std::fs::symlink_metadata(&tree_path).unwrap();
            exp.insert(
                PathBuf::from("models--org--a/trees/c1.json"),
                ExpectedEntry::File {
                    fp: EntryFp::of_metadata(&tmd),
                },
            );
            std::fs::create_dir_all(cache.join("blobs/ab")).unwrap();
            let shared_blob = cache.join("blobs/ab/abcdef");
            std::fs::write(&shared_blob, b"shared-bytes").unwrap();
            let sbmd = std::fs::symlink_metadata(&shared_blob).unwrap();
            exp.insert(
                PathBuf::from("blobs/ab/abcdef"),
                ExpectedEntry::File {
                    fp: EntryFp::of_metadata(&sbmd),
                },
            );
            std::fs::write(
                cache.join("blobs/ab/abcdef.refs"),
                b"models--org--a/blobs/e0\n",
            )
            .unwrap();
            std::fs::create_dir_all(repo_dir.join(".no_exist/c1")).unwrap();
            std::fs::write(repo_dir.join(".no_exist/c1/adapter_config.json"), b"").unwrap();
            std::fs::write(repo_dir.join("blobs/.huggingface-shared-blobs"), b"").unwrap();
            assert!(audit_tree(&cache, &exp, true, Path::new("/mh"), &empty).is_ok());
        }

        // User files and unverified `trees/*.json` / `blobs/xx/*.refs` MUST fail audit.
        for (rel, body) in [
            ("models--org--a/trees/my-notes.txt", b"only copy".as_slice()),
            ("models--org--a/trees/c1.json", b"{\"format_version\":1}"),
            ("models--org--a/trees/not-json.json", b"not json at all"),
            ("models--org--a/trees/c1.lock", b"non-empty"),
            ("blobs/ab/unverified.refs", b"models--org--a/blobs/e0\n"),
            ("models--org--a/.no_exist/c1/secret.bin", b"only copy"),
            (".locks/models--org--a/secret.lock", b"non-empty"),
            (".locks/models--org--a/readme.txt", b""),
            ("CACHEDIR.TAG", b"user notes"),
        ] {
            let t = tempfile::tempdir().unwrap();
            let cache = t.path().join("hub");
            let (_, exp) = make_unit_repo(&cache, 1);
            let p = cache.join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(&p, body).unwrap();
            let errs = audit_tree(&cache, &exp, true, Path::new("/mh"), &empty)
                .err()
                .unwrap_or_else(|| panic!("expected audit failure for {rel}"));
            assert!(
                errs.iter().any(|e| e.contains("not imported")),
                "{rel}: {errs:?}"
            );
        }

        for bad_refs in [
            b"models--org--other/blobs/e0\n".as_slice(),
            b"arbitrary user notes\n",
        ] {
            let t = tempfile::tempdir().unwrap();
            let cache = t.path().join("hub");
            let (_, mut exp) = make_unit_repo(&cache, 1);
            std::fs::create_dir_all(cache.join("blobs/ab")).unwrap();
            let sb = cache.join("blobs/ab/abcdef");
            std::fs::write(&sb, b"shared-bytes").unwrap();
            let sbmd = std::fs::symlink_metadata(&sb).unwrap();
            exp.insert(
                PathBuf::from("blobs/ab/abcdef"),
                ExpectedEntry::File {
                    fp: EntryFp::of_metadata(&sbmd),
                },
            );
            std::fs::write(cache.join("blobs/ab/abcdef.refs"), bad_refs).unwrap();
            let errs = audit_tree(&cache, &exp, true, Path::new("/mh"), &empty)
                .err()
                .expect("bad .refs sidecar must fail audit");
            assert!(errs.iter().any(|e| e.contains("not imported")), "{errs:?}");
        }
    }

    #[test]
    fn assert_canaries_absent_catches_self_ancestor_and_nested_canary() {
        let empty = HashSet::new();
        let cname = ".sparknest-move-canary-1-00112233445566778899aabbccddeeff";
        for place in ["self", "ancestor", "nested"] {
            let t = tempfile::tempdir().unwrap();
            let base = t.path().canonicalize().unwrap();
            let dir = base.join("outer/hub");
            let nested = dir.join("models--org--a/blobs");
            std::fs::create_dir_all(&nested).unwrap();
            let probe = match place {
                "self" => dir.join(cname),
                "ancestor" => base.join("outer").join(cname),
                _ => nested.join(cname),
            };
            symlink("sparknest-canary-tok", &probe).unwrap();
            let dir_v = Arc::new(open_dir_nofollow(&dir, false, &empty).unwrap());
            let err = assert_canaries_absent_from_source(&dir, &dir_v, &[cname], &empty, false)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("canary") && err.contains(cname),
                "place={place}: expected canary error, got: {err}"
            );
        }
    }

    #[test]
    fn stale_canary_symlinks_clean_up_while_active_or_real_entries_are_kept() {
        let empty = HashSet::new();
        let t = tempfile::tempdir().unwrap();
        let cache = t.path().join("hub");
        let (repo_dir, exp) = make_unit_repo(&cache, 1);
        symlink("tok", cache.join(".sparknest-src-canary-1-00")).unwrap();
        symlink(
            "sparknest-canary-abcd",
            repo_dir.join(".sparknest-src-canary-999999-abcdef"),
        )
        .unwrap();
        let audited = audit_tree(&cache, &exp, true, Path::new("/mh"), &empty).unwrap();
        let mut res = SwapResult::default();
        remove_audited_tree(&cache, &audited, &mut res);
        assert!(res.error.is_none(), "{res:?}");
        assert!(res.kept_asides.is_empty(), "{res:?}");
        assert!(!cache.exists(), "tree with stale canaries must be freed");

        let t2 = tempfile::tempdir().unwrap();
        let cache2 = t2.path().join("hub");
        let (_, exp2) = make_unit_repo(&cache2, 1);
        std::fs::write(cache2.join(".sparknest-src-canary-1-00"), b"user data").unwrap();
        assert!(audit_tree(&cache2, &exp2, true, Path::new("/mh"), &empty).is_err());

        let t3 = tempfile::tempdir().unwrap();
        let cache3 = t3.path().join("hub");
        let (_, exp3) = make_unit_repo(&cache3, 1);
        symlink("models--org--a", cache3.join(".sparknest-src-canary-1-00")).unwrap();
        assert!(audit_tree(&cache3, &exp3, true, Path::new("/mh"), &empty).is_err());

        let t4 = tempfile::tempdir().unwrap();
        let cache4 = t4.path().join("hub");
        let (_, exp4) = make_unit_repo(&cache4, 1);
        let active_name = ".sparknest-src-canary-42-deadbeef";
        symlink("tok", cache4.join(active_name)).unwrap();
        ACTIVE_CANARIES.lock().insert(active_name.to_string());
        let audit_res = audit_tree(&cache4, &exp4, true, Path::new("/mh"), &empty);
        ACTIVE_CANARIES.lock().remove(active_name);
        assert!(audit_res.is_err());
    }

    #[test]
    fn active_move_guard_rejects_overlapping_moves_and_releases_on_drop() {
        let t = tempfile::tempdir().unwrap();
        let hub = t.path().join("hub");
        let repo_a = hub.join("models--org--a");
        let repo_b = hub.join("models--org--b");
        std::fs::create_dir_all(&repo_a).unwrap();
        std::fs::create_dir_all(&repo_b).unwrap();

        let g1 = ActiveMoveGuard::acquire_all(&[hub.as_path(), repo_a.as_path()]).unwrap();
        assert!(matches!(
            ActiveMoveGuard::acquire(&hub),
            Err(NestError::Busy(_))
        ));
        assert!(matches!(
            ActiveMoveGuard::acquire(&repo_a),
            Err(NestError::Busy(_))
        ));
        let g2 = ActiveMoveGuard::acquire(&repo_b).unwrap();
        drop(g1);
        drop(g2);
        let _g3 = ActiveMoveGuard::acquire_all(&[hub.as_path(), repo_a.as_path()]).unwrap();
    }

    #[test]
    fn r2_becomes_link_swaps_back_and_preserves_data() {
        let t = tempfile::tempdir().unwrap();
        let home = t.path().join("home");
        let cache = home.join("hub");
        let (_, exp) = make_unit_repo(&cache, 2);
        let mh = t.path().join("mnt/hub");
        std::fs::create_dir_all(&mh).unwrap();
        let moved = t.path().join("bigdisk");
        let empty = HashSet::new();
        let mut res = SwapResult::default();

        let ok = swap_one_using(
            &cache,
            &mh,
            &mh,
            None,
            7,
            true,
            &exp,
            &empty,
            None,
            &mut res,
            |a, b| {
                std::fs::rename(&cache, &moved).unwrap();
                symlink(&moved, &cache).unwrap();
                rename_exchange(a, b)
            },
        );
        assert!(!ok, "swap must fail when source turned into a symlink");
        assert!(res.error.is_some());
        assert_eq!(
            std::fs::read(moved.join("models--org--a/blobs/e0")).unwrap(),
            b"payload-0"
        );
        assert!(cache.symlink_metadata().unwrap().file_type().is_symlink());
        assert_eq!(std::fs::read_link(&cache).unwrap(), moved);
    }

    #[test]
    fn r3_swap_back_fails_names_aside_path_in_error_and_result() {
        let t = tempfile::tempdir().unwrap();
        let home = t.path().join("home");
        let cache = home.join("hub");
        let (_, exp) = make_unit_repo(&cache, 1);
        let mh = t.path().join("mnt/hub");
        std::fs::create_dir_all(&mh).unwrap();
        let empty = HashSet::new();
        let mut res = SwapResult::default();

        let ok = swap_one_using(
            &cache,
            &mh,
            &mh,
            None,
            7,
            true,
            &exp,
            &empty,
            None,
            &mut res,
            |a, b| {
                rename_exchange(a, b)?;
                std::fs::remove_dir(&mh)?;
                std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o555))
            },
        );
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o755)).unwrap();

        let expected_aside = home.join(".hub.sparknest-moved-7");
        assert!(!ok);
        assert_eq!(res.aside_left.as_deref(), Some(expected_aside.as_path()));
        let err = res.error.as_ref().unwrap().to_string();
        assert!(
            err.contains(&expected_aside.display().to_string()),
            "swap-back failure error must name aside path: {err}"
        );
        assert_eq!(
            std::fs::read(expected_aside.join("models--org--a/blobs/e0")).unwrap(),
            b"payload-0"
        );
    }

    #[test]
    fn r2_late_writer_preserves_every_written_file() {
        let t = tempfile::tempdir().unwrap();
        let home = t.path().join("home");
        let cache = home.join("hub");
        let (repo_dir, exp) = make_unit_repo(&cache, 300);
        let mh = t.path().join("mnt/hub");
        std::fs::create_dir_all(&mh).unwrap();
        let dirf = std::fs::File::open(repo_dir.join("snapshots/c1")).unwrap();
        let c2 = cache.clone();
        let writer = std::thread::spawn(move || {
            while !c2.is_symlink() {
                std::hint::spin_loop();
            }
            let mut saved = 0usize;
            for i in 0..500 {
                let path = format!("/proc/self/fd/{}/late-{i}", dirf.as_raw_fd());
                if std::fs::write(path, b"only copy").is_ok() {
                    saved += 1;
                } else {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
            saved
        });

        let empty = HashSet::new();
        let mut res = SwapResult::default();
        let ok = swap_one_using(
            &cache,
            &mh,
            &mh,
            None,
            7,
            true,
            &exp,
            &empty,
            None,
            &mut res,
            rename_exchange,
        );
        assert!(ok);
        let saved = writer.join().unwrap();
        let aside = home.join(".hub.sparknest-moved-7");
        let surviving = std::fs::read_dir(aside.join("models--org--a/snapshots/c1"))
            .map(|r| {
                r.flatten()
                    .filter(|e| e.file_name().to_string_lossy().starts_with("late-"))
                    .count()
            })
            .unwrap_or(0);
        assert_eq!(
            surviving, saved,
            "every file saved by late writer must survive (saved={saved}, surviving={surviving})"
        );
        if saved > 0 {
            assert!(!res.kept_asides.is_empty(), "{res:?}");
        }
    }

    #[test]
    fn hardlinked_blobs_clean_up_while_external_hardlink_survives() {
        let t = tempfile::tempdir().unwrap();
        let cache = t.path().join("hub");
        let d = cache.join("models--org--h");
        std::fs::create_dir_all(d.join("blobs")).unwrap();
        let body = b"shared-hardlink-body";
        std::fs::write(d.join("blobs/e0"), body).unwrap();
        std::fs::hard_link(d.join("blobs/e0"), d.join("blobs/e1")).unwrap();
        let outside = t.path().join("outside.bin");
        std::fs::hard_link(d.join("blobs/e0"), &outside).unwrap();

        let mut exp = ExpectedTree::default();
        exp.repo_names.insert("models--org--h".into());
        for name in ["e0", "e1"] {
            let p = d.join("blobs").join(name);
            let md = std::fs::symlink_metadata(&p).unwrap();
            exp.insert(
                PathBuf::from(format!("models--org--h/blobs/{name}")),
                ExpectedEntry::File {
                    fp: EntryFp::of_metadata(&md),
                },
            );
        }
        let aside = t.path().join("aside");
        std::fs::rename(&cache, &aside).unwrap();
        let empty = HashSet::new();
        let audited = audit_tree(&aside, &exp, true, Path::new("/mh"), &empty).unwrap();
        let mut res = SwapResult::default();
        remove_audited_tree(&aside, &audited, &mut res);
        assert!(res.error.is_none(), "{res:?}");
        assert!(res.kept_asides.is_empty(), "{res:?}");
        assert!(
            !aside.exists(),
            "clean hardlinked aside tree should be fully freed"
        );
        assert_eq!(std::fs::read(&outside).unwrap(), body);
    }

    #[test]
    fn check_distinct_mount_file_refuses_same_inode_and_hardlink() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("src.bin");
        let hard = t.path().join("dst-hard.bin");
        let copy = t.path().join("dst-copy.bin");
        std::fs::write(&src, b"abcdef").unwrap();
        std::fs::hard_link(&src, &hard).unwrap();
        std::fs::write(&copy, b"abcdef").unwrap();
        let fp = EntryFp::of_metadata(&std::fs::metadata(&src).unwrap());

        assert!(check_distinct_mount_file(&src, &fp, 6).is_err());
        assert!(check_distinct_mount_file(&hard, &fp, 6).is_err());
        assert!(check_distinct_mount_file(&copy, &fp, 6).is_ok());
        assert!(check_distinct_mount_file(&copy, &fp, 7).is_err());
    }
}
