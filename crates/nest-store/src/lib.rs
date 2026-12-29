//! A node's live object store.
//!
//! Objects are addressed by identity, never by path (ADR-005):
//!
//! ```text
//! <root>/objects/<xx>/<file_id:016x>.<generation:x>   complete copies and working objects
//! <root>/staging/<file_id:016x>.<generation:x>.<nonce> incomplete transfers, never served
//! ```
//!
//! `xx` is the low byte of the file id, spreading objects over 256
//! directories. Renames and hard links in the namespace never touch this
//! tree. Deleting `(file, generation)` can never remove a different
//! generation that later appears for the same file.
//!
//! This crate performs blocking filesystem I/O; async callers run it on a
//! blocking pool. Consistency with metadata is restored at startup by the
//! node's reconciliation pass (see `nest-data`), which is why most
//! operations need no separate intent journal.

#[cfg(any(test, feature = "test-hooks"))]
pub mod storage_hook;
pub mod uring;

use nest_types::{FileId, Generation};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectKey {
    pub file: FileId,
    pub generation: Generation,
}

impl ObjectKey {
    pub fn new(file: FileId, generation: Generation) -> Self {
        ObjectKey { file, generation }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectInfo {
    pub key: ObjectKey,
    pub size: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capacity {
    pub total: u64,
    pub free: u64,
}

/// Result of [`ObjectStore::isolate_if_shared`] or [`ObjectStore::clone_or_copy_object`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsolateOutcome {
    /// The object was not present on disk.
    Missing,
    /// The object already owned a private inode (`st_nlink <= 1`).
    AlreadyPrivate,
    /// Isolated via an O(1) CoW reflink (`FICLONE`, 0 copied bytes).
    Reflinked,
    /// Isolated via a full data copy on a non-reflink filesystem.
    Copied { bytes: u64 },
}

struct TempPathGuard {
    path: PathBuf,
    armed: bool,
}

impl TempPathGuard {
    fn new(path: PathBuf) -> Self {
        TempPathGuard { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempPathGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn ficlone(src: &File, dst: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: FICLONE takes the source descriptor as its integer argument and
    // reads no memory; both descriptors are open files owned by this frame for
    // the whole call.
    let r = unsafe { libc::ioctl(dst.as_raw_fd(), libc::FICLONE, src.as_raw_fd()) };
    if r != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn is_reflink_unsupported(e: &io::Error) -> bool {
    matches!(
        e.raw_os_error(),
        Some(libc::EOPNOTSUPP | libc::EXDEV | libc::EINVAL)
    )
}

#[derive(Debug)]
pub struct ObjectStore {
    root: PathBuf,
    objects: PathBuf,
    staging: PathBuf,
    /// Bytes data writes must leave free (0 = no limit); see `reserve_room`.
    reserve: std::sync::atomic::AtomicU64,
    /// Last statvfs sample: (when, free bytes minus writes since).
    room: std::sync::Mutex<(std::time::Instant, u64)>,
    /// Serializes the brief final stat+rename of `isolate_if_shared` so
    /// concurrent isolations of the same object never clobber each other.
    isolate_replace: std::sync::Mutex<()>,
    /// Direct writes each transfer keeps in flight (see `Staging::write`).
    window: usize,
    /// Free bytes to report instead of statvfs's (tests on a shared disk,
    /// whose real free space moves under them). 0: statvfs.
    fixed_free: std::sync::atomic::AtomicU64,
    /// Bytes read from this store's objects through sparknest (local reads
    /// a host makes of its own disks; rates from differences).
    read_bytes: std::sync::atomic::AtomicU64,
    /// One of a host's own disks (not an archive): reads from it are local.
    own_disk: bool,
    /// Tests: run between a copy's rename into place and its sync.
    #[cfg(debug_assertions)]
    pub after_rename: Hook,
    /// Tests: run before an object is deleted.
    #[cfg(debug_assertions)]
    pub before_delete: Hook,
    /// Tests: run after an object got another generation's key.
    #[cfg(debug_assertions)]
    pub after_rekey: Hook,
    /// Tests: run after staging a clone/copy and before its atomic rename into
    /// `objects/<xx>/<key>`.
    #[cfg(debug_assertions)]
    pub before_clone_commit: Hook,
}

/// Something a test runs at one point in here; not in a release build.
#[cfg(debug_assertions)]
#[derive(Default)]
pub struct Hook(pub std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

#[cfg(debug_assertions)]
impl std::fmt::Debug for Hook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hook")
    }
}

/// Direct writes a transfer keeps in flight unless a store says otherwise.
const DEFAULT_WINDOW: usize = 8;

fn object_name(k: ObjectKey) -> String {
    format!("{:016x}.{:x}", k.file.0, k.generation.0)
}

fn parse_name(name: &str) -> Option<ObjectKey> {
    let (f, g) = name.split_once('.')?;
    if f.len() != 16 || g.is_empty() || g.contains('.') {
        return None;
    }
    Some(ObjectKey::new(
        FileId(u64::from_str_radix(f, 16).ok()?),
        Generation(u64::from_str_radix(g, 16).ok()?),
    ))
}

impl ObjectStore {
    /// Open (creating directories as needed) the store rooted at `root`.
    /// Incomplete staging files from a previous run are discarded:
    /// interrupted transfers restart from scratch.
    pub fn open(root: &Path) -> io::Result<Self> {
        Self::open_with_staging(root, "staging")
    }

    /// Open for inspection only: nothing is created or cleaned up.
    pub fn open_readonly(root: &Path) -> io::Result<Self> {
        let objects = root.join("objects");
        if !objects.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} has no objects directory", root.display()),
            ));
        }
        Ok(ObjectStore {
            root: root.to_path_buf(),
            objects,
            staging: root.join("staging"),
            reserve: std::sync::atomic::AtomicU64::new(0),
            fixed_free: std::sync::atomic::AtomicU64::new(0),
            read_bytes: std::sync::atomic::AtomicU64::new(0),
            own_disk: false,
            room: std::sync::Mutex::new((std::time::Instant::now(), 0)),
            isolate_replace: std::sync::Mutex::new(()),
            window: DEFAULT_WINDOW,
            #[cfg(debug_assertions)]
            after_rename: Hook::default(),
            #[cfg(debug_assertions)]
            before_delete: Hook::default(),
            #[cfg(debug_assertions)]
            after_rekey: Hook::default(),
            #[cfg(debug_assertions)]
            before_clone_commit: Hook::default(),
        })
    }

    /// Open with a named staging directory (archive stores shared by several
    /// gateways give each gateway its own, so none discards another's
    /// in-flight transfers).
    pub fn open_with_staging(root: &Path, staging_dir: &str) -> io::Result<Self> {
        let objects = root.join("objects");
        let staging = root.join(staging_dir);
        fs::create_dir_all(&objects)?;
        fs::create_dir_all(&staging)?;
        for i in 0..=255u8 {
            fs::create_dir_all(objects.join(format!("{i:02x}")))?;
        }
        for e in fs::read_dir(&staging)? {
            let p = e?.path();
            tracing::debug!(path = %p.display(), "discarding incomplete staging file");
            let _ = fs::remove_file(p);
        }
        Ok(ObjectStore {
            root: root.to_path_buf(),
            objects,
            staging,
            reserve: std::sync::atomic::AtomicU64::new(0),
            fixed_free: std::sync::atomic::AtomicU64::new(0),
            read_bytes: std::sync::atomic::AtomicU64::new(0),
            own_disk: false,
            room: std::sync::Mutex::new((std::time::Instant::now(), 0)),
            isolate_replace: std::sync::Mutex::new(()),
            window: DEFAULT_WINDOW,
            #[cfg(debug_assertions)]
            after_rename: Hook::default(),
            #[cfg(debug_assertions)]
            before_delete: Hook::default(),
            #[cfg(debug_assertions)]
            after_rekey: Hook::default(),
            #[cfg(debug_assertions)]
            before_clone_commit: Hook::default(),
        })
    }

    /// Mark this store as one of its host's own disks (ADR-073).
    pub fn own_disk(mut self) -> Self {
        self.own_disk = true;
        self
    }

    /// Whether this is one of its host's own disks.
    pub fn is_own_disk(&self) -> bool {
        self.own_disk
    }

    /// Count `n` bytes read from this store.
    pub fn count_read(&self, n: u64) {
        self.read_bytes
            .fetch_add(n, std::sync::atomic::Ordering::Relaxed);
    }

    /// Bytes read from this store so far.
    pub fn read_bytes(&self) -> u64 {
        self.read_bytes.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn path(&self, k: ObjectKey) -> PathBuf {
        self.objects
            .join(format!("{:02x}", k.file.0 & 0xff))
            .join(object_name(k))
    }

    pub fn exists(&self, k: ObjectKey) -> bool {
        self.path(k).exists()
    }

    pub fn size(&self, k: ObjectKey) -> io::Result<u64> {
        Ok(fs::metadata(self.path(k))?.len())
    }

    /// Hard-link count (`st_nlink`) of an object without following symlinks.
    pub fn nlink(&self, k: ObjectKey) -> io::Result<u64> {
        use std::os::unix::fs::MetadataExt;
        Ok(fs::symlink_metadata(self.path(k))?.nlink())
    }

    /// If `k` shares its inode with any other link (`st_nlink > 1`, for
    /// example a sealed no-copy hard-linked import per ADR-096), atomically
    /// replace the store entry with a private inode holding identical bytes:
    /// O(1) CoW reflink (`FICLONE`) on reflink-capable filesystems (btrfs/XFS),
    /// or a free-space-checked full copy on non-reflink filesystems
    /// (ext4/tmpfs). Syncs the new private inode and shard directory before
    /// returning so subsequent writes can never mutate a hard-linked twin or
    /// external source.
    pub fn isolate_if_shared(&self, k: ObjectKey) -> io::Result<IsolateOutcome> {
        use std::io::{Read, Write};
        use std::os::unix::fs::MetadataExt;

        let path = self.path(k);
        match fs::symlink_metadata(&path) {
            Ok(md) if md.nlink() <= 1 => return Ok(IsolateOutcome::AlreadyPrivate),
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(IsolateOutcome::Missing),
            Err(e) => return Err(e),
        }

        for _ in 0..4 {
            let mut src = match File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return Ok(IsolateOutcome::Missing);
                }
                Err(e) => return Err(e),
            };
            let src_md = src.metadata()?;
            if src_md.nlink() <= 1 {
                return Ok(IsolateOutcome::AlreadyPrivate);
            }
            let size = src_md.len();
            let mtime = src_md.modified().ok();
            let orig_id = (src_md.dev(), src_md.ino());

            let tmp_path = self.staging.join(format!(
                "{}.iso.{:016x}",
                object_name(k),
                rand::random::<u64>()
            ));
            let mut guard = TempPathGuard::new(tmp_path.clone());
            let mut tmp = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp_path)?;

            let outcome = match ficlone(&src, &tmp) {
                Ok(()) => IsolateOutcome::Reflinked,
                Err(e) if is_reflink_unsupported(&e) => {
                    // Check free space BEFORE allocating or copying bytes on a
                    // non-reflink store so ENOSPC leaves the sealed entry intact.
                    let cap = self.capacity()?;
                    if cap.free < size.saturating_add(self.reserve()) {
                        return Err(io::Error::from_raw_os_error(libc::ENOSPC));
                    }
                    self.reserve_room(size)?;
                    let mut buf = vec![0u8; 1 << 20];
                    let mut copied = 0u64;
                    loop {
                        let n = src.read(&mut buf)?;
                        if n == 0 {
                            break;
                        }
                        tmp.write_all(&buf[..n])?;
                        copied = copied.saturating_add(n as u64);
                    }
                    if copied != size {
                        return Err(io::Error::other(format!(
                            "object size changed during isolation (expected {size}, copied {copied})"
                        )));
                    }
                    IsolateOutcome::Copied { bytes: copied }
                }
                Err(e) => return Err(e),
            };

            if let Some(mt) = mtime {
                let _ = tmp.set_times(fs::FileTimes::new().set_modified(mt));
            }
            tmp.sync_all()?;
            drop(tmp);
            drop(src);

            let replaced = {
                let _lock = self
                    .isolate_replace
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                match fs::symlink_metadata(&path) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        return Ok(IsolateOutcome::Missing);
                    }
                    Err(e) => return Err(e),
                    Ok(cur) if cur.nlink() <= 1 => return Ok(IsolateOutcome::AlreadyPrivate),
                    Ok(cur) if (cur.dev(), cur.ino()) != orig_id => false,
                    Ok(_) => {
                        fs::rename(&tmp_path, &path)?;
                        guard.disarm();
                        true
                    }
                }
            };
            if replaced {
                #[cfg(any(test, feature = "test-hooks"))]
                {
                    match outcome {
                        IsolateOutcome::Reflinked => {
                            storage_hook::on_isolate_reflink(&self.root, k)
                        }
                        IsolateOutcome::Copied { bytes } => {
                            storage_hook::on_isolate_copy(&self.root, k, bytes)
                        }
                        IsolateOutcome::Missing | IsolateOutcome::AlreadyPrivate => {}
                    }
                    storage_hook::on_sync_object(&self.root, k);
                }
                self.sync_object_dir(k)?;
                return Ok(outcome);
            }
        }
        Err(io::Error::other(
            "object kept changing concurrently during isolation",
        ))
    }

    /// Create a brand-new private object `to` with the exact bytes of `from`
    /// via a free-space-checked staged copy on non-reflink filesystems,
    /// leaving `from` completely untouched on disk. Syncs the staged file's
    /// data (`sync_data`) before atomically renaming from `staging/` into
    /// `objects/` so filesystems like ext4 never keep the rename while losing
    /// file data on crash, without fsyncing `to`'s full metadata or its shard
    /// dir (callers must sync `to` and its shard dir before deleting `from` or
    /// finalizing `to` as stable). Fails with `EEXIST` if `to` already exists.
    pub fn copy_object_no_sync(&self, from: ObjectKey, to: ObjectKey) -> io::Result<u64> {
        use std::io::{Read, Write};
        let path = self.path(to);
        if path.exists() {
            return Err(io::Error::from_raw_os_error(libc::EEXIST));
        }
        let mut src = self.open_read(from)?;
        let md = src.metadata()?;
        let size = md.len();
        let mtime = md.modified().ok();
        let cap = self.capacity()?;
        if cap.free < size.saturating_add(self.reserve()) {
            return Err(io::Error::from_raw_os_error(libc::ENOSPC));
        }
        self.reserve_room(size)?;
        let tmp_path = self.staging.join(format!(
            "{}.clone.{:016x}",
            object_name(to),
            rand::random::<u64>()
        ));
        let mut guard = TempPathGuard::new(tmp_path.clone());
        let mut tmp = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp_path)?;
        let mut buf = vec![0u8; 1 << 20];
        let mut off = 0u64;
        loop {
            let n = src.read(&mut buf)?;
            if n == 0 {
                break;
            }
            tmp.write_all(&buf[..n])?;
            off = off.saturating_add(n as u64);
        }
        if off != size {
            return Err(io::Error::other(format!(
                "object size changed during clone copy (expected {size}, copied {off})"
            )));
        }
        if let Some(mt) = mtime {
            let _ = tmp.set_times(fs::FileTimes::new().set_modified(mt));
        }
        tmp.sync_data()?;
        #[cfg(any(test, feature = "test-hooks"))]
        storage_hook::on_sync_object_data(&self.root, to);
        drop(tmp);
        #[cfg(debug_assertions)]
        {
            let hook = self.before_clone_commit.0.lock().unwrap().take();
            if let Some(f) = hook {
                f();
            }
        }
        rename_noreplace(&tmp_path, &path)?;
        guard.disarm();
        Ok(off)
    }

    /// Size and modification time of an object.
    pub fn stat(&self, k: ObjectKey) -> io::Result<(u64, nest_types::Timestamp)> {
        let md = fs::metadata(self.path(k))?;
        Ok((
            md.len(),
            nest_types::Timestamp::from_system_time(md.modified()?),
        ))
    }

    /// Create a new, empty object. Fails if it already exists.
    pub fn create(&self, k: ObjectKey) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(self.path(k))
    }

    pub fn open_read(&self, k: ObjectKey) -> io::Result<File> {
        File::open(self.path(k))
    }

    /// The object opened for reading with `O_DIRECT` (bulk reads that must
    /// not fill the page cache: push loads, ADR-063). Errors where the
    /// filesystem refuses direct I/O; read it with `open_read` then.
    pub fn open_read_direct(&self, k: ObjectKey) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECT)
            .open(self.path(k))
    }

    pub fn open_write(&self, k: ObjectKey) -> io::Result<File> {
        OpenOptions::new().read(true).write(true).open(self.path(k))
    }

    /// Re-key an object for a new generation (ownership conversion: the
    /// owner's copy of `from` becomes the working object of `to`). Fails if
    /// the destination exists.
    pub fn rekey(&self, from: ObjectKey, to: ObjectKey) -> io::Result<()> {
        debug_assert_eq!(from.file, to.file);
        rename_noreplace(&self.path(from), &self.path(to))?;
        #[cfg(debug_assertions)]
        {
            let hook = self.after_rekey.0.lock().unwrap().take();
            if let Some(f) = hook {
                f();
            }
        }
        Ok(())
    }

    /// Move an orphan into lost+found without overwriting another object.
    /// Persist the new name before the old name's removal. The recovery
    /// marker can be on a different filesystem and cannot flush either.
    pub fn move_object(&self, from: ObjectKey, to: ObjectKey) -> io::Result<()> {
        let from = self.path(from);
        let to = self.path(to);
        if let Some(d) = to.parent() {
            fs::create_dir_all(d)?;
        }
        rename_noreplace(&from, &to)?;
        sync_dir(&to)?;
        if from.parent() != to.parent() {
            sync_dir(&from)?;
        }
        Ok(())
    }

    /// Remove an object. Missing objects are not an error: deletion is
    /// idempotent. Readers holding descriptors keep reading until they close.
    pub fn delete(&self, k: ObjectKey) -> io::Result<bool> {
        #[cfg(debug_assertions)]
        {
            let hook = self.before_delete.0.lock().unwrap().take();
            if let Some(f) = hook {
                f();
            }
        }
        match fs::remove_file(self.path(k)) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Direct writes each transfer into this store keeps in flight: a
    /// small number for a disk or share behind a slow link (a transfer
    /// never runs further ahead of the device than this), more for NVMe.
    pub fn window(mut self, writes: usize) -> Self {
        self.window = writes.max(1);
        self
    }

    /// Start an incoming whole-file transfer.
    pub fn begin_staging(&self, k: ObjectKey) -> io::Result<Staging> {
        let path = self
            .staging
            .join(format!("{}.{:016x}", object_name(k), rand::random::<u64>()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        Ok(Staging {
            key: k,
            path,
            file: Some(file),
            direct: std::sync::OnceLock::new(),
            window: self.window,
            pending: std::sync::Mutex::new(std::collections::VecDeque::new()),
            shared: std::sync::OnceLock::new(),
        })
    }

    /// Persist a linked or existing object's data and inode metadata (`fsync`).
    pub fn sync_object(&self, k: ObjectKey) -> io::Result<()> {
        File::open(self.path(k))?.sync_all()?;
        #[cfg(any(test, feature = "test-hooks"))]
        storage_hook::on_sync_object(&self.root, k);
        Ok(())
    }

    /// Persist directory entries in `<root>/objects/<shard:02x>` (`fsync` on
    /// that single shard directory; never `syncfs`).
    pub fn sync_shard_dir(&self, shard: u8) -> io::Result<()> {
        let dir = self.objects.join(format!("{shard:02x}"));
        File::open(&dir)?.sync_all()?;
        #[cfg(any(test, feature = "test-hooks"))]
        storage_hook::on_sync_dir(&self.root, shard);
        Ok(())
    }

    /// Persist directory entries in the shard directory holding `k`.
    pub fn sync_object_dir(&self, k: ObjectKey) -> io::Result<()> {
        self.sync_shard_dir((k.file.0 & 0xff) as u8)
    }

    /// Persist both object `k` (data + inode metadata) and its parent shard
    /// directory.
    pub fn sync_object_and_dir(&self, k: ObjectKey) -> io::Result<()> {
        self.sync_object(k)?;
        self.sync_object_dir(k)
    }

    /// Move a completely written staging file into place. The data is made
    /// durable first; after this returns the object survives a crash.
    pub fn commit_staging(&self, mut s: Staging) -> io::Result<ObjectKey> {
        // Every direct write lands before the sync that makes it durable.
        s.flushed_blocking()?;
        s.file
            .as_ref()
            .expect("staging file present until commit")
            .sync_all()?;
        #[cfg(any(test, feature = "test-hooks"))]
        storage_hook::on_sync_object(&self.root, s.key);
        // Dropping `s` removes the staging file if the rename fails (the
        // object already exists): nothing is left behind in staging.
        rename_noreplace(&s.path, &self.path(s.key))?;
        #[cfg(any(test, feature = "test-hooks"))]
        storage_hook::on_commit_staging(&self.root, s.key);
        drop(s.file.take());
        #[cfg(debug_assertions)]
        {
            let hook = self.after_rename.0.lock().unwrap().take();
            if let Some(f) = hook {
                f();
            }
        }
        self.sync_object_dir(s.key)?;
        Ok(s.key)
    }

    /// Adopt an existing file on the same filesystem as this store by
    /// renaming it into place: no data is copied. Fails with EXDEV if it
    /// lives on another filesystem, and with EEXIST if the object exists.
    pub fn adopt(&self, src: &Path, k: ObjectKey) -> io::Result<u64> {
        let md = fs::symlink_metadata(src)?;
        if !md.file_type().is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "not a regular file",
            ));
        }
        rename_noreplace(src, &self.path(k))?;
        self.sync_object_and_dir(k)?;
        Ok(md.len())
    }

    /// Adopt an existing file by hard-linking it into place: no data moves
    /// and the source stays until the caller removes it (import commits the
    /// metadata in between, so a crash never loses the source). Another
    /// btrfs subvolume on the same disk refuses hard links but shares
    /// extents, so it is cloned instead, moving no data either. Fails with
    /// EXDEV across filesystems and EEXIST if the object exists.
    /// Both the linked/cloned file and its object directory are fsynced before
    /// returning.
    pub fn link_from(&self, src: &Path, k: ObjectKey) -> io::Result<u64> {
        match self.hard_link_from(src, k) {
            Err(e) if e.raw_os_error() == Some(libc::EXDEV) => {
                self.reflink_from(src, k).map_err(|_| e)
            }
            r => r,
        }
    }

    /// `link_from` with a hard link only (no clone). Syncs both the linked
    /// file and its parent object directory before returning.
    pub fn hard_link_from(&self, src: &Path, k: ObjectKey) -> io::Result<u64> {
        let len = self.hard_link_from_no_dir_sync(src, k)?;
        if let Err(e) = self.sync_object_dir(k) {
            let _ = fs::remove_file(self.path(k));
            return Err(e);
        }
        Ok(len)
    }

    /// Hard-link `src` into place as `k` without fsyncing the linked file or
    /// its parent shard directory. Batch callers MUST invoke `sync_object(k)`
    /// and `sync_shard_dir(shard)` before publishing metadata or removing `src`.
    pub fn hard_link_from_no_sync(&self, src: &Path, k: ObjectKey) -> io::Result<u64> {
        let md = regular(src)?;
        let dst = self.path(k);
        fs::hard_link(src, &dst)?;
        #[cfg(any(test, feature = "test-hooks"))]
        storage_hook::on_hard_link(&self.root, k);
        Ok(md.len())
    }

    /// Hard-link `src` into place as `k` and fsync the linked file, deferring
    /// the parent shard directory fsync (`sync_shard_dir`) so batch callers
    /// can fsync each touched shard directory once per batch.
    pub fn hard_link_from_no_dir_sync(&self, src: &Path, k: ObjectKey) -> io::Result<u64> {
        let len = self.hard_link_from_no_sync(src, k)?;
        if let Err(e) = self.sync_object(k) {
            let _ = fs::remove_file(self.path(k));
            return Err(e);
        }
        Ok(len)
    }

    /// `link_from` anchored to an open directory descriptor (`dirfd`, never
    /// following symlinks) and verifying `(st_dev, st_ino)` when provided.
    /// Syncs both the linked/cloned file and its parent object directory.
    pub fn link_from_at(
        &self,
        dirfd: std::os::fd::RawFd,
        name: &std::ffi::CStr,
        expect_dev_ino: Option<(u64, u64)>,
        k: ObjectKey,
    ) -> io::Result<u64> {
        match self.hard_link_from_at(dirfd, name, expect_dev_ino, k) {
            Err(e) if e.raw_os_error() == Some(libc::EXDEV) => self
                .reflink_from_at(dirfd, name, expect_dev_ino, k)
                .map_err(|_| e),
            r => r,
        }
    }

    /// `hard_link_from` anchored to an open directory descriptor (`dirfd`,
    /// never following symlinks) and verifying `(st_dev, st_ino)` when provided.
    /// Syncs both the linked file and its parent object directory.
    pub fn hard_link_from_at(
        &self,
        dirfd: std::os::fd::RawFd,
        name: &std::ffi::CStr,
        expect_dev_ino: Option<(u64, u64)>,
        k: ObjectKey,
    ) -> io::Result<u64> {
        let len = self.hard_link_from_at_no_dir_sync(dirfd, name, expect_dev_ino, k)?;
        if let Err(e) = self.sync_object_dir(k) {
            let _ = fs::remove_file(self.path(k));
            return Err(e);
        }
        Ok(len)
    }

    /// Fd-anchored hard link without fsyncing the object or its parent shard
    /// directory. Batch callers MUST invoke `sync_object(k)` and
    /// `sync_shard_dir(shard)` before publishing metadata or removing the source.
    pub fn hard_link_from_at_no_sync(
        &self,
        dirfd: std::os::fd::RawFd,
        name: &std::ffi::CStr,
        expect_dev_ino: Option<(u64, u64)>,
        k: ObjectKey,
    ) -> io::Result<u64> {
        use std::os::unix::ffi::OsStrExt;
        let st = regular_at(dirfd, name, expect_dev_ino)?;
        let dst = self.path(k);
        let dst_c = std::ffi::CString::new(dst.as_os_str().as_bytes()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "NUL byte in destination path")
        })?;
        // SAFETY: `dirfd` is a valid open directory descriptor, `name` and
        // `dst_c` are valid NUL-terminated C strings, and flags=0 never
        // follows symlinks on `name`.
        let rc = unsafe { libc::linkat(dirfd, name.as_ptr(), libc::AT_FDCWD, dst_c.as_ptr(), 0) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        // Post-link verification: confirm the newly linked object holds the
        // exact regular-file `(st_dev, st_ino)` verified before `linkat`
        // (catches concurrent same-directory name swaps between check and link).
        {
            use std::os::unix::fs::MetadataExt;
            let got = fs::symlink_metadata(&dst)?;
            #[allow(clippy::unnecessary_cast)]
            let want = (st.st_dev as u64, st.st_ino as u64);
            if !got.file_type().is_file() || (got.dev(), got.ino()) != want {
                let _ = fs::remove_file(&dst);
                return Err(io::Error::other(
                    "source file changed between check and link",
                ));
            }
        }
        #[cfg(any(test, feature = "test-hooks"))]
        storage_hook::on_hard_link(&self.root, k);
        Ok(st.st_size as u64)
    }

    /// Fd-anchored hard link + linked-file fsync, deferring the parent shard
    /// directory fsync (`sync_shard_dir`) to the batch caller.
    pub fn hard_link_from_at_no_dir_sync(
        &self,
        dirfd: std::os::fd::RawFd,
        name: &std::ffi::CStr,
        expect_dev_ino: Option<(u64, u64)>,
        k: ObjectKey,
    ) -> io::Result<u64> {
        let len = self.hard_link_from_at_no_sync(dirfd, name, expect_dev_ino, k)?;
        if let Err(e) = self.sync_object(k) {
            let _ = fs::remove_file(self.path(k));
            return Err(e);
        }
        Ok(len)
    }

    /// `reflink_from` anchored to an open directory descriptor (`dirfd`,
    /// opened with `O_NOFOLLOW`) and verifying `(st_dev, st_ino)` when provided.
    /// Syncs both the cloned file and its parent object directory.
    pub fn reflink_from_at(
        &self,
        dirfd: std::os::fd::RawFd,
        name: &std::ffi::CStr,
        expect_dev_ino: Option<(u64, u64)>,
        k: ObjectKey,
    ) -> io::Result<u64> {
        let len = self.reflink_from_at_no_dir_sync(dirfd, name, expect_dev_ino, k)?;
        if let Err(e) = self.sync_object_dir(k) {
            let _ = fs::remove_file(self.path(k));
            return Err(e);
        }
        Ok(len)
    }

    /// Fd-anchored reflink without fsyncing the cloned file or its parent shard
    /// directory. Clones into a staging file first and atomically renames into
    /// place so a kill mid-`FICLONE` never leaves a truncated object at `k`.
    /// Batch callers MUST invoke `sync_object(k)` and `sync_shard_dir(shard)`
    /// before publishing metadata or removing the source.
    pub fn reflink_from_at_no_sync(
        &self,
        dirfd: std::os::fd::RawFd,
        name: &std::ffi::CStr,
        expect_dev_ino: Option<(u64, u64)>,
        k: ObjectKey,
    ) -> io::Result<u64> {
        use std::os::fd::{FromRawFd, OwnedFd};
        // SAFETY: `dirfd` is a valid open directory descriptor and `name` is
        // a valid NUL-terminated C string.
        let fd = unsafe {
            libc::openat(
                dirfd,
                name.as_ptr(),
                libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd >= 0` is a freshly opened descriptor owned exclusively here.
        let from = File::from(unsafe { OwnedFd::from_raw_fd(fd) });
        let st = fstat_regular(&from, expect_dev_ino)?;
        let path = self.path(k);
        if path.exists() {
            return Err(io::Error::from_raw_os_error(libc::EEXIST));
        }
        let tmp_path = self.staging.join(format!(
            "{}.clone.{:016x}",
            object_name(k),
            rand::random::<u64>()
        ));
        let mut guard = TempPathGuard::new(tmp_path.clone());
        let to = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp_path)?;
        ficlone(&from, &to)?;
        drop(to);
        #[cfg(debug_assertions)]
        {
            let hook = self.before_clone_commit.0.lock().unwrap().take();
            if let Some(f) = hook {
                f();
            }
        }
        rename_noreplace(&tmp_path, &path)?;
        guard.disarm();
        #[cfg(any(test, feature = "test-hooks"))]
        storage_hook::on_reflink(&self.root, k);
        Ok(st.st_size as u64)
    }

    /// Fd-anchored reflink + cloned-file fsync, deferring the parent shard
    /// directory fsync (`sync_shard_dir`) to the batch caller.
    pub fn reflink_from_at_no_dir_sync(
        &self,
        dirfd: std::os::fd::RawFd,
        name: &std::ffi::CStr,
        expect_dev_ino: Option<(u64, u64)>,
        k: ObjectKey,
    ) -> io::Result<u64> {
        let len = self.reflink_from_at_no_sync(dirfd, name, expect_dev_ino, k)?;
        if let Err(e) = self.sync_object(k) {
            let _ = fs::remove_file(self.path(k));
            return Err(e);
        }
        Ok(len)
    }

    /// `src` cloned into place as `k` (FICLONE): a new inode sharing the
    /// source's extents, no data copied. Fails where the filesystems differ
    /// or do not clone (EXDEV, EOPNOTSUPP); nothing is left behind then.
    /// Syncs both the cloned file and its parent object directory.
    pub fn reflink_from(&self, src: &Path, k: ObjectKey) -> io::Result<u64> {
        let len = self.reflink_from_no_dir_sync(src, k)?;
        if let Err(e) = self.sync_object_dir(k) {
            let _ = fs::remove_file(self.path(k));
            return Err(e);
        }
        Ok(len)
    }

    /// Reflink without fsyncing the cloned file or its parent shard directory.
    /// Clones into a staging file first and atomically renames into place so a
    /// kill mid-`FICLONE` never leaves a truncated object at `k`. Batch callers
    /// MUST invoke `sync_object(k)` and `sync_shard_dir(shard)` before
    /// publishing metadata or removing `src`.
    pub fn reflink_from_no_sync(&self, src: &Path, k: ObjectKey) -> io::Result<u64> {
        let md = regular(src)?;
        let from = File::open(src)?;
        let path = self.path(k);
        if path.exists() {
            return Err(io::Error::from_raw_os_error(libc::EEXIST));
        }
        let tmp_path = self.staging.join(format!(
            "{}.clone.{:016x}",
            object_name(k),
            rand::random::<u64>()
        ));
        let mut guard = TempPathGuard::new(tmp_path.clone());
        let to = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp_path)?;
        ficlone(&from, &to)?;
        if let Ok(mt) = md.modified() {
            let _ = to.set_times(fs::FileTimes::new().set_modified(mt));
        }
        drop(to);
        #[cfg(debug_assertions)]
        {
            let hook = self.before_clone_commit.0.lock().unwrap().take();
            if let Some(f) = hook {
                f();
            }
        }
        rename_noreplace(&tmp_path, &path)?;
        guard.disarm();
        #[cfg(any(test, feature = "test-hooks"))]
        storage_hook::on_reflink(&self.root, k);
        Ok(md.len())
    }

    /// Reflink + cloned-file fsync, deferring the parent shard directory fsync
    /// (`sync_shard_dir`) to the batch caller.
    pub fn reflink_from_no_dir_sync(&self, src: &Path, k: ObjectKey) -> io::Result<u64> {
        let len = self.reflink_from_no_sync(src, k)?;
        if let Err(e) = self.sync_object(k) {
            let _ = fs::remove_file(self.path(k));
            return Err(e);
        }
        Ok(len)
    }

    /// Every object present, with its size. Unrecognized names are skipped.
    pub fn scan(&self) -> io::Result<Vec<ObjectInfo>> {
        let mut out = Vec::new();
        for i in 0..=255u8 {
            let dir = self.objects.join(format!("{i:02x}"));
            let rd = match fs::read_dir(&dir) {
                Ok(rd) => rd,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            for e in rd {
                let e = e?;
                let name = e.file_name();
                let Some(key) = parse_name(&name.to_string_lossy()) else {
                    tracing::warn!(path = %e.path().display(), "unrecognized file in object store");
                    continue;
                };
                let size = match e.metadata() {
                    Ok(m) => m.len(),
                    // Removed since the directory was read.
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                };
                out.push(ObjectInfo { key, size });
            }
        }
        out.sort_by_key(|o| o.key);
        Ok(out)
    }

    /// Keep `bytes` free on this store's filesystem for everything that is
    /// not object data: the metadata database and Raft log share it, and a
    /// full disk there would stall the cluster's metadata.
    pub fn set_reserve(&self, bytes: u64) {
        self.reserve
            .store(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// The bytes kept free by `set_reserve`.
    pub fn reserve(&self) -> u64 {
        self.reserve.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Account for a data write of `bytes`: `ENOSPC` if it would eat into
    /// the reserve. statvfs is sampled at most every 250 ms; writes in
    /// between are subtracted from the sample (overwrites count too, which
    /// errs on the safe side until the next sample).
    pub fn reserve_room(&self, bytes: u64) -> io::Result<()> {
        let reserve = self.reserve.load(std::sync::atomic::Ordering::Relaxed);
        if reserve == 0 {
            return Ok(());
        }
        let mut g = self.room.lock().unwrap_or_else(|e| e.into_inner());
        let stale = g.0.elapsed() >= std::time::Duration::from_millis(250);
        if stale || g.1 < reserve.saturating_add(bytes) {
            *g = (std::time::Instant::now(), self.capacity()?.free);
        }
        if g.1 < reserve.saturating_add(bytes) {
            return Err(io::Error::from_raw_os_error(libc::ENOSPC));
        }
        g.1 -= bytes;
        Ok(())
    }

    /// Report `free` bytes free from now on instead of the filesystem's
    /// (`None`: the filesystem's again). For tests.
    pub fn set_free(&self, free: Option<u64>) {
        self.fixed_free
            .store(free.unwrap_or(0), std::sync::atomic::Ordering::Relaxed);
        // The next reservation samples afresh.
        *self.room.lock().unwrap_or_else(|e| e.into_inner()) = (
            std::time::Instant::now() - std::time::Duration::from_secs(1),
            0,
        );
    }

    pub fn capacity(&self) -> io::Result<Capacity> {
        let s = nix::sys::statvfs::statvfs(&self.root).map_err(io::Error::from)?;
        let frag = s.fragment_size() as u64;
        let fixed = self.fixed_free.load(std::sync::atomic::Ordering::Relaxed);
        Ok(Capacity {
            total: s.blocks() as u64 * frag,
            free: if fixed > 0 {
                fixed
            } else {
                s.blocks_available() as u64 * frag
            },
        })
    }
}

/// An incomplete transfer. Dropped without commit, it is removed.
pub struct Staging {
    key: ObjectKey,
    path: PathBuf,
    file: Option<File>,
    /// The same file opened for direct I/O (see `uring`), on first use;
    /// `None` inside where the filesystem refuses O_DIRECT.
    direct: std::sync::OnceLock<Option<std::sync::Arc<File>>>,
    window: usize,
    /// Writes in flight (on the ring, or on the blocking pool), oldest
    /// first.
    pending: std::sync::Mutex<std::collections::VecDeque<uring::Done>>,
    /// The buffered file, shared with blocking-pool writes (no O_DIRECT).
    shared: std::sync::OnceLock<std::sync::Arc<File>>,
}

impl Staging {
    pub fn key(&self) -> ObjectKey {
        self.key
    }
    pub fn file(&self) -> &File {
        self.file
            .as_ref()
            .expect("staging file present until commit")
    }

    /// Write at `off` through the page cache (small or occasional writes;
    /// bulk transfers use `write`).
    pub fn write_all_at(&self, buf: &[u8], off: u64) -> io::Result<()> {
        use std::os::unix::fs::FileExt;
        self.file().write_all_at(buf, off)
    }

    fn direct_file(&self) -> Option<&std::sync::Arc<File>> {
        self.direct
            .get_or_init(|| {
                OpenOptions::new()
                    .write(true)
                    .custom_flags(libc::O_DIRECT)
                    .open(&self.path)
                    .ok()
                    .map(std::sync::Arc::new)
            })
            .as_ref()
    }

    /// Queue a direct write of `buf` at `off` (a multiple of `uring::ALIGN`;
    /// the last write of a file may be short: it is padded, and the file
    /// trimmed at commit). Waits for this transfer's oldest write while
    /// `window` are in flight. On a filesystem without direct I/O, or
    /// without io_uring, writes here, through the page cache.
    pub async fn write(&self, buf: uring::AlignedBuf, off: u64) -> io::Result<()> {
        loop {
            let oldest = {
                let mut p = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                if p.len() < self.window {
                    break;
                }
                p.pop_front()
            };
            if let Some(d) = oldest {
                d.await
                    .map_err(|_| io::Error::other("write ring stopped"))??;
            }
        }
        self.submit_async(buf, off)
    }

    /// `write` for a caller on a blocking thread.
    pub fn write_blocking(&self, buf: uring::AlignedBuf, off: u64) -> io::Result<()> {
        loop {
            let oldest = {
                let mut p = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                if p.len() < self.window {
                    break;
                }
                p.pop_front()
            };
            if let Some(d) = oldest {
                d.blocking_recv()
                    .map_err(|_| io::Error::other("write ring stopped"))??;
            }
        }
        self.submit(buf, off)
    }

    /// `submit` for an async caller: a write that would block this thread
    /// (no io_uring, or no O_DIRECT) runs on the blocking pool, counted in
    /// the window like a ring write. A disk that stalls for seconds (a NAS's
    /// SSD collecting garbage) must not hold the runtime's workers: the
    /// lease renewal and every other task share them (ADR-092).
    fn submit_async(&self, buf: uring::AlignedBuf, off: u64) -> io::Result<()> {
        let file = match (self.direct_file(), uring::ring()) {
            (Some(_), Some(_)) => return self.submit(buf, off),
            (Some(f), None) => f.clone(),
            (None, _) => match self.shared.get() {
                Some(f) => f.clone(),
                None => {
                    let f = std::sync::Arc::new(self.file().try_clone()?);
                    self.shared.get_or_init(|| f).clone()
                }
            },
        };
        let direct = self.direct_file().is_some();
        let (done, rx) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            use std::os::unix::fs::FileExt;
            let r = if direct {
                uring::write_now(&file, off, &buf)
            } else {
                uring::test_delay();
                file.write_all_at(buf.as_slice(), off)
            };
            let _ = done.send(r);
        });
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(rx);
        Ok(())
    }

    fn submit(&self, buf: uring::AlignedBuf, off: u64) -> io::Result<()> {
        match (self.direct_file(), uring::ring()) {
            (Some(f), Some(r)) => {
                let d = r.submit(f.clone(), off, buf);
                self.pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_back(d);
                Ok(())
            }
            (Some(f), None) => uring::write_now(f, off, &buf),
            (None, _) => self.write_all_at(buf.as_slice(), off),
        }
    }

    /// Size the file before writing it: direct writes that do not extend
    /// the file can run in parallel (ext4 serializes extending ones).
    pub fn presize(&self, size: u64) -> io::Result<()> {
        self.file().set_len(size)
    }

    /// Wait for every write in flight.
    pub async fn flushed(&self) -> io::Result<()> {
        loop {
            let d = self
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front();
            match d {
                Some(d) => d
                    .await
                    .map_err(|_| io::Error::other("write ring stopped"))??,
                None => return Ok(()),
            }
        }
    }

    /// `flushed` for a caller on a blocking thread.
    pub fn flushed_blocking(&self) -> io::Result<()> {
        loop {
            let d = self
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front();
            match d {
                Some(d) => d
                    .blocking_recv()
                    .map_err(|_| io::Error::other("write ring stopped"))??,
                None => return Ok(()),
            }
        }
    }
}

/// Ask the kernel to drop a file's clean cached pages (after a flush, or
/// after reading through it once): a bulk copy should not evict the
/// host's useful page cache.
pub fn drop_cached(f: &File) {
    let _ = nix::fcntl::posix_fadvise(f, 0, 0, nix::fcntl::PosixFadviseAdvice::POSIX_FADV_DONTNEED);
}

impl Drop for Staging {
    fn drop(&mut self) {
        if self.file.is_some() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn rename_noreplace(from: &Path, to: &Path) -> io::Result<()> {
    match nix::fcntl::renameat2(
        nix::fcntl::AT_FDCWD,
        from,
        nix::fcntl::AT_FDCWD,
        to,
        nix::fcntl::RenameFlags::RENAME_NOREPLACE,
    ) {
        Ok(()) => Ok(()),
        // Some filesystems (CIFS, ntfs3) reject the flag. In one process a
        // claim keeps others off the name between check and rename
        // (nest-data's claim.rs). Another gateway of the same archive may
        // come between: it brings the same complete bytes, since a name is
        // one generation of one file.
        Err(
            nix::errno::Errno::EINVAL | nix::errno::Errno::ENOSYS | nix::errno::Errno::EOPNOTSUPP,
        ) => {
            if to.exists() {
                return Err(io::Error::from_raw_os_error(libc::EEXIST));
            }
            fs::rename(from, to)
        }
        Err(e) => Err(e.into()),
    }
}

/// Name of the marker file identifying a store's root.
pub const MARKER: &str = ".sparknest-store";

/// Write (or verify) the marker identifying `root` as `identity`. Refuses a
/// root that holds a different store's marker, or files but no marker.
pub fn init_marker(root: &Path, identity: &str) -> io::Result<()> {
    let m = root.join(MARKER);
    match fs::read_to_string(&m) {
        Ok(existing) if existing.trim() == identity.trim() => return Ok(()),
        Ok(existing) => {
            return Err(io::Error::other(format!(
                "{} belongs to another store ({})",
                root.display(),
                existing.trim()
            )));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    if !root.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{} is not a directory", root.display()),
        ));
    }
    fs::write(&m, format!("{}\n", identity.trim()))?;
    File::open(root)?.sync_all()
}

/// True if `root` carries the marker for `identity`: an unmounted share
/// shows an empty mountpoint without it and is never written to.
pub fn marker_ok(root: &Path, identity: &str) -> bool {
    fs::read_to_string(root.join(MARKER)).is_ok_and(|s| s.trim() == identity.trim())
}

/// `src`'s metadata, if it is a regular file (not a link to one).
fn regular(src: &Path) -> io::Result<fs::Metadata> {
    let md = fs::symlink_metadata(src)?;
    if !md.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a regular file",
        ));
    }
    Ok(md)
}

fn check_regular_stat(st: &libc::stat, expect_dev_ino: Option<(u64, u64)>) -> io::Result<()> {
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a regular file",
        ));
    }
    #[allow(clippy::unnecessary_cast)]
    let actual = (st.st_dev as u64, st.st_ino as u64);
    if let Some(expected) = expect_dev_ino
        && actual != expected
    {
        return Err(io::Error::other(format!(
            "source file identity changed (expected {}:{}, got {}:{})",
            expected.0, expected.1, actual.0, actual.1
        )));
    }
    Ok(())
}

fn regular_at(
    dirfd: std::os::fd::RawFd,
    name: &std::ffi::CStr,
    expect_dev_ino: Option<(u64, u64)>,
) -> io::Result<libc::stat> {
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
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fstatat` returned 0, so `st` is initialized.
    let st = unsafe { st.assume_init() };
    check_regular_stat(&st, expect_dev_ino)?;
    Ok(st)
}

fn fstat_regular(file: &File, expect_dev_ino: Option<(u64, u64)>) -> io::Result<libc::stat> {
    use std::os::fd::AsRawFd;
    let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `file` holds a valid open descriptor and `st` points to writable storage.
    let rc = unsafe { libc::fstat(file.as_raw_fd(), st.as_mut_ptr()) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fstat` returned 0, so `st` is initialized.
    let st = unsafe { st.assume_init() };
    check_regular_stat(&st, expect_dev_ino)?;
    Ok(st)
}

fn sync_dir(child: &Path) -> io::Result<()> {
    if let Some(d) = child.parent() {
        File::open(d)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    fn k(f: u64, g: u64) -> ObjectKey {
        ObjectKey::new(FileId(f), Generation(g))
    }

    /// Direct writes in flight out of order, from several threads, with a
    /// short unaligned last chunk, commit the same bytes.
    #[test]
    fn direct_writes_commit_the_same_bytes() {
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let s = ObjectStore::open_with_staging(dir.path(), "staging-1")
            .unwrap()
            .window(3);
        let data: Vec<u8> = (0..(5u32 << 20) + 123)
            .map(|i| (i * 31 % 251) as u8)
            .collect();
        let st = s.begin_staging(k(3, 2)).unwrap();
        let chunk = 1 << 20;
        let mut starts: Vec<usize> = (0..data.len()).step_by(chunk).collect();
        starts.reverse();
        std::thread::scope(|t| {
            for part in starts.chunks(2) {
                let (st, data) = (&st, &data);
                t.spawn(move || {
                    for &o in part {
                        let end = (o + chunk).min(data.len());
                        st.write_blocking(uring::AlignedBuf::copy_of(&data[o..end]), o as u64)
                            .unwrap();
                    }
                });
            }
        });
        st.flushed_blocking().unwrap();
        // Really direct, through the ring (not a fallback).
        assert!(st.direct_file().is_some(), "O_DIRECT refused here");
        assert!(uring::ring().is_some(), "no io_uring");
        st.file().set_len(data.len() as u64).unwrap();
        s.commit_staging(st).unwrap();
        let mut got = Vec::new();
        s.open_read(k(3, 2)).unwrap().read_to_end(&mut got).unwrap();
        assert_eq!(got.len(), data.len());
        assert_eq!(got, data);
    }

    /// A source on another btrfs subvolume (here: the system temp dir
    /// against the crate's, where they differ) refuses a hard link with
    /// EXDEV; `link_from` clones it instead, sharing its extents. Skipped
    /// where the two are one filesystem or cannot clone.
    #[test]
    fn link_from_another_subvolume_clones() {
        let store = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let other = tempfile::tempdir().unwrap();
        let s = ObjectStore::open(store.path()).unwrap();
        let src = other.path().join("shard");
        std::fs::write(&src, vec![7u8; 1 << 20]).unwrap();
        if fs::hard_link(&src, store.path().join("probe")).is_ok() {
            eprintln!("skipped: the temp dir shares the store's filesystem");
            return;
        }
        match s.link_from(&src, k(9, 1)) {
            Ok(n) => assert_eq!(n, 1 << 20),
            Err(e) if e.raw_os_error() == Some(libc::EXDEV) => {
                eprintln!("skipped: no reflinks between these filesystems");
                assert!(!s.exists(k(9, 1)), "a failed clone leaves nothing");
                return;
            }
            Err(e) => panic!("{e}"),
        }
        let mut got = Vec::new();
        s.open_read(k(9, 1)).unwrap().read_to_end(&mut got).unwrap();
        assert_eq!(got, vec![7u8; 1 << 20]);
        // Its own inode: removing the source leaves the object whole.
        std::fs::remove_file(&src).unwrap();
        assert_eq!(s.size(k(9, 1)).unwrap(), 1 << 20);
    }

    #[test]
    fn names_roundtrip() {
        let key = k(0x1234, 0xab);
        assert_eq!(parse_name(&object_name(key)), Some(key));
        assert_eq!(parse_name("junk"), None);
        assert_eq!(parse_name("0000000000001234.ab.tmp"), None);
    }

    #[test]
    fn lifecycle() {
        let dir = tempfile::tempdir().unwrap();
        let s = ObjectStore::open(dir.path()).unwrap();
        let mut f = s.create(k(7, 1)).unwrap();
        f.write_all(b"hello").unwrap();
        assert!(s.create(k(7, 1)).is_err());
        assert_eq!(s.size(k(7, 1)).unwrap(), 5);

        // Ownership conversion keeps the bytes under the new key.
        s.rekey(k(7, 1), k(7, 2)).unwrap();
        assert!(!s.exists(k(7, 1)));
        let mut buf = String::new();
        s.open_read(k(7, 2))
            .unwrap()
            .read_to_string(&mut buf)
            .unwrap();
        assert_eq!(buf, "hello");

        // Deleting an old generation never touches the new one.
        assert!(!s.delete(k(7, 1)).unwrap());
        assert!(s.exists(k(7, 2)));

        // Staging: invisible until committed; dropped staging disappears.
        let st = s.begin_staging(k(9, 3)).unwrap();
        st.file().write_all_at(b"abc", 0).unwrap();
        assert!(s.scan().unwrap().iter().all(|o| o.key != k(9, 3)));
        s.commit_staging(st).unwrap();
        let dropped = s.begin_staging(k(10, 1)).unwrap();
        drop(dropped);
        assert_eq!(fs::read_dir(dir.path().join("staging")).unwrap().count(), 0);

        let scan = s.scan().unwrap();
        assert_eq!(
            scan,
            vec![
                ObjectInfo {
                    key: k(7, 2),
                    size: 5
                },
                ObjectInfo {
                    key: k(9, 3),
                    size: 3
                },
            ]
        );

        // Adoption renames without copying.
        let src = dir.path().join("hf-blob");
        fs::write(&src, b"model bytes").unwrap();
        assert_eq!(s.adopt(&src, k(11, 1)).unwrap(), 11);
        assert!(!src.exists());
        assert!(s.capacity().unwrap().total > 0);
    }

    #[test]
    fn a_commit_onto_an_existing_object_leaves_no_staging_file() {
        let dir = tempfile::tempdir().unwrap();
        let s = ObjectStore::open(dir.path()).unwrap();
        for _ in 0..2 {
            let st = s.begin_staging(k(5, 1)).unwrap();
            st.file().write_all_at(b"copied", 0).unwrap();
            let r = s.commit_staging(st);
            assert!(r.is_ok() || r.unwrap_err().kind() == io::ErrorKind::AlreadyExists);
        }
        assert_eq!(fs::read_dir(dir.path().join("staging")).unwrap().count(), 0);
    }

    #[test]
    fn leftover_staging_is_discarded_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let s = ObjectStore::open(dir.path()).unwrap();
        let st = s.begin_staging(k(1, 1)).unwrap();
        std::mem::forget(st);
        drop(s);
        ObjectStore::open(dir.path()).unwrap();
        assert_eq!(fs::read_dir(dir.path().join("staging")).unwrap().count(), 0);
    }

    #[test]
    fn hard_link_syncs_object_and_parent_dir_including_readonly_source() {
        use std::os::fd::AsRawFd;
        use std::os::unix::fs::PermissionsExt;
        use storage_hook::{StoreEventKind, StoreHookGuard};

        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("store");
        let src_dir = dir.path().join("src");
        fs::create_dir_all(&src_dir).unwrap();
        let s = ObjectStore::open(&store_dir).unwrap();
        let hook = StoreHookGuard::register(&store_dir);

        // Read-only (0444) source via `hard_link_from`.
        let ro_src = src_dir.join("readonly.bin");
        fs::write(&ro_src, b"readonly-hardlink-payload").unwrap();
        fs::set_permissions(&ro_src, fs::Permissions::from_mode(0o444)).unwrap();
        let k1 = k(0x105, 1);
        assert_eq!(s.hard_link_from(&ro_src, k1).unwrap(), 25);

        // Fd-anchored `hard_link_from_at`.
        let at_src = src_dir.join("anchored.bin");
        fs::write(&at_src, b"anchored-payload").unwrap();
        let dir_file = File::open(&src_dir).unwrap();
        let k2 = k(0x206, 1);
        assert_eq!(
            s.hard_link_from_at(dir_file.as_raw_fd(), c"anchored.bin", None, k2)
                .unwrap(),
            16
        );

        let durable = hook.durable_objects();
        assert!(
            durable.contains(&k1),
            "k1 must be durable: {:?}",
            hook.events()
        );
        assert!(
            durable.contains(&k2),
            "k2 must be durable: {:?}",
            hook.events()
        );

        // Batch-friendly `*_no_dir_sync` syncs file immediately and stays
        // non-durable until `sync_shard_dir` runs ONCE per shard.
        hook.reset();
        let b1 = src_dir.join("batch1.bin");
        let b2 = src_dir.join("batch2.bin");
        fs::write(&b1, b"b1").unwrap();
        fs::write(&b2, b"b2").unwrap();
        let k3 = k(0x00ab, 1);
        let k4 = k(0x01ab, 1); // same shard 0xab
        s.hard_link_from_no_dir_sync(&b1, k3).unwrap();
        s.hard_link_from_no_dir_sync(&b2, k4).unwrap();
        assert!(
            hook.durable_objects().is_empty(),
            "objects without dir sync must not be marked durable yet"
        );
        s.sync_shard_dir(0xab).unwrap();
        let durable = hook.durable_objects();
        assert!(durable.contains(&k3));
        assert!(durable.contains(&k4));
        let dir_syncs = hook
            .events()
            .into_iter()
            .filter(|e| e.kind == StoreEventKind::SyncDir { shard: 0xab })
            .count();
        assert_eq!(dir_syncs, 1, "shared shard dir synced once per batch");

        // Batch `*_no_sync` defers BOTH file sync and shard dir sync until the
        // caller runs `sync_object` and `sync_shard_dir`.
        hook.reset();
        let b3 = src_dir.join("batch3.bin");
        fs::write(&b3, b"b3").unwrap();
        let k5 = k(0x02cd, 1);
        s.hard_link_from_no_sync(&b3, k5).unwrap();
        assert!(
            hook.durable_objects().is_empty(),
            "no_sync object must not be durable before sync_object + sync_shard_dir"
        );
        assert!(
            !hook.events().iter().any(|e| matches!(
                e.kind,
                StoreEventKind::SyncObject { .. } | StoreEventKind::SyncDir { .. }
            )),
            "no_sync must not emit SyncObject or SyncDir"
        );
        s.sync_object(k5).unwrap();
        assert!(
            hook.durable_objects().is_empty(),
            "object must not be durable before sync_shard_dir"
        );
        s.sync_shard_dir(0xcd).unwrap();
        assert!(hook.durable_objects().contains(&k5));
    }

    #[test]
    fn isolate_if_shared_reflinks_on_btrfs_and_copies_on_tmpfs_with_space_check() {
        use std::os::unix::fs::MetadataExt;
        use storage_hook::{StoreEventKind, StoreHookGuard};

        // Part A: btrfs/reflink-capable tempdir (`/tmp` or crate dir).
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("store");
        let s = ObjectStore::open(&store_dir).unwrap();
        let hook = StoreHookGuard::register(&store_dir);

        // Missing & AlreadyPrivate fast paths.
        assert_eq!(
            s.isolate_if_shared(k(1, 1)).unwrap(),
            IsolateOutcome::Missing
        );
        let priv_key = k(1, 2);
        s.create(priv_key).unwrap().write_all(b"private").unwrap();
        assert_eq!(
            s.isolate_if_shared(priv_key).unwrap(),
            IsolateOutcome::AlreadyPrivate
        );
        assert!(hook.events().is_empty());

        // Hard-linked object (nlink == 2) isolated via reflink (if FS supports
        // FICLONE) or copy, syncing both new inode and shard dir.
        let ext = dir.path().join("ext.bin");
        let payload = vec![0x42u8; 256 << 10];
        fs::write(&ext, &payload).unwrap();
        let shared_key = k(2, 1);
        s.hard_link_from(&ext, shared_key).unwrap();
        let orig_ino = fs::symlink_metadata(&ext).unwrap().ino();
        assert_eq!(s.nlink(shared_key).unwrap(), 2);
        hook.reset();

        let out = s.isolate_if_shared(shared_key).unwrap();
        // Probe whether FICLONE is supported on this FS.
        let probe_a = File::open(&ext).unwrap();
        let probe_b = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dir.path().join("probe"))
            .unwrap();
        let supports_reflink = ficlone(&probe_a, &probe_b).is_ok();
        if supports_reflink {
            assert_eq!(out, IsolateOutcome::Reflinked);
            assert!(hook.events().iter().any(|e| matches!(
                e.kind,
                StoreEventKind::IsolateReflink { key } if key == shared_key
            )));
            assert!(
                !hook
                    .events()
                    .iter()
                    .any(|e| matches!(e.kind, StoreEventKind::IsolateCopy { .. }))
            );
        } else {
            assert_eq!(
                out,
                IsolateOutcome::Copied {
                    bytes: payload.len() as u64
                }
            );
        }
        assert!(hook.durable_objects().contains(&shared_key));
        assert_eq!(s.nlink(shared_key).unwrap(), 1);
        assert_ne!(
            fs::symlink_metadata(s.path(shared_key)).unwrap().ino(),
            orig_ino
        );
        // Mutating the isolated store object must not alter `ext`.
        s.open_write(shared_key)
            .unwrap()
            .write_all_at(b"MUTATED", 0)
            .unwrap();
        assert_eq!(fs::read(&ext).unwrap(), payload);

        // Part B: non-reflink `/dev/shm` tmpfs with free-space check.
        let Ok(shm) = tempfile::tempdir_in("/dev/shm") else {
            eprintln!("skipped tmpfs isolation test: /dev/shm unavailable");
            return;
        };
        let shm_store_dir = shm.path().join("store");
        let shm_store = ObjectStore::open(&shm_store_dir).unwrap();
        let shm_hook = StoreHookGuard::register(&shm_store_dir);
        let shm_ext = shm.path().join("ext.bin");
        fs::write(&shm_ext, &payload).unwrap();
        let shm_key = k(3, 1);
        shm_store.hard_link_from(&shm_ext, shm_key).unwrap();
        let shm_orig_ino = fs::symlink_metadata(&shm_ext).unwrap().ino();
        assert_eq!(shm_store.nlink(shm_key).unwrap(), 2);

        // Insufficient free space refuses isolation with ENOSPC and keeps
        // original hard link untouched.
        shm_store.set_free(Some(64 << 10));
        let err = shm_store.isolate_if_shared(shm_key).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ENOSPC));
        assert_eq!(shm_store.nlink(shm_key).unwrap(), 2);
        assert_eq!(
            fs::symlink_metadata(shm_store.path(shm_key)).unwrap().ino(),
            shm_orig_ino
        );

        // Restore free space -> copies cleanly, syncs object + shard dir, and
        // isolates inode.
        shm_store.set_free(None);
        shm_hook.reset();
        let shm_out = shm_store.isolate_if_shared(shm_key).unwrap();
        assert_eq!(
            shm_out,
            IsolateOutcome::Copied {
                bytes: payload.len() as u64
            }
        );
        assert!(shm_hook.durable_objects().contains(&shm_key));
        assert_eq!(shm_store.nlink(shm_key).unwrap(), 1);
        assert_ne!(
            fs::symlink_metadata(shm_store.path(shm_key)).unwrap().ino(),
            shm_orig_ino
        );
        shm_store
            .open_write(shm_key)
            .unwrap()
            .write_all_at(b"TMPFS-MUTATED", 0)
            .unwrap();
        assert_eq!(fs::read(&shm_ext).unwrap(), payload);
    }

    #[test]
    fn reflink_and_copy_stage_before_atomic_rename_and_open_cleans_orphans() {
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("store");
        let s = ObjectStore::open(&store_dir).unwrap();
        let from = k(10, 1);
        let to = k(10, 2);
        let payload = vec![0xab; 1 << 20];
        s.create(from).unwrap().write_all(&payload).unwrap();

        // Check whether FICLONE is supported on this FS; exercise staged
        // reflink if supported, and always exercise staged copy too.
        let staging_dir = store_dir.join("staging");
        let observed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let dest_present_early = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        #[cfg(debug_assertions)]
        {
            let staging_dir2 = staging_dir.clone();
            let dest_path = s.path(to);
            let obs = observed.clone();
            let early = dest_present_early.clone();
            *s.before_clone_commit.0.lock().unwrap() = Some(Box::new(move || {
                let staged: Vec<_> = fs::read_dir(&staging_dir2)
                    .unwrap()
                    .flatten()
                    .filter(|e| e.file_name().to_string_lossy().contains(".clone."))
                    .collect();
                obs.store(!staged.is_empty(), std::sync::atomic::Ordering::SeqCst);
                early.store(dest_path.exists(), std::sync::atomic::Ordering::SeqCst);
            }));
        }
        match s.reflink_from_no_sync(&s.path(from), to) {
            Ok(n) => assert_eq!(n, payload.len() as u64),
            Err(e) if is_reflink_unsupported(&e) => {
                assert_eq!(
                    s.copy_object_no_sync(from, to).unwrap(),
                    payload.len() as u64
                );
            }
            Err(e) => panic!("unexpected clone error: {e}"),
        }
        #[cfg(debug_assertions)]
        {
            assert!(
                observed.load(std::sync::atomic::Ordering::SeqCst),
                "clone must stage inside staging/ before rename"
            );
            assert!(
                !dest_present_early.load(std::sync::atomic::Ordering::SeqCst),
                "final object path must not exist before atomic rename"
            );
        }
        assert_eq!(fs::read(s.path(to)).unwrap(), payload);
        assert_eq!(fs::read(s.path(from)).unwrap(), payload);
        assert!(
            fs::read_dir(&staging_dir).unwrap().next().is_none(),
            "staging dir must be clean after rename"
        );

        // Also test copy_object_no_sync explicitly and verify staged file data
        // is synced (`sync_data`) before the atomic rename into `objects/`.
        use storage_hook::{StoreEventKind, StoreHookGuard};
        let to_copy = k(10, 3);
        let copy_hook = StoreHookGuard::register(&store_dir);
        let synced_before_rename = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let copy_dest_early = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        #[cfg(debug_assertions)]
        {
            let dest_path = s.path(to_copy);
            let synced_flag = synced_before_rename.clone();
            let early_flag = copy_dest_early.clone();
            let hook_root = store_dir.clone();
            let hook_events = StoreHookGuard::register(&hook_root);
            *s.before_clone_commit.0.lock().unwrap() = Some(Box::new(move || {
                let has_sync_data = hook_events
                    .events()
                    .iter()
                    .any(|e| e.kind == StoreEventKind::SyncObjectData { key: to_copy });
                synced_flag.store(has_sync_data, std::sync::atomic::Ordering::SeqCst);
                early_flag.store(dest_path.exists(), std::sync::atomic::Ordering::SeqCst);
            }));
        }
        assert_eq!(
            s.copy_object_no_sync(from, to_copy).unwrap(),
            payload.len() as u64
        );
        #[cfg(debug_assertions)]
        {
            assert!(
                synced_before_rename.load(std::sync::atomic::Ordering::SeqCst),
                "copy_object_no_sync must sync_data() before rename_noreplace"
            );
            assert!(
                !copy_dest_early.load(std::sync::atomic::Ordering::SeqCst),
                "copy destination must not exist before rename_noreplace"
            );
        }
        assert!(
            !copy_hook.events().iter().any(|e| matches!(
                e.kind,
                StoreEventKind::SyncObject { .. } | StoreEventKind::SyncDir { .. }
            )),
            "copy_object_no_sync must not emit SyncObject or SyncDir: {:?}",
            copy_hook.events()
        );
        assert_eq!(fs::read(s.path(to_copy)).unwrap(), payload);

        // Simulate a SIGKILL mid-clone leaving a truncated orphan in staging/:
        // reopening ObjectStore must sweep staging/ without touching objects/.
        let orphan = staging_dir.join(format!("{}.clone.deadbeef", object_name(k(10, 4))));
        fs::write(&orphan, &payload[..4096]).unwrap();
        assert!(orphan.exists());
        let s2 = ObjectStore::open(&store_dir).unwrap();
        assert!(!orphan.exists(), "open() must sweep orphan staging clone");
        assert!(!s2.exists(k(10, 4)));
        assert_eq!(fs::read(s2.path(from)).unwrap(), payload);
    }

    use std::os::unix::fs::FileExt;
}

#[cfg(test)]
mod pace_bench {
    use super::*;

    /// `NEST_PACE_BENCH=DIR cargo test -p nest-store pace_bench -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn direct_write_rate() {
        let Some(dir) = std::env::var_os("NEST_PACE_BENCH") else {
            return;
        };
        let env = |k: &str, d: u64| -> u64 {
            std::env::var(k)
                .ok()
                .and_then(|w| w.parse().ok())
                .unwrap_or(d)
        };
        let window = env("NEST_PACE_WINDOW", 8) as usize;
        let gib = env("NEST_PACE_GIB", 4);
        let block = (env("NEST_PACE_BLOCK_KIB", 4096) as usize) << 10;
        let presize = env("NEST_PACE_PRESIZE", 1) == 1;
        let dir = std::path::Path::new(&dir).join(format!("pace-bench-{}", std::process::id()));
        let s = ObjectStore::open_with_staging(&dir, "staging-b")
            .unwrap()
            .window(window);
        let total: u64 = gib << 30;
        let data = vec![0x5au8; block];
        let t = std::time::Instant::now();
        let st = s
            .begin_staging(ObjectKey::new(FileId(1), Generation(1)))
            .unwrap();
        if presize {
            st.presize(total).unwrap();
        }
        let mut off = 0;
        while off < total {
            st.write_blocking(uring::AlignedBuf::copy_of(&data), off)
                .unwrap();
            off += block as u64;
        }
        s.commit_staging(st).unwrap();
        let secs = t.elapsed().as_secs_f64();
        eprintln!(
            "block {:>5} KiB  window {window:>2}  presized {presize:<5}  {:>6.0} MB/s ({:.1} s for {gib} GiB)",
            block >> 10,
            total as f64 / secs / 1e6,
            secs
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
