//! The filesystem as seen by a mount on this node, independent of FUSE.
//!
//! Every operation takes and returns plain values and `NestResult`, so the
//! full POSIX-facing behaviour can be tested across nodes without mounting.
//! `nest-fuse` is a thin adapter over this. The same object also serves
//! other nodes' data requests (see [`crate::remote`]).
//!
//! Content lifecycle (PROPOSAL §6, ADR-011, ADR-015):
//! - Opening never changes ownership. The first mutation (write, truncate,
//!   O_TRUNC) of a STABLE file makes one node the owner of a new generation;
//!   every other copy is invalidated in the same commit. The owner is this
//!   node if it holds the content (or the mutation discards it), otherwise
//!   a node that does, and this node writes through it.
//! - Before the owner applies the first mutation it fences: every node
//!   acknowledges that it applied the grant and finished older reads, or
//!   its read lease runs out.
//! - Writer handles anywhere participate in the epoch. When the last one
//!   leaves, ownership lingers briefly and then the generation is finalized.
//! - Reads go to a local copy when this node may serve one, else to the
//!   owner (while owned) or a node holding a live copy; every remote read
//!   names the exact generation and is refused if it is no longer current.
//! - Unsealed files are always served through the daemon (direct I/O);
//!   sealed files may use kernel passthrough or the page cache.

use crate::DataNode;
use crate::claim::{Claim, Found};
use crate::remote::{self, DataReq, DataResp, DataService, Writer};
use nest_meta::{Command, Effect, LockKind, RenameFlags, Reply, query};
use nest_store::ObjectKey;
use nest_types::{
    DirEntry, Epoch, FileAttr, FileId, FileKind, GenState, Generation, NestError, NestResult,
    NodeId, Setting, Timestamp,
};
use parking_lot::Mutex;
use rusqlite::Connection;
use std::collections::{HashMap, HashSet};
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::watch;

#[derive(Clone, Debug)]
pub struct VfsConfig {
    /// How long ownership survives the last writer leaving before the
    /// generation is finalized.
    pub finalize_linger: Duration,
    /// How long reads wait for the node to catch up after start.
    pub catch_up_wait: Duration,
    /// Timeout for data requests to other nodes.
    pub rpc_timeout: Duration,
    /// When a sealed file with a local copy is handed to the kernel.
    pub passthrough: Passthrough,
    /// A host that answered this recently may be restarting: reads of files
    /// only it holds wait for it until then (ADR-099). Not in node.toml:
    /// tests shorten it.
    pub restart_wait: Duration,
    /// How long a copy keeps trying when no source can serve it right now.
    pub copy_wait: Duration,
}

/// Above what a restart takes (1 to 11 s measured), and the longest a host
/// that goes off can hold up reads.
pub const RESTART_WAIT: Duration = Duration::from_secs(15);
/// How often a waiting read looks whether the host is back.
const RESTART_CHECK: Duration = Duration::from_millis(100);

/// The first pause of a read that found no copy it may read.
const READ_PAUSE: Duration = Duration::from_millis(50);

/// Initial pause for reads and mutations that met an ownership change.
const STALE_PAUSE: Duration = Duration::from_millis(10);

/// When a sealed file with a local copy is served by the kernel directly
/// (fastest for one reader, but only ever from this host's disk).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Passthrough {
    /// Whenever this host has a copy.
    #[default]
    Always,
    /// Only when this host holds the only live copy; otherwise the daemon
    /// serves reads and can spread them over every copy.
    Sole,
    /// Never: the daemon serves every read.
    Never,
}

impl Default for VfsConfig {
    fn default() -> Self {
        VfsConfig {
            finalize_linger: Duration::from_millis(250),
            catch_up_wait: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(10),
            passthrough: Passthrough::Always,
            restart_wait: RESTART_WAIT,
            copy_wait: COPY_RECOVERY_WAIT,
        }
    }
}

/// How the frontend should serve an open file.
#[derive(Debug)]
pub enum OpenMode {
    /// Sealed file with a local complete copy: hand this file to the kernel.
    Passthrough(std::fs::File),
    /// Sealed file served by the daemon; the kernel may cache pages forever.
    Cached,
    /// Unsealed: every read and write goes through the daemon.
    Direct,
}

/// An object a push source reads (ADR-063): direct I/O where the store
/// allows it, so a load does not fill the page cache (on the Sparks that
/// memory is the GPU's), else buffered.
pub struct PushObject {
    buffered: Arc<std::fs::File>,
    /// Or why the store's filesystem did not open it for direct I/O.
    direct: Result<std::fs::File, String>,
    size: u64,
}

/// Bytes a push source read: the aligned buffer a direct read filled
/// (the wanted bytes start `lo` into it), or a plain one. Packing reads
/// them in place, so a direct read costs no copy out. The buffer is a
/// reused one, cut to what this read put into it: older bytes behind that
/// are out of reach.
pub enum PushRead {
    Direct {
        buf: crate::push_buffers::ReadBuf,
        lo: usize,
        len: usize,
    },
    Buffered(Vec<u8>),
}

impl std::ops::Deref for PushRead {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            PushRead::Direct { buf, lo, len } => &buf.as_slice()[*lo..*lo + *len],
            PushRead::Buffered(b) => b,
        }
    }
}

impl PushObject {
    /// Read `[off, off+len)` (blocking) into one of `bufs`. Direct reads
    /// are aligned outward; the result covers exactly the bytes asked for.
    pub(crate) fn read(
        &self,
        off: u64,
        len: usize,
        bufs: &Arc<crate::push_buffers::Buffers>,
    ) -> std::io::Result<PushRead> {
        use std::os::unix::fs::FileExt;
        let why = match &self.direct {
            Ok(f) => {
                let a = nest_store::uring::ALIGN as u64;
                let start = off / a * a;
                let end = (off + len as u64).div_ceil(a) * a;
                let mut buf = bufs.read((end - start) as usize);
                let mut got = 0usize;
                let want = (self.size.min(end) - start) as usize;
                let refused = loop {
                    if got >= want {
                        break None;
                    }
                    match f.read_at(&mut buf.as_mut_slice()[got..], start + got as u64) {
                        Ok(0) => break None,
                        Ok(n) => got += n,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                        // A filesystem that took the open but not the read.
                        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => break Some(e),
                        Err(e) => return Err(e),
                    }
                };
                match refused {
                    None => {
                        let lo = (off - start) as usize;
                        if got < lo + len {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                "object shorter than its size",
                            ));
                        }
                        // Only what this read filled stays visible.
                        buf.truncate(got);
                        return Ok(PushRead::Direct { buf, lo, len });
                    }
                    Some(e) => format!("the direct read was refused: {e}"),
                }
            }
            Err(e) => format!("no direct I/O: {e}"),
        };
        bufs.note_cached(&why);
        self.read_buffered(off, len)
    }

    fn read_buffered(&self, off: u64, len: usize) -> std::io::Result<PushRead> {
        use std::os::unix::fs::FileExt;
        let mut b = vec![0u8; len];
        self.buffered.read_exact_at(&mut b, off)?;
        Ok(PushRead::Buffered(b))
    }

    pub fn is_direct(&self) -> bool {
        self.direct.is_ok()
    }
}

#[cfg(test)]
mod push_object_tests {
    use super::*;
    use crate::push_buffers::Buffers;
    use std::os::unix::fs::OpenOptionsExt;

    /// Direct reads at unaligned offsets and lengths give the same bytes
    /// as buffered ones (where the filesystem takes O_DIRECT).
    #[test]
    fn direct_reads_match_buffered() {
        let dir =
            tempfile::tempdir_in(std::env::var("NEST_DISK_DIR").unwrap_or_else(|_| ".".into()))
                .unwrap();
        let p = dir.path().join("obj");
        let size = (3 << 20) + 12345;
        let data: Vec<u8> = (0..size).map(|i| (i * 31 % 253) as u8).collect();
        std::fs::write(&p, &data).unwrap();
        let direct = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECT)
            .open(&p)
            .map_err(|e| e.to_string());
        let o = PushObject {
            buffered: Arc::new(std::fs::File::open(&p).unwrap()),
            direct,
            size: size as u64,
        };
        eprintln!("direct: {}", o.is_direct());
        // One buffer for every read: each finds the one before's bytes.
        let bufs = Buffers::new(1, 0, Default::default());
        for (off, len) in [
            (0, 4096),
            (1, 100),
            (4095, 2),
            (1 << 20, 1 << 20),
            (size as u64 - 7, 7),
            (12345, 2 << 20),
        ] {
            assert_eq!(
                &*o.read(off, len, &bufs).unwrap(),
                &data[off as usize..off as usize + len],
                "{off}+{len}"
            );
        }
        assert!(o.read(size as u64 - 1, 2, &bufs).is_err());
    }

    fn object(dir: &tempfile::TempDir, name: &str, data: &[u8], size: u64) -> PushObject {
        let p = dir.path().join(name);
        std::fs::write(&p, data).unwrap();
        PushObject {
            buffered: Arc::new(std::fs::File::open(&p).unwrap()),
            direct: std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECT)
                .open(&p)
                .map_err(|e| e.to_string()),
            size,
        }
    }

    fn disk_dir() -> tempfile::TempDir {
        tempfile::tempdir_in(std::env::var("NEST_DISK_DIR").unwrap_or_else(|_| ".".into())).unwrap()
    }

    /// A reused buffer full of another file's bytes: a short last block
    /// shows none of them, and a file that breaks off inside a block is an
    /// error, not the old bytes in place of the missing ones.
    #[test]
    fn a_reused_buffer_shows_no_bytes_of_an_earlier_read() {
        let dir = disk_dir();
        let old = object(&dir, "old", &[0xAA; 1 << 20], 1 << 20);
        let short = object(&dir, "short", &[0x55; 5000], 5000);
        // Meant to be 1 MiB, but its last bytes are gone.
        let broken = object(&dir, "broken", &[0x55; 300_000], 1 << 20);
        let held = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let bufs = Buffers::new(1, 0, held.clone());
        let dirty = || {
            assert!(
                old.read(0, 1 << 20, &bufs)
                    .unwrap()
                    .iter()
                    .all(|b| *b == 0xAA)
            )
        };
        dirty();
        let last = short.read(4096, 904, &bufs).unwrap();
        assert!(last.len() == 904 && last.iter().all(|b| *b == 0x55));
        if let PushRead::Direct { buf, .. } = &last {
            assert_eq!(buf.as_slice().len(), 904, "cut to what was read");
            assert!(buf.capacity() >= 1 << 20, "the reused buffer");
        }
        drop(last);
        dirty();
        let e = broken.read(0, 1 << 20, &bufs).err().expect("too short");
        assert_eq!(e.kind(), std::io::ErrorKind::UnexpectedEof);
        // The failed read gave its buffer back.
        dirty();
        let before = held.load(Ordering::Relaxed);
        assert!(before <= 1 << 20, "{before} bytes for one buffer");
        drop(bufs);
        assert_eq!(held.load(Ordering::Relaxed), 0);
    }
}

/// A live copy of a file's current generation (`Vfs::copies`).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Copy {
    /// The store's name: a host's name for its live store.
    pub store: String,
    pub kind: CopyKind,
}

/// The local file behind a sealed copy this host serves (ADR-096): its
/// inode, for comparing with a file a no-copy import linked from. Device
/// and inode mean something on `node` only.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Backing {
    pub node: u64,
    pub file_id: u64,
    pub generation: u64,
    pub size: u64,
    pub st_dev: u64,
    pub st_ino: u64,
    pub st_nlink: u64,
}

/// What holds a copy, in the order reads prefer them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CopyKind {
    /// This host's own store.
    Local,
    /// Another host on the RDMA fabric.
    Fabric,
    /// An off-grid host, reached over TCP lanes (ADR-047).
    Offgrid,
    /// An archive store, read through its gateways (ADR-055).
    Archive,
}

/// Open-flag bits the VFS cares about (Linux values).
pub mod oflags {
    pub const ACCMODE: i32 = libc::O_ACCMODE;
    pub const WRONLY: i32 = libc::O_WRONLY;
    pub const RDWR: i32 = libc::O_RDWR;
    pub const TRUNC: i32 = libc::O_TRUNC;
    pub const EXCL: i32 = libc::O_EXCL;
    pub const APPEND: i32 = libc::O_APPEND;
}

/// A blocking callback run during fencing to drop kernel page caches for a
/// file (registered by the FUSE frontend).
pub type FenceHook = Arc<dyn Fn(FileId) + Send + Sync>;

struct Handle {
    file: FileId,
    writable: bool,
    append: bool,
    /// Cached local object for reads, revalidated against the generation.
    reader: Mutex<Option<(ObjectKey, Arc<std::fs::File>)>>,
    /// Lock owners that took locks through this handle.
    lock_owners: Mutex<HashSet<u64>>,
    /// A remote owner this handle wrote through, to leave on close.
    remote: Mutex<Option<(NodeId, Epoch)>>,
    /// Bytes read through this handle not yet folded into usage: local,
    /// remote, archive.
    read_bytes: [AtomicU64; 3],
    /// The copies reads of a generation go to, decided on its first read.
    route: Mutex<Option<(Generation, Option<Route>)>>,
    /// The file's attributes for fast-path reads of a STABLE generation,
    /// trusted for `ATTR_TTL`: every read names its exact generation, so a
    /// rewrite in between fails as Stale and the slow path refreshes.
    stable_attr: Mutex<Option<(FileAttr, std::time::Instant)>>,
    /// Where reads of a STABLE generation come from on this host, decided
    /// with metadata queries and kept until any copy anywhere changes
    /// (`Vfs::replica_epoch`) or `ATTR_TTL` passes. Without it every
    /// remote read queried SQLite to learn there is no copy here; 64
    /// FUSE queues doing that serialised on SQLite's page-cache mutex.
    local: Mutex<Option<LocalPick>>,
}

/// A handle's remembered answer to `own_read_source`.
struct LocalPick {
    generation: Generation,
    epoch: u64,
    at: std::time::Instant,
    /// The store read from, or none: every read goes to another host.
    src: Option<(nest_types::StoreId, Arc<nest_store::ObjectStore>)>,
}

/// A generation readable from several copies.
#[derive(Clone)]
struct Route {
    /// Other fabric hosts holding a live copy.
    sources: Vec<crate::balance::Source>,
}

impl Handle {
    fn count(&self, src: crate::usage::Source, n: u64) {
        self.read_bytes[src as usize].fetch_add(n, Ordering::Relaxed);
    }

    fn take_counts(&self) -> [u64; 3] {
        [0, 1, 2].map(|i| self.read_bytes[i].swap(0, Ordering::Relaxed))
    }
}

/// This node's state for a file it owns.
struct Owned {
    key: ObjectKey,
    epoch: Epoch,
    /// The store holding the working object: the primary, or for a new
    /// file one of this host's disks (ADR-077).
    store: Arc<nest_store::ObjectStore>,
    store_id: nest_types::StoreId,
    file: Arc<std::fs::File>,
    participants: Mutex<HashSet<Writer>>,
    /// Writes hold this shared while they run; finalize takes it exclusive
    /// and flips it to closed, so no write can land in a finalized object.
    open: tokio::sync::RwLock<bool>,
    /// Bumped on every mutation; a lingering finalize aborts if it moved.
    activity: AtomicU64,
    /// Held from choosing an append's offset (the end) until its bytes are
    /// written, so concurrent appends from any writers never overlap.
    append: Mutex<()>,
    /// True once revocation completed; mutations wait for it.
    fenced: watch::Receiver<bool>,
}

enum ReadFailure {
    Fs(NestError),
    /// None of these holders answers, and a fresh look at the metadata
    /// found no other.
    Offline(NestError, Vec<NodeId>),
}

/// A complete copy in one of this host's stores that the metadata does not
/// list yet; it is served once published (`Vfs::publish`).
struct Staged {
    object: Arc<Claim>,
    size: u64,
    /// The transfer slots, held until this is dropped.
    slots: [Option<tokio::sync::OwnedSemaphorePermit>; 2],
}

/// Whether thread `tid` has a SIGKILL pending, as every thread of a process
/// ended by a signal has.
fn being_killed(tid: u32) -> bool {
    const SIGKILL: u64 = 1 << (libc::SIGKILL - 1);
    tid != 0
        && std::fs::read_to_string(format!("/proc/{tid}/status")).is_ok_and(|s| {
            s.lines()
                .filter_map(|l| l.strip_prefix("SigPnd:").or(l.strip_prefix("ShdPnd:")))
                .filter_map(|v| u64::from_str_radix(v.trim(), 16).ok())
                .any(|v| v & SIGKILL != 0)
        })
}

/// Move a finished transfer of `size` bytes into place, under `claim`
/// unless nothing but the caller ever deletes there. Whoever asked may be
/// gone by the time the thread is done; the object then goes with the claim.
fn install(
    dest: Arc<nest_store::ObjectStore>,
    st: nest_store::Staging,
    size: u64,
    claim: Option<Arc<Claim>>,
) -> tokio::task::JoinHandle<std::io::Result<()>> {
    tokio::task::spawn_blocking(move || {
        st.file().set_len(size)?;
        dest.commit_staging(st)?;
        if let Some(c) = claim {
            c.installed();
        }
        Ok(())
    })
}

impl From<NestError> for ReadFailure {
    fn from(e: NestError) -> Self {
        Self::Fs(e)
    }
}

enum Probe {
    Confirmed,
    Unsupported,
}

pub struct Vfs {
    read_peers: remote::ReadPeers,
    retiring: Mutex<HashSet<(nest_types::StoreId, ObjectKey)>>,
    /// Whole stores currently being retired on this host (for example via
    /// `remove_disk --forget-copies`), refcounted so concurrent operations do
    /// not clear each other's mark (#52724).
    retiring_stores: Mutex<HashMap<nest_types::StoreId, usize>>,
    ending: std::sync::atomic::AtomicBool,
    // prepare_remote also runs on FUSE threads outside the runtime.
    rt: Option<tokio::runtime::Handle>,
    /// Bytes read through sparknest from this host's own disk (tracked
    /// reads; passthrough bypasses us), for live rates.
    local_read_bytes: AtomicU64,
    d: Arc<DataNode>,
    cfg: VfsConfig,
    weak: Weak<Vfs>,
    readers: Mutex<Vec<Connection>>,
    handles: Mutex<HashMap<u64, Arc<Handle>>>,
    next_fh: AtomicU64,
    owned: Mutex<HashMap<FileId, Arc<Owned>>>,
    usage: Arc<crate::usage::Usage>,
    balancer: Arc<crate::balance::Balancer>,
    /// Read latencies by kind and size, over recent windows.
    io: Arc<nest_fabric::iostats::IoStats>,
    /// This host's measured disk read rate (bytes/s; 0 until measured).
    disk_bps: Arc<AtomicU64>,
    /// Revocation state per (file, epoch) this node was granted.
    fences: Mutex<HashMap<(FileId, Epoch), watch::Receiver<bool>>>,
    /// Local reads in progress per file (fencing waits for them).
    inflight: Mutex<HashMap<FileId, u32>>,
    /// Objects this host serves to others, kept open: fully re-checked
    /// (metadata, live replica) when idle `SERVE_TTL` or open
    /// `SERVE_MAX_AGE`, and in between only against the lease and fences;
    /// closed as soon as their copy here is invalidated. STABLE
    /// generations only: their bytes never change.
    serve_files: Mutex<HashMap<ObjectKey, ServeEntry>>,
    /// Bumped whenever a copy of any file is added, removed or replaced
    /// (after the change is committed): handles re-decide their
    /// `LocalPick` on the next read.
    replica_epoch: AtomicU64,
    /// Metadata queries this VFS ran (tests check the read path runs none).
    queries: AtomicU64,
    /// Transfers into each archive store at once (a single disk or share
    /// gains nothing from more; dozens of queued offloads once pinned
    /// hundreds of threads on a 150 MB/s disk).
    archive_slots: Mutex<HashMap<nest_types::StoreId, Arc<tokio::sync::Semaphore>>>,
    /// Transfers into each of this host's stores (`node.disk_transfers`,
    /// default `DISK_TRANSFERS`).
    disk_slots: Mutex<HashMap<nest_types::StoreId, Arc<tokio::sync::Semaphore>>>,
    inflight_done: tokio::sync::Notify,
    fence_hooks: Mutex<Vec<FenceHook>>,
    fabric: Mutex<Option<Arc<nest_fabric::Fabric>>>,
    /// TCP lanes to and from off-grid hosts (ADR-048), and the standby
    /// lanes between fabric hosts (ADR-057).
    lanes: Mutex<Option<Arc<nest_fabric::tcp::Lanes>>>,
    /// The fabric and lanes as one transport (built on first use).
    standby_bulk: Mutex<Option<Arc<crate::bulk::Standby>>>,
    /// Cluster-wide settings as last read from the metadata (ADR-056).
    settings: Mutex<(std::time::Instant, HashMap<String, u64>)>,
}

/// How long a copy keeps trying when no source can serve it right now.
pub const COPY_RECOVERY_WAIT: Duration = Duration::from_secs(120);

/// How the reason starts when no source could serve a copy: trouble with
/// the file, not with the host it was for. Hosts read it in each other's job
/// failures, too.
pub const NO_SOURCE: &str = "no source could serve it";

/// Why an eviction is refused before anything is asked of the cluster.
const LAST_COPY: &str = "last live copy";
const UNCONFIRMED: &str = "no readable copy confirmed on";

/// Whether an eviction refused with these words (`NestError` as text, also
/// from an older host) surely left the copy. Any other may have removed it:
/// the change can be committed and the answer lost.
pub fn surely_kept(why: &str) -> bool {
    why == NestError::Busy(LAST_COPY.into()).to_string()
        || why.starts_with(&NestError::Unavailable(UNCONFIRMED.into()).to_string())
}

/// Whether a copy failed for want of a source: only then does trying again
/// make sense, as nothing was committed.
pub fn no_source(e: &NestError) -> bool {
    matches!(e, NestError::Unavailable(why) if why.starts_with(NO_SOURCE))
}

/// How long a read of the settings stays fresh: a change applies on every
/// host within this.
const SETTINGS_TTL: Duration = Duration::from_secs(1);

fn io(e: std::io::Error) -> NestError {
    NestError::from_io(&e)
}

fn sql(e: rusqlite::Error) -> NestError {
    NestError::Io(format!("metadata: {e}"))
}

// Local to the host handling eviction: a gateway cannot mark another
// gateway. A proposal delayed past a restart is fenced by the listing it
// names, once listing IDs are active (ADR-107).
struct Retirement<'a> {
    vfs: &'a Vfs,
    copy: (nest_types::StoreId, ObjectKey),
}

impl Drop for Retirement<'_> {
    fn drop(&mut self) {
        self.vfs.retiring.lock().remove(&self.copy);
    }
}

/// RAII guard marking every copy on `store` as retiring on this holder while
/// `remove_disk --forget-copies` runs (#52724).
pub struct RetiringStore {
    vfs: Arc<Vfs>,
    store: nest_types::StoreId,
}

impl Drop for RetiringStore {
    fn drop(&mut self) {
        let mut map = self.vfs.retiring_stores.lock();
        if let Some(n) = map.get_mut(&self.store) {
            *n -= 1;
            if *n == 0 {
                map.remove(&self.store);
            }
        }
    }
}

/// Decrements the in-flight read count for a file when dropped.
struct Inflight<'a> {
    vfs: &'a Vfs,
    file: FileId,
}

impl Drop for Inflight<'_> {
    fn drop(&mut self) {
        let mut m = self.vfs.inflight.lock();
        if let Some(n) = m.get_mut(&self.file) {
            *n -= 1;
            if *n == 0 {
                m.remove(&self.file);
            }
        }
        drop(m);
        self.vfs.inflight_done.notify_waiters();
    }
}

/// What `Vfs::remove_tree` removed (or, dry run, would remove).
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct RemoveReport {
    pub files: u64,
    pub dirs: u64,
    pub errors: Vec<String>,
}

/// A directory entry with its attributes (`Vfs::readdir_plus`).
#[derive(Clone, Debug)]
pub struct DirEntryPlus {
    /// Cookie to continue the listing after this entry.
    pub offset: u64,
    pub name: Vec<u8>,
    pub attr: FileAttr,
    /// False when another host owns the file: the size here may be stale,
    /// so the kernel must not cache it.
    pub fresh: bool,
}

impl DirEntryPlus {
    fn new(offset: u64, name: &[u8], attr: FileAttr) -> Self {
        DirEntryPlus {
            offset,
            name: name.to_vec(),
            attr,
            fresh: true,
        }
    }
}

fn pread_into(f: &std::fs::File, offset: u64, buf: &mut [u8]) -> NestResult<usize> {
    let mut done = 0;
    while done < buf.len() {
        match f.read_at(&mut buf[done..], offset + done as u64) {
            Ok(0) => break,
            Ok(n) => done += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(io(e)),
        }
    }
    Ok(done)
}

fn pread(f: &std::fs::File, offset: u64, len: u32) -> NestResult<Vec<u8>> {
    let mut buf = vec![0u8; len as usize];
    let mut done = 0;
    while done < buf.len() {
        match f.read_at(&mut buf[done..], offset + done as u64) {
            Ok(0) => break,
            Ok(n) => done += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(io(e)),
        }
    }
    buf.truncate(done);
    Ok(buf)
}

/// Source of a file for [`Vfs::adopt_local`] / [`Vfs::adopt_local_at`].
#[derive(Clone)]
enum AdoptSrc {
    Path(std::path::PathBuf),
    At {
        dirfd: Arc<std::os::fd::OwnedFd>,
        name: std::ffi::CString,
        expect_dev_ino: Option<(u64, u64)>,
    },
}

impl Vfs {
    /// Create the VFS, register it as this node's DATA service and as an
    /// observer of ownership and session effects.
    pub fn new(d: Arc<DataNode>, cfg: VfsConfig) -> Arc<Vfs> {
        let vfs = Arc::new_cyclic(|weak| Vfs {
            read_peers: Default::default(),
            retiring: Default::default(),
            retiring_stores: Default::default(),
            ending: Default::default(),
            rt: tokio::runtime::Handle::try_current().ok(),
            local_read_bytes: AtomicU64::new(0),
            d: d.clone(),
            cfg,
            weak: weak.clone(),
            readers: Mutex::new(Vec::new()),
            handles: Mutex::new(HashMap::new()),
            next_fh: AtomicU64::new(1),
            owned: Mutex::new(HashMap::new()),
            usage: Arc::new(crate::usage::Usage::open(d.state_dir())),
            balancer: Arc::new(crate::balance::Balancer::default()),
            io: Arc::default(),
            disk_bps: Arc::new(AtomicU64::new(
                crate::diskprobe::load_for(d.state_dir(), d.store().root())
                    .map_or(0, |b| b.bytes_per_s),
            )),
            fences: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            serve_files: Mutex::new(HashMap::new()),
            replica_epoch: AtomicU64::new(0),
            queries: AtomicU64::new(0),
            archive_slots: Mutex::new(HashMap::new()),
            disk_slots: Mutex::new(HashMap::new()),
            inflight_done: tokio::sync::Notify::new(),
            fence_hooks: Mutex::new(Vec::new()),
            fabric: Mutex::new(None),
            lanes: Mutex::new(None),
            standby_bulk: Mutex::new(None),
            settings: Mutex::new((std::time::Instant::now() - SETTINGS_TTL, HashMap::new())),
        });
        d.meta().rpc().register(
            nest_rpc::service::DATA,
            Arc::new(DataService {
                vfs: Arc::downgrade(&vfs),
            }),
        );
        let weak = Arc::downgrade(&vfs);
        d.add_tap(Arc::new(move |index, e| {
            if let Some(v) = weak.upgrade() {
                v.on_effect(index, e);
            }
        }));
        // Ownerships granted before this VFS existed (startup) are finalized
        // by the data node; nothing to adopt here.
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(fold_usage(Arc::downgrade(&vfs)));
            tokio::spawn(roll_io_stats(Arc::downgrade(&vfs.io)));
            tokio::spawn(sweep_serve_files(Arc::downgrade(&vfs)));
            tokio::spawn(probe_disk(Arc::downgrade(&vfs)));
        }
        vfs
    }

    /// This host's file usage (ADR-028).
    pub fn usage(&self) -> &Arc<crate::usage::Usage> {
        &self.usage
    }

    /// What this host has learned about its read sources (ADR-030).
    pub fn io_report(&self) -> Vec<crate::balance::SourceReport> {
        self.balancer.report()
    }

    pub fn balancer(&self) -> &Arc<crate::balance::Balancer> {
        &self.balancer
    }

    /// This host's measured disk read rate, bytes/s (0 until measured).
    pub fn disk_read_bps(&self) -> u64 {
        self.disk_bps.load(Ordering::Relaxed)
    }

    /// Bytes read from each of this host's stores through sparknest: its
    /// primary, then each usable extra disk.
    pub fn store_reads(&self) -> Vec<(nest_types::StoreId, u64)> {
        std::iter::once((self.me().live_store(), self.d.store().read_bytes()))
            .chain(self.d.disks().iter().map(|d| (d.id, d.store.read_bytes())))
            .collect()
    }

    /// Each of this host's extra disks with its measured read rate
    /// (bytes/s, 0 until measured; ADR-073), kept beside its objects.
    pub fn disk_store_rates(&self) -> Vec<(nest_types::StoreId, u64)> {
        self.d
            .disks()
            .iter()
            .map(|d| {
                let b = crate::diskprobe::load(d.store.root()).map_or(0, |b| b.bytes_per_s);
                (d.id, b)
            })
            .collect()
    }

    /// Set the measured disk read rate (tests: in-process nodes share one
    /// disk, so their measured rates are alike).
    pub fn set_disk_read_bps(&self, bps: u64) {
        self.disk_bps.store(bps, Ordering::Relaxed);
    }

    /// Members that do not vote: off-grid hosts, on the LAN only (ADR-047).
    pub fn offgrid_hosts(&self) -> std::collections::HashSet<NodeId> {
        let m = self.d.meta().metrics().membership_config;
        let voters: std::collections::HashSet<u64> = m.membership().voter_ids().collect();
        m.nodes()
            .map(|(id, _)| *id)
            .filter(|id| !voters.contains(id))
            .map(NodeId)
            .collect()
    }

    /// This host's RDMA link rate, bytes/s (0 without a fabric).
    pub fn link_bps(&self) -> u64 {
        self.fabric().map_or(0, |f| f.link_bytes_per_s())
    }

    /// The other fabric hosts a STABLE generation can be read from over
    /// RDMA (`None`: none, or no fabric).
    fn route_for(&self, a: &FileAttr) -> Option<Route> {
        use crate::balance::Source;
        if a.gen_state != GenState::Stable || self.fabric().is_none() {
            return None;
        }
        let me = self.me();
        let offgrid = self.offgrid_hosts();
        let sources: Vec<Source> = self
            .q(|c| query::replicas(c, a.id))
            .ok()?
            .into_iter()
            .filter(|r| {
                r.generation == a.generation
                    && r.state == nest_types::ReplicaState::Live
                    && r.store.host().is_some_and(|h| h != me)
            })
            .filter_map(|r| r.store.host())
            // Off-grid hosts are not on the fabric: never part of a spread.
            .filter(|n| !offgrid.contains(n))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .map(Source::Peer)
            .collect();
        (!sources.is_empty()).then_some(Route { sources })
    }

    /// Recheck skipped hosts even when another copy keeps serving.
    fn recover_peer(&self, peer: NodeId) {
        if let Some(rt) = &self.rt {
            self.read_peers
                .recover(rt, self.rpc(), peer, self.d.lease());
        }
    }

    /// The handle's route for `a`'s generation, deciding it on first use.
    fn route(&self, h: &Handle, a: &FileAttr) -> Option<Route> {
        let mut r = h.route.lock();
        let mut route = match r.as_ref() {
            Some((g, route)) if *g == a.generation => route.clone(),
            _ => {
                let route = self.route_for(a);
                *r = Some((a.generation, route.clone()));
                route
            }
        }?;
        drop(r);
        // Reachability can change within a generation. Filter the copy
        // for this read, leaving the handle's cached route intact.
        let mut skipped = Vec::new();
        route.sources.retain(|s| match *s {
            crate::balance::Source::Peer(n) if self.read_peers.down(self.rpc(), n) => {
                skipped.push(n);
                false
            }
            crate::balance::Source::Peer(_) => true,
            crate::balance::Source::Local => false,
        });
        // With no alternative, leave the probe to the foreground read.
        if route.sources.is_empty() {
            return None;
        }
        for peer in skipped {
            self.recover_peer(peer);
        }
        Some(route)
    }

    /// Move a handle's byte counters into the usage table's pending batch.
    fn fold_handle(&self, h: &Handle) {
        let [l, r, a] = h.take_counts();
        self.usage.add_bytes(h.file, l, r, a);
    }

    /// Where `src` sits for usage accounting.
    /// Count bytes a handle read, by origin (usage) and host-wide (local).
    fn count_read(&self, h: &Handle, src: crate::usage::Source, n: u64) {
        if src == crate::usage::Source::Local {
            self.local_read_bytes.fetch_add(n, Ordering::Relaxed);
        }
        h.count(src, n);
    }

    /// A read with no copy here, ready to send without waiting:
    /// the frontend starts it and replies from `done`, which runs on the
    /// fabric's completion thread (no thread waits for the answer, and no
    /// trip through the runtime). `None`: use `read`.
    pub fn prepare_remote(&self, fh: u64, offset: u64, size: u32) -> Option<ScatteredRead> {
        let h = self.handle(fh).ok()?;
        let a = self.fast_attr(&h)?;
        if a.gen_state != GenState::Stable || self.read_source(&h, &a).is_some() {
            return None;
        }
        let fab = self.fabric()?;
        let peers = self.route(&h, &a)?.sources;
        let len = a.size.saturating_sub(offset).min(size as u64) as usize;
        let ticket = self
            .balancer
            .pick_affine(&peers, region_key(h.file, offset));
        let crate::balance::Source::Peer(node) = ticket.source() else {
            return None;
        };
        let reservation = fab.reserve(node, len.max(1))?;
        Some(ScatteredRead {
            vfs: self.arc(),
            h,
            generation: a.generation,
            offset,
            reservation,
            ticket,
        })
    }

    /// Attributes for a fast-path read: cached on the handle for STABLE
    /// generations (no query per page fault), else read.
    fn fast_attr(&self, h: &Handle) -> Option<FileAttr> {
        if let Some((a, at)) = h.stable_attr.lock().as_ref()
            && at.elapsed() < ATTR_TTL
        {
            return Some(a.clone());
        }
        let a = self.raw_attr(h.file).ok()?;
        if a.gen_state == GenState::Stable {
            *h.stable_attr.lock() = Some((a.clone(), std::time::Instant::now()));
        }
        Some(a)
    }

    /// Read latencies over the last 10 s, 1 min, 10 min.
    pub fn io_windows(&self) -> Vec<nest_fabric::iostats::Window> {
        self.io.windows()
    }

    /// Bytes read from this host's own disks (its primary and extra
    /// disks) through sparknest so far.
    pub fn local_read_bytes(&self) -> u64 {
        self.local_read_bytes.load(Ordering::Relaxed)
    }

    /// A host's own disks (ADR-073) are local reads; archives are not.
    fn source_kind(&self, src: &Arc<nest_store::ObjectStore>) -> crate::usage::Source {
        if Arc::ptr_eq(src, self.d.store()) || src.is_own_disk() {
            crate::usage::Source::Local
        } else {
            crate::usage::Source::Archive
        }
    }

    pub fn data(&self) -> &Arc<DataNode> {
        &self.d
    }

    /// Use `fabric` for remote reads, and serve its requests from here.
    pub fn attach_fabric(self: &Arc<Self>, fabric: Arc<nest_fabric::Fabric>) {
        let src: Arc<dyn nest_fabric::ReadSource> = self.clone();
        fabric.set_source(Arc::downgrade(&src));
        let sink: Arc<dyn nest_fabric::WriteSink> = self.clone();
        fabric.set_sink(Arc::downgrade(&sink));
        fabric.set_io_stats(self.io.clone());
        // The fabric holds Weaks; keep the trait objects alive with us.
        std::mem::forget(src);
        std::mem::forget(sink);
        *self.fabric.lock() = Some(fabric);
    }

    pub fn fabric(&self) -> Option<Arc<nest_fabric::Fabric>> {
        self.fabric.lock().clone()
    }

    /// Use `lanes` for reads to and from off-grid hosts, and serve their
    /// requests from here.
    pub fn attach_lanes(self: &Arc<Self>, lanes: Arc<nest_fabric::tcp::Lanes>) {
        let src: Arc<dyn nest_fabric::ReadSource> = self.clone();
        lanes.set_source(Arc::downgrade(&src));
        let sink: Arc<dyn nest_fabric::WriteSink> = self.clone();
        lanes.set_sink(Arc::downgrade(&sink));
        // The lanes hold Weaks; keep the trait objects alive with us.
        std::mem::forget(src);
        std::mem::forget(sink);
        *self.lanes.lock() = Some(lanes);
    }

    pub fn lanes(&self) -> Option<Arc<nest_fabric::tcp::Lanes>> {
        self.lanes.lock().clone()
    }

    /// Replace the transports this host sends with (serving is unchanged),
    /// returning the old ones: benchmarks compare paths with it.
    #[doc(hidden)]
    pub fn swap_transports(
        &self,
        fabric: Option<Arc<nest_fabric::Fabric>>,
        lanes: Option<Arc<nest_fabric::tcp::Lanes>>,
    ) -> (
        Option<Arc<nest_fabric::Fabric>>,
        Option<Arc<nest_fabric::tcp::Lanes>>,
    ) {
        (
            std::mem::replace(&mut *self.fabric.lock(), fabric),
            std::mem::replace(&mut *self.lanes.lock(), lanes),
        )
    }

    /// How to fetch whole chunks from `peer`: TCP lanes when either end is
    /// off the fabric, else RDMA with the standby lane behind it (ADR-057).
    /// `None`: one request at a time over the control connection.
    fn bulk_to(&self, peer: NodeId) -> Option<Arc<dyn crate::bulk::Bulk>> {
        let fabric = self.fabric();
        let lanes = self.lanes();
        if (fabric.is_none() || self.offgrid_hosts().contains(&peer))
            && let Some(l) = &lanes
            && l.connected(peer) > 0
        {
            return Some(l.clone());
        }
        let fabric = fabric?;
        Some(match self.standby() {
            Some(s) => s,
            None => fabric,
        })
    }

    /// RDMA with every peer's standby lane behind it, between fabric hosts
    /// (ADR-057); `None` without both.
    fn standby(&self) -> Option<Arc<crate::bulk::Standby>> {
        let (fabric, lanes) = (self.fabric()?, self.lanes()?);
        let mut cached = self.standby_bulk.lock();
        if let Some(s) = cached.as_ref()
            && Arc::ptr_eq(&s.fabric, &fabric)
            && Arc::ptr_eq(&s.lanes, &lanes)
        {
            return Some(s.clone());
        }
        let s = Arc::new(crate::bulk::Standby { fabric, lanes });
        *cached = Some(s.clone());
        Some(s)
    }

    /// Register a blocking page-cache invalidation run during fencing.
    pub fn add_fence_hook(&self, hook: FenceHook) {
        self.fence_hooks.lock().push(hook);
    }

    pub(crate) fn arc(&self) -> Arc<Vfs> {
        self.weak.upgrade().expect("Vfs used after drop")
    }

    /// Run a closure with a pooled read-only metadata connection.
    pub(crate) fn q<T>(&self, f: impl FnOnce(&Connection) -> rusqlite::Result<T>) -> NestResult<T> {
        self.queries.fetch_add(1, Ordering::Relaxed);
        let c = self.readers.lock().pop();
        let c = match c {
            Some(c) => c,
            None => self.d.meta().open_reader().map_err(sql)?,
        };
        let r = f(&c).map_err(sql);
        let mut pool = self.readers.lock();
        if pool.len() < 32 {
            pool.push(c);
        }
        r
    }

    pub(crate) fn raw_attr(&self, file: FileId) -> NestResult<FileAttr> {
        self.q(|c| query::getattr(c, file))?
            .ok_or(NestError::NotFound)
    }

    pub(crate) async fn propose(&self, cmd: Command) -> NestResult<Reply> {
        self.d.meta().propose(cmd).await
    }

    pub(crate) fn me(&self) -> NodeId {
        self.d.id()
    }

    pub(crate) fn rpc(&self) -> &nest_rpc::Rpc {
        self.d.meta().rpc()
    }

    async fn call(&self, peer: NodeId, req: &DataReq) -> NestResult<DataResp> {
        remote::call(self.rpc(), peer, req, self.cfg.rpc_timeout).await
    }

    // ------------------------------------------------------------ effects

    fn on_effect(&self, index: u64, e: &Effect) {
        if matches!(
            e,
            Effect::ReplicaInvalidated { .. }
                | Effect::ReplicaPublished { .. }
                | Effect::StoreAdopted { .. }
                | Effect::Finalized { .. }
                | Effect::OwnershipGranted { .. }
                | Effect::FileDeleted { .. }
        ) {
            self.replica_epoch.fetch_add(1, Ordering::SeqCst);
        }
        match e {
            // Deleted, evicted or superseded by a new owner's generation:
            // close it now so its space comes back with the last read still
            // holding it (ADR-057), not at the next sweep.
            Effect::ReplicaInvalidated {
                file,
                generation,
                store,
            } if store.host() == Some(self.me()) => {
                let key = ObjectKey::new(*file, *generation);
                let mut m = self.serve_files.lock();
                if m.get(&key).is_some_and(|e| e.store == *store) {
                    m.remove(&key);
                }
            }
            Effect::OwnershipGranted {
                file,
                owner,
                generation,
                epoch,
                from_gen,
            } if *owner == self.me() => {
                let (tx, rx) = watch::channel(false);
                self.fences.lock().insert((*file, *epoch), rx);
                let me = self.arc();
                let (file, generation, epoch) = (*file, *generation, *epoch);
                // A brand-new file has no older content anyone could read.
                let new_file = generation == Generation(1) && from_gen.is_none();
                let granted = Instant::now();
                tokio::spawn(async move {
                    if !new_file {
                        me.fence_cluster(file, generation, index, granted).await;
                    }
                    let _ = tx.send(true);
                    me.adopt_ownership(file, generation, epoch).await;
                });
            }
            Effect::SessionOpened { node, .. } if *node != self.me() => {
                if let Some(fabric) = self.fabric() {
                    fabric.peer_session_opened(*node);
                }
            }
            Effect::SessionExpired { node, .. } => {
                // That incarnation's handles are gone: drop its writers.
                let owned: Vec<(FileId, Arc<Owned>)> = self
                    .owned
                    .lock()
                    .iter()
                    .map(|(f, o)| (*f, o.clone()))
                    .collect();
                let me = self.arc();
                for (file, o) in owned {
                    let removed = {
                        let mut p = o.participants.lock();
                        let before = p.len();
                        p.retain(|(n, _)| n != node);
                        before != p.len()
                    };
                    if removed {
                        me.schedule_finalize(file);
                    }
                }
            }
            _ => {}
        }
    }

    /// Revocation (ADR-015): every other node acknowledges that it applied
    /// the grant at `index` and has no older read of `file` in progress, or
    /// we wait out its read lease.
    async fn fence_cluster(
        &self,
        file: FileId,
        generation: Generation,
        index: u64,
        granted: Instant,
    ) {
        let members: Vec<NodeId> = {
            let m = self.d.meta().metrics().membership_config;
            m.nodes()
                .map(|(id, _)| NodeId(*id))
                .filter(|n| *n != self.me())
                .collect()
        };
        let lease = self.d.lease();
        let req = DataReq::Fence {
            file,
            generation,
            index,
        };
        let acks = futures::future::join_all(members.iter().map(|n| {
            let req = &req;
            async move { remote::call(self.rpc(), *n, req, lease).await.is_ok() }
        }))
        .await;
        self.fence_local(file).await;
        if acks.iter().any(|ok| !ok) {
            // Unreachable nodes stop serving when their lease lapses.
            let until = granted + lease + Duration::from_millis(50);
            tokio::time::sleep_until(until.into()).await;
        }
    }

    /// Wait for this node's in-flight reads of `file` and drop page caches.
    async fn fence_local(&self, file: FileId) {
        loop {
            let notified = self.inflight_done.notified();
            if !self.inflight.lock().contains_key(&file) {
                break;
            }
            let _ = tokio::time::timeout(Duration::from_millis(50), notified).await;
        }
        let hooks = self.fence_hooks.lock().clone();
        if !hooks.is_empty() {
            let _ = tokio::task::spawn_blocking(move || {
                for h in hooks {
                    h(file);
                }
            })
            .await;
        }
    }

    /// Create the owner state for a grant (whoever proposed it) and settle it
    /// if no writer turns up.
    async fn adopt_ownership(&self, file: FileId, generation: Generation, epoch: Epoch) {
        match self.owned_state(file, generation, epoch).await {
            Ok(_) => self.schedule_finalize(file),
            Err(e) => tracing::debug!(%file, error = %e, "ownership ended before adoption"),
        }
    }

    // ------------------------------------------------------------ attributes

    /// Attributes as a caller on this node should see them: while a file is
    /// owned, size and mtime come from the owner's working object.
    pub async fn getattr(&self, file: FileId) -> NestResult<FileAttr> {
        let mut a = self.raw_attr(file)?;
        self.overlay_owned(&mut a).await;
        Ok(a)
    }

    /// `getattr` answered from this host's own state, without waiting:
    /// `None` when another host owns the file, whose live size takes a call
    /// (use `getattr`). Lets FUSE answer on the thread the request arrived on.
    pub fn getattr_now(&self, file: FileId) -> NestResult<Option<FileAttr>> {
        let mut a = self.raw_attr(file)?;
        Ok(self.overlay_local(&mut a).then_some(a))
    }

    /// `lookup` answered from this host's own state; `None` as for
    /// `getattr_now`.
    pub fn lookup_now(&self, parent: FileId, name: &[u8]) -> NestResult<Option<FileAttr>> {
        let mut a = self
            .q(|c| query::lookup_attr(c, parent, name))?
            .ok_or(NestError::NotFound)?;
        Ok(self.overlay_local(&mut a).then_some(a))
    }

    /// Overlay an owned file's live size and mtime when this host owns it.
    /// False when another host does: only it knows them.
    fn overlay_local(&self, a: &mut FileAttr) -> bool {
        let (GenState::Owned, Some(owner)) = (a.gen_state, a.owner) else {
            return true;
        };
        if owner != self.me() {
            return false;
        }
        let key = ObjectKey::new(a.id, a.generation);
        if let Ok((size, mtime)) = self.d.working_store(key).stat(key) {
            a.size = size;
            a.mtime = mtime;
        }
        true
    }

    async fn overlay_owned(&self, a: &mut FileAttr) {
        if self.overlay_local(a) {
            return;
        }
        let Some(owner) = a.owner else {
            return;
        };
        if self.read_peers.down(self.rpc(), owner) {
            self.recover_peer(owner);
            return;
        }
        let r = remote::call(
            self.rpc(),
            owner,
            &DataReq::Stat { file: a.id },
            Duration::from_secs(1),
        )
        .await;
        if let Ok(DataResp::Stat {
            generation,
            size,
            mtime,
        }) = r
            && generation == a.generation
        {
            a.size = size;
            a.mtime = mtime;
        }
    }

    pub async fn lookup(&self, parent: FileId, name: &[u8]) -> NestResult<FileAttr> {
        let mut a = self
            .q(|c| query::lookup_attr(c, parent, name))?
            .ok_or(NestError::NotFound)?;
        self.overlay_owned(&mut a).await;
        Ok(a)
    }

    pub fn readlink(&self, file: FileId) -> NestResult<Vec<u8>> {
        self.q(|c| query::readlink(c, file))?
            .ok_or(NestError::Invalid("not a symlink".into()))
    }

    /// Directory entries after `offset`. Offsets 1 and 2 are "." and "..";
    /// entry offsets are stable cookies (+2), valid across concurrent changes.
    pub fn readdir(
        &self,
        dir: FileId,
        offset: u64,
        limit: usize,
    ) -> NestResult<Vec<(u64, DirEntry)>> {
        let a = self.raw_attr(dir)?;
        if a.kind != FileKind::Directory {
            return Err(NestError::NotDir);
        }
        let mut out = Vec::new();
        if offset < 1 {
            out.push((
                1,
                DirEntry {
                    name: b".".to_vec(),
                    id: dir,
                    kind: FileKind::Directory,
                },
            ));
        }
        if offset < 2 {
            let parent = self
                .q(|c| query::dir_parent(c, dir))?
                .unwrap_or(FileId::ROOT);
            out.push((
                2,
                DirEntry {
                    name: b"..".to_vec(),
                    id: parent,
                    kind: FileKind::Directory,
                },
            ));
        }
        let after = offset.saturating_sub(2);
        for (cookie, e) in self.q(|c| query::readdir(c, dir, after, limit))? {
            out.push((cookie + 2, e));
        }
        Ok(out)
    }

    /// `readdir` with each entry's attributes (READDIRPLUS).
    pub fn readdir_plus(
        &self,
        dir: FileId,
        offset: u64,
        limit: usize,
    ) -> NestResult<Vec<DirEntryPlus>> {
        let a = self.raw_attr(dir)?;
        if a.kind != FileKind::Directory {
            return Err(NestError::NotDir);
        }
        let mut out = Vec::new();
        if offset < 2 {
            let parent = self
                .q(|c| query::dir_parent(c, dir))?
                .unwrap_or(FileId::ROOT);
            let pa = self.raw_attr(parent)?;
            if offset < 1 {
                out.push(DirEntryPlus::new(1, b".", a));
            }
            out.push(DirEntryPlus::new(2, b"..", pa));
        }
        let after = offset.saturating_sub(2);
        for (cookie, name, mut e) in self.q(|c| query::readdir_attrs(c, dir, after, limit))? {
            let fresh = self.overlay_local(&mut e);
            out.push(DirEntryPlus {
                offset: cookie + 2,
                name,
                attr: e,
                fresh,
            });
        }
        Ok(out)
    }

    // ------------------------------------------------------------ namespace

    fn attr_reply(r: Reply) -> NestResult<FileAttr> {
        match r {
            Reply::Attr(a) => Ok(a),
            other => Err(NestError::Io(format!("unexpected reply {other:?}"))),
        }
    }

    pub async fn mkdir(&self, parent: FileId, name: &[u8], perm: u32) -> NestResult<FileAttr> {
        Self::attr_reply(
            self.propose(Command::Mkdir {
                parent,
                name: name.to_vec(),
                perm,
                now: Timestamp::now(),
            })
            .await?,
        )
    }

    pub async fn symlink(
        &self,
        parent: FileId,
        name: &[u8],
        target: &[u8],
    ) -> NestResult<FileAttr> {
        Self::attr_reply(
            self.propose(Command::Symlink {
                parent,
                name: name.to_vec(),
                target: target.to_vec(),
                now: Timestamp::now(),
            })
            .await?,
        )
    }

    pub async fn link(&self, file: FileId, parent: FileId, name: &[u8]) -> NestResult<FileAttr> {
        let mut a = Self::attr_reply(
            self.propose(Command::Link {
                file,
                parent,
                name: name.to_vec(),
                now: Timestamp::now(),
            })
            .await?,
        )?;
        self.overlay_owned(&mut a).await;
        Ok(a)
    }

    pub async fn unlink(&self, parent: FileId, name: &[u8]) -> NestResult<()> {
        self.propose(Command::Unlink {
            parent,
            name: name.to_vec(),
            now: Timestamp::now(),
        })
        .await?;
        Ok(())
    }

    pub async fn rmdir(&self, parent: FileId, name: &[u8]) -> NestResult<()> {
        self.propose(Command::Rmdir {
            parent,
            name: name.to_vec(),
            now: Timestamp::now(),
        })
        .await?;
        Ok(())
    }

    /// Remove `name` from `parent`, a whole tree with `recursive`, many
    /// entries per Raft commit (children before their directory). One
    /// POSIX unlink per file costs a commit each; this costs one per
    /// `REMOVE_BATCH` entries. With `dry_run` nothing changes and the report
    /// counts what would go.
    pub async fn remove_tree(
        &self,
        parent: FileId,
        name: &[u8],
        recursive: bool,
        dry_run: bool,
    ) -> NestResult<RemoveReport> {
        const REMOVE_BATCH: usize = 512;
        let root = self
            .q(|c| query::lookup(c, parent, name))?
            .ok_or(NestError::NotFound)?;
        let root_kind = self.raw_attr(root)?.kind;
        let root_name = String::from_utf8_lossy(name).into_owned();
        // Post-order: every directory after everything inside it.
        let order: Vec<(FileId, Vec<u8>, bool, String)> = if root_kind == FileKind::Directory {
            if !recursive {
                return Err(NestError::Invalid(format!(
                    "{root_name} is a directory (use recursive)"
                )));
            }
            let name = name.to_vec();
            self.d
                .walk(move |c| {
                    let mut order = Vec::new();
                    // (dir, its parent, its name, its path, children listed?)
                    let mut stack = vec![(root, parent, name, root_name, false)];
                    while let Some((dir, dparent, dname, dpath, listed)) = stack.pop() {
                        if listed {
                            order.push((dparent, dname, true, dpath));
                            continue;
                        }
                        stack.push((dir, dparent, dname, dpath.clone(), true));
                        let mut after = 0u64;
                        loop {
                            let page = query::readdir(c, dir, after, 1024).map_err(sql)?;
                            if page.is_empty() {
                                break;
                            }
                            for (cookie, e) in page {
                                after = cookie;
                                let path = format!("{dpath}/{}", String::from_utf8_lossy(&e.name));
                                if e.kind == FileKind::Directory {
                                    stack.push((e.id, dir, e.name, path, false));
                                } else {
                                    order.push((dir, e.name, false, path));
                                }
                            }
                        }
                    }
                    Ok(order)
                })
                .await?
        } else {
            vec![(parent, name.to_vec(), false, root_name)]
        };
        let mut report = RemoveReport::default();
        if dry_run {
            for (_, _, is_dir, _) in &order {
                if *is_dir {
                    report.dirs += 1;
                } else {
                    report.files += 1;
                }
            }
            return Ok(report);
        }
        for chunk in order.chunks(REMOVE_BATCH) {
            let now = Timestamp::now();
            let cmds = chunk
                .iter()
                .map(|(p, n, is_dir, _)| {
                    if *is_dir {
                        Command::Rmdir {
                            parent: *p,
                            name: n.clone(),
                            now,
                        }
                    } else {
                        Command::Unlink {
                            parent: *p,
                            name: n.clone(),
                            now,
                        }
                    }
                })
                .collect();
            let results = match self.propose(Command::Batch(cmds)).await? {
                Reply::Batch(r) => r,
                other => return Err(NestError::Io(format!("unexpected {other:?}"))),
            };
            for ((_, _, is_dir, path), r) in chunk.iter().zip(results) {
                match r {
                    Ok(_) if *is_dir => report.dirs += 1,
                    Ok(_) => report.files += 1,
                    Err(e) => report.errors.push(format!("{path}: {e}")),
                }
            }
        }
        Ok(report)
    }

    pub async fn rename(
        &self,
        parent: FileId,
        name: &[u8],
        new_parent: FileId,
        new_name: &[u8],
        flags: RenameFlags,
    ) -> NestResult<()> {
        self.propose(Command::Rename {
            parent,
            name: name.to_vec(),
            new_parent,
            new_name: new_name.to_vec(),
            flags,
            now: Timestamp::now(),
        })
        .await?;
        Ok(())
    }

    /// Change permissions, times, and/or size. A size change is a content
    /// mutation and goes through ownership.
    pub async fn setattr(
        &self,
        file: FileId,
        perm: Option<u32>,
        size: Option<u64>,
        atime: Option<Timestamp>,
        mtime: Option<Timestamp>,
        fh: Option<u64>,
    ) -> NestResult<FileAttr> {
        if let Some(size) = size {
            self.truncate(file, size, fh).await?;
        }
        if perm.is_some() || atime.is_some() || mtime.is_some() {
            self.propose(Command::SetAttr {
                file,
                perm,
                atime,
                mtime,
                now: Timestamp::now(),
            })
            .await?;
        }
        if let Some(mtime) = mtime {
            // While this node owns the file its mtime comes from the working
            // object: keep that in step so the change survives finalize.
            let a = self.raw_attr(file)?;
            if a.gen_state == GenState::Owned && a.owner == Some(self.me()) {
                let key = ObjectKey::new(file, a.generation);
                let f = self.d.working_store(key).open_write(key).map_err(io)?;
                f.set_times(std::fs::FileTimes::new().set_modified(mtime.as_system_time()))
                    .map_err(io)?;
            }
        }
        self.getattr(file).await
    }

    pub async fn seal(&self, file: FileId, sealed: bool) -> NestResult<FileAttr> {
        if !sealed {
            self.isolate_before_unseal(file).await?;
        }
        Self::attr_reply(
            self.propose(Command::Seal {
                file,
                sealed,
                now: Timestamp::now(),
            })
            .await?,
        )
    }

    /// Before unsealing a file, ensure every live replica whose underlying
    /// store object shares an inode (`st_nlink > 1`, for example a sealed
    /// no-copy import per ADR-096) is atomically isolated into a private inode
    /// (O(1) reflink on btrfs/XFS or free-space-checked copy on ext4/tmpfs)
    /// and synced before writes become permitted (#52798).
    async fn isolate_before_unseal(&self, file: FileId) -> NestResult<()> {
        let a = self.raw_attr(file)?;
        if a.kind != FileKind::Regular || !a.sealed || a.gen_state != GenState::Stable {
            return Ok(());
        }
        let key = ObjectKey::new(file, a.generation);
        let stores = self.live_stores(&a)?;
        for store in stores {
            if store.host() == Some(self.me()) {
                self.isolate_local_replica(store, key).await?;
            } else if let Some(peer) = store.host() {
                self.isolate_remote_replica(peer, store, key).await?;
            } else if let Some((_, cfg)) = self.d.archive_row(store) {
                if cfg.gateways.contains(&self.me()) {
                    self.isolate_local_replica(store, key).await?;
                } else {
                    let mut last = NestError::Unavailable(format!(
                        "no reachable gateway to isolate archive store {store} before unsealing"
                    ));
                    let mut done = false;
                    for g in cfg.gateways {
                        match self.isolate_remote_replica(g, store, key).await {
                            Ok(()) => {
                                done = true;
                                break;
                            }
                            Err(e @ NestError::Unavailable(_)) => last = e,
                            Err(e) => return Err(e),
                        }
                    }
                    if !done {
                        return Err(last);
                    }
                }
            }
        }
        Ok(())
    }

    async fn isolate_local_replica(
        &self,
        store: nest_types::StoreId,
        key: ObjectKey,
    ) -> NestResult<()> {
        if store.host().is_some_and(|h| h != self.me()) {
            return Err(NestError::Invalid(format!(
                "store {store} does not belong to node {}",
                self.me()
            )));
        }
        let st = self.d.store_for(store).ok_or_else(|| {
            NestError::Unavailable(format!(
                "store {store} is not mounted on node {}; cannot isolate before unseal",
                self.me()
            ))
        })?;
        let outcome = tokio::task::spawn_blocking(move || st.isolate_if_shared(key))
            .await
            .map_err(|e| NestError::Io(e.to_string()))?
            .map_err(io)?;
        if matches!(
            outcome,
            nest_store::IsolateOutcome::Reflinked | nest_store::IsolateOutcome::Copied { .. }
        ) {
            let mut m = self.serve_files.lock();
            if m.get(&key).is_some_and(|e| e.store == store) {
                m.remove(&key);
            }
        }
        Ok(())
    }

    async fn isolate_remote_replica(
        &self,
        peer: NodeId,
        store: nest_types::StoreId,
        key: ObjectKey,
    ) -> NestResult<()> {
        let req = DataReq::IsolateReplica {
            file: key.file,
            generation: key.generation,
            store,
        };
        let resp = match nest_rpc::typed::call(
            self.rpc(),
            peer,
            nest_rpc::service::DATA,
            &req,
            self.cfg.copy_wait,
        )
        .await
        {
            Err(nest_rpc::RpcError::Remote(_)) => {
                return Err(NestError::Unavailable(format!(
                    "node {peer} does not support unseal inode isolation yet; upgrade it before unsealing"
                )));
            }
            other => other.map_err(remote::rpc_err)?,
        };
        match resp {
            DataResp::Done => Ok(()),
            DataResp::Err(e) => Err(e),
            other => Err(NestError::Io(format!("unexpected response {other:?}"))),
        }
    }

    // ------------------------------------------------------------ ownership

    /// Owner state for `(file, generation, epoch)` on this node, creating it
    /// from the prepared working object if needed.
    async fn owned_state(
        &self,
        file: FileId,
        generation: Generation,
        epoch: Epoch,
    ) -> NestResult<Arc<Owned>> {
        let existing = self.owned.lock().get(&file).cloned();
        if let Some(o) = existing
            && o.epoch == epoch
        {
            return Ok(o);
        }
        let key = ObjectKey::new(file, generation);
        tokio::time::timeout(Duration::from_secs(10), self.d.wait_ready(key))
            .await
            .map_err(|_| NestError::Unavailable("working object not ready".into()))?;
        let (store_id, store) = self.d.working_store_id(key);
        let st = store.clone();
        let f = tokio::task::spawn_blocking(move || {
            // Defense-in-depth (#52798): never open a shared-inode store object
            // (`st_nlink > 1`) for mutation.
            st.isolate_if_shared(key)?;
            st.open_write(key)
        })
        .await
        .expect("blocking task")
        .map_err(io)?;
        let fenced = self
            .fences
            .lock()
            .get(&(file, epoch))
            .cloned()
            // No grant observed by this process (e.g. restarted): fencing
            // already happened before the restart or startup settles it.
            .unwrap_or_else(|| watch::channel(true).1);
        let o = Arc::new(Owned {
            key,
            epoch,
            store,
            store_id,
            file: Arc::new(f),
            participants: Mutex::new(HashSet::new()),
            open: tokio::sync::RwLock::new(true),
            activity: AtomicU64::new(0),
            append: Mutex::new(()),
            fenced,
        });
        let mut owned = self.owned.lock();
        let entry = owned.entry(file).or_insert_with(|| o.clone());
        if entry.epoch != epoch {
            *entry = o;
        }
        Ok(entry.clone())
    }

    /// Where mutations of `file` must go right now, taking ownership if the
    /// file is STABLE. `discard` means the old content is not needed
    /// (O_TRUNC, truncate to zero), so this node can own it without a copy.
    async fn route_mutation(
        &self,
        file: FileId,
        discard: bool,
    ) -> NestResult<(NodeId, Generation, Epoch)> {
        for _ in 0..16 {
            let a = self.raw_attr(file)?;
            match a.kind {
                FileKind::Regular => {}
                FileKind::Directory => return Err(NestError::IsDir),
                FileKind::Symlink => return Err(NestError::Invalid("not a regular file".into())),
            }
            if let (GenState::Owned, Some(owner)) = (a.gen_state, a.owner) {
                return Ok((owner, a.generation, a.epoch));
            }
            if a.sealed {
                return Err(NestError::NotPermitted("file is sealed".into()));
            }
            let owner = match self.choose_owner(&a, discard).await {
                Ok(o) => o,
                // The holder may already see another writer's grant
                // while our local metadata still predates it.
                Err(NestError::Stale) => {
                    self.refresh().await;
                    continue;
                }
                // A grant also retires the copies we tried to promote.
                // Preserve the holder's error if the file did not change.
                Err(e) => {
                    self.refresh().await;
                    if self.attr_moved(&a)? {
                        continue;
                    }
                    return Err(e);
                }
            };
            let r = self
                .propose(Command::AcquireOwner {
                    file,
                    node: owner,
                    expect_gen: a.generation,
                    truncate: discard && owner == self.me(),
                    now: Timestamp::now(),
                })
                .await;
            match r {
                Ok(_) | Err(NestError::Stale) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(NestError::Busy("ownership kept changing".into()))
    }

    /// Whether `file`'s generation or its state changed since `a` was read.
    fn attr_moved(&self, a: &FileAttr) -> NestResult<bool> {
        let now = self.raw_attr(a.id)?;
        Ok(now.generation != a.generation || now.gen_state != a.gen_state)
    }

    /// Prefer this node (it holds the content, or the content is being
    /// discarded), then a reachable node with a verified primary. During
    /// rolling upgrades an older holder may require copying the file here.
    async fn choose_owner(&self, a: &FileAttr, discard: bool) -> NestResult<NodeId> {
        let me = self.me();
        if discard || a.size == 0 {
            return Ok(me);
        }
        // Held only on one of this host's disks: that copy becomes the
        // working object once it is in the live store (ADR-073).
        if self.holds_live(a)
            && self.pull_to_live(a).await.is_ok()
            && matches!(
                self.confirm_store(a, me.live_store(), me).await,
                Ok(Probe::Confirmed)
            )
        {
            return Ok(me);
        }
        // A holder can be an archive gateway or serve only an extra
        // disk. Only a primary replica can become the working object.
        let stores = self.live_stores(a)?;
        let mut legacy = false;
        let mut disks = Vec::new();
        for h in self.remote_hosts(a, &stores) {
            if !stores.contains(&h.live_store()) {
                disks.push(h);
            } else {
                match self.confirm_store(a, h.live_store(), h).await {
                    Ok(Probe::Confirmed) => return Ok(h),
                    Ok(Probe::Unsupported) => legacy = true,
                    Err(_) => {}
                }
            }
        }
        // Give a local disk copy longer than a ping, and only make it
        // when no reachable primary can take the write directly.
        let req = DataReq::PrepareOwner {
            file: a.id,
            generation: a.generation,
        };
        let mut last_error = NestError::Unavailable("no reachable node holds this file".into());
        for h in disks {
            match remote::call(self.rpc(), h, &req, COPY_RECOVERY_WAIT).await {
                Ok(DataResp::Done) => match self.confirm_store(a, h.live_store(), h).await {
                    Ok(Probe::Confirmed) => return Ok(h),
                    Ok(Probe::Unsupported) => legacy = true,
                    Err(e) => last_error = e,
                },
                Ok(_) => last_error = NestError::Io(format!("unexpected reply from node {h}")),
                Err(e) => last_error = e,
            }
        }
        // 0.10.2 cannot identify the store behind Read. Its answer may
        // come from a disk or archive even if that primary is missing.
        // Only for a legacy writer, copy first and verify our own primary.
        if legacy {
            self.replicate_here(a.id).await?;
            if matches!(
                self.confirm_store(a, me.live_store(), me).await?,
                Probe::Confirmed
            ) {
                return Ok(me);
            }
        }
        Err(last_error)
    }

    /// Nodes holding a live copy of the current generation, this node last,
    /// rotated by file id to spread load.
    /// The hosts this node would read `file` from, in order. For tests and
    /// diagnostics.
    #[doc(hidden)]
    pub fn read_order(&self, file: FileId) -> NestResult<Vec<NodeId>> {
        let mut sources = self.holders(&self.raw_attr(file)?)?;
        sources.sort_by_cached_key(|&peer| self.read_peers.down(self.rpc(), peer));
        Ok(sources)
    }

    /// The file at namespace path `path`, following symlinks (a snapshot
    /// entry resolves to its blob).
    pub fn resolve_path(&self, path: &str) -> NestResult<Option<FileId>> {
        self.q(|c| query::resolve_follow(c, path.as_bytes()))
    }

    /// Open `generation` of `file` for a push source to read (ADR-063): the
    /// same checks as serving a read, without pinning the descriptor in
    /// `serve_files` (a push stream keeps `PushObject` open across its reads
    /// of the file and drops it right after, so a large manifest does not
    /// exhaust `RLIMIT_NOFILE`). Blocking.
    pub fn push_open(&self, file: FileId, generation: Generation) -> NestResult<PushObject> {
        let a = self.raw_attr(file)?;
        if a.generation != generation {
            return Err(NestError::Stale);
        }
        let key = ObjectKey::new(file, generation);
        let Some(src) = self.local_source(&a) else {
            return Err(NestError::Unavailable(if self.d.lease_valid() {
                "no copy of that generation here".into()
            } else {
                "not serving right now (this host could not confirm with the cluster in time)"
                    .into()
            }));
        };
        let buffered = Arc::new(src.open_read(key).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                tracing::warn!(
                    file = file.0,
                    generation = generation.0,
                    "asked for a copy that vanished since the check"
                );
                NestError::Stale
            } else {
                io(e)
            }
        })?);
        // The same object, direct, where the store's filesystem allows it.
        let direct = src.open_read_direct(key).map_err(|e| e.to_string());
        Ok(PushObject {
            buffered,
            direct,
            size: a.size,
        })
    }

    /// Where a push load can read `a`'s generation (ADR-063): each live
    /// copy as (store, the host that reads it, how far: 0 a fabric host's
    /// store or this host's, 1 an archive, 2 an off-grid host's). An
    /// archive is read by this host when it is a gateway, else by its
    /// first answering gateway. This host's own copy counts only if it can serve it.
    pub fn push_holders(&self, a: &FileAttr) -> NestResult<Vec<(nest_types::StoreId, NodeId, u8)>> {
        let me = self.me();
        let offgrid = self.offgrid_hosts();
        let replicas = self.q(|c| query::replicas(c, a.id))?;
        let mut out = Vec::new();
        for r in replicas
            .iter()
            .filter(|r| r.generation == a.generation && r.state == nest_types::ReplicaState::Live)
        {
            if crate::is_archive(r.store) {
                let Some((_, cfg)) = self.d.archive_row(r.store) else {
                    continue;
                };
                if cfg.gateways.contains(&me) {
                    out.push((r.store, me, 1));
                } else {
                    out.extend(cfg.gateways.into_iter().map(|h| (r.store, h, 1)));
                }
                continue;
            }
            let Some(host) = r.store.host() else { continue };
            if host == me
                && self
                    .d
                    .servable_local(ObjectKey::new(a.id, a.generation))
                    .is_none_or(|(s, _)| s != r.store)
            {
                continue;
            }
            out.push((r.store, host, if offgrid.contains(&host) { 2 } else { 0 }));
        }
        Ok(out)
    }

    /// Which of `hosts` answer (ADR-101), asked all at once. This host does.
    /// Another counts as off once two pings found nothing at its address
    /// (no route, refused, no answer to the connect), or when `limit` is
    /// over: until then every other failure is asked again, for a loaded
    /// host may take seconds, or drop a connection it was slow to set up.
    pub(crate) async fn answering(
        &self,
        hosts: impl IntoIterator<Item = NodeId>,
        limit: Duration,
    ) -> std::collections::HashSet<NodeId> {
        /// Between a ping that failed and the next.
        const PAUSE: Duration = Duration::from_millis(500);
        let me = self.me();
        let ping: bytes::Bytes = nest_rpc::encode(&DataReq::Ping)
            .expect("a ping encodes")
            .into();
        futures::future::join_all(hosts.into_iter().map(|h| {
            let ping = ping.clone();
            async move {
                if h == me {
                    return Some(h);
                }
                let until = tokio::time::Instant::now() + limit;
                let mut nothing_there = 0;
                loop {
                    let left = until.saturating_duration_since(tokio::time::Instant::now());
                    if left.is_zero() {
                        return None;
                    }
                    let r = self
                        .rpc()
                        .call(h, nest_rpc::service::DATA, ping.clone(), left)
                        .await;
                    match r {
                        Ok(b) if matches!(nest_rpc::decode(&b), Ok(DataResp::Done)) => {
                            return Some(h);
                        }
                        Err(e) if !e.may_be_up() => nothing_there += 1,
                        _ => {}
                    }
                    if nothing_there == 2 {
                        return None;
                    }
                    tokio::time::sleep(PAUSE.min(left)).await;
                }
            }
        }))
        .await
        .into_iter()
        .flatten()
        .collect()
    }

    /// The push source could not read its own copy. Try other holders
    /// once in normal read order, always requesting the planned generation.
    pub(crate) async fn push_read_any(
        &self,
        file: FileId,
        generation: Generation,
        off: u64,
        len: usize,
    ) -> NestResult<PushRead> {
        let attr = self.raw_attr(file)?;
        if attr.generation != generation || attr.gen_state != GenState::Stable || !attr.sealed {
            return Err(NestError::Stale);
        }
        let mut last = NestError::Unavailable("no other copy".into());
        for peer in self.read_order(file)? {
            match self.push_read_from(peer, file, generation, off, len).await {
                Ok(b) => return Ok(PushRead::Buffered(b)),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// `push_read_any` from one host: in bulk, else over the control
    /// connection.
    async fn push_read_from(
        &self,
        peer: NodeId,
        file: FileId,
        generation: Generation,
        off: u64,
        len: usize,
    ) -> NestResult<Vec<u8>> {
        /// Bytes per request on the control connection.
        const PIECE: usize = 4 << 20;
        let gone = || NestError::Unavailable(format!("node {peer} unreachable"));
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            let (at, want) = (off + out.len() as u64, (len - out.len()).min(PIECE));
            if let Some(bulk) = self.bulk_to(peer) {
                let read = bulk_exact(bulk, peer, file, generation, at, want as u32);
                match self.checked_read(peer, read).await.ok_or_else(gone)? {
                    Ok(b) if b.len() == want => {
                        out.extend_from_slice(&b);
                        continue;
                    }
                    Err(NestError::Stale) => return Err(NestError::Stale),
                    // Bulk trouble: the control connection for this piece.
                    _ => {}
                }
            }
            let req = DataReq::Read {
                file,
                generation,
                offset: at,
                len: want as u32,
            };
            match self.control_read(peer, req).await.ok_or_else(gone)?? {
                DataResp::Data(b) if b.len() == want => out.extend_from_slice(&b),
                DataResp::Data(b) => {
                    return Err(NestError::Io(format!(
                        "short read at {at}: {} of {want} bytes",
                        b.len()
                    )));
                }
                other => return Err(NestError::Io(format!("unexpected response {other:?}"))),
            }
        }
        Ok(out)
    }

    /// Open `generation` of `file` from store `store` of this host (its own,
    /// or an archive it is a gateway of) for a push source; as `push_open`.
    pub fn push_open_from(
        &self,
        store: nest_types::StoreId,
        file: FileId,
        generation: Generation,
    ) -> NestResult<PushObject> {
        if store == self.me().live_store() {
            return self.push_open(file, generation);
        }
        if store.is_disk() {
            let a = self.raw_attr(file)?;
            if a.generation != generation {
                return Err(NestError::Stale);
            }
            let key = ObjectKey::new(file, generation);
            let st = match self.d.servable_local(key) {
                Some((s, st)) if s == store => st,
                _ => {
                    return Err(NestError::Unavailable(
                        "that disk does not serve this copy here".into(),
                    ));
                }
            };
            let buffered = Arc::new(st.open_read(key).map_err(io)?);
            let direct = st.open_read_direct(key).map_err(|e| e.to_string());
            return Ok(PushObject {
                buffered,
                direct,
                size: a.size,
            });
        }
        let a = self.raw_attr(file)?;
        if a.generation != generation {
            return Err(NestError::Stale);
        }
        let key = ObjectKey::new(file, generation);
        let arch = self.d.servable_archive(store, key).ok_or_else(|| {
            NestError::Unavailable("that archive does not serve this copy here".into())
        })?;
        let buffered = Arc::new(arch.store.open_read(key).map_err(io)?);
        let direct = arch.store.open_read_direct(key).map_err(|e| e.to_string());
        Ok(PushObject {
            buffered,
            direct,
            size: a.size,
        })
    }

    /// Whether this host's own store holds a live copy of `a`'s generation.
    pub fn holds_live(&self, a: &FileAttr) -> bool {
        self.d
            .servable_local(ObjectKey::new(a.id, a.generation))
            .is_some()
    }

    /// The local file behind `file`'s current generation (ADR-096), stat'ed
    /// now: only for a sealed, stable regular file whose copy this host
    /// serves from its own disks under a valid lease, the same before and
    /// after the stat. Anything else, including the copy going away while
    /// it is looked at, is NotFound: never a remote copy, an archive or an
    /// open descriptor standing in for the file on disk. An observation, not
    /// a hold: the copy may be evicted or the file rewritten right after.
    /// Blocking (a stat): call it off the async executor.
    pub fn backing(&self, file: FileId) -> NestResult<Backing> {
        use std::os::unix::fs::MetadataExt;
        let current = || {
            let a = self.raw_attr(file)?;
            if a.kind != FileKind::Regular
                || !a.sealed
                || a.nlink == 0
                || a.gen_state != GenState::Stable
            {
                return Err(NestError::NotFound);
            }
            Ok(a)
        };
        let a = current()?;
        let key = ObjectKey::new(file, a.generation);
        let (store, objects) = self.d.servable_local(key).ok_or(NestError::NotFound)?;
        let m = match std::fs::symlink_metadata(objects.path(key)) {
            Ok(m) => m,
            // Evicted between the check and the stat.
            Err(e) if matches!(e.kind(), std::io::ErrorKind::NotFound) => {
                return Err(NestError::NotFound);
            }
            Err(e) => return Err(NestError::Io(format!("stat of the local copy: {e}"))),
        };
        let after = current()?;
        if !m.is_file()
            || m.len() != a.size
            || m.nlink() == 0
            || after.generation != a.generation
            || after.size != a.size
            || self.d.servable_local(key).map(|(s, _)| s) != Some(store)
        {
            return Err(NestError::NotFound);
        }
        Ok(Backing {
            node: self.d.id().0,
            file_id: file.0,
            generation: a.generation.0,
            size: m.len(),
            st_dev: m.dev(),
            st_ino: m.ino(),
            st_nlink: m.nlink(),
        })
    }

    /// Where `file`'s current generation can be read from: every live copy,
    /// named, with what kind of store holds it. Read-only; for the mount's
    /// placement attributes.
    pub fn copies(&self, file: FileId) -> NestResult<(FileAttr, Vec<Copy>)> {
        let a = self.raw_attr(file)?;
        let (replicas, stores) = self.q(|c| Ok((query::replicas(c, a.id)?, query::stores(c)?)))?;
        let offgrid = self.offgrid_hosts();
        let mut out: Vec<Copy> = replicas
            .into_iter()
            .filter(|r| r.generation == a.generation && r.state == nest_types::ReplicaState::Live)
            .filter_map(|r| {
                let s = stores.iter().find(|s| s.id == r.store)?;
                let host = r.store.host();
                let kind = if host.is_none() {
                    CopyKind::Archive
                } else if host == Some(self.me()) {
                    CopyKind::Local
                } else if host.is_some_and(|n| offgrid.contains(&n)) {
                    CopyKind::Offgrid
                } else {
                    CopyKind::Fabric
                };
                Some(Copy {
                    store: s.name.clone(),
                    kind,
                })
            })
            .collect();
        out.sort_by(|x, y| (x.kind, &x.store).cmp(&(y.kind, &y.store)));
        Ok((a, out))
    }

    /// The cluster as metadata knows it, without asking any host: members
    /// (this host marked, off-grid ones flagged), the leader, and archive
    /// stores with their gateways. For the mount root's attribute.
    pub fn cluster(&self) -> NestResult<serde_json::Value> {
        let stores = self.q(query::stores)?;
        let m = self.d.meta().metrics().membership_config;
        let offgrid = self.offgrid_hosts();
        let name = |n: NodeId| {
            stores
                .iter()
                .find(|s| s.id == n.live_store())
                .map_or_else(|| format!("node{}", n.0), |s| s.name.clone())
        };
        let hosts: Vec<_> = m
            .nodes()
            .map(|(id, _)| {
                let n = NodeId(*id);
                serde_json::json!({
                    "name": name(n),
                    "node": n.0,
                    "offgrid": offgrid.contains(&n),
                    "me": n == self.me(),
                })
            })
            .collect();
        let archives: Vec<_> = stores
            .iter()
            .filter(|s| crate::is_archive(s.id))
            .map(|s| {
                let gateways: Vec<String> =
                    serde_json::from_str::<crate::local::ArchiveConfig>(&s.config)
                        .map(|c| c.gateways.into_iter().map(name).collect())
                        .unwrap_or_default();
                serde_json::json!({"name": s.name, "gateways": gateways})
            })
            .collect();
        Ok(serde_json::json!({
            "me": name(self.me()),
            "leader": self.d.meta().leader().map(name),
            "hosts": hosts,
            "archives": archives,
        }))
    }

    fn live_stores(&self, a: &FileAttr) -> NestResult<Vec<nest_types::StoreId>> {
        Ok(self
            .q(|c| query::replicas(c, a.id))?
            .into_iter()
            .filter(|r| r.generation == a.generation && r.state == nest_types::ReplicaState::Live)
            .map(|r| r.store)
            .collect())
    }

    fn remote_hosts(&self, a: &FileAttr, stores: &[nest_types::StoreId]) -> Vec<NodeId> {
        let mut nodes: Vec<NodeId> = stores
            .iter()
            .filter_map(|s| s.host())
            .filter(|n| *n != self.me())
            .collect();
        // A host with copies on two of its disks is one holder.
        nodes.sort();
        nodes.dedup();
        if !nodes.is_empty() {
            let k = (a.id.0 as usize) % nodes.len();
            nodes.rotate_left(k);
        }
        // Off-grid holders answer over TCP: after every fabric holder (a
        // stable sort keeps the rotation within each group).
        let offgrid = self.offgrid_hosts();
        nodes.sort_by_key(|n| offgrid.contains(n));
        nodes
    }

    fn holders(&self, a: &FileAttr) -> NestResult<Vec<NodeId>> {
        let stores = self.live_stores(a)?;
        let mut nodes = self.remote_hosts(a, &stores);
        // Archive copies are read through their gateways, after live copies.
        for store in stores.into_iter().filter(|s| crate::is_archive(*s)) {
            if let Some((_, cfg)) = self.d.archive_row(store) {
                for g in cfg.gateways {
                    if g != self.me() && !nodes.contains(&g) {
                        nodes.push(g);
                    }
                }
            }
        }
        Ok(nodes)
    }

    /// Finalize after the linger unless someone writes or joins meanwhile.
    fn schedule_finalize(&self, file: FileId) {
        let Some(o) = self.owned.lock().get(&file).cloned() else {
            return;
        };
        if !o.participants.lock().is_empty() {
            return;
        }
        let seen = o.activity.load(Ordering::SeqCst);
        let me = self.arc();
        tokio::spawn(async move {
            tokio::time::sleep(me.cfg.finalize_linger).await;
            let idle = |o: &Owned| {
                o.participants.lock().is_empty() && o.activity.load(Ordering::SeqCst) == seen
            };
            if !idle(&o) {
                return;
            }
            let mut open = o.open.write().await;
            if !*open || !idle(&o) {
                return;
            }
            *open = false;
            let drop_state = |me: &Vfs| {
                let mut owned = me.owned.lock();
                if owned.get(&file).is_some_and(|x| Arc::ptr_eq(x, &o)) {
                    owned.remove(&file);
                }
                me.fences.lock().remove(&(file, o.epoch));
            };
            // A stable file must be durable on its holder (ADR-026).
            let f = o.file.clone();
            if let Err(e) = tokio::task::spawn_blocking(move || f.sync_data())
                .await
                .expect("blocking task")
            {
                tracing::error!(key = ?o.key, error = %e, "fdatasync before finalize failed");
                *open = true;
                return;
            }
            let (size, mtime) = match o.store.stat(o.key) {
                Ok(s) => s,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    drop_state(&me); // deleted while lingering
                    return;
                }
                Err(e) => {
                    tracing::error!(key = ?o.key, error = %e, "stat before finalize failed");
                    *open = true;
                    return;
                }
            };
            let r = me
                .propose(me.d.finalize_on(file, o.epoch, o.key.generation, size, mtime, o.store_id))
                .await;
            drop_state(&me);
            me.d.working_done(o.key);
            if let Err(e) = r
                && !matches!(e, NestError::NotFound | NestError::Stale)
            {
                tracing::warn!(%file, error = %e, "finalize failed; startup reconciliation will settle it");
            }
        });
    }

    // ------------------------------------------------------------ owner side

    /// Apply a mutation as owner. `writer` joins the epoch.
    async fn owner_mutate(
        &self,
        file: FileId,
        epoch: Epoch,
        writer: Option<Writer>,
        op: OwnerOp,
    ) -> NestResult<DataResp> {
        let a = self.raw_attr(file)?;
        if a.gen_state != GenState::Owned || a.owner != Some(self.me()) || a.epoch != epoch {
            return Err(NestError::Stale);
        }
        let o = self.owned_state(file, a.generation, epoch).await?;
        let mut fenced = o.fenced.clone();
        fenced
            .wait_for(|f| *f)
            .await
            .map_err(|_| NestError::Unavailable("fence abandoned".into()))?;
        if let Some(w) = writer {
            o.participants.lock().insert(w);
        }
        let guard = o.open.read().await;
        if !*guard {
            return Err(NestError::Stale); // finalized under us
        }
        if let OwnerOp::Write { data, .. } = &op
            && let Err(e) = o.store.reserve_room(data.len() as u64)
        {
            if e.raw_os_error() == Some(libc::ENOSPC) && self.d.has_held_deletes() {
                self.d.drain_ops().await;
                o.store.reserve_room(data.len() as u64).map_err(io)?;
            } else {
                return Err(io(e));
            }
        }
        o.activity.fetch_add(1, Ordering::SeqCst);
        let f = o.file.clone();
        let o2 = o.clone();
        let resp = tokio::task::spawn_blocking(move || -> std::io::Result<DataResp> {
            match op {
                OwnerOp::Write {
                    append: true, data, ..
                } => {
                    // The owner chooses an append's offset: the end, now.
                    let _end = o2.append.lock();
                    f.write_all_at(&data, f.metadata()?.len())?;
                    Ok(DataResp::Written(data.len() as u32))
                }
                OwnerOp::Write { offset, data, .. } => {
                    f.write_all_at(&data, offset)?;
                    Ok(DataResp::Written(data.len() as u32))
                }
                OwnerOp::Truncate(size) => {
                    f.set_len(size)?;
                    Ok(DataResp::Done)
                }
                OwnerOp::Fsync { data_only } => {
                    if data_only {
                        f.sync_data()?;
                    } else {
                        f.sync_all()?;
                    }
                    Ok(DataResp::Done)
                }
            }
        })
        .await
        .expect("blocking task")
        .map_err(io)?;
        drop(guard);
        if writer.is_none() && matches!(resp, DataResp::Done) && o.participants.lock().is_empty() {
            // truncate(2) without a handle: nothing will close it.
            self.schedule_finalize(file);
        }
        Ok(resp)
    }

    /// A write from another host, however it arrived (the control
    /// connection, an RDMA pull, a TCP lane): one path, one set of checks.
    async fn owner_write(&self, op: nest_fabric::WriteOp, data: bytes::Bytes) -> NestResult<u32> {
        let resp = self
            .owner_mutate(
                op.file,
                op.epoch,
                Some(op.writer),
                OwnerOp::Write {
                    offset: op.offset,
                    append: op.append,
                    data,
                },
            )
            .await?;
        match resp {
            DataResp::Written(n) => Ok(n),
            other => Err(NestError::Io(format!("unexpected response {other:?}"))),
        }
    }

    async fn owner_leave(&self, file: FileId, epoch: Epoch, writer: Writer) {
        let o = self.owned.lock().get(&file).cloned();
        if let Some(o) = o
            && o.epoch == epoch
            && o.participants.lock().remove(&writer)
        {
            self.schedule_finalize(file);
        }
    }

    async fn owner_fsync(&self, file: FileId, epoch: Epoch, data_only: bool) -> NestResult<()> {
        self.owner_mutate(file, epoch, None, OwnerOp::Fsync { data_only })
            .await?;
        let o = self
            .owned
            .lock()
            .get(&file)
            .cloned()
            .ok_or(NestError::Stale)?;
        let (size, mtime) = o.store.stat(o.key).map_err(io)?;
        match self
            .propose(Command::SyncOwned {
                file,
                epoch,
                size,
                mtime,
            })
            .await
        {
            Ok(_) | Err(NestError::Stale) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Serve another node's data request.
    pub(crate) async fn serve(&self, _peer: NodeId, req: DataReq) -> DataResp {
        let r = match req {
            DataReq::Read {
                file,
                generation,
                offset,
                len,
            } => self
                .serve_read(file, generation, offset, len)
                .await
                .map(DataResp::Data),
            DataReq::Write {
                file,
                epoch,
                writer,
                offset,
                append,
                data,
            } => self
                .owner_write(
                    nest_fabric::WriteOp {
                        file,
                        epoch,
                        writer,
                        offset,
                        append,
                    },
                    data.into(),
                )
                .await
                .map(DataResp::Written),
            DataReq::Truncate {
                file,
                epoch,
                writer,
                size,
            } => {
                self.owner_mutate(file, epoch, writer, OwnerOp::Truncate(size))
                    .await
            }
            DataReq::Leave {
                file,
                epoch,
                writer,
            } => {
                self.owner_leave(file, epoch, writer).await;
                Ok(DataResp::Done)
            }
            DataReq::Fsync {
                file,
                epoch,
                data_only,
            } => self
                .owner_fsync(file, epoch, data_only)
                .await
                .map(|_| DataResp::Done),
            DataReq::Stat { file } => self.serve_stat(file),
            DataReq::Fence {
                file,
                generation: _,
                index,
            } => {
                let applied =
                    tokio::time::timeout(self.d.lease(), self.d.meta().wait_applied(index)).await;
                match applied {
                    Ok(Ok(())) => {
                        self.fence_local(file).await;
                        Ok(DataResp::Done)
                    }
                    _ => Err(NestError::Unavailable("not caught up".into())),
                }
            }
            DataReq::Ping => Ok(DataResp::Done),
            DataReq::ProbeReplica {
                file,
                generation,
                store,
                size,
            } => self
                .probe_replica(ObjectKey::new(file, generation), store, size)
                .await
                .map(DataResp::Data),
            DataReq::IsolateReplica {
                file,
                generation,
                store,
            } => self
                .isolate_local_replica(store, ObjectKey::new(file, generation))
                .await
                .map(|()| DataResp::Done),
            DataReq::PrepareOwner { file, generation } => match self.raw_attr(file) {
                Ok(a)
                    if a.generation == generation
                        && a.gen_state == GenState::Stable
                        && !a.sealed =>
                {
                    self.pull_to_live(&a).await.map(|_| DataResp::Done)
                }
                Ok(_) => Err(NestError::Stale),
                Err(e) => Err(e),
            },
        };
        r.unwrap_or_else(DataResp::Err)
    }

    fn serve_stat(&self, file: FileId) -> NestResult<DataResp> {
        let a = self.raw_attr(file)?;
        if a.gen_state != GenState::Owned || a.owner != Some(self.me()) {
            return Err(NestError::Stale);
        }
        let key = ObjectKey::new(file, a.generation);
        let (size, mtime) = self.d.working_store(key).stat(key).map_err(io)?;
        Ok(DataResp::Stat {
            generation: a.generation,
            size,
            mtime,
        })
    }

    fn track(&self, file: FileId) -> Inflight<'_> {
        *self.inflight.lock().entry(file).or_default() += 1;
        Inflight { vfs: self, file }
    }

    /// The object holding exactly `generation` of `file`, if this node may
    /// serve it right now (the rule every remote read goes through).
    /// Where this node can read `a`'s current generation locally: its live
    /// store (owned here, or a servable live copy) or an archive store it is
    /// a gateway for.
    fn local_source(&self, a: &FileAttr) -> Option<Arc<nest_store::ObjectStore>> {
        self.local_store(a).map(|(_, st)| st)
    }

    /// `local_source`, with the store's id.
    fn local_store(
        &self,
        a: &FileAttr,
    ) -> Option<(nest_types::StoreId, Arc<nest_store::ObjectStore>)> {
        let key = ObjectKey::new(a.id, a.generation);
        match (a.gen_state, a.owner) {
            (GenState::Owned, Some(o)) if o == self.me() => Some(self.d.working_store_id(key)),
            (GenState::Stable, _) => {
                // The live store, or one of this host's disks (ADR-073).
                self.queries.fetch_add(1, Ordering::Relaxed);
                if let Some(local) = self.d.servable_local(key) {
                    return Some(local);
                }
                let replicas = self.q(|c| query::replicas(c, a.id)).ok()?;
                replicas
                    .into_iter()
                    .filter(|r| r.generation == a.generation && crate::is_archive(r.store))
                    .find_map(|r| {
                        let arch = self.d.servable_archive(r.store, key)?;
                        Some((r.store, arch.store.clone()))
                    })
            }
            _ => None,
        }
    }

    /// Where this node reads `a` for itself: its live store, or a local
    /// archive copy only when no other node holds a live one. A live copy
    /// over the fabric (5–15 GB/s) beats an archive disk (a SATA SSD or a
    /// NAS share); the archive stays the fallback when those holders fail.
    fn own_read_source(&self, a: &FileAttr) -> Option<Arc<nest_store::ObjectStore>> {
        self.own_read_store(a).map(|(_, st)| st)
    }

    fn own_read_store(
        &self,
        a: &FileAttr,
    ) -> Option<(nest_types::StoreId, Arc<nest_store::ObjectStore>)> {
        let (id, src) = self.local_store(a)?;
        if self.is_own_disk(&src) || !self.live_elsewhere(a) {
            Some((id, src))
        } else {
            None
        }
    }

    /// `own_read_source` for a read through `h`, without metadata queries
    /// while nothing about any copy changed: the handle remembers the
    /// answer per generation (`LocalPick`), and a remembered copy is
    /// re-checked in memory (lease, fences, its disk still mounted) on
    /// every read.
    fn read_source(&self, h: &Handle, a: &FileAttr) -> Option<Arc<nest_store::ObjectStore>> {
        if a.gen_state != GenState::Stable {
            return self.own_read_source(a);
        }
        let key = ObjectKey::new(a.id, a.generation);
        let epoch = self.replica_epoch.load(Ordering::SeqCst);
        let remembered = h
            .local
            .lock()
            .as_ref()
            .filter(|p| {
                p.generation == a.generation && p.epoch == epoch && p.at.elapsed() < ATTR_TTL
            })
            .map(|p| p.src.clone());
        match remembered {
            Some(None) => return None,
            Some(Some((id, st))) if self.still_local(id, key) => return Some(st),
            // Unmounted, fenced or the lease lapsed since: decide again.
            _ => {}
        }
        // The epoch is read before the queries: a change committed while
        // they run leaves this answer tagged with the older epoch.
        let src = self.own_read_store(a);
        *h.local.lock() = Some(LocalPick {
            generation: a.generation,
            epoch,
            at: std::time::Instant::now(),
            src: src.clone(),
        });
        src.map(|(_, st)| st)
    }

    /// A copy found servable may still be served: in memory only.
    fn still_local(&self, store: nest_types::StoreId, key: ObjectKey) -> bool {
        self.d.may_serve_now(store, key)
            && (store == self.me().live_store()
                || (store.is_disk() && self.d.disk(store).is_some())
                || (crate::is_archive(store) && self.d.archive(store).is_some()))
    }

    /// Metadata queries this VFS has run so far.
    pub fn metadata_queries(&self) -> u64 {
        self.queries.load(Ordering::Relaxed)
    }

    /// Whether `src` is this host's live store or one of its disks (not an
    /// archive it is a gateway for).
    fn is_own_disk(&self, src: &Arc<nest_store::ObjectStore>) -> bool {
        Arc::ptr_eq(src, self.d.store())
            || self.d.disks().iter().any(|d| Arc::ptr_eq(src, &d.store))
    }

    /// Whether another node holds a live (non-archive) copy of `a`'s generation.
    fn live_elsewhere(&self, a: &FileAttr) -> bool {
        let me = self.me();
        self.q(|c| query::replicas(c, a.id))
            .map(|rs| {
                rs.iter().any(|r| {
                    r.generation == a.generation
                        && r.state == nest_types::ReplicaState::Live
                        && r.store.host().is_some_and(|h| h != me)
                })
            })
            .unwrap_or(false)
    }

    /// The open object to serve `generation` of `file` from, cached for
    /// STABLE generations (a remote read used to cost two queries, a stat
    /// and an open per request).
    fn serve_file(&self, file: FileId, generation: Generation) -> NestResult<Arc<std::fs::File>> {
        let key = ObjectKey::new(file, generation);
        if let Some(f) = self.cached_serve_file(key) {
            return Ok(f);
        }
        let a = self.raw_attr(file)?;
        let f = Arc::new(self.servable_object(file, generation)?);
        if a.gen_state == GenState::Stable
            && let Some((store, _)) = self.d.servable_local(key)
        {
            let mut m = self.serve_files.lock();
            m.retain(|_, e| e.live());
            if m.len() >= SERVE_FILES_MAX {
                m.clear();
            }
            let now = std::time::Instant::now();
            m.insert(
                key,
                ServeEntry {
                    file: f.clone(),
                    store,
                    opened: now,
                    used: now,
                },
            );
        }
        Ok(f)
    }

    /// Close served objects not used within `SERVE_TTL`, or open longer
    /// than `SERVE_MAX_AGE`. An open file keeps its disk space after it is
    /// deleted: a spread import's staging copies (served to their new hosts,
    /// then removed here) once filled raptor's disk because entries were
    /// only swept past `SERVE_FILES_MAX`. Fencing closes them at once
    /// (`on_effect`); this catches anything else.
    fn sweep_serve_files(&self) {
        self.serve_files.lock().retain(|_, e| e.live());
    }

    /// Objects kept open for serving (for tests and diagnostics).
    pub fn serving_open(&self) -> usize {
        self.serve_files.lock().len()
    }

    fn cached_serve_file(&self, key: ObjectKey) -> Option<Arc<std::fs::File>> {
        let (f, store) = match self.serve_files.lock().get_mut(&key) {
            Some(e) if e.live() => {
                e.used = std::time::Instant::now();
                (e.file.clone(), e.store)
            }
            _ => return None,
        };
        self.d.may_serve_now(store, key).then_some(f)
    }

    fn servable_object(&self, file: FileId, generation: Generation) -> NestResult<std::fs::File> {
        let a = self.raw_attr(file)?;
        if a.generation != generation {
            return Err(NestError::Stale);
        }
        let key = ObjectKey::new(file, generation);
        let Some(src) = self.local_source(&a) else {
            return Err(NestError::Unavailable(if self.d.lease_valid() {
                "no copy of that generation here".into()
            } else {
                "not serving right now (this host could not confirm with the cluster in time)"
                    .into()
            }));
        };
        src.open_read(key).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                tracing::warn!(
                    file = file.0,
                    generation = generation.0,
                    "asked for a copy that vanished since the check"
                );
                NestError::Stale // invalidated since the check
            } else {
                io(e)
            }
        })
    }

    /// Read bytes of exactly `generation` from this node, if it may serve it.
    async fn serve_read(
        &self,
        file: FileId,
        generation: Generation,
        offset: u64,
        len: u32,
    ) -> NestResult<Vec<u8>> {
        let _t = self.track(file);
        let f = self.servable_object(file, generation)?;
        tokio::task::spawn_blocking(move || pread(&f, offset, len))
            .await
            .expect("blocking task")
    }

    // ------------------------------------------------------------ open/close

    fn new_handle(&self, file: FileId, flags: i32) -> u64 {
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        let acc = flags & oflags::ACCMODE;
        let h = Arc::new(Handle {
            file,
            writable: acc == oflags::WRONLY || acc == oflags::RDWR,
            append: flags & oflags::APPEND != 0,
            reader: Mutex::new(None),
            lock_owners: Mutex::new(HashSet::new()),
            remote: Mutex::new(None),
            read_bytes: Default::default(),
            route: Mutex::new(None),
            stable_attr: Mutex::new(None),
            local: Mutex::new(None),
        });
        self.handles.lock().insert(fh, h);
        self.d.handle_opened(file);
        fh
    }

    fn handle(&self, fh: u64) -> NestResult<Arc<Handle>> {
        self.handles
            .lock()
            .get(&fh)
            .cloned()
            .ok_or(NestError::Invalid("bad file handle".into()))
    }

    /// `pinned`: the file is marked always passthrough (ADR-053).
    fn choose_mode(&self, a: &FileAttr, writable: bool, pinned: bool) -> OpenMode {
        if a.sealed && !writable && a.gen_state == GenState::Stable {
            let key = ObjectKey::new(a.id, a.generation);
            let allowed = pinned
                || match self.cfg.passthrough {
                    // The daemon reads a local copy from local disk anyway
                    // (ADR-065): the kernel does it best.
                    Passthrough::Always | Passthrough::Sole => true,
                    Passthrough::Never => false,
                };
            if allowed
                && let Some((_, st)) = self.d.servable_local(key)
                && let Ok(f) = st.open_read(key)
            {
                return OpenMode::Passthrough(f);
            }
            return OpenMode::Cached;
        }
        OpenMode::Direct
    }

    pub async fn open(&self, file: FileId, flags: i32) -> NestResult<(u64, OpenMode)> {
        let a = self.raw_attr(file)?;
        match a.kind {
            FileKind::Regular => {}
            FileKind::Directory => return Err(NestError::IsDir),
            FileKind::Symlink => return Err(NestError::Invalid("open of a symlink".into())),
        }
        if a.nlink == 0 {
            return Err(NestError::NotFound);
        }
        let acc = flags & oflags::ACCMODE;
        let writable = acc == oflags::WRONLY || acc == oflags::RDWR;
        if writable && a.sealed {
            return Err(NestError::NotPermitted("file is sealed".into()));
        }
        self.d.wait_caught_up(self.cfg.catch_up_wait).await;
        self.usage.record_open(file);
        let mut pinned = false;
        if !writable && let Ok((_, always)) = self.q(|c| query::read_hints(c, file)) {
            pinned = always;
        }
        let mode = self.choose_mode(&a, writable, pinned);
        let fh = self.new_handle(file, flags);
        if writable && flags & oflags::TRUNC != 0 {
            let r = self.truncate(file, 0, Some(fh)).await;
            if let Err(e) = r {
                self.release(fh, None).await;
                return Err(e);
            }
        }
        Ok((fh, mode))
    }

    pub async fn create(
        &self,
        parent: FileId,
        name: &[u8],
        perm: u32,
        flags: i32,
    ) -> NestResult<(FileAttr, u64, OpenMode)> {
        let r = self
            .propose(Command::Create {
                parent,
                name: name.to_vec(),
                perm,
                node: self.me(),
                exclusive: flags & oflags::EXCL != 0,
                now: Timestamp::now(),
            })
            .await?;
        let Reply::Created(cr) = r else {
            return Err(NestError::Io(format!("unexpected reply {r:?}")));
        };
        if !cr.created {
            let (fh, mode) = self.open(cr.attr.id, flags).await?;
            return Ok((self.getattr(cr.attr.id).await?, fh, mode));
        }
        let fh = self.new_handle(cr.attr.id, flags);
        let o = self
            .owned_state(cr.attr.id, cr.attr.generation, cr.attr.epoch)
            .await?;
        o.participants.lock().insert((self.me(), fh));
        Ok((cr.attr, fh, OpenMode::Direct))
    }

    /// Close a handle. `lock_owner` is set for flock-style releases.
    pub async fn release(&self, fh: u64, lock_owner: Option<u64>) {
        let Some(h) = self.handles.lock().remove(&fh) else {
            return;
        };
        self.fold_handle(&h);
        let owners: Vec<u64> = h.lock_owners.lock().drain().chain(lock_owner).collect();
        for owner in owners {
            self.release_locks(h.file, owner).await;
        }
        let me = (self.me(), fh);
        let local = self
            .owned
            .lock()
            .get(&h.file)
            .map(|o| o.participants.lock().remove(&me))
            .unwrap_or(false);
        if local {
            self.schedule_finalize(h.file);
        }
        let remote = *h.remote.lock();
        if let Some((owner, epoch)) = remote {
            let _ = self
                .call(
                    owner,
                    &DataReq::Leave {
                        file: h.file,
                        epoch,
                        writer: me,
                    },
                )
                .await;
        }
        self.d.handle_closed(h.file);
    }

    /// close(2) on some descriptor: POSIX drops the process's fcntl locks.
    pub async fn flush(&self, fh: u64, lock_owner: u64) -> NestResult<()> {
        let h = self.handle(fh)?;
        if h.lock_owners.lock().remove(&lock_owner) {
            self.release_locks(h.file, lock_owner).await;
        }
        Ok(())
    }

    /// An application's `fsync` (`data_only`: `fdatasync`). The owner's
    /// object gets the same call; then the metadata the file depends on is
    /// made durable on a majority (ADR-026). Stable content was already
    /// synced when it became stable.
    pub async fn fsync(&self, fh: u64, data_only: bool) -> NestResult<()> {
        let h = self.handle(fh)?;
        let a = self.raw_attr(h.file)?;
        match (a.gen_state, a.owner) {
            (GenState::Owned, Some(o)) if o == self.me() => {
                self.owner_fsync(h.file, a.epoch, data_only).await?
            }
            (GenState::Owned, Some(o)) => {
                match self
                    .call(
                        o,
                        &DataReq::Fsync {
                            file: h.file,
                            epoch: a.epoch,
                            data_only,
                        },
                    )
                    .await
                {
                    // Stale: finalized meanwhile, which syncs the object.
                    Ok(_) | Err(NestError::Stale) => {}
                    Err(e) => return Err(e),
                }
            }
            _ => {}
        }
        self.sync_metadata().await
    }

    /// Make every namespace change this node has seen durable in `meta.sqlite`
    /// and `raft.sqlite` on a majority of voters (`fsync`/`fsyncdir`, replica
    /// evictions, and `--move` imports).
    pub async fn sync_metadata(&self) -> NestResult<()> {
        self.d.meta().sync_barrier().await
    }

    // ------------------------------------------------------------ data

    /// Read through a handle. A read that finds no copy it may serve (the
    /// lease lapsed, the leader changing) retries
    /// until the cluster's read recovery wait is spent (ADR-056): a model
    /// load would rather stall through an election than fail. If a fresh
    /// quorum barrier still leaves only offline holders, free the reply
    /// slot: FUSE over io_uring has a fixed number per CPU. Only a holder that
    /// answered a moment ago is waited for, as it may be restarting
    /// (ADR-099). A read that stays `Stale` met a rewrite its owner has not
    /// carried out yet, and retries for one lease (ADR-056).
    pub async fn read(&self, fh: u64, offset: u64, size: u32) -> NestResult<Vec<u8>> {
        self.read_for(0, fh, offset, size).await
    }

    /// `read` for thread `tid` (0: unknown), which nobody waits for once it
    /// is being killed: the kernel would keep it until the reply.
    pub async fn read_for(&self, tid: u32, fh: u64, offset: u64, size: u32) -> NestResult<Vec<u8>> {
        // A host that comes and goes holds no read for longer than one
        // restart.
        let start = Instant::now();
        let give_up = start + self.cfg.restart_wait;
        // When the read first failed, anew after a restart, and when first
        // as Stale, which never moves: one read, one limit.
        let (mut failed, mut stale) = (None, None);
        let (mut pause, mut stale_pause) = (READ_PAUSE, STALE_PAUSE);
        let (mut recovering, mut restarted) = (false, false);
        loop {
            let r = self.read_once(fh, offset, size, recovering).await;
            let first_try = !recovering;
            recovering = true;
            match r {
                Err(ReadFailure::Offline(e, holders)) => {
                    if !self.wait_for_restart(tid, fh, &holders, give_up).await {
                        // A quick rejection can be based entirely on probes
                        // sent before this read. Allow one short round on
                        // open sockets, in parallel, after the quorum check.
                        let limit = (self.d.lease() / 3).min(2 * RESTART_CHECK);
                        let left = limit.saturating_sub(start.elapsed());
                        if first_try
                            && !left.is_zero()
                            && !self.abandoned(tid)
                            && self.read_peers.any_fresh(self.rpc(), &holders, left).await
                            && !self.abandoned(tid)
                        {
                            continue;
                        }
                        return Err(e);
                    }
                    // Back, it may take a moment until it serves.
                    restarted = true;
                    (failed, pause) = (None, READ_PAUSE);
                }
                Ok(bytes) => return Ok(bytes),
                Err(ReadFailure::Fs(e @ (NestError::Unavailable(_) | NestError::Stale))) => {
                    let now = Instant::now();
                    let first = *failed.get_or_insert(now);
                    let wait = Duration::from_millis(self.setting(Setting::ReadRecoveryWait));
                    let (until, pause, longest) = if e == NestError::Stale {
                        let lease = self.d.lease();
                        let mut until =
                            (*stale.get_or_insert(now) + lease).min(first + wait.max(lease));
                        if restarted {
                            until = until.min(give_up);
                        }
                        (until, &mut stale_pause, Duration::from_millis(200))
                    } else {
                        (first + wait, &mut pause, Duration::from_millis(500))
                    };
                    if now >= until || self.abandoned(tid) {
                        return Err(e);
                    }
                    tracing::debug!(fh, error = %e, "read found no servable copy; retrying");
                    tokio::time::sleep((*pause).min(until - now)).await;
                    if self.abandoned(tid) {
                        return Err(e);
                    }
                    *pause = (*pause * 2).min(longest);
                }
                Err(ReadFailure::Fs(e)) => return Err(e),
            }
        }
    }

    /// Wait while one of `holders`, none of which answers, may only be
    /// restarting: until `restart_wait` after the last answer of any of
    /// them, and no later than `give_up`. True once it is worth reading
    /// again: one answers, or the file has a copy elsewhere.
    async fn wait_for_restart(
        &self,
        tid: u32,
        fh: u64,
        holders: &[NodeId],
        give_up: Instant,
    ) -> bool {
        let over = || {
            let last = holders.iter().filter_map(|h| self.rpc().last_answer(*h));
            last.max().map(|t| t + self.cfg.restart_wait)
        };
        let left = |until: Option<Instant>| {
            until.map_or(Duration::ZERO, |t| {
                t.saturating_duration_since(Instant::now())
            })
        };
        // Waiting reads share one ping per host. It goes on for the others
        // when one of them leaves, but not past the wait: a read that comes
        // then must be able to ask again.
        let ask = || async {
            tokio::time::sleep(RESTART_CHECK).await;
            let limit = self.d.lease().min(left(over()));
            let pings = holders.iter().map(|h| {
                let ping = self.read_peers.reconfirm(self.rpc(), *h, limit);
                Box::pin(async move { ping.await.unwrap_or(false).then_some(()).ok_or(()) })
            });
            futures::future::select_ok(pings).await.is_ok()
        };
        let mut answered = Box::pin(ask());
        loop {
            let left = left(over().map(|t| t.min(give_up)));
            if left.is_zero() || self.abandoned(tid) {
                return false;
            }
            // A ping may hang for a lease: look at the rest meanwhile.
            tokio::select! {
                back = &mut answered => {
                    if back && Instant::now() < give_up && !self.abandoned(tid) {
                        return true;
                    }
                    answered = Box::pin(ask());
                }
                _ = tokio::time::sleep(RESTART_CHECK.min(left)) => {
                    // A healthy copy that turns up in the last moment is
                    // used: better than EIO. `give_up` still ends the wait.
                    if !self.abandoned(tid) && self.servable_without(fh, holders) {
                        return true;
                    }
                }
            }
        }
    }

    /// Whether the file behind `fh` has a copy none of `holders` has, as far
    /// as this host knows now.
    fn servable_without(&self, fh: u64, holders: &[NodeId]) -> bool {
        let Ok(h) = self.handle(fh) else { return false };
        let Ok(a) = self.raw_attr(h.file) else {
            return false;
        };
        self.read_source(&h, &a).is_some()
            || self
                .remote_sources(&a)
                .is_ok_and(|s| s.iter().any(|n| !holders.contains(n)))
    }

    /// The hosts a read of this file can go to: its owner while it is being
    /// written, else those with a copy.
    fn remote_sources(&self, a: &FileAttr) -> NestResult<Vec<NodeId>> {
        match (a.gen_state, a.owner) {
            (GenState::Owned, Some(o)) => Ok(vec![o]),
            _ => self.holders(a),
        }
    }

    /// Whether nobody needs the answer to thread `tid`'s request any more: this
    /// daemon is ending, which has to answer every read first, or the thread
    /// is being killed.
    fn abandoned(&self, tid: u32) -> bool {
        self.ending.load(Ordering::SeqCst) || being_killed(tid)
    }

    /// The daemon is ending: requests waiting for another host give up.
    pub fn end_waits(&self) {
        self.ending.store(true, Ordering::SeqCst);
    }

    /// The file an open handle reads, if it is still open.
    pub fn handle_file(&self, fh: u64) -> Option<FileId> {
        self.handle(fh).ok().map(|h| h.file)
    }

    /// A file's path from the mount root (any one of its names), for logs.
    pub fn path_string(&self, file: FileId) -> Option<String> {
        self.q(|c| query::path_of(c, file))
            .ok()
            .flatten()
            .map(|p| String::from_utf8_lossy(&p).into_owned())
    }

    /// The error for a file none of whose holders answers: by name, so
    /// people know which host to bring back.
    fn all_down(&self, holders: &[NodeId]) -> NestError {
        let names: Vec<String> = holders.iter().map(|n| self.host_name(*n)).collect();
        NestError::Unavailable(format!(
            "every host holding this file is unreachable: {}",
            names.join(", ")
        ))
    }

    /// A host's registered name (its id as a fallback).
    fn host_name(&self, n: NodeId) -> String {
        self.q(query::stores)
            .ok()
            .and_then(|s| s.into_iter().find(|s| s.id == n.live_store()))
            .map_or_else(|| format!("node {n}"), |s| s.name)
    }

    /// The current value of a cluster-wide setting (its default unless set).
    pub fn setting(&self, s: Setting) -> u64 {
        let mut g = self.settings.lock();
        if g.0.elapsed() >= SETTINGS_TTL {
            if let Ok(rows) = self.q(query::settings) {
                g.1 = rows.into_iter().collect();
            }
            g.0 = std::time::Instant::now();
        }
        g.1.get(s.name())
            .copied()
            .unwrap_or_else(|| s.default_value())
    }

    /// A transport can appear connected long after a host goes silent.
    /// Race a slow operation against a ping, never against a fixed disk
    /// deadline. On a failed probe release the reader but drain the
    /// transport normally: TCP pending counts, QP setup, and RDMA slot
    /// ownership all outlive the FUSE reply.
    async fn checked_read<T: Send + 'static>(
        &self,
        peer: NodeId,
        read: impl Future<Output = NestResult<T>> + Send + 'static,
    ) -> Option<NestResult<T>> {
        let lease = self.d.lease();
        let mut read = Box::pin(read);
        let reply = match tokio::time::timeout(lease, &mut read).await {
            Ok(reply) => reply,
            Err(_) => tokio::select! {
                biased;
                reply = &mut read => reply,
                alive = self.read_peers.probe(self.rpc(), peer, lease) => {
                    if !alive {
                        tokio::spawn(read);
                        return None;
                    }
                    read.await
                },
            },
        };
        if matches!(reply, Err(NestError::Unavailable(_)))
            && !self.read_peers.probe(self.rpc(), peer, lease).await
        {
            return None;
        }
        Some(reply)
    }

    async fn control_read(&self, peer: NodeId, req: DataReq) -> Option<NestResult<DataResp>> {
        let rpc = self.rpc().clone();
        let timeout = self.cfg.rpc_timeout;
        self.checked_read(peer, async move {
            remote::call(&rpc, peer, &req, timeout).await
        })
        .await
    }

    async fn read_once(
        &self,
        fh: u64,
        offset: u64,
        size: u32,
        recovering: bool,
    ) -> Result<Vec<u8>, ReadFailure> {
        let h = self.handle(fh)?;
        let mut last = NestError::Unavailable("no copy reachable".into());
        for attempt in 0..6 {
            let refreshed = attempt > 0 || recovering;
            let reconfirm = recovering || (refreshed && !self.d.lease_valid());
            if refreshed {
                // On ADR-056 retries re-establish quorum first. Repeated
                // probes while isolated would extend every peer's backoff.
                if !self.refresh().await {
                    return Err(last.into());
                }
            }
            let a = self.raw_attr(h.file)?;
            let key = ObjectKey::new(h.file, a.generation);
            if let Some(src) = self.read_source(&h, &a) {
                let _t = self.track(h.file);
                let f = {
                    let mut r = h.reader.lock();
                    match r.as_ref() {
                        Some((k, f)) if *k == key => f.clone(),
                        _ => match src.open_read(key) {
                            Ok(f) => {
                                let f = Arc::new(f);
                                *r = Some((key, f.clone()));
                                f
                            }
                            // Invalidated since the check: the generation
                            // moved, so refresh and route again.
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                                last = NestError::Stale;
                                continue;
                            }
                            Err(e) => return Err(io(e).into()),
                        },
                    }
                };
                let kind = self.source_kind(&src);
                let (r, took) = tokio::task::spawn_blocking(move || {
                    let t = std::time::Instant::now();
                    (pread(&f, offset, size), t.elapsed())
                })
                .await
                .expect("blocking task");
                if let Ok(b) = &r {
                    if kind == crate::usage::Source::Local {
                        self.io
                            .record(nest_fabric::iostats::Kind::Disk, size as u64, took);
                        src.count_read(b.len() as u64);
                    }
                    self.count_read(&h, kind, b.len() as u64);
                }
                return r.map_err(Into::into);
            }
            // A stable generation's size is final: a read at or past its
            // end is answered here, with no trip to a holder.
            if a.gen_state == GenState::Stable && offset >= a.size {
                return Ok(Vec::new());
            }
            let mut probed_offline = None;
            // No local copy: each read exactly as asked (the kernel reads
            // ahead, ADR-065), from whichever copy is least busy.
            if a.gen_state == GenState::Stable
                && let Some(route) = self.route(&h, &a)
                && let Some(fab) = self.fabric()
            {
                // Cold and recovered peers must be able to pair again
                // even if another holder already has a working link.
                let mut peers = route.sources;
                peers.retain(|s| {
                    matches!(s, crate::balance::Source::Peer(n)
                    if !fab.link_failed(*n))
                });
                if !peers.is_empty() {
                    let ticket = self
                        .balancer
                        .pick_affine(&peers, region_key(h.file, offset));
                    let crate::balance::Source::Peer(node) = ticket.source() else {
                        unreachable!("peers only")
                    };
                    let result = if fab.link_protocol(node).is_none()
                        && !self.rpc().connected(node)
                        && !self
                            .read_peers
                            .probe(self.rpc(), node, self.d.lease())
                            .await
                    {
                        None
                    } else {
                        let _t = self.track(h.file);
                        let read =
                            Self::fabric_exact(fab, node, h.file, a.generation, offset, size);
                        self.checked_read(node, read).await
                    };
                    match result {
                        Some(Ok(b)) => {
                            ticket.finish(b.len() as u64);
                            self.count_read(&h, crate::usage::Source::Remote, b.len() as u64);
                            return Ok(b);
                        }
                        // Fall through to the one-holder-at-a-time path.
                        Some(Err(e)) => {
                            ticket.fail();
                            last = e;
                        }
                        None => {
                            probed_offline = Some(node);
                            ticket.fail();
                        }
                    }
                }
            }
            let sources = self.remote_sources(&a)?;
            if sources.is_empty() {
                // Either the file really has no live copy, or its state moved
                // between our two metadata reads: refresh and look again.
                last = NestError::Unavailable("no live copy of this file is known".into());
                continue;
            }
            let mut sources = sources;
            if sources.len() > 1 {
                // Keep rotation and tier order within each group. Start
                // background probes only if another holder can serve.
                let mut skipped = Vec::new();
                sources.sort_by_cached_key(|&peer| {
                    let down = self.read_peers.down(self.rpc(), peer);
                    if down {
                        skipped.push(peer);
                    }
                    down
                });
                if skipped.len() < sources.len() {
                    for peer in skipped {
                        if Some(peer) != probed_offline {
                            self.recover_peer(peer);
                        }
                    }
                }
            }
            let mut remaining = sources.len();
            for &s in &sources {
                // A refresh must not spend the next read's single retry.
                if probed_offline == Some(s)
                    || (refreshed
                        && self.read_peers.down(self.rpc(), s)
                        && !self
                            .read_peers
                            .confirm(self.rpc(), s, self.d.lease(), reconfirm)
                            .await)
                {
                    remaining -= 1;
                    continue;
                }
                if (self.read_peers.down(self.rpc(), s)
                    || (!self.rpc().connected(s)
                        && !self.fabric().is_some_and(|f| f.link_protocol(s).is_some())
                        && !self.lanes().is_some_and(|l| l.connected(s) > 0)))
                    && !self.read_peers.probe(self.rpc(), s, self.d.lease()).await
                {
                    remaining -= 1;
                    continue;
                }
                if let Some(bulk) = self.bulk_to(s) {
                    let read = bulk_exact(bulk, s, h.file, a.generation, offset, size);
                    let Some(r) = self.checked_read(s, read).await else {
                        remaining -= 1;
                        continue;
                    };
                    match r {
                        Ok(b) => {
                            self.count_read(&h, crate::usage::Source::Remote, b.len() as u64);
                            return Ok(b);
                        }
                        Err(NestError::Stale) => {
                            last = NestError::Stale;
                            break; // generation moved: refresh
                        }
                        Err(NestError::NotFound) => {
                            last = NestError::NotFound;
                            continue;
                        }
                        Err(e) => {
                            // Bulk trouble: fall back to the control
                            // connection for this read.
                            tracing::debug!(peer = %s, error = %e, "bulk read failed; using one request");
                        }
                    }
                }
                let Some(reply) = self
                    .control_read(
                        s,
                        DataReq::Read {
                            file: h.file,
                            generation: a.generation,
                            offset,
                            len: size,
                        },
                    )
                    .await
                else {
                    remaining -= 1;
                    continue;
                };
                match reply {
                    Ok(DataResp::Data(b)) => {
                        self.count_read(&h, crate::usage::Source::Remote, b.len() as u64);
                        return Ok(b);
                    }
                    Ok(other) => last = NestError::Io(format!("unexpected response {other:?}")),
                    Err(NestError::Stale) => {
                        last = NestError::Stale;
                        break; // generation moved: refresh
                    }
                    Err(e) => last = e,
                }
            }
            if remaining == 0 {
                last = self.all_down(&sources);
            }
            // Every live holder failed: a local archive copy still serves.
            if !matches!(last, NestError::Stale)
                && let Some(src) = self.local_source(&a)
            {
                let f = src.open_read(key).map_err(io)?;
                let r = tokio::task::spawn_blocking(move || pread(&f, offset, size))
                    .await
                    .expect("blocking task");
                if let Ok(b) = &r {
                    self.count_read(&h, crate::usage::Source::Archive, b.len() as u64);
                }
                return r.map_err(Into::into);
            }
            // A valid lease can predate a partition or a new replica.
            // Only a second pass, after refresh() got a quorum read index
            // and applied it, can rule out a different generation/holder.
            if remaining == 0 && refreshed {
                return Err(ReadFailure::Offline(last, sources));
            }
        }
        Err(last.into())
    }

    /// One uncached fabric read of exactly `[offset, offset+size)`.
    async fn fabric_exact(
        fab: Arc<nest_fabric::Fabric>,
        source: NodeId,
        file: FileId,
        generation: Generation,
        offset: u64,
        size: u32,
    ) -> NestResult<Vec<u8>> {
        let mut out = Vec::with_capacity(size as usize);
        let chunk = fab.chunk();
        while out.len() < size as usize {
            let want = (size as usize - out.len()).min(chunk);
            let b = fab
                .read(source, file, generation, offset + out.len() as u64, want)
                .await?;
            out.extend_from_slice(b.as_slice());
            if b.len() < want {
                break;
            }
        }
        Ok(out)
    }

    /// Complete a read without waiting, if possible: a local copy (pread
    /// from the page cache). Returns `None`
    /// when the read needs I/O across the network or a state change.
    ///
    /// Frontends call this on the thread that received the request: on the
    /// Sparks every thread hand-off can cost a deep-idle wake (hundreds of
    /// microseconds), which dominated small-request latency.
    pub fn try_read_now(&self, fh: u64, offset: u64, size: u32) -> Option<NestResult<Vec<u8>>> {
        self.try_read_now_with(fh, offset, size, |f| pread(f, offset, size))
    }

    /// `try_read_now` into a caller's buffer (FUSE over io_uring reads
    /// straight into the ring entry the kernel copies from).
    pub fn try_read_into(&self, fh: u64, offset: u64, buf: &mut [u8]) -> Option<NestResult<usize>> {
        let size = buf.len() as u32;
        self.try_read_now_with(fh, offset, size, |f| pread_into(f, offset, buf))
    }

    fn try_read_now_with<R>(
        &self,
        fh: u64,
        offset: u64,
        size: u32,
        from_file: impl FnOnce(&std::fs::File) -> NestResult<R>,
    ) -> Option<NestResult<R>> {
        let h = self.handle(fh).ok()?;
        let a = self.fast_attr(&h)?;
        let key = ObjectKey::new(h.file, a.generation);
        // A local copy answers at once; remote reads take the slow path or
        // `prepare_remote`.
        if let Some(src) = self.read_source(&h, &a) {
            let _t = self.track(h.file);
            let f = {
                let mut r = h.reader.lock();
                match r.as_ref() {
                    Some((k, f)) if *k == key => f.clone(),
                    _ => {
                        let f = match src.open_read(key) {
                            Ok(f) => Arc::new(f),
                            // Invalidated since the check: the slow path
                            // refreshes and routes to the new owner.
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
                            Err(e) => return Some(Err(io(e))),
                        };
                        *r = Some((key, f.clone()));
                        f
                    }
                }
            };
            let t = std::time::Instant::now();
            let r = from_file(&f);
            if r.is_ok() {
                let kind = self.source_kind(&src);
                // The bytes a read at `offset` can return, without asking
                // the caller's result type for its length.
                let n = a.size.saturating_sub(offset).min(size as u64);
                if kind == crate::usage::Source::Local {
                    self.io
                        .record(nest_fabric::iostats::Kind::Disk, size as u64, t.elapsed());
                    src.count_read(n);
                }
                self.count_read(&h, kind, n);
            }
            return Some(r);
        }
        None
    }

    /// Complete a write without waiting, if this node already owns the file
    /// in an open, fenced epoch. Returns `None` otherwise.
    pub fn try_write_now(&self, fh: u64, offset: u64, data: &[u8]) -> Option<NestResult<u32>> {
        let h = self.handle(fh).ok()?;
        if !h.writable {
            return None;
        }
        let o = self.owned.lock().get(&h.file).cloned()?;
        if !*o.fenced.borrow() {
            return None;
        }
        let a = self.raw_attr(h.file).ok()?;
        if a.gen_state != GenState::Owned || a.owner != Some(self.me()) || a.epoch != o.epoch {
            return None;
        }
        let guard = o.open.try_read().ok()?;
        if !*guard {
            return None;
        }
        if let Err(e) = o.store.reserve_room(data.len() as u64) {
            return Some(Err(io(e)));
        }
        o.participants.lock().insert((self.me(), fh));
        o.activity.fetch_add(1, Ordering::SeqCst);
        let r = (|| {
            if h.append {
                let _end = o.append.lock();
                o.file.write_all_at(data, o.file.metadata()?.len())?;
            } else {
                o.file.write_all_at(data, offset)?;
            }
            Ok::<_, std::io::Error>(data.len() as u32)
        })();
        Some(r.map_err(io))
    }

    pub async fn write(&self, fh: u64, offset: u64, data: Vec<u8>) -> NestResult<u32> {
        self.write_for(0, fh, offset, data).await
    }

    /// As for reads, stop waiting on stale ownership if the caller is killed.
    pub async fn write_for(
        &self,
        tid: u32,
        fh: u64,
        offset: u64,
        data: Vec<u8>,
    ) -> NestResult<u32> {
        let h = self.handle(fh)?;
        if !h.writable {
            return Err(NestError::Invalid("handle not open for writing".into()));
        }
        let op = OwnerOp::Write {
            offset,
            append: h.append,
            data: data.into(),
        };
        match self.mutate(tid, &h, fh, false, op).await? {
            DataResp::Written(n) => Ok(n),
            other => Err(NestError::Io(format!("unexpected response {other:?}"))),
        }
    }

    async fn truncate(&self, file: FileId, size: u64, fh: Option<u64>) -> NestResult<()> {
        let h = match fh {
            Some(fh) => self.handles.lock().get(&fh).cloned(),
            None => None,
        };
        match (h, fh) {
            (Some(h), Some(fh)) => self
                .mutate(0, &h, fh, size == 0, OwnerOp::Truncate(size))
                .await
                .map(|_| ()),
            _ => {
                // truncate(2) by path: no writer joins the epoch.
                let mut retry = MutationRetry::new();
                loop {
                    let (owner, _, epoch) = self.route_mutation(file, size == 0).await?;
                    let r = if owner == self.me() {
                        self.owner_mutate(file, epoch, None, OwnerOp::Truncate(size))
                            .await
                    } else {
                        self.call(
                            owner,
                            &DataReq::Truncate {
                                file,
                                epoch,
                                writer: None,
                                size,
                            },
                        )
                        .await
                    };
                    if !matches!(r, Err(NestError::Stale)) {
                        return r.map(|_| ());
                    }
                    retry.wait(self, 0, epoch).await?;
                }
            }
        }
    }

    /// Route a mutation through a handle to the file's owner.
    async fn mutate(
        &self,
        tid: u32,
        h: &Handle,
        fh: u64,
        discard: bool,
        op: OwnerOp,
    ) -> NestResult<DataResp> {
        let writer = (self.me(), fh);
        let mut retry = MutationRetry::new();
        loop {
            let (owner, _, epoch) = self.route_mutation(h.file, discard).await?;
            let r = if owner == self.me() {
                self.owner_mutate(h.file, epoch, Some(writer), op.clone())
                    .await
            } else {
                let r = match &op {
                    OwnerOp::Write {
                        offset,
                        append,
                        data,
                    } => {
                        let op = nest_fabric::WriteOp {
                            file: h.file,
                            epoch,
                            writer,
                            offset: *offset,
                            append: *append,
                        };
                        self.remote_write(owner, op, data.clone())
                            .await
                            .map(DataResp::Written)
                    }
                    OwnerOp::Truncate(size) => {
                        self.call(
                            owner,
                            &DataReq::Truncate {
                                file: h.file,
                                epoch,
                                writer: Some(writer),
                                size: *size,
                            },
                        )
                        .await
                    }
                    OwnerOp::Fsync { data_only } => {
                        self.call(
                            owner,
                            &DataReq::Fsync {
                                file: h.file,
                                epoch,
                                data_only: *data_only,
                            },
                        )
                        .await
                    }
                };
                if r.is_ok() {
                    *h.remote.lock() = Some((owner, epoch));
                }
                r
            };
            // Only Stale proves the owner rejected the operation before
            // touching the file (owner_mutate). A timeout, lost reply or
            // write error could follow a successful or partial append.
            if !matches!(r, Err(NestError::Stale)) {
                return r;
            }
            retry.wait(self, tid, epoch).await?;
        }
    }

    /// Send a write to `owner` (ADR-057): over RDMA when a link to it speaks
    /// writes, else over a TCP lane that takes them, else in a request on
    /// the control connection. A transport is skipped only when the write
    /// never reached the owner (`WriteError::Unsent`). Once it may have,
    /// its error is final: a write whose answer was lost is EIO, never
    /// resent, since a resent append would land twice.
    async fn remote_write(
        &self,
        owner: NodeId,
        op: nest_fabric::WriteOp,
        data: bytes::Bytes,
    ) -> NestResult<u32> {
        use nest_fabric::WriteError;
        let fabric = self
            .fabric()
            .filter(|f| data.len() <= f.max_write() && !self.offgrid_hosts().contains(&owner));
        if let Some(f) = fabric {
            match f.write(owner, op, &data).await {
                Ok(n) => return Ok(n),
                Err(WriteError::Failed(e)) => return Err(e),
                Err(WriteError::Unsent(e)) => {
                    tracing::debug!(%owner, error = %e, "write not sent over RDMA");
                }
            }
        }
        if let Some(l) = self
            .lanes()
            .filter(|l| data.len() <= l.chunk() && l.writable(owner))
        {
            match l.write(owner, op, data.clone()).await {
                Ok(n) => return Ok(n),
                Err(WriteError::Failed(e)) => return Err(e),
                Err(WriteError::Unsent(e)) => {
                    tracing::debug!(%owner, error = %e, "write not sent over a TCP lane");
                }
            }
        }
        let req = DataReq::Write {
            file: op.file,
            epoch: op.epoch,
            writer: op.writer,
            offset: op.offset,
            append: op.append,
            data: data.to_vec(),
        };
        match self.call(owner, &req).await? {
            DataResp::Written(n) => Ok(n),
            other => Err(NestError::Io(format!("unexpected response {other:?}"))),
        }
    }

    /// Catch up with the leader, bounded by one lease. False if we could not.
    async fn refresh(&self) -> bool {
        matches!(
            tokio::time::timeout(self.d.lease(), self.d.meta().barrier()).await,
            Ok(Ok(()))
        )
    }

    // ------------------------------------------------------------ locks

    /// Set or clear an advisory lock. With `wait`, blocks until granted.
    #[allow(clippy::too_many_arguments)]
    pub async fn setlk(
        &self,
        fh: u64,
        owner: u64,
        start: u64,
        end: u64,
        kind: LockKind,
        pid: u32,
        wait: bool,
    ) -> NestResult<()> {
        let h = self.handle(fh)?;
        loop {
            let session = self
                .d
                .session()
                .ok_or(NestError::Unavailable("no session yet".into()))?;
            let notified = self.d.lock_notify.notified();
            let r = self
                .propose(Command::SetLock {
                    file: h.file,
                    session,
                    owner,
                    start,
                    end,
                    kind,
                    pid,
                })
                .await;
            match r {
                Ok(_) => {
                    if kind != LockKind::Unlock {
                        h.lock_owners.lock().insert(owner);
                    }
                    return Ok(());
                }
                Err(NestError::WouldBlock) if wait => {
                    let _ = tokio::time::timeout(Duration::from_millis(250), notified).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// The first conflicting lock, as (start, end, write, pid).
    pub fn getlk(
        &self,
        fh: u64,
        owner: u64,
        start: u64,
        end: u64,
        write: bool,
    ) -> NestResult<Option<(u64, u64, bool, u32)>> {
        let h = self.handle(fh)?;
        let session = self
            .d
            .session()
            .ok_or(NestError::Unavailable("no session yet".into()))?;
        Ok(self
            .q(|c| query::lock_conflict(c, h.file, session, owner, start, end, write))?
            .map(|l| (l.start, l.end, l.write, l.pid)))
    }

    async fn release_locks(&self, file: FileId, owner: u64) {
        let Some(session) = self.d.session() else {
            return;
        };
        if let Err(e) = self
            .propose(Command::ReleaseLocks {
                file,
                session,
                owner,
            })
            .await
        {
            tracing::warn!(%file, error = %e, "releasing locks failed; session expiry will");
        }
    }

    // ------------------------------------------------------------ placement

    /// Pull a complete copy of `file`'s current STABLE generation into this
    /// node's store and publish it (PROPOSAL §7 whole-file replication).
    /// Returns the bytes copied (0 if a live copy was already here).
    ///
    /// Staging is never served; the copy is accepted on expected length and
    /// completed I/O only (no checksums, ADR-008), made durable, moved into
    /// place, then published conditionally: if the generation moved in the
    /// meantime publication is refused and the copy deleted.
    pub async fn replicate_here(&self, file: FileId) -> NestResult<u64> {
        self.replicate_into(file, self.me().live_store()).await
    }

    /// Replicate into `target`: this node's live store, or an archive store
    /// this node is a (healthy) gateway for.
    pub async fn replicate_into(
        &self,
        file: FileId,
        target: nest_types::StoreId,
    ) -> NestResult<u64> {
        self.replicate_counting(file, target, &Arc::default()).await
    }

    /// `replicate_into`, adding each chunk's bytes to `copied` as it lands
    /// (for a job's progress; a retried source counts again from 0, so
    /// readers take it as a hint, not a total).
    pub async fn replicate_counting(
        &self,
        file: FileId,
        target: nest_types::StoreId,
        copied: &Arc<AtomicU64>,
    ) -> NestResult<u64> {
        let dest = self.dest(target)?;
        let a = self.copyable(file, None)?;
        let key = ObjectKey::new(file, a.generation);
        let claim = self.d.claim(target, &dest, key).await;
        match self.stage_copy(&a, claim, target, copied, true).await? {
            Some(staged) => self.publish(vec![staged]).await.pop().expect("one"),
            None => Ok(0),
        }
    }

    /// List copies in the metadata, all in one commit. The bytes copied,
    /// or why not, per copy.
    async fn publish(&self, staged: Vec<Staged>) -> Vec<NestResult<u64>> {
        let sizes: Vec<u64> = staged.iter().map(|s| s.size).collect();
        // The slots stay until the answer.
        let (objects, _slots): (Vec<_>, Vec<_>) =
            staged.into_iter().map(|s| (s.object, s.slots)).unzip();
        match self.d.publish_copies(objects).await {
            Ok(r) => r
                .into_iter()
                .zip(sizes)
                .map(|(r, n)| r.map(|()| n))
                .collect(),
            Err(e) => vec![Err(e); sizes.len()],
        }
    }

    /// The store copies into `target` go to, if this host reaches it.
    fn dest(&self, target: nest_types::StoreId) -> NestResult<Arc<nest_store::ObjectStore>> {
        self.d.store_for(target).ok_or_else(|| {
            NestError::Unavailable(format!(
                "store {target} is not reachable through this node (not its disk or a gateway, or its marker is missing)"
            ))
        })
    }

    /// `file` as it can be copied now: settled, and of the size `planned`,
    /// if given.
    fn copyable(&self, file: FileId, planned: Option<u64>) -> NestResult<FileAttr> {
        let a = self.raw_attr(file)?;
        if a.kind != FileKind::Regular {
            return Err(NestError::Invalid(
                "only regular files have replicas".into(),
            ));
        }
        if a.gen_state != GenState::Stable {
            return Err(NestError::Busy("file is being written".into()));
        }
        if planned.is_some_and(|size| size != a.size) {
            return Err(NestError::Busy(
                "another size than when this copy was planned".into(),
            ));
        }
        Ok(a)
    }

    /// Replicate several (small) files into `target` with one metadata
    /// commit for all of them, copying `parallel` at a time: each with the
    /// size it was planned with, and refused if it has another by now. A
    /// result per file, in order; `None` for those `stop` came too early
    /// for. A file somebody else is copying there is left to them, then
    /// looked at again. Each file is tried once: waiting for a source here
    /// would hold up the others' commit and the disk's transfers, so the
    /// caller tries again later (`copy_wait`).
    pub async fn replicate_together(
        &self,
        files: Vec<(FileId, u64, Arc<AtomicU64>)>,
        target: nest_types::StoreId,
        parallel: usize,
        stop: impl Fn() -> bool,
    ) -> Vec<Option<NestResult<u64>>> {
        let dest = match self.dest(target) {
            Ok(d) => d,
            Err(e) => return vec![Some(Err(e)); files.len()],
        };
        let mut out: Vec<Option<NestResult<u64>>> = vec![None; files.len()];
        let mut todo: Vec<usize> = (0..files.len()).collect();
        while !todo.is_empty() && !stop() {
            // Claimed all at once and given up before waiting for others,
            // so two calls never wait for each other.
            let (mut mine, mut group, mut others) = (Vec::new(), Vec::new(), Vec::new());
            for i in todo {
                let (file, size, copied) = &files[i];
                match self.copyable(*file, Some(*size)) {
                    Err(e) => out[i] = Some(Err(e)),
                    Ok(a) => {
                        let key = ObjectKey::new(*file, a.generation);
                        match self.d.try_claim(target, &dest, key) {
                            Some(c) => {
                                mine.push(i);
                                group.push((a, c, copied.clone()));
                            }
                            None => others.push(i),
                        }
                    }
                }
            }
            todo = others;
            if mine.is_empty() {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            let done = self.copy_group(group, target, parallel, &stop).await;
            for (i, r) in mine.into_iter().zip(done) {
                out[i] = r;
            }
        }
        out
    }

    async fn copy_group(
        &self,
        files: Vec<(FileAttr, Claim, Arc<AtomicU64>)>,
        target: nest_types::StoreId,
        parallel: usize,
        stop: &impl Fn() -> bool,
    ) -> Vec<Option<NestResult<u64>>> {
        use futures::StreamExt;
        let copied: Vec<Option<NestResult<Option<Staged>>>> = futures::stream::iter(files)
            .map(|(a, claim, copied)| async move {
                if stop() {
                    return None;
                }
                let stopped = async {
                    while !stop() {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                };
                let mut r = tokio::select! {
                    r = self.stage_copy(&a, claim, target, &copied, false) => r,
                    _ = stopped => return None,
                };
                if let Ok(Some(s)) = &mut r {
                    // The slots pace the copying, not the commit.
                    s.slots = [None, None];
                }
                Some(r)
            })
            .buffered(parallel.max(1))
            .collect()
            .await;
        let mut staged = Vec::new();
        let mut out: Vec<Option<NestResult<Option<()>>>> = Vec::new();
        for r in copied {
            out.push(r.map(|r| r.map(|s| s.map(|s| staged.push(s)))));
        }
        let mut published = self.publish(staged).await.into_iter();
        out.into_iter()
            .map(|r| {
                r.map(|r| match r? {
                    Some(()) => published.next().expect("a result per copy"),
                    None => Ok(0),
                })
            })
            .collect()
    }

    /// Copy `a`'s generation into `target`, where its object is claimed,
    /// without publishing it; `None` if a live copy is there already. With
    /// `wait`, as long as `copy_wait` for a source that can serve it.
    async fn stage_copy(
        &self,
        a: &FileAttr,
        claim: Claim,
        target: nest_types::StoreId,
        copied: &Arc<AtomicU64>,
        wait: bool,
    ) -> NestResult<Option<Staged>> {
        let object = Arc::new(claim);
        // A held host keeps what nothing lists (ADR-090).
        let found = self.d.look(&object, !self.d.held()).await?;
        if found == Found::Listed {
            return Ok(None);
        }
        // Into the host's own stores, one at a time per disk: transfers
        // fill the disks side by side rather than each in turn (ADR-073).
        let disk_slot = if target.host() == Some(self.me()) {
            let sem = self
                .disk_slots
                .lock()
                .entry(target)
                .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(self.d.disk_transfers())))
                .clone();
            Some(
                sem.acquire_owned()
                    .await
                    .map_err(|_| NestError::Unavailable("shutting down".into()))?,
            )
        } else {
            None
        };
        let archive_slot = if crate::is_archive(target) {
            let sem = self
                .archive_slots
                .lock()
                .entry(target)
                .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(ARCHIVE_TRANSFERS)))
                .clone();
            Some(
                sem.acquire_owned()
                    .await
                    .map_err(|_| NestError::Unavailable("shutting down".into()))?,
            )
        } else {
            None
        };
        if found == Found::Nothing {
            let (dest, claim) = (object.dest(), Some(&object));
            if wait {
                self.fetch_counting(a, dest, claim, copied).await?;
            } else {
                self.fetch_once(a, dest, claim, copied).await?;
            }
        }
        Ok(Some(Staged {
            object,
            size: a.size,
            slots: [disk_slot, archive_slot],
        }))
    }

    /// Register a local file as this node's copy of `file`'s current
    /// generation by hard-linking it into the store: no bytes move. Only for
    /// callers that know the contents are identical, such as
    /// content-addressed Hugging Face blobs (the name is the hash). Checks
    /// kind, stability and size; publication is conditional on the
    /// generation. `Ok(false)` if this node already had a copy.
    pub async fn adopt_local(
        &self,
        file: FileId,
        src: &std::path::Path,
        size: u64,
    ) -> NestResult<bool> {
        self.adopt_local_with(file, AdoptSrc::Path(src.to_path_buf()), size)
            .await
    }

    /// Fd-anchored [`Vfs::adopt_local`]: links `(dirfd, name)` directly via
    /// `link_from_at` without path traversal and verifies `(st_dev, st_ino)`
    /// when provided.
    pub async fn adopt_local_at(
        &self,
        file: FileId,
        dirfd: Arc<std::os::fd::OwnedFd>,
        name: std::ffi::CString,
        expect_dev_ino: Option<(u64, u64)>,
        size: u64,
    ) -> NestResult<bool> {
        self.adopt_local_with(
            file,
            AdoptSrc::At {
                dirfd,
                name,
                expect_dev_ino,
            },
            size,
        )
        .await
    }

    async fn adopt_local_with(&self, file: FileId, src: AdoptSrc, size: u64) -> NestResult<bool> {
        let a = self.raw_attr(file)?;
        if a.kind != FileKind::Regular {
            return Err(NestError::Invalid("not a regular file".into()));
        }
        if a.gen_state != GenState::Stable {
            return Err(NestError::Busy("file is being written".into()));
        }
        if a.size != size {
            return Err(NestError::Invalid(format!(
                "{} bytes here but {} in the cluster; left alone",
                size, a.size
            )));
        }
        // This host already has it on any of its own stores: nothing to do.
        let mine = self.q(|c| query::replicas(c, file))?.into_iter().any(|r| {
            r.generation == a.generation
                && r.state == nest_types::ReplicaState::Live
                && r.store.host() == Some(self.me())
        });
        if mine {
            return Ok(false);
        }
        let key = ObjectKey::new(file, a.generation);
        // Linked into whichever of this host's stores shares the source's
        // filesystem: its primary, or one of its disks (ADR-077).
        let stores = std::iter::once((self.me().live_store(), self.d.store().clone()))
            .chain(self.d.disks().into_iter().map(|x| (x.id, x.store.clone())));
        let mut last = std::io::Error::from_raw_os_error(libc::EXDEV);
        for (id, st) in stores {
            let claim = Arc::new(self.d.claim(id, &st, key).await);
            match self.d.look(&claim, true).await? {
                Found::Listed => return Ok(false),
                Found::Unanswered => {
                    let c = claim.clone();
                    tokio::task::spawn_blocking(move || c.dest().sync_object_and_dir(key))
                        .await
                        .map_err(|e| NestError::Io(e.to_string()))?
                        .map_err(|e| NestError::Io(e.to_string()))?;
                }
                Found::Nothing => {
                    let (c, src) = (claim.clone(), src.clone());
                    let linked = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                        match &src {
                            AdoptSrc::Path(p) => {
                                c.dest().link_from(p, key)?;
                            }
                            AdoptSrc::At {
                                dirfd,
                                name,
                                expect_dev_ino,
                            } => {
                                use std::os::fd::AsRawFd;
                                c.dest().link_from_at(
                                    dirfd.as_raw_fd(),
                                    name,
                                    *expect_dev_ino,
                                    key,
                                )?;
                            }
                        }
                        c.installed();
                        Ok(())
                    })
                    .await
                    .map_err(|e| NestError::Io(e.to_string()))?;
                    match linked {
                        Ok(()) => {}
                        Err(e) if e.raw_os_error() == Some(libc::EXDEV) => {
                            last = e;
                            continue;
                        }
                        Err(e) => return Err(NestError::Io(e.to_string())),
                    }
                }
            }
            return self.d.publish_copy(claim).await.map(|()| true);
        }
        Err(NestError::Io(last.to_string()))
    }

    /// Copy exactly `a`'s generation into `dest` (committed into its objects,
    /// not published anywhere): from a local copy if this node has one, else
    /// from a holder over RDMA/TCP. `Stale` if the generation moved.
    pub async fn fetch_into(
        &self,
        a: &FileAttr,
        dest: &Arc<nest_store::ObjectStore>,
    ) -> NestResult<()> {
        self.fetch_counting(a, dest, None, &Arc::default()).await
    }

    /// `fetch_into`, adding each chunk's bytes to `copied` as it lands. When
    /// no source can serve it right now (their leases lapsed while the
    /// cluster could not confirm, a leader changing), it tries again until
    /// the cluster's read recovery wait is spent, as reads do (ADR-056):
    /// a burst of traffic then delays a copy instead of skipping it.
    async fn fetch_counting(
        &self,
        a: &FileAttr,
        dest: &Arc<nest_store::ObjectStore>,
        claim: Option<&Arc<Claim>>,
        copied: &Arc<AtomicU64>,
    ) -> NestResult<()> {
        let mut deadline = None;
        let mut pause = Duration::from_millis(100);
        loop {
            match self.fetch_once(a, dest, claim, copied).await {
                Err(e @ NestError::Unavailable(_)) => {
                    let d = *deadline
                        .get_or_insert_with(|| tokio::time::Instant::now() + self.copy_wait());
                    let now = tokio::time::Instant::now();
                    if now >= d {
                        return Err(e);
                    }
                    tracing::debug!(file = a.id.0, error = %e, "no source could serve a copy; retrying");
                    tokio::time::sleep(pause.min(d - now)).await;
                    pause = (pause * 2).min(Duration::from_secs(1));
                    // Holders may have changed meanwhile: plan again.
                    let now = self.raw_attr(a.id)?;
                    if now.generation != a.generation || now.gen_state != GenState::Stable {
                        return Err(NestError::Stale);
                    }
                }
                r => return r,
            }
        }
    }

    /// How long a copy tries again when no source can serve it. Copies are
    /// not waited on by a reader: they ride out longer than reads (a flood
    /// can hold leases off for a minute or two).
    pub fn copy_wait(&self) -> Duration {
        Duration::from_millis(self.setting(Setting::ReadRecoveryWait)).max(self.cfg.copy_wait)
    }

    async fn fetch_once(
        &self,
        a: &FileAttr,
        dest: &Arc<nest_store::ObjectStore>,
        claim: Option<&Arc<Claim>>,
        copied: &Arc<AtomicU64>,
    ) -> NestResult<()> {
        if let Err(e) = dest.reserve_room(a.size) {
            if e.raw_os_error() == Some(libc::ENOSPC) && self.d.has_held_deletes() {
                self.d.drain_ops().await;
                dest.reserve_room(a.size).map_err(io)?;
            } else {
                return Err(io(e));
            }
        }
        let holders = self.holders(a)?;
        let mut sources: Vec<Option<NodeId>> = Vec::new();
        let local = self.local_source(a).filter(|l| !Arc::ptr_eq(l, dest));
        // A local live copy goes first; a local archive copy only after the
        // live holders (see `own_read_source`).
        let local_first = self.own_read_source(a).is_some();
        if local.is_some() && local_first {
            sources.push(None);
        }
        sources.extend(holders.into_iter().map(Some));
        if local.is_some() && !local_first {
            sources.push(None);
        }
        if sources.is_empty() {
            return Err(NestError::Unavailable(format!(
                "{NO_SOURCE} (no live copy to copy from)"
            )));
        }
        let mut tried = Vec::new();
        let mut last = NestError::Unavailable("no holder reachable".into());
        for src in sources {
            copied.store(0, Ordering::Relaxed);
            let copied = match src {
                None => self.copy_local(a, dest, claim, copied).await,
                Some(n) => self.copy_from(n, a, dest, claim, copied).await,
            };
            let from = src.map_or_else(|| "local copy".to_string(), |n| self.host_name(n));
            match copied {
                Ok(()) => return Ok(()),
                // Stale from one source is final only if the file really
                // moved on; otherwise that source lost its copy (evicted,
                // or behind on metadata) and the next one may still serve.
                Err(NestError::Stale) => {
                    let now = self.raw_attr(a.id)?;
                    if now.generation != a.generation || now.gen_state != GenState::Stable {
                        return Err(NestError::Stale);
                    }
                    tracing::debug!(file = a.id.0, generation = a.generation.0, %from,
                        "source no longer has this generation; trying the next");
                    tried.push(format!("{from}: stale"));
                    last = NestError::Unavailable("stale".into());
                }
                Err(e) => {
                    tried.push(format!("{from}: {e}"));
                    last = e;
                }
            }
        }
        // Whoever gives the file up says so once, with the sources tried.
        let tried = tried.join("; ");
        tracing::debug!(file = a.id.0, generation = a.generation.0, %tried,
            "copy failed from every source");
        Err(match last {
            NestError::Unavailable(_) => NestError::Unavailable(format!("{NO_SOURCE} ({tried})")),
            e => e,
        })
    }

    async fn copy_from(
        &self,
        src: NodeId,
        a: &FileAttr,
        dest: &Arc<nest_store::ObjectStore>,
        claim: Option<&Arc<Claim>>,
        copied: &Arc<AtomicU64>,
    ) -> NestResult<()> {
        let key = ObjectKey::new(a.id, a.generation);
        let store = dest.clone();
        let staging = tokio::task::spawn_blocking(move || store.begin_staging(key))
            .await
            .expect("blocking task")
            .map_err(io)?;
        // Off the fabric (either end): TCP lanes, which need no slots. On
        // it: RDMA, or the standby lane while the RDMA link to `src` is
        // down (ADR-057).
        let lanes = self.lanes().filter(|l| l.connected(src) > 0).filter(|_| {
            self.fabric().is_none()
                || self.offgrid_hosts().contains(&src)
                || self.standby().is_some_and(|s| s.on_lane(src))
        });
        let fab = if lanes.is_some() { None } else { self.fabric() };
        let chunk: u64 = match (&fab, &lanes) {
            (Some(f), _) => f.chunk() as u64,
            (None, Some(l)) => l.chunk() as u64,
            (None, None) => 4 << 20,
        };
        let window = 16usize;
        // Chunks are fetched 16 at a time and written as they arrive by
        // direct I/O through io_uring (nest_store::uring): no thread waits
        // on the disk, and the store's window of writes in flight paces the
        // transfer at the device's speed.
        staging.presize(a.size).map_err(io)?;
        let staging = Arc::new(staging);
        let mut next = 0u64;
        let mut inflight = futures::stream::FuturesUnordered::new();
        use futures::StreamExt;
        let fetch = |off: u64| {
            let (fab, lanes, st) = (fab.clone(), lanes.clone(), staging.clone());
            let (file, generation, size) = (a.id, a.generation, a.size);
            async move {
                let len = (size - off).min(chunk) as usize;
                let buf = match (&fab, &lanes) {
                    (_, Some(l)) => match l.read(src, file, generation, off, len).await {
                        Ok(b) => nest_store::uring::AlignedBuf::copy_of(&b),
                        Err(NestError::Stale) => return Err(NestError::Stale),
                        Err(_) => nest_store::uring::AlignedBuf::copy_of(
                            &self
                                .tcp_read(src, file, generation, off, len as u32)
                                .await?,
                        ),
                    },
                    (Some(f), None) => match f.read(src, file, generation, off, len).await {
                        Ok(b) => nest_store::uring::AlignedBuf::copy_of(b.as_slice()),
                        Err(NestError::Stale) => return Err(NestError::Stale),
                        // The link died: the standby lane if there is one,
                        // else one request on the control connection.
                        Err(_) => match self.standby().filter(|s| s.on_lane(src)) {
                            Some(s) => nest_store::uring::AlignedBuf::copy_of(
                                &s.lanes.read(src, file, generation, off, len).await?,
                            ),
                            None => nest_store::uring::AlignedBuf::copy_of(
                                &self
                                    .tcp_read(src, file, generation, off, len as u32)
                                    .await?,
                            ),
                        },
                    },
                    (None, None) => nest_store::uring::AlignedBuf::copy_of(
                        &self
                            .tcp_read(src, file, generation, off, len as u32)
                            .await?,
                    ),
                };
                if buf.len() != len {
                    return Err(NestError::Io(format!(
                        "short read at {off}: {} of {len} bytes",
                        buf.len()
                    )));
                }
                st.write(buf, off).await.map_err(io)?;
                copied.fetch_add(len as u64, Ordering::Relaxed);
                Ok(())
            }
        };
        while next < a.size || !inflight.is_empty() {
            while inflight.len() < window && next < a.size {
                inflight.push(fetch(next));
                next += chunk;
            }
            if let Some(r) = inflight.next().await {
                r?;
            }
        }
        drop(inflight);
        staging.flushed().await.map_err(io)?;
        let st = Arc::try_unwrap(staging)
            .map_err(|_| NestError::Io("transfer still referenced".into()))?;
        let store = dest.clone();
        let size = a.size;
        install(store, st, size, claim.cloned())
            .await
            .expect("blocking task")
            .map_err(io)
    }

    /// Copy the local object into `dest` (e.g. live store to an archive this
    /// node is a gateway for): read in 4 MiB chunks, written directly
    /// through io_uring with the store's window in flight, the source's
    /// pages dropped as it goes. Not `copy_file_range`: between two
    /// filesystems (NVMe to the scratch disk) it quietly became a buffered
    /// copy and flooded the page cache.
    async fn copy_local(
        &self,
        a: &FileAttr,
        dest: &Arc<nest_store::ObjectStore>,
        claim: Option<&Arc<Claim>>,
        copied: &Arc<AtomicU64>,
    ) -> NestResult<()> {
        struct CancelOnDrop(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for CancelOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let key = ObjectKey::new(a.id, a.generation);
        let src = self
            .local_source(a)
            .ok_or_else(|| NestError::Unavailable("the local copy is no longer servable".into()))?;
        let dest = dest.clone();
        let size = a.size;
        let (claim, copied) = (claim.cloned(), copied.clone());
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _cancel = CancelOnDrop(cancelled.clone());
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            use std::os::unix::fs::FileExt;
            const CHUNK: usize = 4 << 20;
            let check_cancelled = || {
                if cancelled.load(Ordering::Relaxed) {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "cancelled",
                    ))
                } else {
                    Ok(())
                }
            };
            check_cancelled()?;
            let from = src.open_read(key)?;
            let st = dest.begin_staging(key)?;
            st.presize(size)?;
            let mut off = 0u64;
            let mut since_drop = 0usize;
            while off < size {
                check_cancelled()?;
                let want = ((size - off) as usize).min(CHUNK);
                let mut buf = nest_store::uring::AlignedBuf::new(want);
                let mut got = 0;
                while got < want {
                    let n = from.read_at(&mut buf.as_mut_slice()[got..], off + got as u64)?;
                    if n == 0 {
                        return Err(std::io::Error::other(format!(
                            "short copy: {} of {size} bytes",
                            off + got as u64
                        )));
                    }
                    got += n;
                }
                st.write_blocking(buf, off)?;
                off += want as u64;
                copied.fetch_add(want as u64, Ordering::Relaxed);
                // Read once: keep the host's page cache for others.
                since_drop += want;
                if since_drop >= 256 << 20 {
                    nest_store::drop_cached(&from);
                    since_drop = 0;
                }
            }
            nest_store::drop_cached(&from);
            check_cancelled()?;
            st.flushed_blocking()?;
            check_cancelled()?;
            st.file().set_len(size)?;
            dest.commit_staging(st)?;
            if let Some(c) = claim {
                c.installed();
            }
            Ok(())
        })
        .await
        .expect("blocking task")
        .map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                NestError::Stale
            } else {
                io(e)
            }
        })
    }

    async fn tcp_read(
        &self,
        src: NodeId,
        file: FileId,
        generation: Generation,
        offset: u64,
        len: u32,
    ) -> NestResult<Vec<u8>> {
        match self
            .call(
                src,
                &DataReq::Read {
                    file,
                    generation,
                    offset,
                    len,
                },
            )
            .await?
        {
            DataResp::Data(b) => Ok(b),
            other => Err(NestError::Io(format!("unexpected response {other:?}"))),
        }
    }

    /// Mark every copy on `store` as retiring on this host until the returned
    /// guard is dropped (#52724).
    pub fn begin_retire_store(&self, store: nest_types::StoreId) -> RetiringStore {
        *self.retiring_stores.lock().entry(store).or_insert(0) += 1;
        RetiringStore {
            vfs: self.arc(),
            store,
        }
    }

    /// True if `store` is currently marked retiring as a whole on this host.
    pub fn is_store_retiring(&self, store: nest_types::StoreId) -> bool {
        self.retiring_stores.lock().contains_key(&store)
    }

    /// True if `(store, key)` is currently marked retiring on this host
    /// (either individually or because `store` as a whole is retiring).
    pub fn is_retiring(&self, store: nest_types::StoreId, key: ObjectKey) -> bool {
        self.retiring_stores.lock().contains_key(&store)
            || self.retiring.lock().contains(&(store, key))
    }

    // A normal Read may silently use another disk or even the archive
    // being evicted. Open the named object afresh, including for empty files.
    async fn probe_replica(
        &self,
        key: ObjectKey,
        store: nest_types::StoreId,
        size: u64,
    ) -> NestResult<Vec<u8>> {
        if self.is_retiring(store, key) {
            return Err(NestError::Busy("copy being evicted".into()));
        }
        let d = self.d.clone();
        tokio::task::spawn_blocking(move || {
            if store.host().is_some_and(|h| h != d.id())
                || !d.may_serve_now(store, key)
                || !d.lists(store, key)?
            {
                return Err(NestError::Stale);
            }
            let st = d.store_for(store).ok_or(NestError::NotFound)?;
            let f = st.open_read(key).map_err(io)?;
            if f.metadata().map_err(io)?.len() != size {
                return Err(NestError::Stale);
            }
            pread(&f, size.saturating_sub(1), 1)
        })
        .await
        .expect("blocking task")
    }

    async fn confirm_store(
        &self,
        a: &FileAttr,
        store: nest_types::StoreId,
        host: NodeId,
    ) -> NestResult<Probe> {
        let (file, generation, size) = (a.id, a.generation, a.size);
        let result = if host == self.me() {
            self.probe_replica(ObjectKey::new(file, generation), store, size)
                .await
                .map(DataResp::Data)
        } else {
            let req = DataReq::ProbeReplica {
                file,
                generation,
                store,
                size,
            };
            // The DATA handler reports an undecodable request as an RPC
            // error. Application failures travel in DataResp::Err.
            match nest_rpc::typed::call(
                self.rpc(),
                host,
                nest_rpc::service::DATA,
                &req,
                self.cfg.rpc_timeout,
            )
            .await
            {
                Err(nest_rpc::RpcError::Remote(_)) => return Ok(Probe::Unsupported),
                other => other.map_err(remote::rpc_err),
            }
        };
        match result? {
            DataResp::Err(e) => Err(e),
            DataResp::Data(bytes) if bytes.len() == usize::from(size != 0) => Ok(Probe::Confirmed),
            _ => Err(NestError::Stale),
        }
    }

    pub(crate) async fn confirm_other(
        &self,
        a: &FileAttr,
        retiring: nest_types::StoreId,
    ) -> NestResult<()> {
        let mut stores = self.live_stores(a)?;
        if stores.iter().all(|s| *s == retiring) && self.refresh().await {
            stores = self.live_stores(a)?;
        }
        let key = ObjectKey::new(a.id, a.generation);
        let mut failed = Vec::new();
        let mut candidates = Vec::new();
        for store in stores {
            if store == retiring || self.is_retiring(store, key) {
                continue;
            }
            let hosts = match store.host() {
                Some(h) => vec![h],
                None => self
                    .d
                    .archive_row(store)
                    .map(|(_, cfg)| cfg.gateways)
                    .unwrap_or_default(),
            };
            candidates.extend(hosts.iter().map(|&h| (store, h)));
            failed.push((store, hosts));
        }
        candidates.sort_by_cached_key(|&(_, h)| (h != self.me(), !self.rpc().connected(h)));
        let rpc = self.rpc();
        for (store, host) in candidates {
            if host != self.me()
                && (self.read_peers.down(rpc, host) || !rpc.connected(host))
                && !self.read_peers.probe(rpc, host, self.d.lease()).await
            {
                continue;
            }
            match self.confirm_store(a, store, host).await {
                Ok(Probe::Confirmed) => return Ok(()),
                Ok(Probe::Unsupported) => {}
                Err(NestError::Unavailable(_)) if host != self.me() => {
                    // A dead connection may still appear connected. Share
                    // the failed ping and its retry timer across files.
                    self.read_peers.probe(rpc, host, self.d.lease()).await;
                }
                Err(_) => {}
            }
        }
        if failed.is_empty() {
            return Err(NestError::Busy(LAST_COPY.into()));
        }
        let stores = self.q(query::stores)?;
        let names = failed
            .into_iter()
            .map(|(s, hosts)| {
                let name = stores
                    .iter()
                    .find(|r| r.id == s)
                    .map(|r| r.name.as_str())
                    .unwrap_or("unknown store");
                format!("{name} ({hosts:?})")
            })
            .collect::<Vec<_>>();
        Err(NestError::Unavailable(format!(
            "{UNCONFIRMED} {}",
            names.join(", ")
        )))
    }

    /// Remove this node's copy of `file` (refused for the last live copy).
    pub async fn evict_here(&self, file: FileId) -> NestResult<bool> {
        self.evict_from(file, self.me().live_store()).await
    }

    async fn evict_generation_chunk(
        &self,
        copies: &[(FileId, Generation, nest_types::StoreId)],
    ) -> Vec<NestResult<()>> {
        let mut results: Vec<Option<NestResult<()>>> = vec![None; copies.len()];
        let mut prepared: Vec<(usize, Command, Retirement<'_>)> = Vec::with_capacity(copies.len());

        // Phase 1: check current state, hold `retiring` marks across the whole
        // group so no concurrent reader/placer can confirm a copy we are about
        // to retire, bind each listing (ADR-107), and confirm another copy.
        for (idx, &(file, generation, store)) in copies.iter().enumerate() {
            let a = match self.raw_attr(file) {
                Ok(a) => a,
                Err(e) => {
                    results[idx] = Some(Err(e));
                    continue;
                }
            };
            if a.generation != generation || a.gen_state != GenState::Stable {
                results[idx] = Some(Err(NestError::NotFound));
                continue;
            }
            let copy = (store, ObjectKey::new(file, generation));
            if !self.retiring.lock().insert(copy) {
                results[idx] = Some(Err(NestError::Busy("copy being evicted".into())));
                continue;
            }
            let retiring = Retirement { vfs: self, copy };
            // Bind the listing before looking for another copy: one published
            // here meanwhile is not the one to remove (ADR-107).
            let cmd = match self.q(|c| query::retirement(c, file, generation, store, false)) {
                Ok(cmd) => cmd,
                Err(e) => {
                    results[idx] = Some(Err(e));
                    continue;
                }
            };
            if let Err(e) = self.confirm_other(&a, store).await {
                results[idx] = Some(Err(e));
                continue;
            }
            prepared.push((idx, cmd, retiring));
        }

        if !prepared.is_empty() {
            // Phase 2: propose all confirmed retirements while `Retirement`
            // marks stay held until apply completes. Checkpoint-gated delete
            // holding (#1603) keeps the retired local objects intact on disk
            // until Phase 3 makes both the confirmed surviving copies and the
            // retirements durable on a majority of voters.
            let mut any_retired = false;
            if prepared.len() == 1 {
                let (idx, cmd, _retiring) = prepared.pop().expect("one prepared");
                let r = self.propose(cmd).await.map(|_| ());
                any_retired = r.is_ok();
                results[idx] = Some(r);
            } else {
                let mut indices = Vec::with_capacity(prepared.len());
                let mut cmds = Vec::with_capacity(prepared.len());
                let mut guards = Vec::with_capacity(prepared.len());
                for (idx, cmd, retiring) in prepared {
                    indices.push(idx);
                    cmds.push(cmd);
                    guards.push(retiring);
                }
                match self.propose(Command::Batch(cmds)).await {
                    Ok(Reply::Batch(replies)) if replies.len() == indices.len() => {
                        for (idx, r) in indices.into_iter().zip(replies) {
                            let r = r.map(|_| ());
                            if r.is_ok() {
                                any_retired = true;
                            }
                            results[idx] = Some(r);
                        }
                    }
                    Ok(other) => {
                        let e = NestError::Io(format!("unexpected {other:?}"));
                        for idx in indices {
                            results[idx] = Some(Err(e.clone()));
                        }
                    }
                    Err(e) => {
                        for idx in indices {
                            results[idx] = Some(Err(e.clone()));
                        }
                    }
                }
                drop(guards);
            }

            // Phase 3: ONE majority `Sync` barrier for the whole group makes
            // both the surviving copy listings and the retirements durable in
            // `meta.sqlite` + `raft.sqlite` (ADR-123, #1603), immediately
            // releasing the held local deletes for reclamation. If quorum is
            // lost right after commit, held deletes stay safely on disk until
            // durability advances.
            if any_retired && let Err(e) = self.sync_metadata().await {
                tracing::warn!(
                    error = %e,
                    "post-retirement metadata sync failed; keeping retired objects held on disk until durable"
                );
            }
        }

        results
            .into_iter()
            .map(|r| r.expect("every input item assigned a result"))
            .collect()
    }

    /// Remove `store`'s copy of exactly `generation` (a plan step): fails
    /// with `NotFound` if the file moved on since it was planned.
    pub async fn evict_generation(
        &self,
        file: FileId,
        generation: Generation,
        store: nest_types::StoreId,
    ) -> NestResult<()> {
        self.evict_generation_chunk(&[(file, generation, store)])
            .await
            .pop()
            .expect("one item")
    }

    /// Remove a batch of `(file, generation, store)` copies in groups of
    /// [`EVICT_BATCH`], sharing one `sync_metadata()` barrier and one batched
    /// retirement proposal per group while keeping `retiring` marks held across
    /// the whole group.
    pub async fn evict_generations_batch(
        &self,
        copies: &[(FileId, Generation, nest_types::StoreId)],
    ) -> Vec<NestResult<()>> {
        let mut out = Vec::with_capacity(copies.len());
        for chunk in copies.chunks(EVICT_BATCH) {
            out.extend(self.evict_generation_chunk(chunk).await);
        }
        out
    }

    /// Remove `store`'s copy of `file` (refused for the last live copy).
    pub async fn evict_from(&self, file: FileId, store: nest_types::StoreId) -> NestResult<bool> {
        let a = self.raw_attr(file)?;
        // Never hold open an object about to be removed here.
        {
            let key = ObjectKey::new(file, a.generation);
            let mut m = self.serve_files.lock();
            if m.get(&key).is_some_and(|e| e.store == store) {
                m.remove(&key);
            }
        }
        if !self.q(|c| query::has_live_replica(c, file, a.generation, store))? {
            return Ok(false);
        }
        self.evict_generation(file, a.generation, store).await?;
        Ok(true)
    }

    /// Remove `store`'s copy of each file in `files` in groups of
    /// [`EVICT_BATCH`] actual evictions (refused for the last live copy;
    /// `Ok(false)` if `store` holds no live copy of the file's current
    /// generation).
    pub async fn evict_from_batch(
        &self,
        files: &[FileId],
        store: nest_types::StoreId,
    ) -> Vec<NestResult<bool>> {
        let mut out: Vec<Option<NestResult<bool>>> = vec![None; files.len()];
        let mut pending_idx: Vec<usize> = Vec::with_capacity(EVICT_BATCH);
        let mut pending_copies: Vec<(FileId, Generation, nest_types::StoreId)> =
            Vec::with_capacity(EVICT_BATCH);

        for (idx, &file) in files.iter().enumerate() {
            let a = match self.raw_attr(file) {
                Ok(a) => a,
                Err(e) => {
                    out[idx] = Some(Err(e));
                    continue;
                }
            };
            // Never hold open an object about to be removed here.
            {
                let key = ObjectKey::new(file, a.generation);
                let mut m = self.serve_files.lock();
                if m.get(&key).is_some_and(|e| e.store == store) {
                    m.remove(&key);
                }
            }
            match self.q(|c| query::has_live_replica(c, file, a.generation, store)) {
                Ok(false) => {
                    out[idx] = Some(Ok(false));
                    continue;
                }
                Err(e) => {
                    out[idx] = Some(Err(e));
                    continue;
                }
                Ok(true) => {}
            }
            pending_idx.push(idx);
            pending_copies.push((file, a.generation, store));
            if pending_copies.len() >= EVICT_BATCH {
                let res = self.evict_generation_chunk(&pending_copies).await;
                for (i, r) in pending_idx.drain(..).zip(res) {
                    out[i] = Some(r.map(|()| true));
                }
                pending_copies.clear();
            }
        }
        if !pending_copies.is_empty() {
            let res = self.evict_generation_chunk(&pending_copies).await;
            for (i, r) in pending_idx.drain(..).zip(res) {
                out[i] = Some(r.map(|()| true));
            }
        }

        out.into_iter()
            .map(|r| r.expect("every input file assigned a result"))
            .collect()
    }

    /// Make this host's live store hold `a`'s generation when only one of
    /// its disks does, so the copy can become a working object (writes and
    /// ownership use the live store; ADR-073). The disk's copy then goes.
    async fn pull_to_live(&self, a: &FileAttr) -> NestResult<()> {
        let key = ObjectKey::new(a.id, a.generation);
        let Some((from, _)) = self.d.servable_local(key) else {
            return Err(NestError::Unavailable("no copy here".into()));
        };
        let live = self.me().live_store();
        if from == live {
            return Ok(());
        }
        self.replicate_into(a.id, live).await?;
        let _ = self.evict_generation(a.id, a.generation, from).await;
        Ok(())
    }

    /// Move this host's copy of `file` from one of its stores to another
    /// (its live store or a disk): copied on this host, never over the
    /// network, then removed from `from` (ADR-073).
    pub async fn move_between(
        &self,
        file: FileId,
        from: nest_types::StoreId,
        to: nest_types::StoreId,
    ) -> NestResult<u64> {
        self.move_between_until(file, from, to, || false)
            .await
            .map(|n| n.unwrap_or(0))
    }

    /// `replicate_into`, aborting promptly if `stop()` becomes true while
    /// copying or before publication. Dropping an in-flight copy unlinks its
    /// partial staging file and removes any uncommitted local object via
    /// `Claim::drop`. Returns `Ok(None)` when stopped.
    async fn replicate_into_until(
        &self,
        file: FileId,
        target: nest_types::StoreId,
        stop: &impl Fn() -> bool,
    ) -> NestResult<Option<u64>> {
        let dest = self.dest(target)?;
        let a = self.copyable(file, None)?;
        let key = ObjectKey::new(file, a.generation);
        let wait_stop = || async {
            while !stop() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        let staged = tokio::select! {
            r = async {
                let claim = self.d.claim(target, &dest, key).await;
                let copied = Arc::default();
                self.stage_copy(&a, claim, target, &copied, true).await
            } => r?,
            _ = wait_stop() => return Ok(None),
        };
        if stop() {
            return Ok(None);
        }
        match staged {
            Some(staged) => tokio::select! {
                mut r = self.publish(vec![staged]) => r.pop().expect("one").map(Some),
                _ = wait_stop() => Ok(None),
            },
            None => Ok(Some(0)),
        }
    }

    /// `move_between`, aborting an in-flight copy and stopping without
    /// removing `from`'s copy if `stop()` becomes true before eviction starts.
    /// Returns `Ok(None)` when stopped.
    pub async fn move_between_until(
        &self,
        file: FileId,
        from: nest_types::StoreId,
        to: nest_types::StoreId,
        stop: impl Fn() -> bool,
    ) -> NestResult<Option<u64>> {
        if from.host() != Some(self.me()) || to.host() != Some(self.me()) {
            return Err(NestError::Invalid("both stores must be this host's".into()));
        }
        let a = self.raw_attr(file)?;
        if !self.q(|c| query::has_live_replica(c, file, a.generation, from))? {
            return Ok(Some(0));
        }
        if stop() {
            return Ok(None);
        }
        let Some(n) = self.replicate_into_until(file, to, &stop).await? else {
            return Ok(None);
        };
        if stop() {
            return Ok(None);
        }
        // Never cancel mid-eviction: once the destination copy is published,
        // `evict_generation` either starts or runs to completion.
        self.evict_generation(file, a.generation, from).await?;
        Ok(Some(n))
    }

    // ------------------------------------------------------------ misc

    /// The mount's size and free space: the live store's disk and every
    /// usable extra disk together (ADR-073).
    pub fn statfs(&self) -> NestResult<(nest_store::Capacity, u64)> {
        let mut cap = self.d.store().capacity().map_err(io)?;
        for d in self.d.disks() {
            if let Ok(c) = d.store.capacity() {
                cap.total += c.total;
                cap.free += c.free;
            }
        }
        let t = self.q(query::totals)?;
        Ok((cap, t.files + t.dirs))
    }
}

/// Number of replica evictions grouped behind one `sync_metadata()` barrier
/// and one batched retirement proposal (ADR-123).
pub const EVICT_BATCH: usize = 256;

/// Transfers into one archive store at once.
const ARCHIVE_TRANSFERS: usize = 2;

/// How long a handle trusts a STABLE generation's attributes on the fast
/// path.
const ATTR_TTL: std::time::Duration = std::time::Duration::from_secs(1);

/// How long an open served object is trusted before a full re-check.
/// A served object idle this long is closed.
const SERVE_TTL: std::time::Duration = std::time::Duration::from_secs(2);
/// A served object is re-checked against metadata (closed, then reopened
/// by the full `servable` check) at least this often, however busy.
const SERVE_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(30);
const SERVE_FILES_MAX: usize = 4096;

/// An object kept open for serving (see `Vfs::serve_files`).
struct ServeEntry {
    file: Arc<std::fs::File>,
    /// The store it was opened from (this host's live store or a disk).
    store: nest_types::StoreId,
    opened: std::time::Instant,
    used: std::time::Instant,
}

impl ServeEntry {
    fn live(&self) -> bool {
        self.used.elapsed() < SERVE_TTL && self.opened.elapsed() < SERVE_MAX_AGE
    }
}

impl nest_fabric::ReadSource for Vfs {
    /// Objects already open for serving: the lease and fences are checked,
    /// nothing else (the fabric's completion thread calls this).
    fn open_now(
        &self,
        file: FileId,
        generation: Generation,
    ) -> Option<Result<nest_fabric::ServeFile, NestError>> {
        let f = self.cached_serve_file(ObjectKey::new(file, generation))?;
        Some(Ok(nest_fabric::ServeFile {
            file: f,
            guard: Box::new(self.arc().track_owned(file)),
        }))
    }

    /// The full check (metadata, live replica) and open, off the fabric's
    /// thread; the object stays open for later reads.
    fn open(
        &self,
        file: FileId,
        generation: Generation,
    ) -> futures::future::BoxFuture<'static, Result<nest_fabric::ServeFile, NestError>> {
        let me = self.arc();
        Box::pin(async move {
            let guard = me.clone().track_owned(file);
            let me2 = me.clone();
            let f = tokio::task::spawn_blocking(move || me2.serve_file(file, generation))
                .await
                .map_err(|e| NestError::Io(e.to_string()))??;
            Ok(nest_fabric::ServeFile {
                file: f,
                guard: Box::new(guard),
            })
        })
    }
}

/// Writes other hosts send over RDMA or TCP lanes: applied exactly as a
/// `DataReq::Write` is.
impl nest_fabric::WriteSink for Vfs {
    fn write(
        &self,
        op: nest_fabric::WriteOp,
        data: bytes::Bytes,
    ) -> futures::future::BoxFuture<'static, Result<u32, NestError>> {
        let me = self.arc();
        Box::pin(async move { me.owner_write(op, data).await })
    }
}

/// `Inflight` for reads that outlive a borrow (served through the fabric's
/// ring).
struct InflightOwned {
    vfs: Arc<Vfs>,
    file: FileId,
}

impl Drop for InflightOwned {
    fn drop(&mut self) {
        drop(Inflight {
            vfs: &self.vfs,
            file: self.file,
        });
    }
}

impl Vfs {
    fn track_owned(self: Arc<Self>, file: FileId) -> InflightOwned {
        *self.inflight.lock().entry(file).or_default() += 1;
        InflightOwned { vfs: self, file }
    }
}

/// A grant may have committed before the owner has applied it. Limit
/// waiting after explicit Stale rejections, never the mutation itself.
struct MutationRetry {
    /// When the attempt under way began.
    began: Instant,
    /// The grant waited for, and until when; how many there were.
    until: Option<(Epoch, Instant)>,
    grants: u32,
    pause: Duration,
}

impl MutationRetry {
    fn new() -> Self {
        Self {
            began: Instant::now(),
            until: None,
            grants: 0,
            pause: STALE_PAUSE,
        }
    }

    async fn wait(&mut self, vfs: &Vfs, tid: u32, epoch: Epoch) -> NestResult<()> {
        let now = Instant::now();
        // The grant may end while this waits. The next one gets a limit of
        // its own, as its owner has to apply it too, but only once.
        let until = match self.until {
            Some((e, until)) if e == epoch || self.grants > 1 => until,
            _ => {
                self.grants += 1;
                let until = now + vfs.d.lease();
                self.until = Some((epoch, until));
                until
            }
        };
        // Only an attempt that began after the limit was the last: the answer
        // to an earlier one may have waited here for as long.
        if self.began >= until || vfs.abandoned(tid) {
            return Err(NestError::Busy("ownership kept changing".into()));
        }
        // Try once more even if refresh or acquiring the next epoch takes
        // us past the limit. A further Stale ends the loop.
        let _ = tokio::time::timeout_at(until.into(), vfs.refresh()).await;
        tokio::time::sleep(
            self.pause
                .min(until.saturating_duration_since(Instant::now())),
        )
        .await;
        self.pause = (self.pause * 2).min(Duration::from_millis(200));
        if vfs.abandoned(tid) {
            return Err(NestError::Busy("ownership kept changing".into()));
        }
        self.began = Instant::now();
        Ok(())
    }
}

#[derive(Clone, Debug)]
enum OwnerOp {
    Write {
        offset: u64,
        append: bool,
        /// Shared, not copied: an RDMA write's bytes stay in the fabric's
        /// staging slot until applied.
        data: bytes::Bytes,
    },
    Truncate(u64),
    Fsync {
        data_only: bool,
    },
}

/// Every few seconds fold open handles' read counters into usage and write
/// the batch on a blocking thread (ADR-028).
async fn fold_usage(vfs: Weak<Vfs>) {
    loop {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let Some(v) = vfs.upgrade() else { return };
        let handles: Vec<Arc<Handle>> = v.handles.lock().values().cloned().collect();
        for h in &handles {
            v.fold_handle(h);
        }
        let usage = v.usage.clone();
        drop(v);
        if let Ok(Err(e)) = tokio::task::spawn_blocking(move || usage.flush()).await {
            tracing::warn!(error = %e, "writing usage statistics failed");
        }
    }
}

/// Measure the disk's read rate once the host is idle after boot, then
/// daily (ADR-030). The measurement reads a few GiB with direct I/O, so it
/// waits for a quiet minute rather than competing with real reads.
async fn probe_disk(vfs: Weak<Vfs>) {
    const DAY: u64 = 86_400;
    tokio::time::sleep(Duration::from_secs(60)).await;
    loop {
        let Some(v) = vfs.upgrade() else { return };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let last = crate::diskprobe::load_for(v.d.state_dir(), v.d.store().root())
            .map_or(0, |b| b.measured_at);
        let due = now.saturating_sub(last) >= DAY;
        if due && v.balancer.idle() && v.handles.lock().is_empty() {
            let store = v.d.store().clone();
            drop(v);
            if let Ok(Some(bps)) =
                tokio::task::spawn_blocking(move || crate::diskprobe::measure(&store)).await
            {
                let Some(v) = vfs.upgrade() else { return };
                let b = crate::diskprobe::DiskBandwidth {
                    bytes_per_s: bps,
                    measured_at: now,
                    data_dir: Some(v.d.store().root().display().to_string()),
                };
                crate::diskprobe::save(v.d.state_dir(), &b);
                v.disk_bps.store(bps, Ordering::Relaxed);
                tracing::info!(bytes_per_s = bps, "disk read rate measured");
            }
            // Each extra disk the same way (ADR-073), one at a time.
            let disks = match vfs.upgrade() {
                Some(v) => v.d.disks(),
                None => return,
            };
            for d in disks {
                let st = d.store.clone();
                if let Ok(Some(bps)) =
                    tokio::task::spawn_blocking(move || crate::diskprobe::measure(&st)).await
                {
                    let b = crate::diskprobe::DiskBandwidth {
                        bytes_per_s: bps,
                        measured_at: now,
                        data_dir: None,
                    };
                    crate::diskprobe::save(d.store.root(), &b);
                    tracing::info!(disk = %d.name, bytes_per_s = bps, "disk read rate measured");
                }
            }
            tokio::time::sleep(Duration::from_secs(600)).await;
        } else {
            drop(v);
            tokio::time::sleep(Duration::from_secs(if due { 30 } else { 3600 })).await;
        }
    }
}

/// Snapshot read latencies once a second (windows are differences).
/// Close served objects nobody read lately (see `Vfs::sweep_serve_files`).
async fn sweep_serve_files(vfs: std::sync::Weak<Vfs>) {
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
    loop {
        tick.tick().await;
        let Some(v) = vfs.upgrade() else { return };
        v.sweep_serve_files();
        // Scattered reads complete on a fabric thread, bypassing checked_read.
        // Probe only stalled callbacks, on the same lease budget.
        if let Some(fab) = v.fabric() {
            let lease = v.d.lease();
            let Some(before) = Instant::now().checked_sub(lease) else {
                continue;
            };
            for peer in fab.slow_read_peers(before) {
                let (v, fab) = (v.clone(), fab.clone());
                tokio::spawn(async move {
                    if !v.read_peers.probe(v.rpc(), peer, lease).await {
                        fab.release_slow_readers(peer, before);
                    }
                });
            }
        }
    }
}

async fn roll_io_stats(io: std::sync::Weak<nest_fabric::iostats::IoStats>) {
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
    loop {
        tick.tick().await;
        let Some(io) = io.upgrade() else { return };
        io.roll();
    }
}

/// The rendezvous key of a scattered read: its file and 1 MiB region, so a
/// region is always asked of the same holder (ADR-034).
fn region_key(file: FileId, offset: u64) -> u64 {
    file.0.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (offset >> 20)
}

/// A scattered read from another host, reserved and ready to send (see
/// `Vfs::prepare_remote`).
pub struct ScatteredRead {
    vfs: Arc<Vfs>,
    h: Arc<Handle>,
    generation: Generation,
    offset: u64,
    reservation: nest_fabric::Reservation,
    ticket: crate::balance::Ticket,
}

impl ScatteredRead {
    /// Send it; `done` gets the bytes (or an error, after which the caller
    /// should retry through `Vfs::read`, which refreshes and reroutes).
    pub fn start(self, done: nest_fabric::ReadDone) {
        let ScatteredRead {
            vfs,
            h,
            generation,
            offset,
            reservation,
            ticket,
        } = self;
        let file = h.file;
        reservation.send(
            file,
            generation,
            offset,
            Box::new(move |r| {
                match &r {
                    Ok(b) => {
                        ticket.finish(b.len() as u64);
                        vfs.count_read(&h, crate::usage::Source::Remote, b.len() as u64);
                    }
                    Err(_) => {
                        ticket.fail();
                        *h.stable_attr.lock() = None;
                    }
                }
                done(r);
            }),
        );
    }
}

/// One uncached read of exactly `[offset, offset+size)` over `bulk`.
async fn bulk_exact(
    bulk: Arc<dyn crate::bulk::Bulk>,
    source: NodeId,
    file: FileId,
    generation: Generation,
    offset: u64,
    size: u32,
) -> NestResult<Vec<u8>> {
    let mut out = Vec::with_capacity(size as usize);
    let chunk = bulk.chunk();
    while out.len() < size as usize {
        let want = (size as usize - out.len()).min(chunk);
        let b = bulk
            .clone()
            .fetch(source, file, generation, offset + out.len() as u64, want)
            .await?;
        out.extend_from_slice(&b);
        if b.len() < want {
            break;
        }
    }
    Ok(out)
}
