//! The node-local data service.
//!
//! [`DataNode`] turns replicated facts into local actions and owns
//! everything a node does with file contents:
//!
//! - Effects from the state machine arrive synchronously
//!   ([`nest_raft::EffectHandler`]); object operations are queued on
//!   per-file-ordered workers and start immediately. An invalidated replica
//!   is fenced from reads at once and its deletion starts without any job
//!   engine, debounce or garbage-collection pass (PROPOSAL invariant 4).
//! - Startup and snapshot-install reconciliation make the object directory
//!   agree with committed metadata before anything is served.
//! - Sessions, orphan release, and (later milestones) ranged reads,
//!   owner-routed writes and whole-file transfers.

pub mod balance;
mod claim;
pub mod diskprobe;
pub mod fsck;
mod local;
pub mod push;
mod push_buffers;
pub mod push_record;
/// Read latencies by kind and size (recorded by the fabric and the VFS).
pub use nest_fabric::iostats;
mod bulk;
mod remote;
mod session;
pub mod usage;
pub mod vfs;

pub use claim::{Claim, Found};
pub use local::{
    ARCHIVE_STORE_BASE, Archive, ArchiveConfig, DISK_TRANSFERS, DataNode, DataOptions, DiskConfig,
    HOLD_FILE, HOST_MARKER, ReconcileReport, ReleaseReport, is_archive,
};
pub use vfs::{
    Copy, CopyKind, FenceHook, OpenMode, Passthrough, PushObject, PushRead, Vfs, VfsConfig,
};
