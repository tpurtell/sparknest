//! WAL checkpointing on our own schedule (ADR-026).
//!
//! Both databases run in WAL mode with `synchronous=NORMAL` and SQLite's
//! automatic checkpoints off, so a commit costs no fsync. A checkpoint
//! fsyncs the WAL before copying it into the database, so the interval
//! between checkpoints is how much can be lost if every host loses power
//! at once. One thread per database runs a passive checkpoint (it never
//! blocks writers) about once a second when the WAL has grown. Writers set
//! `journal_size_limit` so the WAL file is cut back when it restarts.

use rusqlite::Connection;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

/// Default time between checkpoints while there are pending changes.
pub const INTERVAL: Duration = Duration::from_secs(1);
/// Size the WAL file is cut back to when it restarts (`journal_size_limit`).
pub const WAL_LIMIT: i64 = 8 << 20;
/// WAL size ceiling for a non-voting learner's metadata database before a
/// passive background checkpoint runs (avoiding 1 s checkpoint + WAL-restart
/// fsync storms on busy local disks).
pub const LEARNER_WAL_LIMIT: i64 = 64 << 20;

const MODE_PAUSED: u64 = 0;
const MODE_PERIODIC: u64 = 1;

/// Keeps the checkpoint thread alive; the thread stops once every clone is
/// dropped.
#[derive(Clone)]
pub struct Checkpointer {
    #[allow(dead_code)]
    token: Arc<()>,
    mode: Arc<AtomicU64>,
    wal_restart_pending: Arc<AtomicBool>,
}

impl Checkpointer {
    /// Run a passive checkpoint every interval whenever the WAL grows (voters).
    pub fn set_periodic(&self) {
        self.mode.store(MODE_PERIODIC, Ordering::Release);
    }

    /// Pause background checkpointing completely (learner Raft log).
    pub fn set_paused(&self) {
        self.mode.store(MODE_PAUSED, Ordering::Release);
    }

    /// Run a passive checkpoint only once the WAL reaches at least `bytes`
    /// (learner metadata database).
    pub fn set_threshold(&self, bytes: u64) {
        self.mode.store(bytes.max(2), Ordering::Release);
    }

    /// Set when the WAL is empty or fully backfilled (`nBackfill == mxFrame`),
    /// so SQLite's next writer commit will restart the WAL at frame 0 and
    /// fsync the WAL header whenever `PRAGMA synchronous != OFF`.
    pub(crate) fn wal_restart_pending(&self) -> Arc<AtomicBool> {
        self.wal_restart_pending.clone()
    }
}

fn wal_len(db: &Path) -> u64 {
    let mut wal = db.as_os_str().to_owned();
    wal.push("-wal");
    std::fs::metadata(PathBuf::from(wal))
        .map(|m| m.len())
        .unwrap_or(0)
}

/// Start checkpointing `db` (which must already be in WAL mode).
pub fn start(db: &Path, interval: Duration) -> Checkpointer {
    let token = Arc::new(());
    let weak: Weak<()> = Arc::downgrade(&token);
    let mode = Arc::new(AtomicU64::new(MODE_PERIODIC));
    let mode_bg = mode.clone();
    let wal_restart_pending = Arc::new(AtomicBool::new(wal_len(db) == 0));
    let pending_bg = wal_restart_pending.clone();
    let path = db.to_path_buf();
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let _ = std::thread::Builder::new()
        .name(format!("ckpt-{name}"))
        .spawn(move || {
            let mut last = wal_len(&path);
            let step = Duration::from_millis(25).min(interval.max(Duration::from_millis(5)));
            'run: loop {
                let mut waited = Duration::ZERO;
                while waited < interval {
                    std::thread::sleep(step);
                    waited += step;
                    if weak.upgrade().is_none() {
                        break 'run;
                    }
                }
                let cur_mode = mode_bg.load(Ordering::Acquire);
                if cur_mode == MODE_PAUSED {
                    continue;
                }
                let len = wal_len(&path);
                if cur_mode == MODE_PERIODIC {
                    if len == 0 || len == last {
                        continue;
                    }
                } else if len < cur_mode {
                    continue;
                }
                // Opened per checkpoint: holding a connection would pin the
                // file after its owner closes it (and confuse SQLite if a
                // wiped database is recreated in this process).
                let Ok(c) = Connection::open(&path) else {
                    continue;
                };
                let _ = c.busy_timeout(Duration::from_millis(200));
                // Always sync the WAL and main DB safely during checkpointing
                // so a crash mid-checkpoint never corrupts the main database.
                let _ = c.pragma_update(None, "synchronous", "NORMAL");
                // PASSIVE only: TRUNCATE/RESTART take the write lock, and a
                // writer's read-to-write upgrade then fails with SQLITE_BUSY.
                match c.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                }) {
                    Ok((_, log, checkpointed)) => {
                        if checkpointed > 0 {
                            crate::storage_hook::on_fsync(
                                &path,
                                crate::storage_hook::FsyncKind::Checkpoint,
                            );
                        }
                        if log > 0 && checkpointed == log {
                            pending_bg.store(true, Ordering::Release);
                        }
                    }
                    Err(e) => {
                        tracing::debug!(db = %path.display(), error = %e, "checkpoint deferred");
                    }
                }
                drop(c);
                last = wal_len(&path);
            }
        });
    Checkpointer {
        token,
        mode,
        wal_restart_pending,
    }
}

/// Make everything committed to `db` so far durable now: fsync its WAL.
/// Used for the metadata barrier behind an application's fsync.
pub fn sync_wal(db: &Path) -> std::io::Result<()> {
    crate::storage_hook::on_fsync(db, crate::storage_hook::FsyncKind::SyncWal);
    let mut wal = db.as_os_str().to_owned();
    wal.push("-wal");
    match std::fs::File::open(PathBuf::from(wal)) {
        Ok(f) => f.sync_data(),
        // No WAL: everything is already in the (synced) database file.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}
