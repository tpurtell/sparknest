//! WAL checkpointing on our own schedule (ADR-026).
//!
//! Both databases run in WAL mode with `synchronous=NORMAL` and SQLite's
//! automatic checkpoints off, so a commit costs no fsync. A checkpoint
//! fsyncs the WAL before copying it into the database, so the interval
//! between checkpoints is how much can be lost if every host loses power
//! at once. One thread per database runs a passive checkpoint (it never
//! blocks writers) about once a second when the WAL has grown. Writers set
//! `journal_size_limit` (`WAL_LIMIT`) so the WAL file is cut back when it
//! restarts.
//!
//! Confirmed non-voting learners (#1460) keep `meta.sqlite` at
//! `synchronous=NORMAL` and `journal_size_limit=WAL_LIMIT` (strictly below
//! [`LEARNER_WAL_THRESHOLD`]), switching its checkpointer to threshold mode:
//! checkpoints only run when active uncheckpointed WAL frames (inspected via
//! read-only `PRAGMA wal_checkpoint(NOOP)`) reach [`LEARNER_WAL_THRESHOLD`],
//! avoiding per-second checkpoint + WAL-restart fsync storms without ever
//! lowering SQLite's `synchronous` level.

use rusqlite::Connection;
use std::path::{Path, PathBuf};
#[cfg(any(test, feature = "test-hooks"))]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

/// Default time between checkpoints while there are pending changes.
pub const INTERVAL: Duration = Duration::from_secs(1);
/// Size the WAL file is cut back to when it restarts (`journal_size_limit`).
/// Strictly below [`LEARNER_WAL_THRESHOLD`] so learner WAL files shrink back
/// below the trigger after every WAL restart.
pub const WAL_LIMIT: i64 = 8 << 20;
/// Active WAL bytes threshold for a non-voting learner's metadata database
/// before a passive background checkpoint runs (16,384 frames at 4 KiB pages).
pub const LEARNER_WAL_THRESHOLD: u64 = 64 << 20;

const MODE_PAUSED: u64 = 0;
const MODE_PERIODIC: u64 = 1;

/// Keeps the checkpoint thread alive; the thread stops once every clone is
/// dropped.
#[derive(Clone)]
pub struct Checkpointer {
    #[allow(dead_code)]
    token: Arc<()>,
    mode: Arc<AtomicU64>,
    errors: Arc<AtomicU64>,
    #[cfg(any(test, feature = "test-hooks"))]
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

    /// Run a passive checkpoint only once active uncheckpointed WAL frames
    /// reach at least `bytes` (learner metadata database).
    pub fn set_threshold(&self, bytes: u64) {
        self.mode.store(bytes.max(2), Ordering::Release);
    }

    /// Number of non-busy checkpoint errors observed by the background thread.
    pub fn errors(&self) -> u64 {
        self.errors.load(Ordering::Relaxed)
    }

    /// Set when the WAL is empty or fully backfilled (`nBackfill == mxFrame`),
    /// so SQLite's next writer commit will restart the WAL at frame 0 and
    /// fsync the WAL header whenever `PRAGMA synchronous != OFF`.
    #[cfg(any(test, feature = "test-hooks"))]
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

fn is_busy(e: &rusqlite::Error) -> bool {
    matches!(
        e.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
    )
}

fn record_error(errors: &AtomicU64, path: &Path, action: &str, e: &rusqlite::Error) {
    if is_busy(e) {
        tracing::debug!(db = %path.display(), error = %e, "{action} deferred");
    } else {
        errors.fetch_add(1, Ordering::Relaxed);
        tracing::error!(db = %path.display(), error = %e, "{action} failed");
    }
}

/// Start checkpointing `db` (which must already be in WAL mode).
pub fn start(db: &Path, interval: Duration) -> Checkpointer {
    let token = Arc::new(());
    let weak: Weak<()> = Arc::downgrade(&token);
    let mode = Arc::new(AtomicU64::new(MODE_PERIODIC));
    let mode_bg = mode.clone();
    let errors = Arc::new(AtomicU64::new(0));
    let errors_bg = errors.clone();
    #[cfg(any(test, feature = "test-hooks"))]
    let wal_restart_pending = Arc::new(AtomicBool::new(wal_len(db) == 0));
    #[cfg(any(test, feature = "test-hooks"))]
    let pending_bg = wal_restart_pending.clone();
    let path = db.to_path_buf();
    // Snapshot WAL length synchronously before returning so commits made
    // immediately after `start()` are never missed if thread startup lags.
    let mut last = wal_len(&path);
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let _ = std::thread::Builder::new()
        .name(format!("ckpt-{name}"))
        .spawn(move || {
            let mut prev_mode = MODE_PERIODIC;
            let step = Duration::from_millis(50).min(interval.max(Duration::from_millis(5)));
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
                if cur_mode != prev_mode {
                    last = 0;
                    prev_mode = cur_mode;
                }
                if cur_mode == MODE_PAUSED {
                    continue;
                }
                let len = wal_len(&path);
                if cur_mode == MODE_PERIODIC {
                    if len == 0 || len == last {
                        continue;
                    }
                } else if len < cur_mode {
                    // Active WAL bytes (log_frames * page_size) cannot exceed
                    // the physical `-wal` file size, so skip without opening SQLite.
                    continue;
                }
                // Opened per checkpoint: holding a connection would pin the
                // file after its owner closes it (and confuse SQLite if a
                // wiped database is recreated in this process).
                let c = match Connection::open(&path) {
                    Ok(c) => c,
                    Err(e) => {
                        record_error(&errors_bg, &path, "checkpoint open", &e);
                        continue;
                    }
                };
                let _ = c.busy_timeout(Duration::from_millis(200));
                // Always sync the WAL and main DB safely during checkpointing
                // so a crash mid-checkpoint never corrupts the main database.
                if let Err(e) = c.pragma_update(None, "synchronous", "NORMAL") {
                    record_error(&errors_bg, &path, "checkpoint synchronous=NORMAL", &e);
                    continue;
                }
                let prev_ckpt = if cur_mode != MODE_PERIODIC {
                    // Threshold mode: inspect active WAL frames via read-only
                    // `PRAGMA wal_checkpoint(NOOP)` (no locks, writes, or fsyncs)
                    // so a retained `-wal` file size after a WAL restart never
                    // triggers checkpoints on subsequent small commits.
                    let page_size: i64 = match c.pragma_query_value(None, "page_size", |r| r.get(0))
                    {
                        Ok(ps) if ps > 0 => ps,
                        Ok(ps) => {
                            errors_bg.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(
                                db = %path.display(),
                                page_size = ps,
                                "checkpoint observed invalid SQLite page_size"
                            );
                            continue;
                        }
                        Err(e) => {
                            record_error(&errors_bg, &path, "checkpoint page_size query", &e);
                            continue;
                        }
                    };
                    let (noop_log, noop_ckpt) =
                        match c.query_row("PRAGMA wal_checkpoint(NOOP)", [], |r| {
                            Ok((r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
                        }) {
                            Ok(pair) => pair,
                            Err(e) => {
                                record_error(&errors_bg, &path, "WAL checkpoint(NOOP)", &e);
                                continue;
                            }
                        };
                    if noop_log < 0 || noop_ckpt < 0 {
                        errors_bg.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(
                            db = %path.display(),
                            log = noop_log,
                            checkpointed = noop_ckpt,
                            "WAL checkpoint(NOOP) reported unavailable WAL"
                        );
                        continue;
                    }
                    if noop_log <= noop_ckpt {
                        continue;
                    }
                    let active_bytes = (noop_log as u64).saturating_mul(page_size as u64);
                    if active_bytes < cur_mode {
                        continue;
                    }
                    noop_ckpt
                } else {
                    0
                };
                // Re-check mode right before PASSIVE so a concurrent transition
                // out of periodic mode cannot run a stale periodic checkpoint.
                if mode_bg.load(Ordering::Acquire) != cur_mode {
                    continue;
                }
                // PASSIVE only: TRUNCATE/RESTART take the write lock, and a
                // writer's read-to-write upgrade then fails with SQLITE_BUSY.
                match c.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                }) {
                    Ok((busy, log, checkpointed)) => {
                        if log < 0 || checkpointed < 0 {
                            errors_bg.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(
                                db = %path.display(),
                                busy,
                                log,
                                checkpointed,
                                "WAL checkpoint(PASSIVE) returned negative frame count"
                            );
                        } else {
                            #[cfg(any(test, feature = "test-hooks"))]
                            {
                                if checkpointed > prev_ckpt {
                                    crate::storage_hook::on_fsync(
                                        &path,
                                        crate::storage_hook::FsyncKind::Checkpoint,
                                    );
                                }
                                if log > 0 && checkpointed == log {
                                    pending_bg.store(true, Ordering::Release);
                                }
                            }
                            #[cfg(not(any(test, feature = "test-hooks")))]
                            let _ = prev_ckpt;
                            if busy == 0 {
                                drop(c);
                                last = wal_len(&path);
                            }
                        }
                    }
                    Err(e) => {
                        record_error(&errors_bg, &path, "WAL checkpoint(PASSIVE)", &e);
                    }
                }
            }
        });
    Checkpointer {
        token,
        mode,
        errors,
        #[cfg(any(test, feature = "test-hooks"))]
        wal_restart_pending,
    }
}

/// Make everything committed to `db` so far durable now: fsync its WAL.
/// Used for the metadata barrier behind an application's fsync.
pub fn sync_wal(db: &Path) -> std::io::Result<()> {
    #[cfg(any(test, feature = "test-hooks"))]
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage_hook::HookGuard;
    use std::time::Instant;

    fn noop_frames(db: &Path) -> (i64, i64) {
        let c = Connection::open(db).unwrap();
        c.query_row("PRAGMA wal_checkpoint(NOOP)", [], |r| {
            Ok((r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
        })
        .unwrap()
    }

    fn wait_for(desc: &str, timeout: Duration, f: impl Fn() -> bool) {
        let start = Instant::now();
        while start.elapsed() < timeout {
            if f() {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("timed out waiting for {desc}");
    }

    /// Regression test modeled directly on reviewer's `wal_threshold.py`:
    /// even when `journal_size_limit == threshold` (so the `-wal` file never
    /// shrinks below `threshold` after a WAL restart), threshold checkpoints
    /// must fire ONLY once active WAL frames cross the threshold again, never
    /// on every subsequent interval. Also verifies the production case where
    /// `journal_size_limit < threshold` shrinks `-wal` below the threshold.
    #[test]
    fn threshold_checkpoint_only_fires_when_active_wal_crosses_threshold() {
        const THRESHOLD: u64 = 1 << 20; // 1 MiB (256 x 4 KiB pages)

        for (label, journal_limit) in [
            ("limit_equals_threshold", THRESHOLD as i64),
            ("limit_below_threshold", (256 << 10) as i64),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("meta.sqlite");
            let w = Connection::open(&db).unwrap();
            w.pragma_update(None, "page_size", 4096).unwrap();
            w.pragma_update(None, "journal_mode", "WAL").unwrap();
            w.pragma_update(None, "synchronous", "NORMAL").unwrap();
            w.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
            w.pragma_update(None, "journal_size_limit", journal_limit)
                .unwrap();
            w.execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);
                 INSERT INTO t VALUES (1, 0);",
            )
            .unwrap();

            let hook = HookGuard::register(dir.path());
            let ckpt = start(&db, Duration::from_millis(25));
            ckpt.set_threshold(THRESHOLD);

            let mut n = 0i64;
            let bump_until_threshold = |n: &mut i64| {
                loop {
                    *n += 1;
                    w.execute("UPDATE t SET v = ?1 WHERE id = 1", [*n]).unwrap();
                    let (log_frames, _) = noop_frames(&db);
                    if (log_frames as u64) * 4096 >= THRESHOLD {
                        break;
                    }
                }
            };

            // Cycle 1: grow active WAL past 1 MiB -> exactly 1 checkpoint fires.
            bump_until_threshold(&mut n);
            wait_for(
                &format!("{label}: cycle 1 checkpoint"),
                Duration::from_secs(3),
                || hook.stats().checkpoint_fsyncs == 1,
            );
            let (log1, ckpt1) = noop_frames(&db);
            assert_eq!(log1, ckpt1, "{label}: cycle 1 must backfill full WAL");

            // Idle intervals after backfill: no new frames -> no extra checkpoint.
            std::thread::sleep(Duration::from_millis(120));
            assert_eq!(
                hook.stats().checkpoint_fsyncs,
                1,
                "{label}: idle intervals must not re-checkpoint"
            );

            // Restart WAL with 1 commit, then run 6 intervals with 1 small commit
            // each (exact `wal_threshold.py` loop): ZERO extra checkpoints!
            for step in 0..6 {
                n += 1;
                w.execute("UPDATE t SET v = ?1 WHERE id = 1", [n]).unwrap();
                if step == 0 && journal_limit < THRESHOLD as i64 {
                    assert!(
                        wal_len(&db) <= journal_limit as u64,
                        "{label}: WAL file must shrink to journal_size_limit ({journal_limit}), got {}",
                        wal_len(&db)
                    );
                }
                std::thread::sleep(Duration::from_millis(45));
                assert_eq!(
                    hook.stats().checkpoint_fsyncs,
                    1,
                    "{label}: interval {step} after WAL restart must not checkpoint (wal_len={}, noop={:?})",
                    wal_len(&db),
                    noop_frames(&db),
                );
            }

            // Cycle 2: grow active WAL past 1 MiB a second time -> checkpoint #2 fires.
            bump_until_threshold(&mut n);
            wait_for(
                &format!("{label}: cycle 2 checkpoint"),
                Duration::from_secs(3),
                || hook.stats().checkpoint_fsyncs == 2,
            );

            // Restart WAL again + 6 small-commit intervals -> stays at 2!
            for step in 0..6 {
                n += 1;
                w.execute("UPDATE t SET v = ?1 WHERE id = 1", [n]).unwrap();
                std::thread::sleep(Duration::from_millis(45));
                assert_eq!(
                    hook.stats().checkpoint_fsyncs,
                    2,
                    "{label}: post-cycle-2 interval {step} must not checkpoint (wal_len={}, noop={:?})",
                    wal_len(&db),
                    noop_frames(&db),
                );
            }

            assert_eq!(ckpt.errors(), 0, "{label}: unexpected checkpoint errors");
            drop(ckpt);
            drop(w);
        }
    }

    #[cfg(unix)]
    #[test]
    fn checkpoint_io_error_is_surfaced_not_silently_dropped() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        let w = Connection::open(&db).unwrap();
        w.pragma_update(None, "journal_mode", "WAL").unwrap();
        w.pragma_update(None, "synchronous", "NORMAL").unwrap();
        w.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        w.execute_batch("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1);")
            .unwrap();

        // Make the database file read-only so the checkpointer's fresh
        // connection hits SQLITE_READONLY when trying to backfill WAL frames.
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o444)).unwrap();

        let ckpt = start(&db, Duration::from_millis(25));
        // Grow WAL while the main DB is read-only so periodic checkpoint runs.
        w.execute("INSERT INTO t VALUES (2)", []).unwrap();
        wait_for("checkpoint error recorded", Duration::from_secs(2), || {
            ckpt.errors() >= 1
        });

        drop(ckpt);
        drop(w);
        // Restore writable permissions so tempdir cleanup always succeeds.
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o644)).unwrap();
    }
}
