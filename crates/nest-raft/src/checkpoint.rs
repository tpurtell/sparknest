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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

/// Default time between checkpoints while there are pending changes.
pub const INTERVAL: Duration = Duration::from_secs(1);
/// Size the WAL file is cut back to when it restarts (`journal_size_limit`).
/// Strictly below [`LEARNER_WAL_THRESHOLD`] so learner WAL files shrink back
/// below the trigger after every WAL restart.
pub const WAL_LIMIT: i64 = 8 << 20;
/// Active WAL bytes threshold for a non-voting learner's metadata database
/// before a passive background checkpoint runs (16,384 frames at 4 KiB pages).
pub const LEARNER_WAL_THRESHOLD: u64 = 64 << 20;
/// Consecutive non-busy checkpoint errors after which (once sustained for at
/// least [`MIN_FATAL_ERROR_DURATION`]) the node is asked to stop so a failing
/// disk cannot leave the WAL growing unboundedly.
pub const CONSECUTIVE_ERROR_STOP_THRESHOLD: u32 = 5;
/// Minimum duration a streak of consecutive non-busy checkpoint errors must
/// persist before stopping the node (in addition to
/// [`CONSECUTIVE_ERROR_STOP_THRESHOLD`]), so a brief hiccup never stops a
/// healthy node.
pub const MIN_FATAL_ERROR_DURATION: Duration = Duration::from_secs(60);
/// Repeat an `error!` log every Nth consecutive failure (in addition to the
/// first failure and the single fatal stop log).
const ERROR_LOG_EVERY: u32 = 60;

/// Callback invoked once after [`CONSECUTIVE_ERROR_STOP_THRESHOLD`]
/// consecutive non-busy checkpoint errors lasting at least
/// [`MIN_FATAL_ERROR_DURATION`].
pub type FatalCallback = Arc<dyn Fn(String) + Send + Sync>;

const MODE_PAUSED: u64 = 0;
const MODE_PERIODIC: u64 = 1;

struct Streak {
    consecutive: u32,
    first_error_at: Option<Instant>,
    min_fatal_duration: Duration,
}

struct ErrorState {
    errors: AtomicU64,
    streak: parking_lot::Mutex<Streak>,
    fatal_fired: AtomicBool,
    on_fatal: Option<FatalCallback>,
}

impl ErrorState {
    fn new(on_fatal: Option<FatalCallback>, min_fatal_duration: Duration) -> Self {
        ErrorState {
            errors: AtomicU64::new(0),
            streak: parking_lot::Mutex::new(Streak {
                consecutive: 0,
                first_error_at: None,
                min_fatal_duration,
            }),
            fatal_fired: AtomicBool::new(false),
            on_fatal,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn set_min_fatal_duration(&self, min_fatal_duration: Duration) {
        self.streak.lock().min_fatal_duration = min_fatal_duration;
    }

    fn reset(&self) {
        let mut s = self.streak.lock();
        s.consecutive = 0;
        s.first_error_at = None;
    }

    fn consecutive(&self) -> u32 {
        self.streak.lock().consecutive
    }

    fn record_error(&self, path: &Path, action: &str, msg: &str) {
        self.record_error_at(path, action, msg, Instant::now());
    }

    fn record_error_at(&self, path: &Path, action: &str, msg: &str, now: Instant) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        let (streak, elapsed, min_fatal_duration) = {
            let mut s = self.streak.lock();
            let first = *s.first_error_at.get_or_insert(now);
            s.consecutive = s.consecutive.saturating_add(1);
            (
                s.consecutive,
                now.saturating_duration_since(first),
                s.min_fatal_duration,
            )
        };
        let should_stop = streak >= CONSECUTIVE_ERROR_STOP_THRESHOLD
            && elapsed >= min_fatal_duration
            && !self.fatal_fired.swap(true, Ordering::AcqRel);
        if should_stop {
            let reason = format!(
                "WAL checkpoint on {} failed {streak} consecutive times over {:.1}s (last error: {action}: {msg})",
                path.display(),
                elapsed.as_secs_f64()
            );
            tracing::error!(
                db = %path.display(),
                consecutive = streak,
                elapsed_secs = elapsed.as_secs_f64(),
                error = %msg,
                "stopping node: {reason}"
            );
            if let Some(cb) = &self.on_fatal {
                cb(reason);
            }
        } else if streak == 1 || streak.is_multiple_of(ERROR_LOG_EVERY) {
            tracing::error!(
                db = %path.display(),
                consecutive = streak,
                elapsed_secs = elapsed.as_secs_f64(),
                error = %msg,
                "{action} failed"
            );
        } else {
            tracing::debug!(
                db = %path.display(),
                consecutive = streak,
                elapsed_secs = elapsed.as_secs_f64(),
                error = %msg,
                "{action} failed"
            );
        }
    }

    fn record_sqlite_error(&self, path: &Path, action: &str, e: &rusqlite::Error) {
        if is_busy(e) {
            self.reset();
            tracing::debug!(db = %path.display(), error = %e, "{action} deferred");
        } else {
            self.record_error(path, action, &e.to_string());
        }
    }
}

/// Keeps the checkpoint thread alive; the thread stops once every clone is
/// dropped.
#[derive(Clone)]
pub struct Checkpointer {
    #[allow(dead_code)]
    token: Arc<()>,
    stopped: Arc<AtomicBool>,
    mode: Arc<AtomicU64>,
    error_state: Arc<ErrorState>,
    #[cfg(any(test, feature = "test-hooks"))]
    wal_restart_pending: Arc<AtomicBool>,
}

impl Checkpointer {
    /// Stop the background checkpoint thread cleanly even if other clones
    /// remain held (for example after `MetaNode::shutdown`).
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    fn set_mode(&self, new_mode: u64) {
        if self.mode.swap(new_mode, Ordering::AcqRel) != new_mode {
            self.error_state.reset();
        }
    }

    /// Run a passive checkpoint every interval whenever the WAL grows (voters).
    pub fn set_periodic(&self) {
        self.set_mode(MODE_PERIODIC);
    }

    /// Pause background checkpointing completely (learner Raft log).
    pub fn set_paused(&self) {
        self.set_mode(MODE_PAUSED);
    }

    /// Run a passive checkpoint only once active uncheckpointed WAL frames
    /// reach at least `bytes` (learner metadata database).
    pub fn set_threshold(&self, bytes: u64) {
        self.set_mode(bytes.max(2));
    }

    /// Test-only override of the minimum error-streak duration before firing
    /// the fatal callback.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn set_min_fatal_duration(&self, min_fatal_duration: Duration) {
        self.error_state.set_min_fatal_duration(min_fatal_duration);
    }

    /// Number of non-busy checkpoint errors observed by the background thread.
    pub fn errors(&self) -> u64 {
        self.error_state.errors.load(Ordering::Relaxed)
    }

    /// Current streak of consecutive non-busy checkpoint errors (reset to `0`
    /// on any successful or busy checkpoint, `NOOP` below threshold, or mode
    /// change).
    pub fn consecutive_errors(&self) -> u32 {
        self.error_state.consecutive()
    }

    /// Set when the WAL is empty or fully backfilled (`nBackfill == mxFrame`),
    /// so SQLite's next writer commit will restart the WAL at frame 0 and
    /// fsync the WAL header whenever `PRAGMA synchronous != OFF`.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn wal_restart_pending(&self) -> Arc<AtomicBool> {
        self.wal_restart_pending.clone()
    }
}

fn try_wal_len(db: &Path) -> std::io::Result<u64> {
    let mut wal = db.as_os_str().to_owned();
    wal.push("-wal");
    match std::fs::metadata(PathBuf::from(wal)) {
        Ok(m) => Ok(m.len()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(e),
    }
}

fn wal_len(db: &Path) -> u64 {
    try_wal_len(db).unwrap_or(0)
}

fn is_busy(e: &rusqlite::Error) -> bool {
    matches!(
        e.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
    )
}

/// Start checkpointing `db` (which must already be in WAL mode).
pub fn start(db: &Path, interval: Duration) -> Checkpointer {
    start_with_fatal(db, interval, None)
}

/// Start checkpointing `db` (which must already be in WAL mode), invoking
/// `on_fatal` once if [`CONSECUTIVE_ERROR_STOP_THRESHOLD`] consecutive
/// non-busy checkpoint errors persist for at least
/// [`MIN_FATAL_ERROR_DURATION`].
pub fn start_with_fatal(
    db: &Path,
    interval: Duration,
    on_fatal: Option<FatalCallback>,
) -> Checkpointer {
    start_with_fatal_after(db, interval, MIN_FATAL_ERROR_DURATION, on_fatal)
}

/// Start checkpointing `db` (which must already be in WAL mode) with an
/// explicit minimum error-streak duration before invoking `on_fatal`.
pub fn start_with_fatal_after(
    db: &Path,
    interval: Duration,
    min_fatal_duration: Duration,
    on_fatal: Option<FatalCallback>,
) -> Checkpointer {
    let token = Arc::new(());
    let weak: Weak<()> = Arc::downgrade(&token);
    let stopped = Arc::new(AtomicBool::new(false));
    let stopped_bg = stopped.clone();
    let mode = Arc::new(AtomicU64::new(MODE_PERIODIC));
    let mode_bg = mode.clone();
    let error_state = Arc::new(ErrorState::new(on_fatal, min_fatal_duration));
    let errors_bg = error_state.clone();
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
                    if weak.upgrade().is_none() || stopped_bg.load(Ordering::Acquire) {
                        break 'run;
                    }
                }
                let cur_mode = mode_bg.load(Ordering::Acquire);
                if cur_mode != prev_mode {
                    last = 0;
                    prev_mode = cur_mode;
                    errors_bg.reset();
                }
                if cur_mode == MODE_PAUSED {
                    continue;
                }
                let len = match try_wal_len(&path) {
                    Ok(len) => len,
                    Err(e) => {
                        errors_bg.record_error(&path, "checkpoint stat WAL", &e.to_string());
                        continue;
                    }
                };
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
                        errors_bg.record_sqlite_error(&path, "checkpoint open", &e);
                        continue;
                    }
                };
                let _ = c.busy_timeout(Duration::from_millis(200));
                // Always sync the WAL and main DB safely during checkpointing
                // so a crash mid-checkpoint never corrupts the main database.
                if let Err(e) = c.pragma_update(None, "synchronous", "NORMAL") {
                    errors_bg.record_sqlite_error(&path, "checkpoint synchronous=NORMAL", &e);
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
                            errors_bg.record_error(
                                &path,
                                "checkpoint page_size query",
                                &format!("invalid SQLite page_size {ps}"),
                            );
                            continue;
                        }
                        Err(e) => {
                            errors_bg.record_sqlite_error(&path, "checkpoint page_size query", &e);
                            continue;
                        }
                    };
                    let (noop_log, noop_ckpt) =
                        match c.query_row("PRAGMA wal_checkpoint(NOOP)", [], |r| {
                            Ok((r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
                        }) {
                            Ok(pair) => pair,
                            Err(e) => {
                                errors_bg.record_sqlite_error(&path, "WAL checkpoint(NOOP)", &e);
                                continue;
                            }
                        };
                    if noop_log < 0 || noop_ckpt < 0 {
                        errors_bg.record_error(
                            &path,
                            "WAL checkpoint(NOOP)",
                            &format!(
                                "unavailable WAL (log={noop_log}, checkpointed={noop_ckpt})"
                            ),
                        );
                        continue;
                    }
                    if noop_log <= noop_ckpt {
                        errors_bg.reset();
                        continue;
                    }
                    let active_bytes = (noop_log as u64).saturating_mul(page_size as u64);
                    if active_bytes < cur_mode {
                        errors_bg.reset();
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
                #[cfg(any(test, feature = "test-hooks"))]
                if crate::storage_hook::should_fail_checkpoint(&path) {
                    errors_bg.record_error(&path, "WAL checkpoint(PASSIVE)", "injected EIO");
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
                            errors_bg.record_error(
                                &path,
                                "WAL checkpoint(PASSIVE)",
                                &format!(
                                    "negative frame count (busy={busy}, log={log}, checkpointed={checkpointed})"
                                ),
                            );
                        } else {
                            errors_bg.reset();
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
                        errors_bg.record_sqlite_error(&path, "WAL checkpoint(PASSIVE)", &e);
                    }
                }
            }
        });
    Checkpointer {
        token,
        stopped,
        mode,
        error_state,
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

    #[test]
    fn error_state_requires_both_count_and_duration_before_firing_fatal() {
        let fatal_calls = Arc::new(AtomicU64::new(0));
        let last_reason = Arc::new(parking_lot::Mutex::new(None::<String>));
        let fc = fatal_calls.clone();
        let lr = last_reason.clone();
        let state = ErrorState::new(
            Some(Arc::new(move |reason| {
                fc.fetch_add(1, Ordering::Relaxed);
                *lr.lock() = Some(reason);
            })),
            MIN_FATAL_ERROR_DURATION,
        );
        let path = Path::new("/tmp/meta.sqlite");
        let t0 = Instant::now();

        // (a) >= 5 consecutive errors inside < min_fatal_duration must NOT fire fatal.
        for i in 0..(CONSECUTIVE_ERROR_STOP_THRESHOLD + 3) {
            state.record_error_at(
                path,
                "WAL checkpoint(PASSIVE)",
                "EIO",
                t0 + Duration::from_secs(u64::from(i)),
            );
        }
        assert_eq!(state.consecutive(), CONSECUTIVE_ERROR_STOP_THRESHOLD + 3);
        assert_eq!(fatal_calls.load(Ordering::Relaxed), 0);

        // Even 1 ms short of 60 s must NOT fire fatal.
        state.record_error_at(
            path,
            "WAL checkpoint(PASSIVE)",
            "EIO",
            t0 + MIN_FATAL_ERROR_DURATION - Duration::from_millis(1),
        );
        assert_eq!(fatal_calls.load(Ordering::Relaxed), 0);

        // A successful checkpoint clears both consecutive count and first_error_at.
        state.reset();
        assert_eq!(state.consecutive(), 0);
        assert!(state.streak.lock().first_error_at.is_none());

        // (b) < 5 consecutive errors even after >= min_fatal_duration must NOT fire fatal.
        let t1 = t0 + Duration::from_secs(100);
        for i in 0..(CONSECUTIVE_ERROR_STOP_THRESHOLD - 1) {
            let at = if i == 0 {
                t1
            } else {
                t1 + MIN_FATAL_ERROR_DURATION + Duration::from_secs(u64::from(i))
            };
            state.record_error_at(path, "WAL checkpoint(PASSIVE)", "EIO", at);
        }
        assert_eq!(state.consecutive(), CONSECUTIVE_ERROR_STOP_THRESHOLD - 1);
        assert_eq!(fatal_calls.load(Ordering::Relaxed), 0);

        // SQLITE_BUSY clears both consecutive count and first_error_at.
        let busy = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
            Some("busy".into()),
        );
        state.record_sqlite_error(path, "WAL checkpoint(PASSIVE)", &busy);
        assert_eq!(state.consecutive(), 0);
        assert!(state.streak.lock().first_error_at.is_none());
        assert_eq!(fatal_calls.load(Ordering::Relaxed), 0);

        // (c) >= 5 consecutive errors AND >= min_fatal_duration fires fatal exactly once.
        let t2 = t1 + Duration::from_secs(200);
        for i in 0..(CONSECUTIVE_ERROR_STOP_THRESHOLD - 1) {
            state.record_error_at(
                path,
                "WAL checkpoint(PASSIVE)",
                "EIO",
                t2 + Duration::from_secs(u64::from(i)),
            );
        }
        assert_eq!(fatal_calls.load(Ordering::Relaxed), 0);
        // 5th error at t2 + 60 s crosses both thresholds and fires once.
        state.record_error_at(
            path,
            "WAL checkpoint(PASSIVE)",
            "EIO",
            t2 + MIN_FATAL_ERROR_DURATION,
        );
        // Subsequent errors after the threshold must not fire again.
        state.record_error_at(
            path,
            "WAL checkpoint(PASSIVE)",
            "EIO",
            t2 + MIN_FATAL_ERROR_DURATION + Duration::from_secs(10),
        );
        assert_eq!(state.consecutive(), CONSECUTIVE_ERROR_STOP_THRESHOLD + 1);
        assert_eq!(fatal_calls.load(Ordering::Relaxed), 1);
        let reason = last_reason.lock().clone().expect("fatal reason recorded");
        assert!(reason.contains("meta.sqlite"), "{reason}");
        assert!(reason.contains("consecutive times"), "{reason}");
        assert!(reason.contains("60.0s"), "{reason}");
        assert!(reason.contains("EIO"), "{reason}");
    }

    #[test]
    fn mode_change_resets_error_streak_and_start_time() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        let ckpt =
            start_with_fatal_after(&db, Duration::from_secs(60), MIN_FATAL_ERROR_DURATION, None);
        let path = Path::new("/tmp/meta.sqlite");
        let t0 = Instant::now();

        // Starts in MODE_PERIODIC; calling set_periodic() again is not a mode change.
        ckpt.error_state.record_error_at(path, "op", "EIO", t0);
        ckpt.set_periodic();
        assert_eq!(ckpt.consecutive_errors(), 1);
        assert_eq!(ckpt.error_state.streak.lock().first_error_at, Some(t0));

        // periodic -> threshold resets streak and first_error_at.
        ckpt.set_threshold(4096);
        assert_eq!(ckpt.consecutive_errors(), 0);
        assert!(ckpt.error_state.streak.lock().first_error_at.is_none());

        // threshold -> different threshold resets streak and first_error_at.
        ckpt.error_state
            .record_error_at(path, "op", "EIO", t0 + Duration::from_secs(10));
        ckpt.set_threshold(8192);
        assert_eq!(ckpt.consecutive_errors(), 0);
        assert!(ckpt.error_state.streak.lock().first_error_at.is_none());

        // threshold -> paused resets streak and first_error_at.
        ckpt.error_state
            .record_error_at(path, "op", "EIO", t0 + Duration::from_secs(20));
        ckpt.set_paused();
        assert_eq!(ckpt.consecutive_errors(), 0);
        assert!(ckpt.error_state.streak.lock().first_error_at.is_none());

        // paused -> periodic resets streak and first_error_at.
        ckpt.error_state
            .record_error_at(path, "op", "EIO", t0 + Duration::from_secs(30));
        ckpt.set_periodic();
        assert_eq!(ckpt.consecutive_errors(), 0);
        assert!(ckpt.error_state.streak.lock().first_error_at.is_none());

        ckpt.stop();
    }

    #[cfg(unix)]
    #[test]
    fn checkpoint_consecutive_errors_invoke_fatal_hook_once() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        let w = Connection::open(&db).unwrap();
        w.pragma_update(None, "journal_mode", "WAL").unwrap();
        w.pragma_update(None, "synchronous", "NORMAL").unwrap();
        w.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        w.execute_batch("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1);")
            .unwrap();
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o444)).unwrap();

        let fatal_calls = Arc::new(AtomicU64::new(0));
        let reason = Arc::new(parking_lot::Mutex::new(None::<String>));
        let fc = fatal_calls.clone();
        let rs = reason.clone();
        let ckpt = start_with_fatal_after(
            &db,
            Duration::from_millis(25),
            Duration::from_millis(100),
            Some(Arc::new(move |msg| {
                fc.fetch_add(1, Ordering::Relaxed);
                *rs.lock() = Some(msg);
            })),
        );
        w.execute("INSERT INTO t VALUES (2)", []).unwrap();

        wait_for(
            "fatal callback after consecutive errors",
            Duration::from_secs(3),
            || fatal_calls.load(Ordering::Relaxed) >= 1,
        );
        assert!(ckpt.consecutive_errors() >= CONSECUTIVE_ERROR_STOP_THRESHOLD);
        // Keep failing across several more intervals; fatal callback fires only once.
        let errs_at_stop = ckpt.errors();
        wait_for(
            "subsequent checkpoint error retries",
            Duration::from_secs(2),
            || ckpt.errors() >= errs_at_stop + 3,
        );
        assert_eq!(fatal_calls.load(Ordering::Relaxed), 1);
        let msg = reason.lock().clone().expect("fatal reason recorded");
        assert!(msg.contains("meta.sqlite"), "{msg}");
        assert!(msg.contains("consecutive times"), "{msg}");

        drop(ckpt);
        drop(w);
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o644)).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn checkpoint_transient_error_recovers_and_resets_streak() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        let w = Connection::open(&db).unwrap();
        w.pragma_update(None, "journal_mode", "WAL").unwrap();
        w.pragma_update(None, "synchronous", "NORMAL").unwrap();
        w.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        w.execute_batch("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1);")
            .unwrap();
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o444)).unwrap();

        let fatal_calls = Arc::new(AtomicU64::new(0));
        let fc = fatal_calls.clone();
        // Use a 200 ms interval with zero min duration so restoring permissions
        // after the first error proves the streak resets before 5 failures.
        let ckpt = start_with_fatal_after(
            &db,
            Duration::from_millis(200),
            Duration::ZERO,
            Some(Arc::new(move |_| {
                fc.fetch_add(1, Ordering::Relaxed);
            })),
        );
        w.execute("INSERT INTO t VALUES (2)", []).unwrap();

        wait_for(
            "first transient checkpoint error",
            Duration::from_secs(3),
            || ckpt.errors() >= 1,
        );
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o644)).unwrap();

        wait_for(
            "checkpoint streak reset after recovery",
            Duration::from_secs(3),
            || ckpt.consecutive_errors() == 0,
        );
        let (log, checkpointed) = noop_frames(&db);
        assert_eq!(log, checkpointed, "recovered checkpoint must backfill WAL");
        assert_eq!(fatal_calls.load(Ordering::Relaxed), 0);

        drop(ckpt);
        drop(w);
    }
}
