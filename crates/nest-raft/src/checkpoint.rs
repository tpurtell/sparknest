//! WAL checkpointing on our own schedule (ADR-026, ADR-123).
//!
//! Both databases run in WAL mode with `synchronous=NORMAL` and SQLite's
//! automatic checkpoints off, so a commit costs no fsync. A checkpoint
//! fsyncs the WAL before copying it into the database, so the interval
//! between checkpoints is how much can be lost if every host loses power
//! at once. One thread per database runs a passive checkpoint (it never
//! blocks writers) periodically on voters (default [`INTERVAL`] = 30 s,
//! live-configurable via the ADR-056 `wal-checkpoint-secs` cluster setting)
//! when the WAL has pending changes, backstopped by [`VOTER_WAL_BACKSTOP`]
//! (measured via read-only `PRAGMA wal_checkpoint(NOOP)` active frames) so a
//! metadata burst during a long interval never lets WAL grow unboundedly.
//! Writers set `journal_size_limit` (`WAL_LIMIT`) so the WAL file is cut back
//! when it restarts. When a `PASSIVE` checkpoint is incomplete (blocked by an
//! older reader or transient `SQLITE_BUSY`), retries stay bounded by
//! [`INCOMPLETE_RETRY_INTERVAL`] (1 s) instead of waiting another full periodic
//! interval. On non-busy checkpoint errors, retries stay bounded by
//! [`ERROR_RETRY_INTERVAL`] (1 s) so a failing disk still triggers fatal stop
//! in ~[`MIN_FATAL_ERROR_DURATION`] (60 s) regardless of the normal periodic
//! interval.
//!
//! Confirmed non-voting learners (#1460) keep `meta.sqlite` at
//! `synchronous=NORMAL` and `journal_size_limit=WAL_LIMIT` (strictly below
//! [`LEARNER_WAL_THRESHOLD`]), switching its checkpointer to threshold mode:
//! checkpoints only run when active uncheckpointed WAL frames (inspected via
//! read-only `PRAGMA wal_checkpoint(NOOP)`) reach [`LEARNER_WAL_THRESHOLD`],
//! avoiding periodic checkpoint + WAL-restart fsync storms without ever
//! lowering SQLite's `synchronous` level.

use rusqlite::Connection;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime};

/// Default time between periodic voter checkpoints while there are pending
/// changes (matches `Setting::WalCheckpointSecs::default_value()` = 30 s).
pub const INTERVAL: Duration =
    Duration::from_secs(nest_types::Setting::WalCheckpointSecs.default_value());
/// Size the WAL file is cut back to when it restarts (`journal_size_limit`).
/// Strictly below both [`VOTER_WAL_BACKSTOP`] and [`LEARNER_WAL_THRESHOLD`] so
/// WAL files shrink back below both triggers after every WAL restart.
pub const WAL_LIMIT: i64 = 8 << 20;
/// Active WAL bytes backstop for a voter database during long periodic
/// checkpoint intervals (8,192 frames at 4 KiB pages; strictly above
/// [`WAL_LIMIT`]).
pub const VOTER_WAL_BACKSTOP: u64 = 32 << 20;
/// Active WAL bytes threshold for a non-voting learner's metadata database
/// before a passive background checkpoint runs (16,384 frames at 4 KiB pages).
pub const LEARNER_WAL_THRESHOLD: u64 = 64 << 20;
/// Maximum retry interval while a consecutive non-busy checkpoint error streak
/// is active, so a failing disk still reaches fatal stop in
/// ~[`MIN_FATAL_ERROR_DURATION`] even under long voter checkpoint intervals.
pub const ERROR_RETRY_INTERVAL: Duration = Duration::from_secs(1);
/// Maximum retry interval when a voter `PRAGMA wal_checkpoint(PASSIVE)` is
/// incomplete (blocked by an older reader or transient `SQLITE_BUSY`), so a
/// blocked tick retries promptly instead of waiting another full periodic
/// interval.
pub const INCOMPLETE_RETRY_INTERVAL: Duration = Duration::from_secs(1);
/// Maximum polling cadence for checking the voter active-WAL size backstop.
const BACKSTOP_POLL_INTERVAL: Duration = Duration::from_secs(1);
/// Maximum polling cadence for checking the learner active-WAL threshold.
const LEARNER_POLL_INTERVAL: Duration = Duration::from_secs(1);
/// Sleep quantum inside the checkpoint wait loop so shutdown, mode switches,
/// and live interval updates take effect promptly.
const WAKE_STEP: Duration = Duration::from_millis(50);
/// Minimum accepted periodic interval to prevent zero-sleep spin loops.
const MIN_INTERVAL: Duration = Duration::from_millis(1);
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

/// Optional durable-index tracker for `meta.sqlite`: lets the checkpointer
/// detect uncheckpointed commits even if `-wal` length and coarse filesystem
/// mtime collide on an in-place WAL restart, and report each applied index that
/// has been fully backfilled into the synced main database.
#[derive(Clone)]
pub(crate) struct DurableTracker {
    applied: Arc<AtomicU64>,
    durable: Arc<AtomicU64>,
    on_advance: Arc<dyn Fn(u64) + Send + Sync>,
}

impl DurableTracker {
    pub(crate) fn new(
        applied: Arc<AtomicU64>,
        durable: Arc<AtomicU64>,
        on_advance: Arc<dyn Fn(u64) + Send + Sync>,
    ) -> Self {
        DurableTracker {
            applied,
            durable,
            on_advance,
        }
    }

    fn has_undurable(&self) -> bool {
        self.applied.load(Ordering::Acquire) > self.durable.load(Ordering::Acquire)
    }

    fn advance(&self, idx: u64) {
        if idx > 0 {
            (self.on_advance)(idx);
        }
    }
}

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
    periodic_interval_ns: Arc<AtomicU64>,
    #[cfg(any(test, feature = "test-hooks"))]
    voter_wal_backstop: Arc<AtomicU64>,
    error_state: Arc<ErrorState>,
    #[cfg(any(test, feature = "test-hooks"))]
    wal_restart_pending: Arc<AtomicBool>,
}

fn duration_to_ns(d: Duration) -> u64 {
    d.max(MIN_INTERVAL).as_nanos().min(u64::MAX as u128) as u64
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

    /// Run a passive checkpoint every periodic interval (and whenever active
    /// WAL exceeds [`VOTER_WAL_BACKSTOP`]) on voters.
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

    /// Update the voter periodic checkpoint interval live without altering the
    /// active durability mode (paused/threshold learners stay untouched, and
    /// already hold the latest interval if promoted to voter) or clearing an
    /// active failing-disk error streak.
    pub fn set_periodic_interval(&self, interval: Duration) {
        self.periodic_interval_ns
            .store(duration_to_ns(interval), Ordering::Release);
    }

    /// Current voter periodic checkpoint interval.
    pub fn periodic_interval(&self) -> Duration {
        Duration::from_nanos(self.periodic_interval_ns.load(Ordering::Acquire))
    }

    /// Test-only override of the voter active-WAL size backstop (`0` disables
    /// the backstop).
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn set_voter_wal_backstop(&self, bytes: u64) {
        self.voter_wal_backstop.store(bytes, Ordering::Release);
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WalStat {
    len: u64,
    modified: Option<SystemTime>,
}

fn try_wal_stat(db: &Path) -> std::io::Result<Option<WalStat>> {
    let mut wal = db.as_os_str().to_owned();
    wal.push("-wal");
    match std::fs::metadata(PathBuf::from(wal)) {
        Ok(m) if m.len() == 0 => Ok(None),
        Ok(m) => Ok(Some(WalStat {
            len: m.len(),
            modified: m.modified().ok(),
        })),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn wal_stat(db: &Path) -> Option<WalStat> {
    try_wal_stat(db).ok().flatten()
}

#[cfg(any(test, feature = "test-hooks"))]
fn wal_len(db: &Path) -> u64 {
    wal_stat(db).map_or(0, |s| s.len)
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
    start_inner(db, interval, min_fatal_duration, on_fatal, None)
}

/// Start checkpointing `meta.sqlite` with durable-index reporting on full
/// voter WAL backfills.
pub(crate) fn start_with_durable(
    db: &Path,
    interval: Duration,
    on_fatal: Option<FatalCallback>,
    durable: DurableTracker,
) -> Checkpointer {
    start_inner(
        db,
        interval,
        MIN_FATAL_ERROR_DURATION,
        on_fatal,
        Some(durable),
    )
}

fn start_inner(
    db: &Path,
    interval: Duration,
    min_fatal_duration: Duration,
    on_fatal: Option<FatalCallback>,
    durable: Option<DurableTracker>,
) -> Checkpointer {
    let token = Arc::new(());
    let weak: Weak<()> = Arc::downgrade(&token);
    let stopped = Arc::new(AtomicBool::new(false));
    let stopped_bg = stopped.clone();
    let mode = Arc::new(AtomicU64::new(MODE_PERIODIC));
    let mode_bg = mode.clone();
    let periodic_interval_ns = Arc::new(AtomicU64::new(duration_to_ns(interval)));
    let interval_ns_bg = periodic_interval_ns.clone();
    #[cfg(any(test, feature = "test-hooks"))]
    let voter_wal_backstop = Arc::new(AtomicU64::new(VOTER_WAL_BACKSTOP));
    #[cfg(any(test, feature = "test-hooks"))]
    let backstop_bg = voter_wal_backstop.clone();
    let learner_poll_interval = interval.max(MIN_INTERVAL).min(LEARNER_POLL_INTERVAL);
    let error_state = Arc::new(ErrorState::new(on_fatal, min_fatal_duration));
    let errors_bg = error_state.clone();
    #[cfg(any(test, feature = "test-hooks"))]
    let wal_restart_pending = Arc::new(AtomicBool::new(wal_len(db) == 0));
    #[cfg(any(test, feature = "test-hooks"))]
    let pending_bg = wal_restart_pending.clone();
    let path = db.to_path_buf();
    // Snapshot WAL state synchronously before returning so commits made
    // immediately after `start()` are never missed if thread startup lags.
    let mut last = wal_stat(&path);
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let _ = std::thread::Builder::new()
        .name(format!("ckpt-{name}"))
        .spawn(move || {
            let mut prev_mode = MODE_PERIODIC;
            let mut last_periodic_at = Instant::now();
            let mut last_probe_at = last_periodic_at;
            let mut retry_incomplete = false;
            'run: loop {
                let (cur_mode, periodic_due, retry_due, backstop_bytes) = loop {
                    if weak.upgrade().is_none() || stopped_bg.load(Ordering::Acquire) {
                        break 'run;
                    }
                    let cur_mode = mode_bg.load(Ordering::Acquire);
                    if cur_mode != prev_mode {
                        last = None;
                        retry_incomplete = false;
                        prev_mode = cur_mode;
                        errors_bg.reset();
                        let now = Instant::now();
                        last_periodic_at = now;
                        last_probe_at = now;
                    }
                    if cur_mode == MODE_PAUSED {
                        std::thread::sleep(WAKE_STEP);
                        continue;
                    }
                    let now = Instant::now();
                    if cur_mode == MODE_PERIODIC {
                        let cur_interval =
                            Duration::from_nanos(interval_ns_bg.load(Ordering::Acquire));
                        #[cfg(any(test, feature = "test-hooks"))]
                        let backstop_bytes = backstop_bg.load(Ordering::Acquire);
                        #[cfg(not(any(test, feature = "test-hooks")))]
                        let backstop_bytes = VOTER_WAL_BACKSTOP;
                        let in_error = errors_bg.consecutive() > 0;
                        if in_error || retry_incomplete {
                            let retry_cap = if in_error {
                                ERROR_RETRY_INTERVAL
                            } else {
                                INCOMPLETE_RETRY_INTERVAL
                            };
                            let retry_wait = cur_interval.min(retry_cap);
                            if now.saturating_duration_since(last_probe_at) >= retry_wait {
                                last_probe_at = now;
                                break (cur_mode, false, true, backstop_bytes);
                            }
                            let step = WAKE_STEP.min(retry_wait.max(Duration::from_millis(5)));
                            std::thread::sleep(step);
                            continue;
                        }
                        let periodic_due =
                            now.saturating_duration_since(last_periodic_at) >= cur_interval;
                        let backstop_due = backstop_bytes > 0
                            && now.saturating_duration_since(last_probe_at)
                                >= cur_interval.min(BACKSTOP_POLL_INTERVAL);
                        if periodic_due || backstop_due {
                            last_probe_at = now;
                            break (cur_mode, periodic_due, false, backstop_bytes);
                        }
                        let step = WAKE_STEP.min(cur_interval.max(Duration::from_millis(5)));
                        std::thread::sleep(step);
                    } else {
                        if now.saturating_duration_since(last_probe_at) >= learner_poll_interval {
                            last_probe_at = now;
                            break (cur_mode, false, false, 0);
                        }
                        let step =
                            WAKE_STEP.min(learner_poll_interval.max(Duration::from_millis(5)));
                        std::thread::sleep(step);
                    }
                };

                let stat = match try_wal_stat(&path) {
                    Ok(stat) => stat,
                    Err(e) => {
                        errors_bg.record_error(&path, "checkpoint stat WAL", &e.to_string());
                        continue;
                    }
                };
                let run_periodic = periodic_due || retry_due;
                let Some(stat) = stat else {
                    if cur_mode == MODE_PERIODIC && run_periodic {
                        last = None;
                        retry_incomplete = false;
                        last_periodic_at = Instant::now();
                        errors_bg.reset();
                    }
                    continue;
                };

                let active_threshold = if cur_mode == MODE_PERIODIC {
                    if run_periodic {
                        let has_undurable = durable.as_ref().is_some_and(|d| d.has_undurable());
                        if !retry_due && !has_undurable && Some(stat) == last {
                            retry_incomplete = false;
                            last_periodic_at = Instant::now();
                            continue;
                        }
                        None
                    } else if stat.len < backstop_bytes {
                        // Active WAL bytes (log_frames * page_size) cannot exceed
                        // the physical `-wal` file size, so skip without opening SQLite.
                        continue;
                    } else {
                        Some(backstop_bytes)
                    }
                } else if stat.len < cur_mode {
                    // Threshold mode (learner): active WAL bytes cannot exceed
                    // the physical `-wal` file size, so skip without opening SQLite.
                    continue;
                } else {
                    Some(cur_mode)
                };

                // Opened per checkpoint: holding a connection would pin the
                // file after its owner closes it (and confuse SQLite if a
                // wiped database is recreated in this process).
                let c = match Connection::open(&path) {
                    Ok(c) => c,
                    Err(e) => {
                        if is_busy(&e) && cur_mode == MODE_PERIODIC {
                            retry_incomplete = true;
                            last_probe_at = Instant::now();
                        }
                        errors_bg.record_sqlite_error(&path, "checkpoint open", &e);
                        continue;
                    }
                };
                let _ = c.busy_timeout(Duration::from_millis(200));
                // Always sync the WAL and main DB safely during checkpointing
                // so a crash mid-checkpoint never corrupts the main database.
                if let Err(e) = c.pragma_update(None, "synchronous", "NORMAL") {
                    if is_busy(&e) && cur_mode == MODE_PERIODIC {
                        retry_incomplete = true;
                        last_probe_at = Instant::now();
                    }
                    errors_bg.record_sqlite_error(&path, "checkpoint synchronous=NORMAL", &e);
                    continue;
                }
                // Snapshot the committed `last_applied` index BEFORE inspecting
                // or checkpointing the WAL: any full backfill (`checkpointed == log`)
                // or already-backfilled WAL (`noop_log <= noop_ckpt`) durably
                // covers at least this applied index.
                let applied_before = durable.as_ref().and_then(|_| {
                    crate::state_machine::last_applied(&c)
                        .ok()
                        .flatten()
                        .map(|l| l.index())
                });
                // Inspect active WAL frames via read-only `PRAGMA wal_checkpoint(NOOP)`
                // (no locks, writes, or fsyncs) so:
                // - voter-backstop and learner-threshold checks measure active WAL
                //   frames rather than retained physical `-wal` size after restart;
                // - periodic checks skip `PASSIVE` if the WAL is already backfilled.
                let (noop_log, noop_ckpt) =
                    match c.query_row("PRAGMA wal_checkpoint(NOOP)", [], |r| {
                        Ok((r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
                    }) {
                        Ok(pair) => pair,
                        Err(e) => {
                            if is_busy(&e) && cur_mode == MODE_PERIODIC {
                                retry_incomplete = true;
                                last_probe_at = Instant::now();
                            }
                            errors_bg.record_sqlite_error(&path, "WAL checkpoint(NOOP)", &e);
                            continue;
                        }
                    };
                if noop_log < 0 || noop_ckpt < 0 {
                    errors_bg.record_error(
                        &path,
                        "WAL checkpoint(NOOP)",
                        &format!("unavailable WAL (log={noop_log}, checkpointed={noop_ckpt})"),
                    );
                    continue;
                }
                if noop_log <= noop_ckpt {
                    errors_bg.reset();
                    if cur_mode == MODE_PERIODIC {
                        if let (Some(tracker), Some(idx)) = (&durable, applied_before) {
                            tracker.advance(idx);
                        }
                        last = Some(stat);
                        if run_periodic {
                            retry_incomplete = false;
                            last_periodic_at = Instant::now();
                        }
                    }
                    continue;
                }
                if let Some(threshold_bytes) = active_threshold {
                    let page_size: i64 =
                        match c.pragma_query_value(None, "page_size", |r| r.get(0)) {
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
                                if is_busy(&e) && cur_mode == MODE_PERIODIC {
                                    retry_incomplete = true;
                                    last_probe_at = Instant::now();
                                }
                                errors_bg.record_sqlite_error(
                                    &path,
                                    "checkpoint page_size query",
                                    &e,
                                );
                                continue;
                            }
                        };
                    let active_bytes = (noop_log as u64).saturating_mul(page_size as u64);
                    if active_bytes < threshold_bytes {
                        errors_bg.reset();
                        continue;
                    }
                }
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
                                if checkpointed > noop_ckpt {
                                    crate::storage_hook::on_fsync(
                                        &path,
                                        crate::storage_hook::FsyncKind::Checkpoint,
                                    );
                                }
                                if log > 0 && checkpointed == log {
                                    pending_bg.store(true, Ordering::Release);
                                }
                            }
                            if cur_mode == MODE_PERIODIC {
                                if busy == 0 && checkpointed == log {
                                    drop(c);
                                    if let (Some(tracker), Some(idx)) = (&durable, applied_before) {
                                        tracker.advance(idx);
                                    }
                                    last = Some(stat);
                                    retry_incomplete = false;
                                    last_periodic_at = Instant::now();
                                } else {
                                    // An older reader or concurrent writer prevented
                                    // backfilling all frames; retry after 1 s instead
                                    // of waiting another full periodic interval.
                                    retry_incomplete = true;
                                    last_probe_at = Instant::now();
                                }
                            }
                        }
                    }
                    Err(e) => {
                        if is_busy(&e) && cur_mode == MODE_PERIODIC {
                            retry_incomplete = true;
                            last_probe_at = Instant::now();
                        }
                        errors_bg.record_sqlite_error(&path, "WAL checkpoint(PASSIVE)", &e);
                    }
                }
            }
        });
    Checkpointer {
        token,
        stopped,
        mode,
        periodic_interval_ns,
        #[cfg(any(test, feature = "test-hooks"))]
        voter_wal_backstop,
        error_state,
        #[cfg(any(test, feature = "test-hooks"))]
        wal_restart_pending,
    }
}

/// Make everything committed to `db` so far durable now: fsync its WAL.
/// Used for the metadata barrier behind an application's fsync.
pub(crate) fn sync_wal_io(db: &Path) -> std::io::Result<()> {
    let mut wal = db.as_os_str().to_owned();
    wal.push("-wal");
    match std::fs::File::open(PathBuf::from(wal)) {
        Ok(f) => f.sync_data(),
        // No WAL: everything is already in the (synced) database file.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

pub fn sync_wal(db: &Path) -> std::io::Result<()> {
    #[cfg(any(test, feature = "test-hooks"))]
    crate::storage_hook::on_fsync(db, crate::storage_hook::FsyncKind::SyncWal);
    sync_wal_io(db)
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

    #[test]
    fn default_interval_is_30s_and_constants_are_ordered() {
        assert_eq!(INTERVAL, Duration::from_secs(30));
        assert_eq!(
            INTERVAL,
            Duration::from_secs(nest_types::Setting::WalCheckpointSecs.default_value())
        );
        assert!(
            (WAL_LIMIT as u64) < VOTER_WAL_BACKSTOP && VOTER_WAL_BACKSTOP < LEARNER_WAL_THRESHOLD,
            "expected WAL_LIMIT ({WAL_LIMIT}) < VOTER_WAL_BACKSTOP ({VOTER_WAL_BACKSTOP}) < LEARNER_WAL_THRESHOLD ({LEARNER_WAL_THRESHOLD})"
        );
        assert_eq!(ERROR_RETRY_INTERVAL, Duration::from_secs(1));
        assert_eq!(INCOMPLETE_RETRY_INTERVAL, Duration::from_secs(1));
    }

    #[test]
    fn live_periodic_interval_update_shortens_lengthens_and_skips_idle() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        let w = Connection::open(&db).unwrap();
        w.pragma_update(None, "page_size", 4096).unwrap();
        w.pragma_update(None, "journal_mode", "WAL").unwrap();
        w.pragma_update(None, "synchronous", "NORMAL").unwrap();
        w.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        w.pragma_update(None, "journal_size_limit", WAL_LIMIT)
            .unwrap();
        w.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);")
            .unwrap();
        // Start from a fully checkpointed idle WAL.
        w.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))
            .unwrap();

        let hook = HookGuard::register(dir.path());
        let ckpt = start(&db, INTERVAL);
        assert_eq!(ckpt.periodic_interval(), Duration::from_secs(30));

        // Shortening interval on an idle DB must NOT trigger an unnecessary fsync.
        std::thread::sleep(Duration::from_millis(120));
        ckpt.set_periodic_interval(Duration::from_millis(50));
        assert_eq!(ckpt.periodic_interval(), Duration::from_millis(50));
        std::thread::sleep(Duration::from_millis(180));
        assert_eq!(
            hook.stats().checkpoint_fsyncs,
            0,
            "shortening interval on idle DB must not fsync"
        );

        // First commit checkpoints promptly at the shortened 50 ms interval.
        w.execute("INSERT INTO t VALUES (1, 10)", []).unwrap();
        wait_for("first shortened checkpoint", Duration::from_secs(2), || {
            hook.stats().checkpoint_fsyncs == 1
        });
        let (log1, ckpt1) = noop_frames(&db);
        assert_eq!(log1, ckpt1);

        // Lengthen to 300 s, commit new data, and verify no periodic checkpoint fires.
        ckpt.set_periodic_interval(Duration::from_secs(300));
        w.execute("UPDATE t SET v = 20 WHERE id = 1", []).unwrap();
        std::thread::sleep(Duration::from_millis(250));
        assert_eq!(
            hook.stats().checkpoint_fsyncs,
            1,
            "lengthened 300 s interval must defer periodic checkpoint"
        );

        // Shortening below already-elapsed time wakes on the <=50 ms poll step
        // and checkpoints the pending WAL promptly.
        let t_shorten = Instant::now();
        ckpt.set_periodic_interval(Duration::from_millis(50));
        wait_for("prompt wake on shorten", Duration::from_secs(2), || {
            hook.stats().checkpoint_fsyncs == 2
        });
        assert!(
            t_shorten.elapsed() < Duration::from_millis(500),
            "shortened interval should wake promptly, took {:?}",
            t_shorten.elapsed()
        );
        let (log2, ckpt2) = noop_frames(&db);
        assert_eq!(log2, ckpt2);

        // Even when a subsequent small commit restarts the WAL inside the same
        // physical `-wal` file size (< WAL_LIMIT), mtime change ensures the next
        // periodic tick still checkpoints it.
        std::thread::sleep(Duration::from_millis(20));
        w.execute("UPDATE t SET v = 30 WHERE id = 1", []).unwrap();
        wait_for(
            "checkpoint after in-place WAL restart",
            Duration::from_secs(2),
            || hook.stats().checkpoint_fsyncs == 3,
        );
        let (log3, ckpt3) = noop_frames(&db);
        assert_eq!(log3, ckpt3);
        assert_eq!(ckpt.errors(), 0);

        drop(ckpt);
        drop(w);
    }

    /// Voter active-WAL size backstop triggers promptly during a long (300 s)
    /// periodic interval, and uses read-only `PRAGMA wal_checkpoint(NOOP)` so
    /// even when `journal_size_limit == backstop` a retained `-wal` file never
    /// triggers one-shot checkpoint storms on subsequent small commits.
    #[test]
    fn voter_active_wal_backstop_triggers_during_long_interval_without_one_shot_storm() {
        const BACKSTOP: u64 = 1 << 20; // 1 MiB (256 x 4 KiB pages)

        for (label, journal_limit) in [
            ("limit_equals_backstop", BACKSTOP as i64),
            ("limit_below_backstop", (256 << 10) as i64),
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
            let ckpt = start(&db, Duration::from_secs(300));
            ckpt.set_voter_wal_backstop(BACKSTOP);

            let mut n = 0i64;
            let bump_until_backstop = |n: &mut i64| loop {
                *n += 1;
                w.execute("UPDATE t SET v = ?1 WHERE id = 1", [*n]).unwrap();
                let (log_frames, _) = noop_frames(&db);
                if (log_frames as u64) * 4096 >= BACKSTOP {
                    break;
                }
            };

            // Cycle 1: heavy burst crosses backstop during 300 s periodic interval.
            bump_until_backstop(&mut n);
            wait_for(
                &format!("{label}: voter backstop cycle 1"),
                Duration::from_secs(4),
                || hook.stats().checkpoint_fsyncs == 1,
            );
            let (log1, ckpt1) = noop_frames(&db);
            assert_eq!(log1, ckpt1, "{label}: backstop must backfill full WAL");

            // WAL restart + small commits across two backstop poll intervals:
            // ZERO extra checkpoints (no one-shot storm!).
            for step in 0..2 {
                n += 1;
                w.execute("UPDATE t SET v = ?1 WHERE id = 1", [n]).unwrap();
                if step == 0 && journal_limit < BACKSTOP as i64 {
                    assert!(
                        wal_len(&db) <= journal_limit as u64,
                        "{label}: WAL file must shrink to journal_size_limit"
                    );
                }
                std::thread::sleep(Duration::from_millis(1_150));
                assert_eq!(
                    hook.stats().checkpoint_fsyncs,
                    1,
                    "{label}: small commit step {step} after WAL restart must not re-trigger backstop"
                );
            }

            // Cycle 2: second burst crosses backstop again -> checkpoint #2.
            bump_until_backstop(&mut n);
            wait_for(
                &format!("{label}: voter backstop cycle 2"),
                Duration::from_secs(4),
                || hook.stats().checkpoint_fsyncs == 2,
            );
            assert_eq!(ckpt.errors(), 0, "{label}: unexpected errors");

            drop(ckpt);
            drop(w);
        }
    }

    /// Even when the normal voter periodic interval is 300 s (5 min), non-busy
    /// checkpoint errors retry on `ERROR_RETRY_INTERVAL` (1 s) so a failing
    /// disk hits `CONSECUTIVE_ERROR_STOP_THRESHOLD` + `min_fatal_duration`
    /// promptly instead of waiting 5 * 300 s = 1,500 s. Also verifies that
    /// changing `periodic_interval` does NOT clear an active error streak.
    #[cfg(unix)]
    #[test]
    fn error_retry_stays_fast_under_300s_interval_and_hits_fatal_promptly() {
        use std::os::unix::fs::PermissionsExt;

        // Case A: periodic failure starts, then operator raises interval to 300 s.
        {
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
            let ckpt = start_with_fatal_after(
                &db,
                Duration::from_millis(50),
                Duration::from_millis(2_500),
                Some(Arc::new(move |_| {
                    fc.fetch_add(1, Ordering::Relaxed);
                })),
            );
            w.execute("INSERT INTO t VALUES (2)", []).unwrap();
            wait_for("first error", Duration::from_secs(2), || ckpt.errors() >= 1);
            // Raise normal periodic interval to 300 s while error streak is active.
            ckpt.set_periodic_interval(Duration::from_secs(300));
            assert!(
                ckpt.consecutive_errors() >= 1,
                "changing periodic interval must not reset an active error streak"
            );

            let t0 = Instant::now();
            wait_for(
                "fast error retry fatal under 300 s interval (periodic)",
                Duration::from_secs(8),
                || fatal_calls.load(Ordering::Relaxed) >= 1,
            );
            assert!(
                t0.elapsed() < Duration::from_secs(8),
                "fatal must fire via 1 s retries, not 300 s periodic interval"
            );
            assert!(ckpt.consecutive_errors() >= CONSECUTIVE_ERROR_STOP_THRESHOLD);
            assert_eq!(fatal_calls.load(Ordering::Relaxed), 1);

            drop(ckpt);
            drop(w);
            std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o644)).unwrap();
        }

        // Case B: normal interval is already 300 s when backstop triggers first error.
        {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("meta.sqlite");
            let w = Connection::open(&db).unwrap();
            w.pragma_update(None, "page_size", 4096).unwrap();
            w.pragma_update(None, "journal_mode", "WAL").unwrap();
            w.pragma_update(None, "synchronous", "NORMAL").unwrap();
            w.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
            w.execute_batch("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1);")
                .unwrap();
            std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o444)).unwrap();

            let fatal_calls = Arc::new(AtomicU64::new(0));
            let fc = fatal_calls.clone();
            let ckpt = start_with_fatal_after(
                &db,
                Duration::from_secs(300),
                Duration::from_millis(2_500),
                Some(Arc::new(move |_| {
                    fc.fetch_add(1, Ordering::Relaxed);
                })),
            );
            ckpt.set_voter_wal_backstop(4096);
            w.execute("INSERT INTO t VALUES (2)", []).unwrap();

            wait_for(
                "fast error retry fatal under 300 s interval (backstop)",
                Duration::from_secs(9),
                || fatal_calls.load(Ordering::Relaxed) >= 1,
            );
            assert!(ckpt.consecutive_errors() >= CONSECUTIVE_ERROR_STOP_THRESHOLD);
            assert_eq!(fatal_calls.load(Ordering::Relaxed), 1);

            drop(ckpt);
            drop(w);
            std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
    }

    #[test]
    fn learner_threshold_mode_unaffected_by_voter_interval_changes_and_applies_on_promotion() {
        const THRESHOLD: u64 = 512 << 10; // 512 KiB
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        let w = Connection::open(&db).unwrap();
        w.pragma_update(None, "page_size", 4096).unwrap();
        w.pragma_update(None, "journal_mode", "WAL").unwrap();
        w.pragma_update(None, "synchronous", "NORMAL").unwrap();
        w.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        w.pragma_update(None, "journal_size_limit", 128 << 10)
            .unwrap();
        w.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);
             INSERT INTO t VALUES (1, 0);",
        )
        .unwrap();

        let hook = HookGuard::register(dir.path());
        let ckpt = start(&db, Duration::from_millis(25));
        ckpt.set_threshold(THRESHOLD);

        // Updating voter periodic interval to 3600 s must NOT disturb learner threshold polling.
        ckpt.set_periodic_interval(Duration::from_secs(3600));
        assert_eq!(ckpt.periodic_interval(), Duration::from_secs(3600));

        // Small write stays below learner threshold -> 0 checkpoints.
        w.execute("UPDATE t SET v = 1 WHERE id = 1", []).unwrap();
        std::thread::sleep(Duration::from_millis(120));
        assert_eq!(hook.stats().checkpoint_fsyncs, 0);

        // Growing active WAL >= 512 KiB still checkpoints quickly despite 3600 s voter interval.
        let mut n = 1i64;
        loop {
            n += 1;
            w.execute("UPDATE t SET v = ?1 WHERE id = 1", [n]).unwrap();
            let (log_frames, _) = noop_frames(&db);
            if (log_frames as u64) * 4096 >= THRESHOLD {
                break;
            }
        }
        wait_for(
            "learner threshold unaffected by 3600 s voter setting",
            Duration::from_secs(2),
            || hook.stats().checkpoint_fsyncs == 1,
        );

        // Simulate learner -> voter promotion: switches to periodic mode and
        // immediately honors the stored 3600 s interval (no immediate fsync on small commit).
        ckpt.set_periodic();
        n += 1;
        w.execute("UPDATE t SET v = ?1 WHERE id = 1", [n]).unwrap();
        std::thread::sleep(Duration::from_millis(180));
        assert_eq!(
            hook.stats().checkpoint_fsyncs,
            1,
            "promoted voter must honor stored 3600 s periodic interval"
        );

        // Shortening voter interval to 50 ms then checkpoints promptly.
        ckpt.set_periodic_interval(Duration::from_millis(50));
        wait_for(
            "promoted voter checkpoints after interval shortened",
            Duration::from_secs(2),
            || hook.stats().checkpoint_fsyncs == 2,
        );
        assert_eq!(ckpt.errors(), 0);

        drop(ckpt);
        drop(w);
    }

    /// Regression test for #1599 R2 (blocked PASSIVE retry): when an older
    /// SQLite read snapshot blocks `PRAGMA wal_checkpoint(PASSIVE)` at a
    /// periodic tick (`busy > 0` / `checkpointed < log`), the thread must retry
    /// after `INCOMPLETE_RETRY_INTERVAL` (1 s) instead of resetting the timer
    /// for a full `wal-checkpoint-secs` interval (e.g. 30 s or 3600 s). Once
    /// the retry completes, the full periodic interval resumes cleanly.
    #[test]
    fn blocked_passive_checkpoint_retries_after_1s_not_full_interval() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        let w = Connection::open(&db).unwrap();
        w.pragma_update(None, "page_size", 4096).unwrap();
        w.pragma_update(None, "journal_mode", "WAL").unwrap();
        w.pragma_update(None, "synchronous", "NORMAL").unwrap();
        w.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        w.pragma_update(None, "journal_size_limit", WAL_LIMIT)
            .unwrap();
        w.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);
             INSERT INTO t VALUES (1, 0);",
        )
        .unwrap();
        // Start from a clean, fully checkpointed database.
        w.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .unwrap();

        let hook = HookGuard::register(dir.path());
        // Hold an older read snapshot at frame 0 across the first periodic tick.
        let r = Connection::open(&db).unwrap();
        r.execute_batch("BEGIN;").unwrap();
        let seen: i64 = r
            .query_row("SELECT v FROM t WHERE id = 1", [], |row| row.get(0))
            .unwrap();
        assert_eq!(seen, 0);

        let ckpt = start(&db, Duration::from_secs(2));
        w.execute("UPDATE t SET v = 1 WHERE id = 1", []).unwrap();

        // Wait past the 2 s periodic tick while the reader blocks PASSIVE.
        std::thread::sleep(Duration::from_millis(2_300));
        assert_eq!(
            hook.stats().checkpoint_fsyncs,
            0,
            "held reader snapshot must block PASSIVE checkpoint"
        );
        let (log_blocked, ckpt_blocked) = noop_frames(&db);
        assert!(
            log_blocked > ckpt_blocked,
            "WAL must still have uncheckpointed frames while reader is held"
        );

        // Raise the periodic interval to 30 s: if the blocked tick had reset
        // `last_periodic_at`, the next attempt would wait 30 s instead of 1 s.
        ckpt.set_periodic_interval(Duration::from_secs(30));

        // Release the reader and assert completion arrives on the 1 s retry.
        let t_release = Instant::now();
        r.execute_batch("COMMIT;").unwrap();
        drop(r);
        wait_for(
            "1 s incomplete-checkpoint retry after reader release",
            Duration::from_secs(3),
            || hook.stats().checkpoint_fsyncs == 1,
        );
        let retry_elapsed = t_release.elapsed();
        assert!(
            retry_elapsed < Duration::from_millis(2_500),
            "incomplete PASSIVE must complete on ~1 s retry, not 30 s interval (took {retry_elapsed:?})"
        );
        let (log_after, ckpt_after) = noop_frames(&db);
        assert_eq!(
            log_after, ckpt_after,
            "retry must backfill entire WAL once reader closes"
        );

        // Once the blocked retry completes, the full 30 s interval resumes cleanly.
        w.execute("UPDATE t SET v = 2 WHERE id = 1", []).unwrap();
        std::thread::sleep(Duration::from_millis(1_400));
        assert_eq!(
            hook.stats().checkpoint_fsyncs,
            1,
            "after incomplete retry completes, normal 30 s periodic cadence must resume"
        );
        assert_eq!(ckpt.errors(), 0);

        drop(ckpt);
        drop(w);
    }

    /// Verifies and measures post-burst small commits inside an already-allocated
    /// `-wal` file (`<= WAL_LIMIT`, unchanged byte length after WAL restart):
    /// tracking `(len, modified)` ensures periodic checkpoints actually run on
    /// schedule (whereas the pre-ADR-123 length-only check skipped them with 0
    /// checkpoints), while a longer interval defers them cleanly.
    #[test]
    fn post_burst_small_commits_checkpoint_on_schedule_and_measure_fsyncs() {
        let run_case = |interval: Duration| -> (u64, u64, u64, u64) {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("meta.sqlite");
            let w = Connection::open(&db).unwrap();
            w.pragma_update(None, "page_size", 4096).unwrap();
            w.pragma_update(None, "journal_mode", "WAL").unwrap();
            w.pragma_update(None, "synchronous", "NORMAL").unwrap();
            w.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
            w.pragma_update(None, "journal_size_limit", WAL_LIMIT)
                .unwrap();
            w.execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);
                 INSERT INTO t VALUES (1, 0);",
            )
            .unwrap();

            // 2 MiB burst (<= WAL_LIMIT = 8 MiB), checkpoint, then restart WAL
            // in place so `-wal` stays ~2 MiB with constant physical byte length.
            let mut n = 0i64;
            while wal_len(&db) < (2 << 20) {
                n += 1;
                w.execute("UPDATE t SET v = ?1 WHERE id = 1", [n]).unwrap();
            }
            w.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))
                .unwrap();
            n += 1;
            w.execute("UPDATE t SET v = ?1 WHERE id = 1", [n]).unwrap();
            let len_before = wal_len(&db);
            assert!(len_before >= (2 << 20) && len_before <= WAL_LIMIT as u64);

            let hook = HookGuard::register(dir.path());
            let ckpt = start(&db, interval);
            let pending = ckpt.wal_restart_pending();
            let start_t = Instant::now();
            while start_t.elapsed() < Duration::from_millis(1_150) {
                n += 1;
                crate::storage_hook::maybe_wal_restart_fsync(&w, &db, &pending);
                w.execute("UPDATE t SET v = ?1 WHERE id = 1", [n]).unwrap();
                std::thread::sleep(Duration::from_millis(50));
            }
            let len_after = wal_len(&db);
            let st = hook.stats();
            drop(ckpt);
            drop(w);
            (
                len_before,
                len_after,
                st.checkpoint_fsyncs,
                st.wal_restart_fsyncs,
            )
        };

        let (fast_before, fast_after, fast_ckpt, fast_restart) =
            run_case(Duration::from_millis(200));
        let (slow_before, slow_after, slow_ckpt, slow_restart) = run_case(Duration::from_secs(3));
        eprintln!(
            "POST_BURST_MEASUREMENT: 200ms=(len {}->{}, ckpt={}, wal_restart={}) 3s=(len {}->{}, ckpt={}, wal_restart={})",
            fast_before,
            fast_after,
            fast_ckpt,
            fast_restart,
            slow_before,
            slow_after,
            slow_ckpt,
            slow_restart
        );
        assert_eq!(
            fast_before, fast_after,
            "post-burst small commits stay inside the same physical -wal file length"
        );
        assert_eq!(
            slow_before, slow_after,
            "post-burst small commits stay inside the same physical -wal file length"
        );
        assert!(
            fast_ckpt >= 3 && fast_restart >= 2,
            "200 ms interval must checkpoint in-place WAL writes on schedule (ckpt={fast_ckpt}, restart={fast_restart})"
        );
        assert_eq!(
            slow_ckpt, 0,
            "3 s interval must defer periodic checkpoints across 1.15 s window"
        );
    }
}
