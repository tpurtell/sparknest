//! Deterministic regression tests for #1680:
//! - Opening a SQLite WAL database with > 4,062 uncheckpointed frames (> 16.7 MiB,
//!   requiring multiple 32 KiB `-shm` regions) when `-shm` is missing or truncated
//!   to 32 KiB (reproducing the exact QNAP `6.6.32-qnap` ZFS `walHashGet()` ->
//!   `SQLITE_ERROR` / `"SQL logic error"` crash-loop).
//! - Refusing `user_version > SCHEMA_VERSION` written only in the WAL past frame
//!   4,062 without modifying the newer release's database or WAL files.
//! - Recovering a 1-region (`256..=4,062`-frame) WAL whose `-shm` page-boundary
//!   bytes (`20479`, `28671`, `32767`) were zeroed by QNAP ZFS's `ftruncate(3)` +
//!   `seekAndWriteFd` interaction.
//! - Failing closed on corrupt/non-DB files even when `-wal`/`-shm` exist,
//!   never creating missing files, preserving hot rollback-journal recovery,
//!   and never disturbing live in-process or cross-process WAL connections.

use nest_meta::schema::{self, SCHEMA_VERSION, check, open_existing, open_read, open_write};
use rusqlite::{Connection, OpenFlags};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::MetadataExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

const SHM_PAGE_BYTES: u64 = 32 * 1024;
const UNIX_SHM_DMS_OFFSET: libc::off_t = 128;
const LOCK_ENV: &str = "NEST_TEST_HOLD_DMS_LOCK_PATH";
const WRITER_ENV: &str = "NEST_TEST_HOLD_LIVE_WRITER_PATH";
const LEGACY_WRITER_ENV: &str = "NEST_TEST_HOLD_LEGACY_DAEMON_PATH";

fn wal_path(db: &Path) -> PathBuf {
    let mut s = db.as_os_str().to_owned();
    s.push("-wal");
    PathBuf::from(s)
}

fn shm_path(db: &Path) -> PathBuf {
    let mut s = db.as_os_str().to_owned();
    s.push("-shm");
    PathBuf::from(s)
}

struct ChildGuard {
    child: Child,
    _stdout: BufReader<std::process::ChildStdout>,
}

impl ChildGuard {
    fn spawn(test_name: &str, env_key: &str, path: &Path) -> Self {
        let exe = std::env::current_exe().unwrap();
        let mut child = Command::new(exe)
            .args(["--exact", test_name, "--ignored", "--nocapture"])
            .env(env_key, path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "helper {test_name} exited before signaling ready");
            if line.trim() == "READY" {
                break;
            }
        }
        ChildGuard {
            child,
            _stdout: reader,
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.stdin.take();
        let _ = self.child.wait();
    }
}

/// Helper subprocess: acquires POSIX `F_RDLCK` on `UNIX_SHM_DMS` (byte 128) of
/// the target `-shm` file without locking the main database. This causes
/// SQLite's `unixLockSharedMemory()` to skip `ftruncate(hShm, 3)` on normal
/// Linux filesystems, deterministically reproducing QNAP ZFS's broken
/// `ftruncate(3)` behavior where page 0 retains its stale valid `WalIndexHdr`
/// while regions >= 32 KiB are absent.
#[test]
#[ignore]
fn hold_dms_lock_helper() {
    let path = std::env::var_os(LOCK_ENV).expect("LOCK_ENV set");
    let file = std::fs::File::open(&path).unwrap();
    let mut fl: libc::flock = unsafe { std::mem::zeroed() };
    fl.l_type = libc::F_RDLCK as libc::c_short;
    fl.l_whence = libc::SEEK_SET as libc::c_short;
    fl.l_start = UNIX_SHM_DMS_OFFSET;
    fl.l_len = 1;
    let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETLK, &fl) };
    assert_eq!(rc, 0, "F_SETLK on DMS byte failed");
    println!("READY");
    std::io::stdout().flush().unwrap();
    let mut buf = String::new();
    let _ = std::io::stdin().read_line(&mut buf);
    drop(file);
}

/// Helper subprocess: opens a live WAL writer connection and keeps it idle so
/// the parent can verify `open_existing()` never unlinks a live cross-process
/// `-shm` or disrupts subsequent writes.
#[test]
#[ignore]
fn hold_live_writer_helper() {
    let path = PathBuf::from(std::env::var_os(WRITER_ENV).expect("WRITER_ENV set"));
    let c = open_write(&path).unwrap();
    c.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    c.execute(
        "INSERT OR REPLACE INTO kv (k, v) VALUES ('cross_proc_before', 11)",
        [],
    )
    .unwrap();
    println!("READY");
    std::io::stdout().flush().unwrap();
    let mut buf = String::new();
    let _ = std::io::stdin().read_line(&mut buf);
    c.execute(
        "INSERT OR REPLACE INTO kv (k, v) VALUES ('cross_proc_after', 22)",
        [],
    )
    .unwrap();
    drop(c);
}

/// Helper subprocess: opens a live WAL writer connection, then simulates an
/// older `0.11.4`/`0.11.5` daemon whose `sync_db_and_wal` opened and closed
/// `meta.sqlite` — dropping its POSIX `fcntl` lock on `meta.sqlite` while
/// keeping its `-shm` DMS `F_RDLCK` on byte 128. Verifies subsequent reads and
/// writes succeed without `I/O error 522` after the parent runs `check()` and
/// `open_existing()`.
#[test]
#[ignore]
fn hold_legacy_daemon_writer_helper() {
    let path = PathBuf::from(std::env::var_os(LEGACY_WRITER_ENV).expect("LEGACY_WRITER_ENV set"));
    let c = open_write(&path).unwrap();
    c.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    c.execute(
        "INSERT OR REPLACE INTO kv (k, v) VALUES ('legacy_before', 101)",
        [],
    )
    .unwrap();
    // Simulate older 0.11.4/0.11.5 sync_db_and_wal opening and closing the
    // main DB file: under POSIX this drops our process's fcntl lock on `path`
    // while leaving SQLite's DMS F_RDLCK on `path-shm` byte 128 intact.
    std::fs::File::open(&path).unwrap().sync_data().unwrap();
    println!("READY");
    std::io::stdout().flush().unwrap();
    let mut buf = String::new();
    let _ = std::io::stdin().read_line(&mut buf);
    // Live reader and subsequent writes MUST still work cleanly (no I/O error 522).
    let reader = open_read(&path).unwrap();
    let before: i64 = reader
        .query_row("SELECT v FROM kv WHERE k = 'legacy_before'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(before, 101);
    drop(reader);
    c.execute(
        "INSERT OR REPLACE INTO kv (k, v) VALUES ('legacy_after', 202)",
        [],
    )
    .unwrap();
    drop(c);
}

/// Populate `db` with an uncheckpointed WAL exceeding `min_frames` frames and
/// return `(writer_conn, frame_count, last_key_id)`.
fn populate_uncheckpointed_wal(db: &Path, min_frames: u64) -> (Connection, u64, u64) {
    let c = open_write(db).unwrap();
    c.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    // Write ~4 KiB rows into `rules` so each commit adds multiple 4 KiB WAL
    // frames without hitting SQLite's page-cache deduplication across commits.
    let payload = "v".repeat(3600);
    let mut seq = 0u64;
    loop {
        let tx = c.unchecked_transaction().unwrap();
        {
            let mut st = tx
                .prepare_cached(
                    "INSERT OR REPLACE INTO rules (name, spec, revision) VALUES (?1, ?2, ?3)",
                )
                .unwrap();
            for _ in 0..64 {
                seq += 1;
                st.execute(rusqlite::params![
                    format!("r-{seq:06}"),
                    payload,
                    seq as i64
                ])
                .unwrap();
            }
        }
        tx.commit().unwrap();
        let (log, ckpt): (i64, i64) = c
            .query_row("PRAGMA wal_checkpoint(NOOP)", [], |r| {
                Ok((r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(ckpt, 0, "wal_autocheckpoint=0 must keep WAL uncheckpointed");
        if (log as u64) >= min_frames {
            return (c, log as u64, seq);
        }
    }
}

/// Copy `src` + `-wal` + `-shm` to `dst`, truncating `dst-shm` to `32,768`
/// bytes and zeroing the last byte of each 4 KiB page (`4095..32767`) to match
/// QNAP `6.6.32-qnap` ZFS's post-`ftruncate(3)` + `seekAndWriteFd` state.
fn snapshot_with_qnap_truncated_32k_shm(src: &Path, dst: &Path) {
    std::fs::copy(src, dst).unwrap();
    std::fs::copy(wal_path(src), wal_path(dst)).unwrap();
    let mut shm_bytes = std::fs::read(shm_path(src)).unwrap();
    assert!(
        shm_bytes.len() >= SHM_PAGE_BYTES as usize,
        "source -shm unexpectedly small: {}",
        shm_bytes.len()
    );
    shm_bytes.truncate(SHM_PAGE_BYTES as usize);
    for pg in 0..8usize {
        shm_bytes[pg * 4096 + 4095] = 0;
    }
    std::fs::write(shm_path(dst), &shm_bytes).unwrap();
}

#[test]
fn multi_region_wal_with_stale_32k_shm_reproduces_sql_logic_error_and_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.sqlite");
    // > 4,062 frames requires >= 2 x 32 KiB = 65,536 bytes of -shm.
    let (writer, frames, last_seq) = populate_uncheckpointed_wal(&src, 4_500);
    assert!(frames > 4_062, "expected > 4,062 frames, got {frames}");
    assert!(
        std::fs::metadata(wal_path(&src)).unwrap().len() > 17 * 1024 * 1024,
        "expected > 17 MiB uncheckpointed WAL"
    );
    assert!(
        std::fs::metadata(shm_path(&src)).unwrap().len() >= 2 * SHM_PAGE_BYTES,
        "expected multi-region -shm"
    );

    // 1. Reproduce exact QNAP ZFS SQLITE_ERROR ("SQL logic error", code 1) via
    //    cross-process DMS F_RDLCK, and prove our DMS protection guard refuses
    //    to touch `-shm` or `-wal` while another process holds DMS byte 128.
    let cut_dms = dir.path().join("cut_dms.sqlite");
    snapshot_with_qnap_truncated_32k_shm(&src, &cut_dms);
    let dms_wal_bytes = std::fs::read(wal_path(&cut_dms)).unwrap();
    let dms_shm_ino = std::fs::metadata(shm_path(&cut_dms)).unwrap().ino();
    {
        let _dms_lock = ChildGuard::spawn("hold_dms_lock_helper", LOCK_ENV, &shm_path(&cut_dms));

        // Prove raw `open_read` AND naive RW `SELECT` both fail with exact
        // SQLITE_ERROR ("SQL logic error", code 1).
        let raw_ro_err = open_read(&cut_dms)
            .and_then(|c| c.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(())))
            .unwrap_err();
        assert!(
            matches!(
                raw_ro_err,
                rusqlite::Error::SqliteFailure(err, _)
                    if (err.extended_code & 0xff) == rusqlite::ffi::SQLITE_ERROR
            ),
            "expected raw open_read to reproduce SQLITE_ERROR, got {raw_ro_err:?}"
        );
        let naive_rw_err = Connection::open_with_flags(&cut_dms, OpenFlags::SQLITE_OPEN_READ_WRITE)
            .and_then(|c| c.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(())))
            .unwrap_err();
        assert!(
            matches!(
                naive_rw_err,
                rusqlite::Error::SqliteFailure(err, _)
                    if (err.extended_code & 0xff) == rusqlite::ffi::SQLITE_ERROR
            ),
            "expected naive RW SELECT to also hit SQLITE_ERROR, got {naive_rw_err:?}"
        );

        // While DMS byte 128 is held by another process, `open_existing()` must
        // refuse to unlink `-shm` or checkpoint/modify `-wal`.
        assert!(open_existing(&cut_dms).is_err());
        assert_eq!(
            std::fs::metadata(shm_path(&cut_dms)).unwrap().ino(),
            dms_shm_ino,
            "DMS-locked -shm inode must never be unlinked"
        );
        assert_eq!(
            std::fs::read(wal_path(&cut_dms)).unwrap(),
            dms_wal_bytes,
            "DMS-locked -wal must never be modified or unlinked"
        );
    }

    // 2. Now test unowned QNAP ZFS state (no live DMS holder): keep a hard link
    //    to the stale `-shm` inode. Without `WAL_HEAPMEMORY_MODE` recovery,
    //    SQLite would call `ftruncate(hShm, 3)` and rewrite the same inode
    //    (mutating `shm_watch`). With our fix, `check()` and `open_existing()`
    //    bypass `-shm` completely (leaving `shm_watch` byte-for-byte
    //    identical), unlink the stale `-shm`, checkpoint `-wal` to 0 bytes, and
    //    recover every row past frame 4,062.
    let cut = dir.path().join("cut.sqlite");
    snapshot_with_qnap_truncated_32k_shm(&src, &cut);
    let stale_shm_bytes = std::fs::read(shm_path(&cut)).unwrap();
    let stale_shm_ino = std::fs::metadata(shm_path(&cut)).unwrap().ino();
    let shm_watch = dir.path().join("cut.sqlite-shm.watch");
    std::fs::hard_link(shm_path(&cut), &shm_watch).unwrap();

    check(&cut).unwrap();
    assert_eq!(
        std::fs::read(&shm_watch).unwrap(),
        stale_shm_bytes,
        "exclusive recovery must bypass stale -shm without calling ftruncate(3) or writing to it"
    );
    let conn = open_existing(&cut).unwrap().expect("existing db");
    let count: i64 = conn
        .query_row("SELECT count(*) FROM rules", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count as u64, last_seq);
    let tail_rev: i64 = conn
        .query_row(
            "SELECT revision FROM rules WHERE name = ?1",
            [format!("r-{last_seq:06}")],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tail_rev as u64, last_seq);
    drop(conn);
    assert_eq!(
        std::fs::metadata(wal_path(&cut)).map_or(0, |m| m.len()),
        0,
        "exclusive recovery should checkpoint and empty -wal"
    );
    if let Ok(meta) = std::fs::metadata(shm_path(&cut)) {
        assert_ne!(
            meta.ino(),
            stale_shm_ino,
            "stale -shm inode must have been replaced"
        );
    }

    // 3. Test `open_write()` directly on the same unowned broken state.
    let cut_rw = dir.path().join("cut_rw.sqlite");
    snapshot_with_qnap_truncated_32k_shm(&src, &cut_rw);
    let rw_shm_bytes = std::fs::read(shm_path(&cut_rw)).unwrap();
    let rw_shm_watch = dir.path().join("cut_rw.sqlite-shm.watch");
    std::fs::hard_link(shm_path(&cut_rw), &rw_shm_watch).unwrap();
    let rw_conn = open_write(&cut_rw).unwrap();
    assert_eq!(
        std::fs::read(&rw_shm_watch).unwrap(),
        rw_shm_bytes,
        "open_write must bypass and unlink stale -shm without calling ftruncate(3) on it"
    );
    let rw_count: i64 = rw_conn
        .query_row("SELECT count(*) FROM rules", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rw_count as u64, last_seq);
    drop(rw_conn);
    drop(writer);
}

#[test]
fn multi_region_wal_newer_schema_after_frame_4062_refused_without_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.sqlite");
    let (writer, frames_before, _) = populate_uncheckpointed_wal(&src, 4_200);
    assert!(frames_before > 4_062);
    // Bump user_version ONLY in the WAL, strictly after frame 4,062.
    writer
        .pragma_update(None, "user_version", SCHEMA_VERSION + 1)
        .unwrap();

    // Case A: missing -shm (power cut) with > 4,062-frame WAL.
    let no_shm = dir.path().join("no_shm.sqlite");
    std::fs::copy(&src, &no_shm).unwrap();
    std::fs::copy(wal_path(&src), wal_path(&no_shm)).unwrap();
    let db_before_a = std::fs::read(&no_shm).unwrap();
    let wal_before_a = std::fs::read(wal_path(&no_shm)).unwrap();
    let err = check(&no_shm).unwrap_err();
    assert!(
        err.contains(&format!("schema {}", SCHEMA_VERSION + 1)),
        "{err}"
    );
    assert_eq!(std::fs::read(&no_shm).unwrap(), db_before_a);
    assert_eq!(std::fs::read(wal_path(&no_shm)).unwrap(), wal_before_a);

    // Case B: stale 32 KiB -shm (unowned, QNAP ZFS restart).
    let stuck = dir.path().join("stuck.sqlite");
    snapshot_with_qnap_truncated_32k_shm(&src, &stuck);
    let db_before = std::fs::read(&stuck).unwrap();
    let wal_before = std::fs::read(wal_path(&stuck)).unwrap();
    let stale_shm_bytes = std::fs::read(shm_path(&stuck)).unwrap();
    let shm_watch = dir.path().join("stuck.sqlite-shm.watch");
    std::fs::hard_link(shm_path(&stuck), &shm_watch).unwrap();

    let err = check(&stuck).unwrap_err();
    assert!(
        err.contains(&format!("schema {}", SCHEMA_VERSION + 1)),
        "{err}"
    );
    // Stale -shm inode was unlinked without ftruncate(3), and newer-schema DB
    // and WAL remain byte-for-byte untouched (NO_CKPT_ON_CLOSE).
    assert_eq!(std::fs::read(&shm_watch).unwrap(), stale_shm_bytes);
    assert_eq!(std::fs::read(&stuck).unwrap(), db_before);
    assert_eq!(std::fs::read(wal_path(&stuck)).unwrap(), wal_before);
    drop(writer);
}

#[test]
fn unparseable_newer_schema_with_uncheckpointed_wal_leaves_db_and_wal_untouched() {
    for target_version in [SCHEMA_VERSION + 1, SCHEMA_VERSION] {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src.sqlite");
        let cut = dir.path().join("cut.sqlite");
        let c = open_write(&src).unwrap();
        c.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        c.execute(
            "INSERT OR REPLACE INTO kv (k, v) VALUES ('before_future', 9)",
            [],
        )
        .unwrap();
        // Inject an unparseable future-SQLite DDL row into sqlite_master inside
        // the uncheckpointed WAL so this SQLite build fails to parse the schema.
        c.pragma_update(None, "writable_schema", "ON").unwrap();
        c.execute(
            "INSERT INTO sqlite_master (type, name, tbl_name, rootpage, sql) \
             VALUES ('table', 'future_tbl', 'future_tbl', 2, \
             'CREATE TABLE future_tbl (id INT) FUTURE_SQLITE_CLAUSE')",
            [],
        )
        .unwrap();
        c.pragma_update(None, "writable_schema", "OFF").unwrap();
        c.pragma_update(None, "user_version", target_version)
            .unwrap();

        std::fs::copy(&src, &cut).unwrap();
        std::fs::copy(wal_path(&src), wal_path(&cut)).unwrap();
        std::fs::copy(shm_path(&src), shm_path(&cut)).unwrap();
        drop(c);

        let db_before = std::fs::read(&cut).unwrap();
        let wal_before = std::fs::read(wal_path(&cut)).unwrap();
        assert!(
            !wal_before.is_empty(),
            "expected non-empty uncheckpointed WAL"
        );

        assert!(
            check(&cut).is_err(),
            "unparseable schema (version={target_version}) must fail check()"
        );
        assert!(
            open_existing(&cut).is_err(),
            "unparseable schema (version={target_version}) must fail open_existing()"
        );
        assert_eq!(
            std::fs::read(&cut).unwrap(),
            db_before,
            "main DB must remain byte-for-byte untouched on unparseable schema (version={target_version})"
        );
        assert_eq!(
            std::fs::read(wal_path(&cut)).unwrap(),
            wal_before,
            "-wal must remain byte-for-byte untouched on unparseable schema (version={target_version})"
        );
    }
}

#[test]
fn single_region_wal_with_zeroed_shm_page_boundaries_recovers_all_rows() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.sqlite");
    // 256 < frames < 4,062: fits in 1 x 32 KiB -shm region, where zeroing
    // offsets 20479 / 28671 / 32767 corrupts high bytes of hash slots without
    // triggering SQLITE_ERROR unless stale -shm is scrubbed before reading.
    let (writer, frames, last_seq) = populate_uncheckpointed_wal(&src, 1_000);
    assert!(frames > 256 && frames < 4_062, "frames={frames}");

    let cut = dir.path().join("cut.sqlite");
    snapshot_with_qnap_truncated_32k_shm(&src, &cut);
    let stale_shm_bytes = std::fs::read(shm_path(&cut)).unwrap();
    let shm_watch = dir.path().join("cut.sqlite-shm.watch");
    std::fs::hard_link(shm_path(&cut), &shm_watch).unwrap();

    let conn = open_existing(&cut).unwrap().expect("existing db");
    assert_eq!(
        std::fs::read(&shm_watch).unwrap(),
        stale_shm_bytes,
        "1-region stale -shm must be bypassed and unlinked rather than reused"
    );
    let integrity: String = conn
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
    let count: i64 = conn
        .query_row("SELECT count(*) FROM rules", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count as u64, last_seq);
    drop(conn);
    drop(writer);
}

#[test]
fn older_daemon_holding_only_shm_dms_lock_is_protected() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("meta.sqlite");
    let child = ChildGuard::spawn("hold_legacy_daemon_writer_helper", LEGACY_WRITER_ENV, &p);
    let shm_ino_before = std::fs::metadata(shm_path(&p)).unwrap().ino();
    let wal_len_before = std::fs::metadata(wal_path(&p)).unwrap().len();
    assert!(
        wal_len_before > 0,
        "expected uncheckpointed WAL from legacy daemon"
    );

    // Parent runs both `check()` and `open_existing()` while the child holds
    // ONLY the `-shm` DMS F_RDLCK (main DB POSIX lock was dropped just like
    // 0.11.4/0.11.5 `sync_db_and_wal`). Both must succeed via concurrent
    // read-only access without unlinking `-shm` or checkpointing/unlinking `-wal`.
    check(&p).unwrap();
    let reader = open_existing(&p).unwrap().expect("existing db");
    let v: i64 = reader
        .query_row("SELECT v FROM kv WHERE k = 'legacy_before'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(v, 101);
    drop(reader);
    assert_eq!(
        std::fs::metadata(shm_path(&p)).unwrap().ino(),
        shm_ino_before,
        "DMS guard must not unlink live legacy daemon's -shm"
    );
    assert!(
        std::fs::metadata(wal_path(&p)).unwrap().len() >= wal_len_before,
        "DMS guard must not truncate/unlink live legacy daemon's -wal"
    );

    // Let child verify its own read + follow-up write succeed cleanly.
    drop(child);

    let after = open_existing(&p).unwrap().expect("existing db");
    let v_after: i64 = after
        .query_row("SELECT v FROM kv WHERE k = 'legacy_after'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(v_after, 202);
}

#[test]
fn corrupt_metadata_fails_closed_even_with_wal_and_shm_present() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("meta.sqlite");
    std::fs::write(&p, b"not a sqlite database, long enough to be inspected").unwrap();
    std::fs::write(wal_path(&p), vec![0xabu8; 64 * 1024]).unwrap();
    std::fs::write(shm_path(&p), vec![0xcdu8; SHM_PAGE_BYTES as usize]).unwrap();

    assert!(open_existing(&p).is_err());
    assert!(check(&p).unwrap_err().contains("meta.sqlite"));
    assert!(
        shm_path(&p).exists(),
        "corrupt db must fail closed without touching -shm"
    );
}

#[test]
fn missing_metadata_returns_none_without_creating_file_even_with_stray_wal_shm() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("meta.sqlite");
    std::fs::write(wal_path(&p), b"stray-wal").unwrap();
    std::fs::write(shm_path(&p), b"stray-shm").unwrap();

    assert!(open_existing(&p).unwrap().is_none());
    check(&p).unwrap();
    assert!(!p.exists(), "open_existing must never create missing db");
}

#[test]
fn live_in_process_and_cross_process_connections_are_not_disrupted() {
    let dir = tempfile::tempdir().unwrap();

    // 1. In-process live WAL writer.
    let p_in = dir.path().join("inproc.sqlite");
    let writer = open_write(&p_in).unwrap();
    writer.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    writer
        .execute("INSERT OR REPLACE INTO kv (k, v) VALUES ('live', 1)", [])
        .unwrap();
    let shm_ino_before = std::fs::metadata(shm_path(&p_in)).unwrap().ino();

    let reader = open_existing(&p_in).unwrap().expect("existing db");
    let v: i64 = reader
        .query_row("SELECT v FROM kv WHERE k = 'live'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v, 1);
    drop(reader);
    assert_eq!(
        std::fs::metadata(shm_path(&p_in)).unwrap().ino(),
        shm_ino_before,
        "live in-process -shm inode must not be unlinked"
    );
    writer
        .execute("INSERT OR REPLACE INTO kv (k, v) VALUES ('live', 2)", [])
        .unwrap();
    let reader2 = open_read(&p_in).unwrap();
    let v2: i64 = reader2
        .query_row("SELECT v FROM kv WHERE k = 'live'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v2, 2);
    drop(reader2);
    drop(writer);

    // 2. Cross-process live WAL writer.
    let p_cross = dir.path().join("crossproc.sqlite");
    let child = ChildGuard::spawn("hold_live_writer_helper", WRITER_ENV, &p_cross);
    let shm_ino_before = std::fs::metadata(shm_path(&p_cross)).unwrap().ino();

    let reader = open_existing(&p_cross).unwrap().expect("existing db");
    let v: i64 = reader
        .query_row("SELECT v FROM kv WHERE k = 'cross_proc_before'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(v, 11);
    drop(reader);
    assert_eq!(
        std::fs::metadata(shm_path(&p_cross)).unwrap().ino(),
        shm_ino_before,
        "live cross-process -shm inode must not be unlinked"
    );
    drop(child);

    // Subsequent write performed by the child before exiting must be visible.
    let after = open_existing(&p_cross).unwrap().expect("existing db");
    let v_after: i64 = after
        .query_row("SELECT v FROM kv WHERE k = 'cross_proc_after'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(v_after, 22);
}

#[test]
fn hot_rollback_journal_still_recovers_via_open_existing() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.sqlite");
    let cut = dir.path().join("cut.sqlite");
    let c = Connection::open(&src).unwrap();
    c.pragma_update(None, "journal_mode", "DELETE").unwrap();
    schema::init(&c).unwrap();
    c.execute(
        "INSERT OR REPLACE INTO kv (k, v) VALUES ('committed', 7)",
        [],
    )
    .unwrap();
    // Shrink page cache so dirtying pages spills a real hot rollback journal
    // (header + original pages) to disk before committing, simulating a kill
    // mid-transaction.
    c.pragma_update(None, "cache_size", 1).unwrap();
    c.execute_batch("BEGIN IMMEDIATE;").unwrap();
    let big = "j".repeat(3600);
    for i in 0..32i64 {
        c.execute(
            "INSERT OR REPLACE INTO rules (name, spec, revision) VALUES (?1, ?2, ?3)",
            rusqlite::params![format!("uncommitted-{i}"), big, i],
        )
        .unwrap();
    }
    std::fs::copy(&src, &cut).unwrap();
    let src_j = PathBuf::from(format!("{}-journal", src.display()));
    let cut_j = PathBuf::from(format!("{}-journal", cut.display()));
    std::fs::copy(&src_j, &cut_j).unwrap();
    assert!(
        std::fs::metadata(&cut_j).unwrap().len() > 4096,
        "expected spilled hot rollback journal on disk"
    );
    drop(c);

    // Raw read-only open refuses a hot rollback journal with SQLITE_READONLY.
    let raw_err = open_read(&cut)
        .and_then(|c| c.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(())))
        .unwrap_err();
    assert_eq!(
        raw_err.sqlite_error_code(),
        Some(rusqlite::ErrorCode::ReadOnly)
    );

    let recovered = open_existing(&cut).unwrap().expect("existing db");
    let committed: i64 = recovered
        .query_row("SELECT v FROM kv WHERE k = 'committed'", [], |r| r.get(0))
        .unwrap();
    let uncommitted: i64 = recovered
        .query_row("SELECT count(*) FROM rules", [], |r| r.get(0))
        .unwrap();
    assert_eq!(committed, 7);
    assert_eq!(uncommitted, 0);
}
