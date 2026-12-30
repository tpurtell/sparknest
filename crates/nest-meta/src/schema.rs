//! SQLite schema for `meta.sqlite` and connection setup.

use rusqlite::config::DbConfig;
use rusqlite::{Connection, OpenFlags};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Highest supported database version. Schema 4 is opt-in through Raft,
/// with a distinct snapshot ID key to fence older readers.
pub const SCHEMA_VERSION: i64 = 4;
const BASE_VERSION: i64 = 3;

/// Migrations from version N to N+1, applied in order at open.
const MIGRATIONS: &[(i64, &str)] = &[
    (
        1,
        r#"
-- Retained, versioned backups of selections (ADR-021). The manifest and
-- objects live in the archive store; this row is the catalog entry.
CREATE TABLE IF NOT EXISTS backups (
    id       INTEGER PRIMARY KEY,
    name     TEXT    NOT NULL,
    store    INTEGER NOT NULL,
    created  INTEGER NOT NULL,
    selector TEXT    NOT NULL,
    files    INTEGER NOT NULL,
    bytes    INTEGER NOT NULL
);
"#,
    ),
    (
        2,
        r#"
-- Named host groups ("@sparks"): members is a JSON array of host names.
CREATE TABLE IF NOT EXISTS groups (
    name    TEXT PRIMARY KEY,
    members TEXT NOT NULL
) WITHOUT ROWID;
"#,
    ),
];

/// 3 -> 4, run by the replicated activation entry, never at start.
const LISTINGS: &str = r#"
-- All pre-activation listings start at zero. The replicated barrier
-- creates the counter, so differing upgrade dates cannot affect it.
ALTER TABLE replicas ADD COLUMN listing INTEGER NOT NULL DEFAULT 0;
CREATE TRIGGER stamp_listing AFTER INSERT ON replicas
BEGIN
    UPDATE kv SET v=v+1 WHERE k='listing_id';
    UPDATE replicas SET listing=(SELECT v FROM kv WHERE k='listing_id')
      WHERE file=NEW.file AND gen=NEW.gen AND store=NEW.store;
END;
"#;

const SCHEMA: &str = r#"
CREATE TABLE files (
    id        INTEGER PRIMARY KEY,
    kind      INTEGER NOT NULL,
    perm      INTEGER NOT NULL,
    size      INTEGER NOT NULL DEFAULT 0,
    nlink     INTEGER NOT NULL,
    atime     INTEGER NOT NULL,
    mtime     INTEGER NOT NULL,
    ctime     INTEGER NOT NULL,
    crtime    INTEGER NOT NULL,
    gen       INTEGER NOT NULL DEFAULT 0,
    gen_state INTEGER NOT NULL DEFAULT 0,
    owner     INTEGER,
    epoch     INTEGER NOT NULL DEFAULT 0,
    sealed    INTEGER NOT NULL DEFAULT 0,
    flags     INTEGER NOT NULL DEFAULT 0,
    parent    INTEGER,   -- directories only: the single parent (for "..")
    target    BLOB       -- symlinks only
);
CREATE INDEX files_owner ON files(owner) WHERE owner IS NOT NULL;

-- cookie: monotonically assigned per insertion; stable readdir offsets.
CREATE TABLE dentries (
    parent INTEGER NOT NULL,
    name   BLOB    NOT NULL,
    child  INTEGER NOT NULL,
    cookie INTEGER NOT NULL,
    PRIMARY KEY (parent, name)
) WITHOUT ROWID;
CREATE UNIQUE INDEX dentries_cookie ON dentries(parent, cookie);
CREATE INDEX dentries_child ON dentries(child);

-- Complete copies of a STABLE generation. The owner's working object while
-- OWNED is not a replica and is not listed here.
CREATE TABLE replicas (
    file  INTEGER NOT NULL,
    gen   INTEGER NOT NULL,
    store INTEGER NOT NULL,
    state INTEGER NOT NULL,
    PRIMARY KEY (file, gen, store)
) WITHOUT ROWID;
CREATE INDEX replicas_store ON replicas(store, file);

CREATE TABLE sessions (
    id      INTEGER PRIMARY KEY,
    node    INTEGER NOT NULL,
    renewed INTEGER NOT NULL
);
CREATE INDEX sessions_node ON sessions(node);

-- Unlinked files (nlink = 0) kept alive until every session that might hold
-- them open has released them.
CREATE TABLE orphans (
    file    INTEGER NOT NULL,
    session INTEGER NOT NULL,
    PRIMARY KEY (file, session)
) WITHOUT ROWID;
CREATE INDEX orphans_session ON orphans(session);

-- Advisory locks (fcntl and flock), cluster-wide. `owner` is the kernel's
-- lock owner id, unique per node; with `session` it identifies the holder.
-- Ranges are inclusive; `end_` = u64::MAX as i64 means to end of file.
CREATE TABLE locks (
    file    INTEGER NOT NULL,
    session INTEGER NOT NULL,
    owner   INTEGER NOT NULL,
    start   INTEGER NOT NULL,
    end_    INTEGER NOT NULL,
    kind    INTEGER NOT NULL,   -- 0 read (shared), 1 write (exclusive)
    pid     INTEGER NOT NULL,
    PRIMARY KEY (file, session, owner, start)
) WITHOUT ROWID;
CREATE INDEX locks_session ON locks(session);

CREATE TABLE stores (
    id     INTEGER PRIMARY KEY,
    name   TEXT    NOT NULL UNIQUE,
    class  INTEGER NOT NULL,
    node   INTEGER,
    config TEXT    NOT NULL
);

-- Placement rules: durable intent, interpreted by nest-place. `spec` is
-- JSON; `revision` increments on every change (optimistic concurrency).
CREATE TABLE rules (
    name     TEXT PRIMARY KEY,
    spec     TEXT NOT NULL,
    revision INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE kv (
    k TEXT PRIMARY KEY,
    v INTEGER NOT NULL
) WITHOUT ROWID;

INSERT INTO kv (k, v) VALUES ('next_file_id', 2), ('next_cookie', 1), ('next_session', 1), ('next_store', 1048576);
INSERT INTO files (id, kind, perm, nlink, atime, mtime, ctime, crtime, parent)
    VALUES (1, 2, 493, 2, 0, 0, 0, 0, 1);
"#;

fn pragmas(conn: &Connection) -> rusqlite::Result<()> {
    conn.pragma_update(None, "journal_mode", "WAL")?;
    // The Raft log is the durability source; after a crash the state machine
    // replays from its recorded last_applied position.
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", "OFF")?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.set_prepared_statement_cache_capacity(128);
    Ok(())
}

fn wal_path(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push("-wal");
    PathBuf::from(s)
}

fn shm_path(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push("-shm");
    PathBuf::from(s)
}

fn has_nonempty_file(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|m| m.len() > 0)
}

const UNIX_SHM_DMS_OFFSET: libc::off_t = 128;

fn is_busy(e: &rusqlite::Error) -> bool {
    matches!(
        e.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
    )
}

fn is_sqlite_error(e: &rusqlite::Error) -> bool {
    matches!(
        e,
        rusqlite::Error::SqliteFailure(err, _)
            if (err.extended_code & 0xff) == rusqlite::ffi::SQLITE_ERROR
    )
}

fn should_retry_rw(path: &Path, e: &rusqlite::Error) -> bool {
    e.sqlite_error_code() == Some(rusqlite::ErrorCode::ReadOnly)
        || (is_sqlite_error(e) && (has_nonempty_file(&wal_path(path)) || shm_path(path).exists()))
}

/// Check whether another process holds a POSIX `fcntl` lock on SQLite's
/// WAL-index deadman-switch byte (`UNIX_SHM_DMS = 128`) in `shm`.
///
/// Mirrors SQLite's own `unixIsSharingShmNode()` guard, which SQLite skips in
/// `WAL_HEAPMEMORY_MODE` (`pFile->pShm == 0`). Protects older running daemons
/// (such as `0.11.4` / `0.11.5`) whose main-DB POSIX lock may have been dropped
/// by closing a separate descriptor on the main DB file while their `-shm` DMS
/// lock remains held.
///
/// Caller MUST already hold SQLite's `EXCLUSIVE` lock on the main DB file
/// (which SQLite's in-process `unixInodeInfo` refuses with `SQLITE_BUSY` if any
/// other connection in this process has the DB open/locked), so opening and
/// closing `shm` here cannot drop an in-process SQLite `-shm` lock.
fn other_process_holds_shm_dms(shm: &Path) -> std::io::Result<bool> {
    use std::os::unix::fs::OpenOptionsExt;
    use std::os::unix::io::AsRawFd;

    let file = match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(shm)
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    let mut fl: libc::flock = unsafe { std::mem::zeroed() };
    fl.l_type = libc::F_WRLCK as libc::c_short;
    fl.l_whence = libc::SEEK_SET as libc::c_short;
    fl.l_start = UNIX_SHM_DMS_OFFSET;
    fl.l_len = 1;
    let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETLK, &mut fl) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(fl.l_type != libc::F_UNLCK as libc::c_short)
}

fn remove_stale_shm(path: &Path, shm: &Path) {
    match std::fs::remove_file(shm) {
        Ok(()) => {
            tracing::info!(
                path = %path.display(),
                "recovered unowned SQLite WAL in exclusive mode and removed stale -shm"
            );
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            tracing::warn!(
                path = %shm.display(),
                error = %e,
                "could not remove stale SQLite -shm file during exclusive recovery"
            );
        }
    }
}

/// Safely recover an unowned SQLite database whose `-shm` WAL-index may be
/// stale or truncated (for example on QNAP `6.6.32-qnap` ZFS where SQLite's
/// `ftruncate(shm, 3)` frees regions >= 32 KiB without zeroing page 0, so
/// `walIndexTryHdr()` accepts a stale `mxFrame > 4,062` header and
/// `walHashGet()` fails with `SQLITE_ERROR`, or smaller WALs silently read
/// zeroed page-boundary hash slots).
///
/// Immediately disables checkpoint-on-close (`SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE`)
/// before any PRAGMA or read, acquires SQLite's `locking_mode = EXCLUSIVE` lock
/// on `path` in `WAL_HEAPMEMORY_MODE` (bypassing `-shm` and failing immediately
/// with `SQLITE_BUSY` if any other in-process or cross-process WAL connection
/// holds `path`), and verifies via `F_GETLK` on `-shm` byte 128 (`UNIX_SHM_DMS`)
/// that no older daemon still holds `-shm`. Only after both the DMS check and
/// schema version/parseability checks pass does it remove stale `<path>-shm`
/// and re-enable checkpoint-on-close so dropping the connection checkpoints and
/// unlinks `<path>-wal`. Newer-schema (`user_version > SCHEMA_VERSION`) and
/// unparseable databases keep `NO_CKPT_ON_CLOSE = true` so `path` and
/// `<path>-wal` stay byte-for-byte untouched.
fn recover_unowned_exclusive(
    path: &Path,
    busy_timeout: Duration,
    preserve_newer_schema: bool,
) -> rusqlite::Result<()> {
    let c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    c.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    c.busy_timeout(busy_timeout)?;
    c.pragma_update(None, "locking_mode", "EXCLUSIVE")?;

    // Acquire EXCLUSIVE in WAL_HEAPMEMORY_MODE and read `user_version` from the
    // page-1 header without parsing `sqlite_master` yet.
    let version: i64 = c.pragma_query_value(None, "user_version", |r| r.get(0))?;

    let shm = shm_path(path);
    match other_process_holds_shm_dms(&shm) {
        Ok(true) => {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                Some(format!(
                    "another process holds the SQLite -shm DMS lock on {}",
                    shm.display()
                )),
            ));
        }
        Ok(false) => {}
        Err(e) => {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_LOCK),
                Some(format!(
                    "checking SQLite -shm DMS lock on {}: {e}",
                    shm.display()
                )),
            ));
        }
    }

    if preserve_newer_schema && version > SCHEMA_VERSION {
        // Newer release DB: keep NO_CKPT_ON_CLOSE = true so `path` and
        // `<path>-wal` remain byte-for-byte untouched, while removing an
        // unowned stale `-shm` cache so read-only checks see `user_version`.
        remove_stale_shm(path, &shm);
        return Ok(());
    }

    // Verify this SQLite build can parse the schema before touching `-shm` or
    // re-enabling checkpoint-on-close.
    c.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(()))?;

    remove_stale_shm(path, &shm);
    c.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, false)?;
    Ok(())
}

/// Open (creating and initializing if needed) the database for the single
/// writer: the state machine.
pub fn open_write(path: &Path) -> rusqlite::Result<Connection> {
    if matches!(path.try_exists(), Ok(true))
        && shm_path(path).exists()
        && let Err(e) = recover_unowned_exclusive(path, Duration::ZERO, true)
        && !is_busy(&e)
    {
        tracing::warn!(
            path = %path.display(),
            error = %e,
            "exclusive SQLite WAL recovery before open_write failed; continuing with normal open"
        );
    }
    let conn = Connection::open(path)?;
    pragmas(&conn)?;
    init(&conn)?;
    Ok(conn)
}

/// The metadata at `path`, read-only. None only if there is no such file:
/// one that cannot be read is an error. A daemon killed while it first
/// opened a seed leaves a rollback journal, which only a writer can apply;
/// a stale `-shm` left beside an unowned WAL database is scrubbed via an
/// exclusive `WAL_HEAPMEMORY_MODE` pass before opening read-only.
pub fn open_existing(path: &Path) -> rusqlite::Result<Option<Connection>> {
    if let Ok(false) = path.try_exists() {
        return Ok(None);
    }
    if shm_path(path).exists()
        && let Err(e) = recover_unowned_exclusive(path, Duration::ZERO, true)
        && !is_busy(&e)
    {
        tracing::warn!(
            path = %path.display(),
            error = %e,
            "exclusive SQLite WAL recovery before open_existing failed; falling back to read-only open"
        );
    }
    let read = |c: Connection| {
        c.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(()))?;
        Ok(c)
    };
    match open_read(path).and_then(read) {
        Err(e) if should_retry_rw(path, &e) => {
            match recover_unowned_exclusive(path, Duration::from_millis(500), true) {
                Ok(()) => {}
                Err(rec_err) if is_busy(&rec_err) => {
                    let c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
                    c.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
                    c.busy_timeout(Duration::from_secs(5))?;
                    read(c)?;
                }
                Err(rec_err) => {
                    tracing::warn!(
                        path = %path.display(),
                        error = %rec_err,
                        "exclusive SQLite WAL recovery failed"
                    );
                    return Err(rec_err);
                }
            }
            open_read(path).and_then(read).map(Some)
        }
        r => r.map(Some),
    }
}

/// Whether this build can open the metadata at `path`, asked without
/// changing it. A missing file passes, one that cannot be read does not.
pub fn check(path: &Path) -> Result<(), String> {
    let version: i64 = open_existing(path)
        .and_then(|c| {
            c.map_or(Ok(0), |c| {
                c.pragma_query_value(None, "user_version", |r| r.get(0))
            })
        })
        .map_err(|e| format!("reading {}: {e}", path.display()))?;
    if version > SCHEMA_VERSION {
        return Err(format!(
            "{} has metadata schema {version}, this release knows up to {SCHEMA_VERSION}: \
             start a newer release here",
            path.display()
        ));
    }
    Ok(())
}

/// Open an in-memory database (tests, snapshot staging).
pub fn open_memory() -> rusqlite::Result<Connection> {
    let conn = Connection::open_in_memory()?;
    conn.set_prepared_statement_cache_capacity(128);
    init(&conn)?;
    Ok(conn)
}

/// Open a read-only connection for FUSE/API readers. WAL lets any number of
/// these run concurrently with the writer.
pub fn open_read(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.set_prepared_statement_cache_capacity(128);
    Ok(conn)
}

/// Run the same migrations on a restored database as on startup.
pub fn init(conn: &Connection) -> rusqlite::Result<()> {
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    match version {
        0 => {
            let all: String = MIGRATIONS.iter().map(|(_, m)| *m).collect();
            conn.execute_batch(&format!(
                "BEGIN; {SCHEMA} {all} PRAGMA user_version = {BASE_VERSION}; COMMIT;"
            ))?;
            Ok(())
        }
        BASE_VERSION | SCHEMA_VERSION => Ok(()),
        v if v > 0 && v < BASE_VERSION => {
            for (from, sql) in MIGRATIONS.iter().filter(|(f, _)| *f >= v) {
                conn.execute_batch(&format!(
                    "BEGIN; {sql} PRAGMA user_version = {}; COMMIT;",
                    from + 1
                ))?;
            }
            Ok(())
        }
        other => Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_MISMATCH),
            Some(format!(
                "meta schema version {other}, expected {SCHEMA_VERSION}"
            )),
        )),
    }
}

pub(crate) fn enable_listings(c: &Connection) -> rusqlite::Result<()> {
    if crate::query::listing_ids_enabled(c)? {
        return Ok(());
    }
    c.execute_batch(LISTINGS)?;
    c.execute_batch(&format!(
        "PRAGMA user_version = {SCHEMA_VERSION}; INSERT INTO kv (k,v) VALUES ('listing_id',0);"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_newer_schema_is_refused_also_from_the_wal() {
        let dir = tempfile::tempdir().unwrap();
        let (p, cut) = (
            dir.path().join("meta.sqlite"),
            dir.path().join("cut.sqlite"),
        );
        check(&p).unwrap();
        let c = open_write(&p).unwrap();
        check(&p).unwrap();
        c.pragma_update(None, "user_version", SCHEMA_VERSION + 1)
            .unwrap();
        // As a power cut leaves it: a WAL that was not checkpointed.
        std::fs::copy(&p, &cut).unwrap();
        std::fs::copy(
            dir.path().join("meta.sqlite-wal"),
            dir.path().join("cut.sqlite-wal"),
        )
        .unwrap();
        for f in [&p, &cut] {
            let e = check(f).unwrap_err();
            assert!(e.contains(&format!("schema {}", SCHEMA_VERSION + 1)), "{e}");
        }
    }

    #[test]
    fn metadata_that_cannot_be_read_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.sqlite");
        assert!(open_existing(&p).unwrap().is_none());
        std::fs::write(&p, "not a database, and long enough to be looked at").unwrap();
        assert!(open_existing(&p).is_err());
        assert!(check(&p).unwrap_err().contains("meta.sqlite"));
    }

    #[test]
    fn version_1_databases_migrate_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.sqlite");
        {
            let c = Connection::open(&p).unwrap();
            c.execute_batch(&format!("BEGIN; {SCHEMA} PRAGMA user_version = 1; COMMIT;"))
                .unwrap();
            c.execute("INSERT INTO kv (k, v) VALUES ('probe', 7)", [])
                .unwrap();
        }
        let c = open_write(&p).unwrap();
        let v: i64 = c
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(v, BASE_VERSION);
        c.execute("INSERT INTO backups (name, store, created, selector, files, bytes) VALUES ('b', 1, 0, 's', 0, 0)", []).unwrap();
        let probe: i64 = c
            .query_row("SELECT v FROM kv WHERE k = 'probe'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(probe, 7, "existing data survives");
    }

    #[test]
    fn should_retry_rw_only_on_readonly_or_sqlite_error_with_wal_or_shm() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.sqlite");
        let readonly_err = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_READONLY),
            None,
        );
        let sql_err = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
            None,
        );
        let notadb_err = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_NOTADB),
            None,
        );
        let corrupt_err = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
            None,
        );

        assert!(should_retry_rw(&p, &readonly_err));
        assert!(!should_retry_rw(&p, &sql_err));
        assert!(!should_retry_rw(&p, &notadb_err));
        assert!(!should_retry_rw(&p, &corrupt_err));

        // Empty -wal without -shm does not trigger SQLITE_ERROR retry.
        std::fs::write(wal_path(&p), b"").unwrap();
        assert!(!should_retry_rw(&p, &sql_err));

        // Non-empty -wal triggers SQLITE_ERROR retry, never NOTADB/CORRUPT.
        std::fs::write(wal_path(&p), b"wal-bytes").unwrap();
        assert!(should_retry_rw(&p, &sql_err));
        assert!(!should_retry_rw(&p, &notadb_err));
        assert!(!should_retry_rw(&p, &corrupt_err));

        // Presence of -shm alone also triggers SQLITE_ERROR retry.
        std::fs::remove_file(wal_path(&p)).unwrap();
        std::fs::write(shm_path(&p), b"shm").unwrap();
        assert!(should_retry_rw(&p, &sql_err));
        assert!(!should_retry_rw(&p, &notadb_err));
    }
}
