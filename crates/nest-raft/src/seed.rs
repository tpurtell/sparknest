//! Re-founding a cluster from metadata (ADR-026).
//!
//! The Raft log is disposable: after a full outage under relaxed
//! durability, or when an upgrade changes the Raft format, the cluster
//! starts a new Raft group whose state machine begins as a *seed*: one
//! host's `meta.sqlite` with the openraft bookkeeping removed. Every
//! participant installs the same seed (verified by SHA-256), so all state
//! machines start byte-identical.

use rusqlite::{Connection, OptionalExtension, params};
use std::path::{Path, PathBuf};

/// The applied position recorded in a `meta.sqlite` of any Raft format:
/// `(term, index)`. Formats 1 and 2 encode the log id identically
/// (leader term, leader node, index). None if there is no metadata; metadata
/// that cannot be read is an error, never taken for none.
pub fn applied_of(meta: &Path) -> anyhow::Result<Option<(u64, u64)>> {
    let Some(c) = nest_meta::schema::open_existing(meta)? else {
        return Ok(None);
    };
    let Some(b) = state(&c, "last_applied")? else {
        return Ok(None);
    };
    let v: Option<(u64, u64, u64)> = postcard::from_bytes(&b)?;
    Ok(v.map(|(term, _node, index)| (term, index)))
}

/// The re-found this metadata descends from, if any.
pub fn refound_of(c: &Connection) -> rusqlite::Result<Option<String>> {
    Ok(state(c, "refound_id")?.map(|b| String::from_utf8_lossy(&b).into_owned()))
}

fn state(c: &Connection, k: &str) -> rusqlite::Result<Option<Vec<u8>>> {
    // Not there yet: Raft has never started on it.
    let there = "SELECT count(*) FROM sqlite_master WHERE name = 'sm_state'";
    if c.query_row(there, [], |r| r.get::<_, i64>(0))? == 0 {
        return Ok(None);
    }
    c.query_row("SELECT v FROM sm_state WHERE k = ?1", [k], |r| r.get(0))
        .optional()
}

/// How often the cluster was re-founded up to this metadata, at least: the
/// applied position starts again each time, so this is compared first
/// (ADR-113). The row names the re-found it was written for. 0.10.3 does not
/// write it, but keeps it: then at least one re-found followed that one.
pub fn refounds_of(c: &Connection) -> anyhow::Result<u64> {
    let Some(id) = refound_of(c)? else {
        return Ok(0);
    };
    let Some(row) = state(c, "refounds")? else {
        return Ok(1);
    };
    let (n, of): (u64, String) = postcard::from_bytes(&row)?;
    Ok(if of == id { n } else { n + 1 })
}

/// Build a seed from `meta` into `out`: a consistent copy with the Raft
/// bookkeeping cleared, marked with this build's Raft format and `refound`.
/// Returns its SHA-256 (hex).
pub fn build(meta: &Path, out: &Path, refound: &str) -> anyhow::Result<String> {
    let tmp = out.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    {
        let src = Connection::open_with_flags(meta, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        src.execute("VACUUM INTO ?1", params![tmp.to_string_lossy()])?;
    }
    {
        let c = Connection::open(&tmp)?;
        // Built again from its own metadata, it is still the same re-found.
        let again = refound_of(&c)?.as_deref() == Some(refound);
        let refounds = refounds_of(&c)? + if again { 0 } else { 1 };
        c.execute_batch(
            "CREATE TABLE IF NOT EXISTS sm_state (k TEXT PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;
             DELETE FROM sm_state WHERE k IN ('last_applied', 'membership', 'snapshot_id', 'snapshot_id_v4', 'raft_format', 'refound_id');
             DROP TABLE IF EXISTS sm_dedup;",
        )?;
        c.execute(
            "INSERT INTO sm_state (k, v) VALUES ('raft_format', ?1)",
            params![postcard::to_stdvec(&crate::RAFT_FORMAT)?],
        )?;
        c.execute(
            "INSERT INTO sm_state (k, v) VALUES ('refound_id', ?1)",
            params![refound.as_bytes()],
        )?;
        c.execute(
            "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('refounds', ?1)",
            params![postcard::to_stdvec(&(refounds, refound))?],
        )?;
        // Rollback journal while we hold it: one self-contained file.
        c.pragma_update(None, "journal_mode", "DELETE")?;
    }
    put(&tmp, out)?;
    sha256_file(out)
}

/// Sync `tmp` and rename it to `to`, so that `to` is there whole or not at
/// all.
pub fn put(tmp: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::File::open(tmp)?.sync_all()?;
    std::fs::rename(tmp, to)?;
    match to.parent() {
        Some(d) => std::fs::File::open(d)?.sync_all(),
        None => Ok(()),
    }
}

pub fn sha256_file(p: &Path) -> anyhow::Result<String> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let mut f = std::fs::File::open(p)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(h.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

/// A host's Raft and metadata state. The files beside a database go with it:
/// SQLite would apply them to the next one of that name.
const STATE: [&str; 9] = [
    "raft.sqlite",
    "raft.sqlite-journal",
    "raft.sqlite-wal",
    "raft.sqlite-shm",
    "meta.sqlite",
    "meta.sqlite-journal",
    "meta.sqlite-wal",
    "meta.sqlite-shm",
    "snapshots",
];

fn move_state(dir: &Path, aside: &Path) -> std::io::Result<()> {
    for name in STATE {
        match std::fs::rename(dir.join(name), aside.join(name)) {
            Ok(()) => crate::step::at(name),
            // Never there, or SQLite just removed it with its last reader.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Move this host's Raft and metadata state aside (kept for inspection) and
/// install `seed` as its metadata. Objects are untouched. Run again after
/// it was interrupted, it does the rest.
pub fn install(dir: &Path, seed: &Path, refound: &str) -> anyhow::Result<PathBuf> {
    let aside = dir.join(format!("pre-refound-{refound}"));
    std::fs::create_dir_all(&aside)?;
    move_state(dir, &aside)?;
    crate::step::at("moved aside");
    let tmp = dir.join("meta.sqlite.tmp");
    std::fs::copy(seed, &tmp)?;
    put(&tmp, &dir.join("meta.sqlite"))?;
    Ok(aside)
}

/// Move this host's Raft and metadata state aside so it can join an
/// existing cluster empty (the leader sends a snapshot).
pub fn discard(dir: &Path, why: &str) -> anyhow::Result<PathBuf> {
    // A folder of its own each time: one that was interrupted, or an
    // earlier process with this id, may have left one.
    let mut n = std::process::id() as u64;
    let aside = loop {
        let aside = dir.join(format!("pre-{why}-{n}"));
        match std::fs::create_dir(&aside) {
            Ok(()) => break aside,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => n += 1,
            Err(e) => return Err(e.into()),
        }
    };
    move_state(dir, &aside)?;
    Ok(aside)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_the_refounds() {
        let d = tempfile::tempdir().unwrap();
        let path = |n: &str| d.path().join(n);
        let count = |n: &str| refounds_of(&Connection::open(path(n)).unwrap()).unwrap();
        // `build` of 0.10.3: another id, and rows it does not know stay.
        let older = |n: &str, id: &str| {
            let c = Connection::open(path(n)).unwrap();
            c.execute(
                "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('refound_id', ?1)",
                params![id.as_bytes()],
            )
            .unwrap();
        };
        Connection::open(path("a"))
            .unwrap()
            .execute_batch(
                "CREATE TABLE sm_state (k TEXT PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;",
            )
            .unwrap();
        assert_eq!(count("a"), 0);
        build(&path("a"), &path("b"), "r1").unwrap();
        assert_eq!(count("b"), 1);
        build(&path("b"), &path("c"), "r2").unwrap();
        assert_eq!(count("c"), 2);
        build(&path("c"), &path("again"), "r2").unwrap();
        assert_eq!(count("again"), 2);
        older("c", "r3");
        assert_eq!(count("c"), 3);
        build(&path("c"), &path("d"), "r4").unwrap();
        assert_eq!(count("d"), 4);
        // Re-founded by 0.10.3 only.
        older("a", "r1");
        assert_eq!(count("a"), 1);
    }
}
