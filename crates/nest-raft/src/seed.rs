//! Re-founding a cluster from metadata (ADR-026).
//!
//! The Raft log is disposable: after a full outage under relaxed
//! durability, or when an upgrade changes the Raft format, the cluster
//! starts a new Raft group whose state machine begins as a *seed*: one
//! host's `meta.sqlite` with the openraft bookkeeping removed. Every
//! participant installs the same seed (verified by SHA-256), so all state
//! machines start byte-identical.

use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The applied position recorded in a `meta.sqlite` of any Raft format:
/// `(term, index)`. Formats 1 and 2 encode the log id identically
/// (leader term, leader node, index). None if there is no metadata; metadata
/// that cannot be read is an error, never taken for none.
pub fn applied_of(meta: &Path) -> anyhow::Result<Option<(u64, u64)>> {
    Ok(applied_log_id_of(meta)?.map(|l| (l.committed_leader_id().term, l.index())))
}

/// The full applied OpenRaft [`crate::LogId`] `(term, node_id, index)` recorded
/// in `meta.sqlite`, preserving OpenRaft's `leader_id_adv` total order (#1433).
pub fn applied_log_id_of(meta: &Path) -> anyhow::Result<Option<crate::LogId>> {
    let Some(c) = nest_meta::schema::open_existing(meta)? else {
        return Ok(None);
    };
    let Some(b) = state(&c, "last_applied")? else {
        return Ok(None);
    };
    let v: Option<(u64, u64, u64)> = postcard::from_bytes(&b)?;
    Ok(v.map(|(term, node_id, index)| {
        crate::LogId::new(
            *crate::Vote::new_committed(term, node_id).leader_id(),
            index,
        )
    }))
}

/// Whether `node` is a committed voter in `meta.sqlite`'s persisted Raft
/// `membership` row of [`crate::RAFT_FORMAT`]. Returns `false` when no
/// committed membership is stored, when the format differs, or when `node` is
/// absent or a non-voting learner (#1433).
pub fn is_committed_voter(c: &Connection, node: nest_types::NodeId) -> anyhow::Result<bool> {
    let Some(raw) = state(c, "membership")? else {
        return Ok(false);
    };
    if crate::state_machine::sm_format(c)? != Some(crate::RAFT_FORMAT) {
        return Ok(false);
    }
    type Stored = openraft::alias::StoredMembershipOf<crate::TypeConfig>;
    let Ok(sm) = postcard::from_bytes::<Stored>(&raw) else {
        return Ok(false);
    };
    Ok(sm.log_id().is_some() && sm.membership().voter_ids().any(|v| v == node.0))
}

/// The parent-incarnation applied [`crate::LogId`] from which this re-found
/// seed was built, when recorded for this metadata's current re-found (#1433).
pub fn seed_applied_of(c: &Connection) -> anyhow::Result<Option<crate::LogId>> {
    let Some(id) = refound_of(c)? else {
        return Ok(None);
    };
    let Some(row) = state(c, "refound_seed_applied")? else {
        return Ok(None);
    };
    let Ok((of, applied)) = postcard::from_bytes::<(String, Option<(u64, u64, u64)>)>(&row) else {
        return Ok(None);
    };
    if of != id {
        return Ok(None);
    }
    Ok(applied.map(|(term, node_id, index)| {
        crate::LogId::new(
            *crate::Vote::new_committed(term, node_id).leader_id(),
            index,
        )
    }))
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

/// Non-voting members (learners) carried over by a re-found seed, when the
/// row belongs to this metadata's current re-found.
pub fn learners_of(c: &Connection) -> anyhow::Result<BTreeMap<u64, String>> {
    let Some(id) = refound_of(c)? else {
        return Ok(BTreeMap::new());
    };
    let Some(row) = state(c, "refound_learners")? else {
        return Ok(BTreeMap::new());
    };
    let Ok((of, learners)) = postcard::from_bytes::<(String, BTreeMap<u64, String>)>(&row) else {
        tracing::warn!(
            "cannot decode carried refound_learners row: not carrying non-voting members across re-found"
        );
        return Ok(BTreeMap::new());
    };
    Ok(if of == id { learners } else { BTreeMap::new() })
}

/// Non-voting members (learners) known to `c`: from openraft's committed
/// `membership` row, or carried forward from `refound_learners` if this
/// database came from an interrupted re-found that never progressed past
/// its one-voter index-0 bootstrap.
pub fn known_learners(c: &Connection) -> anyhow::Result<BTreeMap<u64, String>> {
    let carried = learners_of(c)?;
    let Some(raw) = state(c, "membership")? else {
        return Ok(carried);
    };
    let fmt = crate::state_machine::sm_format(c)?;
    if fmt != Some(crate::RAFT_FORMAT) {
        tracing::warn!(
            disk_format = ?fmt,
            raft_format = crate::RAFT_FORMAT,
            "cannot read membership of another Raft format: not carrying non-voting members across re-found"
        );
        return Ok(BTreeMap::new());
    }
    type Stored = openraft::alias::StoredMembershipOf<crate::TypeConfig>;
    let Ok(sm) = postcard::from_bytes::<Stored>(&raw) else {
        tracing::warn!(
            "cannot decode committed membership row: not carrying non-voting members across re-found"
        );
        return Ok(BTreeMap::new());
    };
    // Index 0 of a re-found is the seed host's temporary one-voter bootstrap
    // before `expand_to` adds the other voters and carried learners together.
    let initial_refound_bootstrap = sm.log_id().is_some_and(|l| l.index() == 0)
        && sm.membership().learner_ids().next().is_none()
        && !carried.is_empty();
    if initial_refound_bootstrap {
        return Ok(carried);
    }
    let mem = sm.membership();
    Ok(mem
        .learner_ids()
        .filter_map(|id| mem.get_node(&id).map(|n| (id, n.addr.clone())))
        .collect())
}

/// Build a seed from `meta` into `out`: a consistent copy with the Raft
/// bookkeeping cleared, marked with this build's Raft format and `refound`.
/// Returns its SHA-256 (hex).
pub fn build(meta: &Path, out: &Path, refound: &str) -> anyhow::Result<String> {
    let tmp = out.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    {
        let src = nest_meta::schema::open_existing(meta)?
            .ok_or_else(|| anyhow::anyhow!("missing {}", meta.display()))?;
        src.execute("VACUUM INTO ?1", params![tmp.to_string_lossy()])?;
    }
    {
        let c = Connection::open(&tmp)?;
        // Built again from its own metadata, it is still the same re-found.
        let again = refound_of(&c)?.as_deref() == Some(refound);
        let refounds = refounds_of(&c)? + if again { 0 } else { 1 };
        let learners = known_learners(&c)?;
        let seed_applied: Option<(u64, u64, u64)> = if again {
            seed_applied_of(&c)?.map(|l| {
                (
                    l.committed_leader_id().term,
                    l.committed_leader_id().node_id,
                    l.index(),
                )
            })
        } else {
            state(&c, "last_applied")?
                .and_then(|b| postcard::from_bytes::<Option<(u64, u64, u64)>>(&b).ok())
                .flatten()
        };
        c.execute_batch(
            "CREATE TABLE IF NOT EXISTS sm_state (k TEXT PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;
             DELETE FROM sm_state WHERE k IN ('last_applied', 'membership', 'snapshot_id', 'snapshot_id_v4', 'raft_format', 'refound_id', 'refound_learners', 'refound_seed_applied');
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
        c.execute(
            "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('refound_seed_applied', ?1)",
            params![postcard::to_stdvec(&(refound, seed_applied))?],
        )?;
        if !learners.is_empty() {
            c.execute(
                "INSERT INTO sm_state (k, v) VALUES ('refound_learners', ?1)",
                params![postcard::to_stdvec(&(refound, &learners))?],
            )?;
        }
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

    #[test]
    fn carries_known_learners_and_drops_removed_ones() {
        use openraft::BasicNode;
        use std::collections::BTreeSet;

        type Stored = openraft::alias::StoredMembershipOf<crate::TypeConfig>;
        type Mem = openraft::Membership<u64, BasicNode>;

        let d = tempfile::tempdir().unwrap();
        let path = |n: &str| d.path().join(n);
        let put_membership = |p: &Path, index: u64, voters: &[u64], nodes: &[(u64, &str)]| {
            let c = Connection::open(p).unwrap();
            c.execute_batch(
                "CREATE TABLE IF NOT EXISTS sm_state (k TEXT PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;",
            )
            .unwrap();
            let voter_set: BTreeSet<u64> = voters.iter().copied().collect();
            let node_map: BTreeMap<u64, BasicNode> = nodes
                .iter()
                .map(|(id, addr)| {
                    (
                        *id,
                        BasicNode {
                            addr: (*addr).into(),
                        },
                    )
                })
                .collect();
            let mem = Mem::new(vec![voter_set], node_map).unwrap();
            let log_id = crate::LogId::new(*crate::Vote::new_committed(1, 1).leader_id(), index);
            let stored = Stored::new(Some(log_id), mem);
            c.execute(
                "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('raft_format', ?1)",
                params![postcard::to_stdvec(&crate::RAFT_FORMAT).unwrap()],
            )
            .unwrap();
            c.execute(
                "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('membership', ?1)",
                params![postcard::to_stdvec(&stored).unwrap()],
            )
            .unwrap();
        };
        let learners = |n: &str| learners_of(&Connection::open(path(n)).unwrap()).unwrap();

        // Pre-outage metadata with voters {1,2,3}, NAT learner 4 and LAN learner 5.
        put_membership(
            &path("a"),
            10,
            &[1, 2, 3],
            &[
                (1, "10.0.0.1:7400"),
                (2, "10.0.0.2:7400"),
                (3, "10.0.0.3:7400"),
                (4, ""),
                (5, "172.22.2.5:7400"),
            ],
        );
        let want: BTreeMap<u64, String> = [(4, "".into()), (5, "172.22.2.5:7400".into())].into();
        build(&path("a"), &path("s1"), "r1").unwrap();
        assert_eq!(learners("s1"), want);

        // Rebuilding from a seed before Raft wrote any membership keeps the learners.
        build(&path("s1"), &path("s2"), "r2").unwrap();
        assert_eq!(learners("s2"), want);

        // Rebuilding from an interrupted index-0 bootstrap keeps the learners too.
        put_membership(&path("s2"), 0, &[2], &[(2, "10.0.0.2:7400")]);
        build(&path("s2"), &path("s3"), "r3").unwrap();
        assert_eq!(learners("s3"), want);

        // Once membership advances (index > 0) without learner 4 (removed), 4 is gone.
        put_membership(
            &path("s3"),
            5,
            &[1, 2, 3],
            &[
                (1, "10.0.0.1:7400"),
                (2, "10.0.0.2:7400"),
                (3, "10.0.0.3:7400"),
                (5, "172.22.2.5:7400"),
            ],
        );
        build(&path("s3"), &path("s4"), "r4").unwrap();
        assert_eq!(learners("s4"), [(5, "172.22.2.5:7400".into())].into());

        // Removing the last learner clears refound_learners altogether.
        put_membership(
            &path("s4"),
            6,
            &[1, 2, 3],
            &[
                (1, "10.0.0.1:7400"),
                (2, "10.0.0.2:7400"),
                (3, "10.0.0.3:7400"),
            ],
        );
        build(&path("s4"), &path("s5"), "r5").unwrap();
        assert!(learners("s5").is_empty());

        // An intermediate 0.10.3 re-found changes refound_id without updating
        // refound_learners: the stale row from an earlier re-found is ignored.
        {
            let c = Connection::open(path("s1")).unwrap();
            c.execute(
                "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('refound_id', ?1)",
                params![b"r-old".as_slice()],
            )
            .unwrap();
        }
        assert!(learners("s1").is_empty());
        build(&path("s1"), &path("s6"), "r6").unwrap();
        assert!(learners("s6").is_empty());

        // Format mismatch or an unreadable membership row must fail closed
        // (empty), never resurrecting a host removed since an earlier re-found.
        put_membership(
            &path("fmt_mismatch"),
            10,
            &[1, 2, 3],
            &[
                (1, "10.0.0.1:7400"),
                (2, "10.0.0.2:7400"),
                (3, "10.0.0.3:7400"),
                (4, ""),
                (5, "172.22.2.5:7400"),
            ],
        );
        build(&path("fmt_mismatch"), &path("r_carried"), "r1").unwrap();
        assert_eq!(learners("r_carried"), want);
        // Remove 4 after r1, then bump/change raft_format so membership cannot
        // be decoded in this build's format.
        put_membership(
            &path("r_carried"),
            12,
            &[1, 2, 3],
            &[
                (1, "10.0.0.1:7400"),
                (2, "10.0.0.2:7400"),
                (3, "10.0.0.3:7400"),
                (5, "172.22.2.5:7400"),
            ],
        );
        std::fs::copy(path("r_carried"), path("r_corrupt")).unwrap();
        {
            let c = Connection::open(path("r_carried")).unwrap();
            c.execute(
                "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('raft_format', ?1)",
                params![postcard::to_stdvec(&(crate::RAFT_FORMAT + 1)).unwrap()],
            )
            .unwrap();
        }
        build(&path("r_carried"), &path("s_other_fmt"), "r2").unwrap();
        assert!(learners("s_other_fmt").is_empty());
        {
            let c = Connection::open(path("r_corrupt")).unwrap();
            c.execute(
                "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('membership', ?1)",
                params![b"not valid postcard".as_slice()],
            )
            .unwrap();
        }
        build(&path("r_corrupt"), &path("s_corrupt"), "r2").unwrap();
        assert!(learners("s_corrupt").is_empty());

        // An unreadable `refound_learners` row warns and falls back to empty
        // instead of failing daemon startup or re-found.
        std::fs::copy(path("s1"), path("bad_carried")).unwrap();
        {
            let c = Connection::open(path("bad_carried")).unwrap();
            c.execute(
                "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('refound_id', ?1)",
                params![b"r1".as_slice()],
            )
            .unwrap();
            c.execute(
                "INSERT OR REPLACE INTO sm_state (k, v) VALUES ('refound_learners', ?1)",
                params![&[0xffu8][..]],
            )
            .unwrap();
            assert!(learners_of(&c).unwrap().is_empty());
            assert!(known_learners(&c).unwrap().is_empty());
        }
        build(&path("bad_carried"), &path("s_bad_carried"), "r3").unwrap();
        assert!(learners("s_bad_carried").is_empty());
    }
}
