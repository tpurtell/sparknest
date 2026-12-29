//! fsck: compare this host's object store with the metadata and settle the
//! differences (ADR-026). Used by the daemon's pre-mount recovery phase and
//! by `nest fsck`.
//!
//! The metadata is authoritative. Every resolution keeps data rather than
//! destroy it when the right answer is not certain:
//!
//! - an object no metadata refers to is deleted when the metadata is known
//!   complete (a crashed host that has caught up with a healthy quorum),
//!   and otherwise moved into `/.lost+found/<run>/<host>/<its path>` (after
//!   a re-found the metadata may have rolled back past it); its path comes
//!   from earlier metadata the host set aside, if any knows it;
//! - a copy the metadata lists but the disk lacks is retired; a file left
//!   with no copy anywhere is reported lost;
//! - a stable copy whose size (or, deep, HF blob SHA-256) is wrong is retired
//!   when another copy exists; if it was the only one its bytes go to
//!   lost+found and the file is reported lost;
//! - a file this host was writing when the previous run ended is finalized
//!   with the size found on disk (startup only).

use crate::claim::Claim;
use crate::vfs::Vfs;
use nest_meta::{Command, Reply, query};
use nest_store::ObjectKey;
use nest_types::{
    FileId, FileKind, GenState, Generation, NestError, NestResult, ReplicaState, StoreId, Timestamp,
};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Orphans {
    Delete,
    Quarantine,
    Report,
}

#[derive(Clone, Debug)]
pub struct FsckOptions {
    /// Apply resolutions (otherwise only report).
    pub repair: bool,
    pub orphans: Orphans,
    /// Verify Hugging Face blobs against their SHA-256 (ADR-072): a repo's
    /// own `blobs/<sha256>`, or a shared-store `blobs/xx/<xet>` through the
    /// repo link naming its SHA-256. Each copy is hashed once: one already
    /// verified is skipped unless `recheck`.
    pub deep: bool,
    /// With `deep`: hash copies already verified again (bit rot).
    pub recheck: bool,
    /// The recovery of a host that crashed, before it serves. Settles files
    /// this host owned when the previous run ended (while running, owned
    /// files have live writers), and leaves no unknown object undecided:
    /// see [`FsckReport::unsaved`].
    pub settle_owned: bool,
    /// Leave objects younger than this alone (a copy that is still being
    /// published looks like an orphan for a moment). Not in a recovery,
    /// where nothing is, and the clock may have been wrong.
    pub min_age: Duration,
    /// Name used for this host's lost+found directory.
    pub host: String,
    /// This run's directory under `/.lost+found` (a UTC date-time).
    pub stamp: String,
}

/// A lost+found run name: the current UTC time, `2026-09-27T03-14-09Z`.
pub fn stamp_now() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}-{:02}-{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Earlier metadata this host set aside (re-found, join), newest first.
fn previous_metadata(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut v: Vec<(std::time::SystemTime, std::path::PathBuf)> = std::fs::read_dir(root)
        .map(|rd| {
            rd.flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with("pre-"))
                .map(|e| e.path().join("meta.sqlite"))
                .filter(|p| p.exists())
                .filter_map(|p| Some((std::fs::metadata(&p).ok()?.modified().ok()?, p)))
                .collect()
        })
        .unwrap_or_default();
    v.sort_by_key(|x| std::cmp::Reverse(x.0));
    v.into_iter().map(|(_, p)| p).collect()
}

/// The path of `file` in earlier metadata, if any knows it.
fn old_path(previous: &[std::path::PathBuf], file: FileId) -> Option<String> {
    previous.iter().find_map(|p| {
        let c =
            rusqlite::Connection::open_with_flags(p, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .ok()?;
        query::path_of(&c, file)
            .ok()
            .flatten()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "issue", rename_all = "snake_case")]
pub enum Issue {
    ArchiveClaim {
        path: String,
        age_secs: u64,
        note: String,
    },
    ArchiveScanIncomplete {
        path: String,
        note: String,
    },
    /// An object no metadata refers to.
    Orphan {
        file: u64,
        generation: u64,
        size: u64,
        note: Option<String>,
    },
    /// The metadata lists a copy here that is not on disk.
    Missing {
        #[serde(default)]
        store: Option<u64>,
        file: u64,
        generation: u64,
        path: String,
        other_copies: usize,
    },
    /// A stable copy whose size differs from the metadata.
    Damaged {
        #[serde(default)]
        store: Option<u64>,
        file: u64,
        generation: u64,
        path: String,
        expected: u64,
        found: u64,
        other_copies: usize,
    },
    /// Deep check: an HF blob whose bytes do not match its name.
    Corrupt {
        file: u64,
        generation: u64,
        path: String,
        other_copies: usize,
    },
    /// A file this host was writing when the previous run ended.
    Unfinished {
        file: u64,
        generation: u64,
        path: String,
        size: u64,
        content_lost: bool,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Action {
    Reported,
    Deleted,
    Quarantined {
        to: String,
    },
    Retired,
    /// Retirement may still take effect. Check the daemon log for its outcome.
    OutcomeUnknown {
        recovery: Option<String>,
    },
    /// No copy left: the file's data is gone; any bytes kept are in `to`.
    Lost {
        to: Option<String>,
    },
    Finalized {
        size: u64,
    },
    Failed {
        error: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Finding {
    #[serde(flatten)]
    pub issue: Issue,
    #[serde(flatten)]
    pub action: Action,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FsckReport {
    pub objects: usize,
    pub findings: Vec<Finding>,
    /// Deep: copies hashed this run, and those skipped as verified before.
    #[serde(default)]
    pub hashed: usize,
    #[serde(default)]
    pub already_verified: usize,
}

impl FsckReport {
    /// Files whose data no longer exists anywhere.
    pub fn lost(&self) -> usize {
        self.findings
            .iter()
            .filter(|f| matches!(f.action, Action::Lost { .. }))
            .count()
    }

    /// Objects the metadata does not list and that are not dealt with, and
    /// why. The next reconcile of a host that trusts its store would delete
    /// them. After a recovery, any other object is listed or gone, or its
    /// finding says where it went.
    pub fn unsaved(&self) -> Vec<(ObjectKey, &str)> {
        self.findings
            .iter()
            .filter_map(|f| match (&f.issue, &f.action) {
                (
                    Issue::Orphan {
                        file, generation, ..
                    },
                    Action::Failed { error },
                ) => {
                    let key = ObjectKey::new(FileId(*file), Generation(*generation));
                    Some((key, error.as_str()))
                }
                _ => None,
            })
            .collect()
    }
}

fn io(e: std::io::Error) -> NestError {
    NestError::from_io(&e)
}

/// The SHA-256 a Hugging Face blob at `path` must have (ADR-072). A repo's
/// own `models--…/blobs/<sha256>` is named by it. A shared-store
/// `blobs/xx/<xet hash>` is named by its Xet hash, not a SHA-256: its
/// SHA-256 is the name of the repo link pointing at it (`sha_of_xet`), and
/// with no such link it has none to check.
fn hf_sha256<'a>(path: &str, sha_of_xet: &'a HashMap<String, String>) -> Option<Cow<'a, str>> {
    let mut parts = path.rsplit('/');
    let name = parts.next()?;
    if name.len() != 64 || !name.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    match (parts.next()?, parts.next()?) {
        ("blobs", repo) if repo.starts_with("models--") || repo.starts_with("datasets--") => {
            Some(Cow::Owned(name.to_ascii_lowercase()))
        }
        (shard, "blobs") if shard.len() == 2 => sha_of_xet
            .get(&name.to_ascii_lowercase())
            .map(|s| Cow::Borrowed(s.as_str())),
        _ => None,
    }
}

/// Copies this host has verified (deep), one `file.generation` per line in
/// `<state>/fsck-verified`. An object never changes once committed (a write
/// makes a new generation), so a verified copy stays verified until it is
/// retired; entries for copies gone from the store are dropped on save.
struct Verified {
    path: std::path::PathBuf,
    keys: HashSet<(u64, u64)>,
    /// First line: the data dir the list is for.
    header: String,
}

impl Verified {
    /// Kept in the state dir, for the objects in `data` (ADR-094): a list
    /// written for another data dir is not this one's and starts afresh.
    fn load(state: &std::path::Path, data: &std::path::Path) -> Verified {
        let path = state.join("fsck-verified");
        let text = std::fs::read_to_string(&path).unwrap_or_default();
        let here = format!("# data_dir {}", data.display());
        let mut lines = text.lines().peekable();
        let ok = match lines.peek() {
            Some(l) if l.starts_with("# data_dir ") => *l == here,
            _ => state == data,
        };
        if ok && lines.peek().is_some_and(|l| l.starts_with('#')) {
            lines.next();
        }
        let lines: Vec<&str> = if ok { lines.collect() } else { Vec::new() };
        let keys = lines
            .into_iter()
            .filter_map(|l| {
                let (f, g) = l.split_once('.')?;
                Some((f.parse().ok()?, g.parse().ok()?))
            })
            .collect();
        Verified {
            path,
            keys,
            header: format!("{here}\n"),
        }
    }

    fn contains(&self, k: ObjectKey) -> bool {
        self.keys.contains(&(k.file.0, k.generation.0))
    }

    fn insert(&mut self, k: ObjectKey) {
        self.keys.insert((k.file.0, k.generation.0));
    }

    fn remove(&mut self, k: ObjectKey) {
        self.keys.remove(&(k.file.0, k.generation.0));
    }

    /// Keep only copies still on disk; write atomically.
    fn save(&mut self, disk: &HashMap<ObjectKey, u64>) {
        self.keys
            .retain(|(f, g)| disk.contains_key(&ObjectKey::new(FileId(*f), Generation(*g))));
        let mut keys: Vec<_> = self.keys.iter().collect();
        keys.sort();
        let mut body = self.header.clone();
        body.extend(keys.iter().map(|(f, g)| format!("{f}.{g}\n")));
        let tmp = self.path.with_extension("tmp");
        let r = std::fs::write(&tmp, body).and_then(|()| std::fs::rename(&tmp, &self.path));
        if let Err(e) = r {
            tracing::warn!(error = %e, "fsck: could not record verified copies");
        }
    }
}

// Inspect only the root. Opening the store would create staging directories.
// Bound work and output even on a share with an unexpected directory layout.
fn archive_claims(
    root: &std::path::Path,
    name: &str,
    findings: &mut Vec<Finding>,
) -> std::io::Result<()> {
    const LIMIT: usize = 4096;
    let now = std::time::SystemTime::now();
    for (index, entry) in std::fs::read_dir(root)?.enumerate() {
        if index == LIMIT {
            return Err(std::io::Error::other(
                "archive root scan limited to 4096 entries",
            ));
        }
        let entry = entry?;
        let filename = entry.file_name();
        let filename = filename.to_string_lossy();
        if !filename.starts_with(".claim-") {
            continue;
        }
        // DirEntry::metadata does not follow symlinks. A gateway can
        // release its claim between readdir and stat.
        let meta = match entry.metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            result => result?,
        };
        if !meta.is_file() {
            continue;
        }
        let age = now.duration_since(meta.modified()?).unwrap_or_default();
        if age > Duration::from_secs(3600) {
            findings.push(Finding {
                issue: Issue::ArchiveClaim {
                    path: format!("{name}/{}", filename.escape_debug()),
                    age_secs: age.as_secs(),
                    note: "over one hour old, possibly still active. Check all gateways and pending commits".into(),
                },
                action: Action::Reported,
            });
        }
    }
    Ok(())
}

enum Quarantine<'a> {
    MoveOrphan(&'a HashMap<ObjectKey, u64>),
    CopyDamaged,
}

impl Vfs {
    /// Check (and with `repair`, settle) this host's live object store.
    pub async fn fsck(&self, opts: &FsckOptions) -> NestResult<FsckReport> {
        let d = self.data().clone();
        let store = d.store().clone();
        let me = self.me();
        let live = me.live_store();
        let (expected, owned) = self.q(|c| {
            let e: HashSet<ObjectKey> = query::store_inventory(c, live)?
                .into_iter()
                .map(|(f, g)| ObjectKey::new(f, g))
                .collect();
            Ok((e, query::owned_by(c, me)?))
        })?;
        let st = store.clone();
        let disk: HashMap<ObjectKey, u64> = tokio::task::spawn_blocking(move || st.scan())
            .await
            .map_err(|e| NestError::Io(e.to_string()))?
            .map_err(io)?
            .into_iter()
            .map(|o| (o.key, o.size))
            .collect();
        let mut report = FsckReport {
            objects: disk.len(),
            ..Default::default()
        };
        let previous = previous_metadata(d.state_dir());
        // Deep: each shared-store blob's SHA-256, from the repo links, and
        // the copies verified before.
        let sha_of_xet: HashMap<String, String> = if opts.deep {
            self.q(query::hex64_links)?
                .into_iter()
                .map(|(sha, xet)| (xet, sha))
                .collect()
        } else {
            HashMap::new()
        };
        let mut verified = opts
            .deep
            .then(|| Verified::load(d.state_dir(), store.root()));
        // A later reconcile deletes unlisted objects on *every* local disk.
        // Query the registry directly: disks() silently omits unavailable disks.
        let mut extras = Vec::new();
        if opts.settle_owned {
            for row in self
                .q(query::stores)?
                .into_iter()
                .filter(|r| r.id.is_disk() && r.id.host() == Some(me))
            {
                let id = row.id;
                let disk = d.disk(id).filter(|d| d.healthy_now()).ok_or_else(|| {
                    let path = serde_json::from_str::<crate::DiskConfig>(&row.config)
                        .map(|cfg| cfg.path).unwrap_or_else(|_| row.config.clone());
                    NestError::Io(format!(
                        "recovery cannot open disk {} at {path}. Repair or mount the disk and retry. If permanently lost, run nest disk rm {:?} --forget-copies from another host with quorum. This requires a readable copy elsewhere for each listed file and refuses a file's last copy",
                        row.name, row.name
                    ))
                })?;
                extras.push(disk);
            }
        }

        // Files this host was writing.
        let mut working = HashMap::new();
        for a in &owned {
            let key = ObjectKey::new(a.id, a.generation);
            working.insert(key, live);
            if !opts.settle_owned {
                continue;
            }
            // Search the checked stores directly. A failed stat is not
            // evidence that we may recreate the working object empty.
            let mut found = None;
            let stores = std::iter::once((live, &store))
                .chain(extras.iter().map(|disk| (disk.id, &disk.store)));
            for (id, st) in stores {
                match st.stat(key) {
                    Ok(stat) => {
                        working.insert(key, id);
                        found = Some(stat);
                        break;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => {
                        return Err(NestError::Io(format!(
                            "recovery cannot stat working object {}: {e}",
                            st.path(key).display()
                        )));
                    }
                }
            }
            // Crash between durable AcquireOwner and Prepare's rekey: recover
            // the working object from the immediately preceding generation on
            // the primary store if it is still on disk and not listed.
            let mut recovered_prev = None;
            if found.is_none() && a.generation.0 > 1 {
                let prev = ObjectKey::new(a.id, Generation(a.generation.0 - 1));
                if !expected.contains(&prev) && disk.contains_key(&prev) {
                    if opts.repair {
                        let st = store.clone();
                        let target_size = a.size;
                        let stat = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
                            st.rekey(prev, key)?;
                            let _ = st.isolate_if_shared(key)?;
                            st.open_write(key)?.set_len(target_size)?;
                            st.sync_object_and_dir(key)?;
                            st.stat(key)
                        })
                        .await
                        .map_err(|e| NestError::Io(e.to_string()))?
                        .map_err(io)?;
                        working.insert(key, live);
                        found = Some(stat);
                        recovered_prev = Some(prev);
                    } else if let Ok(stat) = store.stat(prev) {
                        found = Some(stat);
                    }
                }
            }
            if let Some(prev) = recovered_prev {
                // Already rekeyed to `key`; avoid treating `prev` as an orphan.
                working.insert(prev, live);
            }
            let size = found.map_or(0, |(size, _)| size);
            let lost = found.is_none() && a.size > 0;
            let issue = Issue::Unfinished {
                file: a.id.0,
                generation: a.generation.0,
                path: self.fsck_path(a.id),
                size,
                content_lost: lost,
            };
            let action = if !opts.repair {
                Action::Reported
            } else {
                match self.settle_owned(a, key, working[&key], found).await {
                    Ok(size) => Action::Finalized { size },
                    Err(e) => Action::Failed {
                        error: e.to_string(),
                    },
                }
            };
            report.findings.push(Finding { issue, action });
        }

        for &key in disk.keys() {
            if !expected.contains(&key) && working.get(&key) != Some(&live) {
                self.check_orphan(live, &store, (key, &disk), opts, &previous, &mut report)
                    .await;
            }
        }
        for disk in extras {
            let id = disk.id;
            let expected: HashSet<_> = self
                .q(|c| query::store_inventory(c, id))?
                .into_iter()
                .map(|(f, g)| ObjectKey::new(f, g))
                .collect();
            let st = disk.store.clone();
            let objects = tokio::task::spawn_blocking(move || st.scan())
                .await
                .map_err(|e| NestError::Io(e.to_string()))?
                .map_err(|e| {
                    NestError::Io(format!("scanning {}: {e}", disk.store.root().display()))
                })?;
            report.objects += objects.len();
            let sizes: HashMap<_, _> = objects.into_iter().map(|o| (o.key, o.size)).collect();
            for &key in sizes.keys() {
                if !expected.contains(&key) && working.get(&key) != Some(&id) {
                    self.check_orphan(id, &disk.store, (key, &sizes), opts, &previous, &mut report)
                        .await;
                }
            }
            // The deep hash cache is scoped to the primary store.
            self.check_listed(
                (id, &disk.store),
                (&expected, &sizes),
                opts,
                None,
                &sha_of_xet,
                &mut report,
            )
            .await?;
        }
        self.check_listed(
            (live, &store),
            (&expected, &disk),
            opts,
            verified.as_mut(),
            &sha_of_xet,
            &mut report,
        )
        .await?;
        if let Some(v) = verified.as_mut() {
            v.save(&disk);
        }
        // Startup recovery must not depend on remote shares.
        if !opts.settle_owned {
            let stores = self.q(query::stores)?;
            let claims = tokio::task::spawn_blocking(move || {
                let mut findings = Vec::new();
                for row in stores.into_iter().filter(|s| s.id.is_archive()) {
                    let Ok(cfg) = serde_json::from_str::<crate::ArchiveConfig>(&row.config) else {
                        continue;
                    };
                    if !cfg.gateways.contains(&me) {
                        continue;
                    }
                    let root = std::path::Path::new(&cfg.path);
                    if !nest_store::marker_ok(root, &d.store_identity(row.id, &row.name)) {
                        continue;
                    }
                    if let Err(e) = archive_claims(root, &row.name, &mut findings) {
                        findings.push(Finding {
                            issue: Issue::ArchiveScanIncomplete {
                                path: row.name,
                                note: e.to_string(),
                            },
                            action: Action::Reported,
                        });
                    }
                }
                findings
            })
            .await
            .map_err(|e| NestError::Io(e.to_string()))?;
            report.findings.extend(claims);
        }
        for f in &report.findings {
            match &f.action {
                Action::Lost { .. } => {} // Already logged by the retirement task.
                Action::Reported | Action::OutcomeUnknown { .. } => {
                    tracing::warn!(finding = ?f, "fsck")
                }
                _ => tracing::info!(finding = ?f, "fsck"),
            }
        }
        Ok(report)
    }

    async fn check_listed(
        &self,
        (id, store): (StoreId, &std::sync::Arc<nest_store::ObjectStore>),
        (expected, disk): (&HashSet<ObjectKey>, &HashMap<ObjectKey, u64>),
        opts: &FsckOptions,
        mut verified: Option<&mut Verified>,
        sha_of_xet: &HashMap<String, String>,
        report: &mut FsckReport,
    ) -> NestResult<()> {
        let others = |f: FileId, g: Generation| -> NestResult<usize> {
            self.q(|c| query::replicas(c, f)).map(|rs| {
                rs.iter()
                    .filter(|r| r.generation == g && r.state == ReplicaState::Live && r.store != id)
                    .count()
            })
        };

        // Copies the metadata lists here.
        for &key in expected {
            let Some(&found) = disk.get(&key) else {
                let other = others(key.file, key.generation)?;
                let path = self.fsck_path(key.file);
                let issue = Issue::Missing {
                    store: Some(id.0),
                    file: key.file.0,
                    generation: key.generation.0,
                    path,
                    other_copies: other,
                };
                let action = if !opts.repair {
                    Action::Reported
                } else {
                    self.retire((id, store), key, other, None, None, opts).await
                };
                report.findings.push(Finding { issue, action });
                continue;
            };
            let Some(a) = self.q(|c| query::getattr(c, key.file))? else {
                continue;
            };
            if a.kind != FileKind::Regular
                || a.generation != key.generation
                || a.gen_state != GenState::Stable
            {
                continue;
            }
            let path = self.fsck_path(key.file);
            let issue = if found != a.size {
                Some(Issue::Damaged {
                    store: Some(id.0),
                    file: key.file.0,
                    generation: key.generation.0,
                    path: path.clone(),
                    expected: a.size,
                    found,
                    other_copies: others(key.file, key.generation)?,
                })
            } else if let Some(v) = verified.as_mut()
                && let Some(want) = hf_sha256(&path, sha_of_xet)
            {
                if !opts.recheck && v.contains(key) {
                    report.already_verified += 1;
                    None
                } else {
                    report.hashed += 1;
                    match self.sha256_matches(key, &want).await {
                        Some(true) => {
                            v.insert(key);
                            None
                        }
                        Some(false) => {
                            v.remove(key);
                            Some(Issue::Corrupt {
                                file: key.file.0,
                                generation: key.generation.0,
                                path: path.clone(),
                                other_copies: others(key.file, key.generation)?,
                            })
                        }
                        // Unreadable: checked again next run.
                        None => None,
                    }
                }
            } else {
                None
            };
            let Some(issue) = issue else { continue };
            let other = match &issue {
                Issue::Damaged { other_copies, .. } | Issue::Corrupt { other_copies, .. } => {
                    *other_copies
                }
                _ => 0,
            };
            let action = if !opts.repair {
                Action::Reported
            } else {
                let hash = matches!(issue, Issue::Corrupt { .. })
                    .then(|| hf_sha256(&path, sha_of_xet))
                    .flatten();
                self.retire((id, store), key, other, Some(found), hash.as_deref(), opts)
                    .await
            };
            report.findings.push(Finding { issue, action });
        }
        Ok(())
    }

    fn fsck_path(&self, f: FileId) -> String {
        self.q(|c| query::path_of(c, f))
            .ok()
            .flatten()
            .map(|p| String::from_utf8_lossy(&p).into_owned())
            .unwrap_or_else(|| format!("<file {}>", f.0))
    }

    async fn check_orphan(
        &self,
        live: nest_types::StoreId,
        store: &std::sync::Arc<nest_store::ObjectStore>,
        (key, inventory): (ObjectKey, &HashMap<ObjectKey, u64>),
        opts: &FsckOptions,
        previous: &[std::path::PathBuf],
        report: &mut FsckReport,
    ) {
        let d = self.data();
        if d.is_delete_held(live, key) {
            return;
        }
        let now = Timestamp::now();
        let recovery = opts.settle_owned;
        // Its age does not tell whether someone is putting it in place: a
        // linked file keeps its own.
        let young = |m: Timestamp| now.0.saturating_sub(m.0) < opts.min_age.as_nanos() as i64;
        if !recovery && store.stat(key).is_ok_and(|(_, m)| young(m)) {
            return;
        }
        let claim = if recovery {
            let wait = d.meta().propose_deadline();
            let claim = d.claim(live, store, key);
            tokio::time::timeout(wait, claim).await.ok()
        } else {
            d.try_claim(live, store, key)
        };
        let free = match &claim {
            None => Err("something on this host is using it"),
            Some(c) if c.unanswered() => Err("listing it got no answer"),
            Some(c) => Ok(c),
        };
        if free.is_err() && !recovery {
            return; // It may be listed yet; a later run sees.
        }
        // Re-check under the claim in case an invalidation arrived while
        // scanning: held-for-delete objects wait for durable metadata and are
        // not orphans (#1603 R2).
        if d.is_delete_held(live, key) {
            return;
        }
        // Gone or listed by now, or unknown, or it cannot be told.
        let unknown = match (store.stat(key), d.lists(live, key)) {
            (Err(e), _) if e.kind() == std::io::ErrorKind::NotFound => return,
            (_, Ok(true)) => return,
            (Err(e), _) => Err(format!("cannot look at it: {e}")),
            (_, Err(e)) => Err(format!("cannot tell if the metadata lists it: {e}")),
            (Ok(_), Ok(false)) => free.map_err(String::from),
        };
        let note = self
            .q(|c| query::getattr(c, key.file))
            .ok()
            .flatten()
            .filter(|a| a.generation < key.generation)
            .map(|a| {
                format!(
                    "newer than the cluster's version of {} (generation {})",
                    self.fsck_path(a.id),
                    a.generation.0
                )
            });
        let size = inventory[&key];
        let issue = Issue::Orphan {
            file: key.file.0,
            generation: key.generation.0,
            size,
            note,
        };
        // A held host (ADR-090) keeps them until it is released.
        let held = self.data().held();
        let action = match (unknown, opts.repair, opts.orphans) {
            (Err(error), ..) => Action::Failed { error },
            _ if held => Action::Reported,
            (_, false, _) | (_, _, Orphans::Report) => Action::Reported,
            (_, true, Orphans::Delete) => match store.delete(key) {
                Ok(_) => Action::Deleted,
                Err(e) => Action::Failed {
                    error: e.to_string(),
                },
            },
            (Ok(claim), true, Orphans::Quarantine) => match self
                .quarantine(
                    claim,
                    old_path(previous, key.file),
                    opts,
                    Quarantine::MoveOrphan(inventory),
                )
                .await
            {
                Ok(to) => Action::Quarantined { to },
                Err(e) => Action::Failed {
                    error: e.to_string(),
                },
            },
        };

        let action = match action {
            Action::Failed { error } if recovery => Action::Failed {
                error: format!("{}: {error}", store.path(key).display()),
            },
            other => other,
        };
        report.findings.push(Finding { issue, action });
    }

    async fn retire(
        &self,
        (live, store): (StoreId, &std::sync::Arc<nest_store::ObjectStore>),
        key: ObjectKey,
        other: usize,
        damaged: Option<u64>,
        hash: Option<&str>,
        opts: &FsckOptions,
    ) -> Action {
        let d = self.data().clone();
        let path = self.fsck_path(key.file);
        let failed = |error: &str| Action::Failed {
            error: error.into(),
        };
        let Some(claim) = d.try_claim(live, store, key) else {
            return failed("copy busy; retry fsck");
        };
        // The inventory and even the digest may predate a successful restore.
        let unchanged = match (store.size(key), &damaged) {
            (Err(e), None) => e.kind() == std::io::ErrorKind::NotFound,
            (Ok(size), Some(found)) if size == *found => match hash {
                Some(want) => self.sha256_matches(key, want).await == Some(false),
                None => true,
            },
            _ => false,
        };
        if !unchanged || !d.lists(live, key).unwrap_or(false) {
            return failed("copy changed or unreadable; retry fsck");
        }

        // Dropping the JoinHandle on timeout or caller cancellation detaches
        // the task. It still owns the claim until local apply or shutdown.
        let budget = d.meta().propose_deadline();
        let vfs = self.arc();
        // An unreachable copy may return. Save the partial object but
        // keep the normal last-copy guard and do not report a definite loss.
        let salvage = other == 0
            || (damaged.is_some_and(|size| size != 0)
                && match self.raw_attr(key.file) {
                    Ok(a) if a.generation == key.generation => {
                        self.confirm_other(&a, live).await.is_err()
                    }
                    _ => return failed("generation changed; retry fsck"),
                });
        let recovery = salvage.then(|| format!("/.lost+found/{}", opts.stamp));
        let unknown = Action::OutcomeUnknown { recovery };
        let stopped = unknown.clone();
        let opts = opts.clone();
        let task = tokio::spawn(async move {
            // Invalidation queues deletion as soon as retirement applies.
            // Publish salvage first, leaving the listed source intact on error.
            let to = if salvage && damaged.is_some_and(|size| size != 0) {
                match vfs
                    .quarantine(&claim, Some(path.clone()), &opts, Quarantine::CopyDamaged)
                    .await
                {
                    Ok(to) => Some(to),
                    Err(e) => {
                        tracing::error!(?key, %path, error = %e, "fsck: salvage failed; keeping original");
                        return failed(&e.to_string());
                    }
                }
            } else {
                None
            };
            let retired = match d.retire_claimed(live, claim, other == 0).await {
                None => return stopped,
                Some(Err(e)) => {
                    tracing::warn!(?key, %path, ?to, error = %e, "fsck: retirement failed");
                    return failed(&e.to_string());
                }
                Some(Ok(claim)) => claim,
            };
            if damaged.is_some() {
                let _ = retired.dest().delete(key);
            }
            // The caller may already have timed out or disconnected.
            if other == 0 {
                tracing::error!(?key, %path, ?to, "fsck: data LOST");
                Action::Lost { to }
            } else if let Some(to) = to {
                Action::Quarantined { to }
            } else {
                tracing::info!(?key, %path, "fsck: retired copy");
                Action::Retired
            }
        });
        match tokio::time::timeout(budget, task).await {
            Ok(Ok(action)) => action,
            _ => unknown,
        }
    }

    /// Finalize a file left owned by the previous run, with the size on
    /// disk (recreating an empty working object if it vanished).
    async fn settle_owned(
        &self,
        a: &nest_types::FileAttr,
        key: ObjectKey,
        on: nest_types::StoreId,
        found: Option<(u64, Timestamp)>,
    ) -> NestResult<u64> {
        let (size, mtime) = if let Some(stat) = found {
            stat
        } else {
            self.data().store().create(key).map_err(io)?;
            (0, a.mtime)
        };
        self.propose(
            self.data()
                .finalize_on(a.id, a.epoch, a.generation, size, mtime, on),
        )
        .await?;
        self.data().working_done(key);
        Ok(size)
    }

    /// Save an object into `/.lost+found/<stamp>/<host>/<path>` (or
    /// `.../unknown/<file>.<generation>` when no metadata knows its path) as
    /// a new file; returns where it went. Without an answer to that it stays
    /// at the new place, which the metadata may come to list.
    async fn quarantine(
        &self,
        claim: &Claim,
        path: Option<String>,
        opts: &FsckOptions,
        mode: Quarantine<'_>,
    ) -> NestResult<String> {
        let key = claim.key();
        let tag = format!("{:016x}.{:x}", key.file.0, key.generation.0);
        let mut parts: Vec<Vec<u8>> = vec![
            b".lost+found".to_vec(),
            opts.stamp.clone().into_bytes(),
            opts.host.clone().into_bytes(),
        ];
        let name: Vec<u8> = match &path {
            Some(p) if !p.starts_with("/.lost+found/") => {
                let comps: Vec<&str> = p.split('/').filter(|c| !c.is_empty()).collect();
                match comps.split_last() {
                    Some((last, dirs)) => {
                        parts.extend(dirs.iter().map(|d| d.as_bytes().to_vec()));
                        last.as_bytes().to_vec()
                    }
                    None => tag.clone().into_bytes(),
                }
            }
            _ => {
                parts.push(b"unknown".to_vec());
                tag.clone().into_bytes()
            }
        };
        let refs: Vec<&[u8]> = parts.iter().map(|p| p.as_slice()).collect();
        let dir = self.ensure_dir_path(&refs).await?;
        let name = if self.q(|c| query::lookup(c, dir, &name))?.is_some() {
            [name, b".".to_vec(), tag.into_bytes()].concat()
        } else {
            name
        };
        let store = claim.dest();
        let (size, mtime) = store.stat(key).map_err(io)?;
        // After rollback even the source itself can be the next ID. Skip
        // every occupied key from this disk's scan before taking a claim.
        // The final no-replace move still protects arrivals after the scan.
        let keep_source = matches!(mode, Quarantine::CopyDamaged);
        let mut remaining = match mode {
            Quarantine::MoveOrphan(objects) => objects.len(),
            Quarantine::CopyDamaged => 0,
        };
        let to = loop {
            let first = match self.propose(Command::ReserveFileIds { count: 1 }).await? {
                Reply::FileIds(f) => f,
                other => return Err(NestError::Io(format!("unexpected {other:?}"))),
            };
            let next = ObjectKey::new(first, Generation(1));
            if let Quarantine::MoveOrphan(objects) = mode
                && objects.contains_key(&next)
            {
                // Each reservation advances the counter, so at most one
                // collision per scanned object is possible.
                remaining = remaining.checked_sub(1).ok_or_else(|| {
                    NestError::Io("lost+found ID allocation failed to advance".into())
                })?;
                continue;
            }
            break next;
        };
        let first = to.file;
        let live = self.me().live_store();
        // Metadata older than an earlier move here hands its id out again.
        let moved = self
            .data()
            .try_claim(claim.store_id(), store, to)
            .ok_or_else(|| {
                NestError::Io(format!("an object is already at the new id {}", first.0))
            })?;
        if keep_source {
            // The source remains listed until retirement. It must never share
            // a writable inode with the recovered file.
            let st = store.clone();
            tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                if st.reflink_from(&st.path(key), to).is_err() {
                    let mut src = st.open_read(key)?;
                    let mut dst = st.create(to)?;
                    if let Err(e) = std::io::copy(&mut src, &mut dst).and_then(|n| {
                        if n != size {
                            return Err(std::io::Error::other("salvage size changed"));
                        }
                        dst.sync_all()
                    }) {
                        let _ = st.delete(to);
                        return Err(e);
                    }
                }
                std::fs::File::open(st.path(to).parent().unwrap())?.sync_all()
            })
            .await
            .map_err(|e| NestError::Io(e.to_string()))?
            .map_err(io)?;
        } else {
            let st = store.clone();
            tokio::task::spawn_blocking(move || st.move_object(key, to))
                .await
                .map_err(|e| NestError::Io(e.to_string()))?
                .map_err(|e| {
                    NestError::Io(format!("moving to {}: {e}", store.path(to).display()))
                })?;
            nest_raft::step::at("object moved");
        }
        moved.asked();
        let mut batch = vec![Command::Import {
            parent: dir,
            name: name.clone(),
            file: first,
            perm: 0o600,
            size,
            mtime,
            node: self.me(),
            sealed: false,
            now: Timestamp::now(),
        }];
        // Import initially lists the primary. Move that listing in the same
        // Raft entry, exactly as for an import onto an extra disk (ADR-073).
        if claim.store_id() != live {
            batch.extend([
                Command::PublishReplica {
                    file: first,
                    generation: to.generation,
                    store: claim.store_id(),
                },
                Command::RetireReplica {
                    file: first,
                    generation: to.generation,
                    store: live,
                    allow_last: false,
                },
            ]);
        }
        let r = self.propose(Command::Batch(batch)).await?;
        let refused = match r {
            Reply::Batch(r) => {
                // Only undo the rename if creation itself was refused. A
                // successful publication may already refer to the new key.
                let mut replies = r.into_iter();
                match replies.next() {
                    Some(Err(e)) => Some(e),
                    Some(Ok(_)) => {
                        // Import created a stable generation 1 on the primary.
                        // Publish therefore matches, and leaves two listings
                        // for Retire. Nothing interleaves inside the batch.
                        for reply in replies {
                            reply?;
                        }
                        None
                    }
                    None => return Err(NestError::Io("empty import reply".into())),
                }
            }
            other => return Err(NestError::Io(format!("unexpected {other:?}"))),
        };
        if refused.is_some() {
            if keep_source {
                let _ = store.delete(to);
            } else {
                let st = store.clone();
                let _ = tokio::task::spawn_blocking(move || st.move_object(to, key)).await;
            }
        }
        moved.settled();
        if let Some(e) = refused {
            return Err(e);
        }
        if keep_source {
            self.sync_metadata().await?;
        }
        let shown: Vec<String> = parts
            .iter()
            .chain(std::iter::once(&name))
            .map(|p| String::from_utf8_lossy(p).into_owned())
            .collect();
        Ok(format!("/{}", shown.join("/")))
    }

    async fn ensure_dir_path(&self, parts: &[&[u8]]) -> NestResult<FileId> {
        let mut dir = FileId::ROOT;
        for p in parts {
            dir = match self.q(|c| query::lookup(c, dir, p))? {
                Some(id) => id,
                None => match self.mkdir(dir, p, 0o700).await {
                    Ok(a) => a.id,
                    Err(NestError::Exists) => self
                        .q(|c| query::lookup(c, dir, p))?
                        .ok_or(NestError::NotFound)?,
                    Err(e) => return Err(e),
                },
            };
        }
        Ok(dir)
    }

    /// Whether the copy's SHA-256 is `want`; `None` if it cannot be read.
    async fn sha256_matches(&self, key: ObjectKey, want: &str) -> Option<bool> {
        let store = self.data().store().clone();
        let want = want.to_ascii_lowercase();
        tokio::task::spawn_blocking(move || -> std::io::Result<bool> {
            use sha2::{Digest, Sha256};
            use std::io::Read;
            let mut f = store.open_read(key)?;
            let mut h = Sha256::new();
            let mut buf = vec![0u8; 1 << 20];
            loop {
                let n = f.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                h.update(&buf[..n]);
            }
            // Read once: keep it out of the page cache loaders rely on.
            nest_store::drop_cached(&f);
            let got: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
            Ok(got == want)
        })
        .await
        .ok()
        .and_then(|r| r.ok())
    }
}
