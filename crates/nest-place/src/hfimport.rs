//! `nest hf import`: bring a Hugging Face cache (the classic per-repo layout
//! or hf 2.0's shared blob store) into sparknest's hub, in the form
//! huggingface_hub itself would have written, without re-implementing its
//! layout rules.
//!
//! Per repo:
//! 1. **Seed blobs.** Every blob a source snapshot uses is placed at
//!    `<hub>/<repo>/blobs/<etag>` as a regular file: hard-linked when the
//!    source shares the store's filesystem, else copied into the store. The
//!    source names blobs by their etag in both layouts (hf 2.0's repo entry
//!    is a link into `blobs/xx/<xet>`, followed here).
//! 2. **Finalize with hf.** `hf download <repo> <the files that snapshot
//!    had> --revision <commit>` runs against the mount. It finds each blob
//!    where it looks first and only writes the snapshot entries; files the
//!    source never finished are downloaded. When hf cannot reach the Hub
//!    (offline, gated, deleted repos), the source's snapshot links are
//!    mirrored exactly instead. Refs are copied from the source unless the
//!    destination already has them.
//! 3. **Verify.** Every file of every source snapshot must resolve in
//!    sparknest to a settled file of the same size.
//! 4. **Move** (only when asked): verified repos leave the source. If every
//!    repo verified, the whole cache directory becomes a symlink to
//!    sparknest's hub, so tools still pointed at it keep working; otherwise
//!    each verified repo directory is replaced by such a link.
//!
//! **Into an archive** (`archive`, ADR-055): this host is a gateway of the
//! archive store and the blobs go into it, never into a host's store:
//! hard-linked when the source is on the archive's filesystem, else copied
//! (paced, as every write into an archive). hf would write blobs through
//! the mount onto this host, so snapshots are mirrored from the source.

use crate::import::{Entry, ImportProgress, import_entries};
use crate::selector;
use nest_data::Vfs;
use nest_types::{FileId, FileKind, GenState, NestError, NestResult};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HfImportOptions {
    /// A hub cache directory (holds `models--*`), an `HF_HOME` (holds
    /// `hub/`), or one repo directory.
    pub src: PathBuf,
    /// Namespace hub directory, e.g. `/hub`.
    pub hub: String,
    /// The same hub on disk through this node's mount (for hf, and for the
    /// symlinks a move leaves behind).
    pub mount_hub: Option<PathBuf>,
    /// The `hf` program; `None` mirrors snapshots without asking the Hub.
    pub hf: Option<PathBuf>,
    #[serde(default)]
    pub r#move: bool,
    /// Copy blobs that are on another filesystem (else they are errors).
    #[serde(default = "yes")]
    pub copy: bool,
    /// Spread the blobs over the cluster: each goes to the host with the
    /// most free space (for caches larger than this host's disk). Blobs
    /// are copied here in batches and handed out while the next batch
    /// copies; the cluster's existing blobs are skipped.
    #[serde(default)]
    pub spread: bool,
    /// An archive store (by name) to put the blobs in, instead of hosts.
    /// This host must be one of its gateways.
    #[serde(default)]
    pub archive: Option<String>,
}

/// A spread import copies about this much here before handing it out.
const SPREAD_BATCH: u64 = 64 << 30;

fn yes() -> bool {
    true
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RepoOutcome {
    pub repo: String,
    /// `done`, `mirrored` (offline) or `failed`.
    pub status: String,
    pub note: String,
    pub moved: bool,
}

#[derive(Clone, Debug)]
enum SnapFile {
    /// A link to `blobs/<etag>`.
    Blob(String),
    /// A plain file in the snapshot (caches made without symlinks).
    Plain(PathBuf),
}

#[derive(Clone, Debug)]
struct SrcRepo {
    dir: PathBuf,
    /// `models--org--name`
    name: String,
    repo_id: String,
    repo_type: &'static str,
    /// etag → (real file, size)
    blobs: std::collections::BTreeMap<String, (PathBuf, u64)>,
    /// commit → [(path in snapshot, file)]
    snapshots: Vec<(String, Vec<(String, SnapFile)>)>,
    refs: Vec<(String, String)>,
}

fn repo_meta(name: &str) -> Option<(String, &'static str)> {
    let (t, rest) = [
        ("model", "models--"),
        ("dataset", "datasets--"),
        ("space", "spaces--"),
    ]
    .into_iter()
    .find_map(|(t, p)| name.strip_prefix(p).map(|r| (t, r)))?;
    Some((rest.replacen("--", "/", 1), t))
}

/// `(cache, repos, single)`: `single` when `src` is one repo directory.
fn find_repos(src: &Path) -> std::io::Result<(PathBuf, Vec<PathBuf>, bool)> {
    let name = src.file_name().and_then(|n| n.to_str()).unwrap_or("");
    if repo_meta(name).is_some() {
        let cache = src.parent().unwrap_or(src).to_path_buf();
        return Ok((cache, vec![src.to_path_buf()], true));
    }
    let cache = if src.join("hub").is_dir() && !has_repos(src) {
        src.join("hub")
    } else {
        src.to_path_buf()
    };
    let mut repos: Vec<PathBuf> = std::fs::read_dir(&cache)?
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter(|e| repo_meta(&e.file_name().to_string_lossy()).is_some())
        .map(|e| e.path())
        .collect();
    repos.sort();
    Ok((cache, repos, false))
}

fn has_repos(d: &Path) -> bool {
    std::fs::read_dir(d).is_ok_and(|rd| {
        rd.flatten()
            .any(|e| repo_meta(&e.file_name().to_string_lossy()).is_some())
    })
}

fn scan_repo(dir: &Path) -> std::io::Result<SrcRepo> {
    let name = dir
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let (repo_id, repo_type) = repo_meta(&name).expect("filtered");
    let mut blobs = std::collections::BTreeMap::new();
    if let Ok(rd) = std::fs::read_dir(dir.join("blobs")) {
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            if n.starts_with('.') || n.ends_with(".incomplete") || n.ends_with(".lock") {
                continue;
            }
            // hf 2.0: a link into the shared store; follow it.
            if let Ok(real) = std::fs::canonicalize(e.path())
                && let Ok(md) = std::fs::metadata(&real)
                && md.is_file()
            {
                blobs.insert(n, (real, md.len()));
            }
        }
    }
    let mut snapshots = Vec::new();
    if let Ok(rd) = std::fs::read_dir(dir.join("snapshots")) {
        for e in rd.flatten() {
            let commit = e.file_name().to_string_lossy().into_owned();
            let mut files = Vec::new();
            let mut stack = vec![(e.path(), String::new())];
            while let Some((d, prefix)) = stack.pop() {
                let Ok(rd) = std::fs::read_dir(&d) else {
                    continue;
                };
                for f in rd.flatten() {
                    let n = f.file_name().to_string_lossy().into_owned();
                    let rel = if prefix.is_empty() {
                        n.clone()
                    } else {
                        format!("{prefix}/{n}")
                    };
                    let Ok(md) = f.path().symlink_metadata() else {
                        continue;
                    };
                    if md.is_dir() {
                        stack.push((f.path(), rel));
                    } else if md.file_type().is_symlink() {
                        let t = std::fs::read_link(f.path()).unwrap_or_default();
                        let etag = t
                            .file_name()
                            .map(|x| x.to_string_lossy().into_owned())
                            .unwrap_or_default();
                        if blobs.contains_key(&etag) {
                            files.push((rel, SnapFile::Blob(etag)));
                        }
                    } else if md.is_file() {
                        files.push((rel, SnapFile::Plain(f.path())));
                    }
                }
            }
            files.sort_by(|a, b| a.0.cmp(&b.0));
            snapshots.push((commit, files));
        }
    }
    snapshots.sort_by(|a, b| a.0.cmp(&b.0));
    let mut refs = Vec::new();
    let refs_dir = dir.join("refs");
    let mut stack = vec![(refs_dir.clone(), String::new())];
    while let Some((d, prefix)) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&d) else {
            continue;
        };
        for f in rd.flatten() {
            let n = f.file_name().to_string_lossy().into_owned();
            let rel = if prefix.is_empty() {
                n
            } else {
                format!("{prefix}/{n}")
            };
            if f.path().is_dir() {
                stack.push((f.path(), rel));
            } else if let Ok(c) = std::fs::read_to_string(f.path()) {
                refs.push((rel, c.trim().to_string()));
            }
        }
    }
    Ok(SrcRepo {
        dir: dir.to_path_buf(),
        name,
        repo_id,
        repo_type,
        blobs,
        snapshots,
        refs,
    })
}

fn sql(e: rusqlite::Error) -> NestError {
    NestError::Io(format!("metadata: {e}"))
}

/// Resolve a namespace path to a settled regular file, following links.
fn settled_size(vfs: &Vfs, path: &str) -> NestResult<Option<u64>> {
    vfs.data()
        .with_reader(|c| {
            let mut p = path.to_string();
            for _ in 0..8 {
                let Ok((id, dir)) = selector::resolve_path(c, &p) else {
                    return Ok(None);
                };
                let Some(a) = nest_meta::query::getattr(c, id)? else {
                    return Ok(None);
                };
                match a.kind {
                    FileKind::Regular => {
                        return Ok((a.gen_state == GenState::Stable).then_some(a.size));
                    }
                    FileKind::Symlink => {
                        let t = nest_meta::query::readlink(c, id)?.unwrap_or_default();
                        let t = String::from_utf8_lossy(&t).into_owned();
                        p = if t.starts_with('/') {
                            t
                        } else {
                            let base = nest_meta::query::path_of(c, dir)?
                                .map(|b| String::from_utf8_lossy(&b).into_owned())
                                .unwrap_or_default();
                            format!("{}/{t}", base.trim_end_matches('/'))
                        };
                    }
                    FileKind::Directory => return Ok(None),
                }
            }
            Ok(None)
        })
        .map_err(sql)
}

async fn mkdirs(vfs: &Vfs, path: &str) -> NestResult<FileId> {
    let mut id = FileId::ROOT;
    for comp in path.split('/').filter(|c| !c.is_empty()) {
        let existing = vfs
            .data()
            .with_reader(|c| nest_meta::query::lookup(c, id, comp.as_bytes()))
            .map_err(sql)?;
        id = match existing {
            Some(i) => i,
            None => match vfs.mkdir(id, comp.as_bytes(), 0o755).await {
                Ok(a) => a.id,
                Err(NestError::Exists) => vfs
                    .data()
                    .with_reader(|c| nest_meta::query::lookup(c, id, comp.as_bytes()))
                    .map_err(sql)?
                    .ok_or(NestError::Exists)?,
                Err(e) => return Err(e),
            },
        };
    }
    Ok(id)
}

/// The source's snapshot links, exactly (offline finalization).
async fn mirror_snapshot(
    vfs: &Vfs,
    base: &str,
    commit: &str,
    files: &[(String, SnapFile)],
) -> NestResult<()> {
    for (rel, f) in files {
        let SnapFile::Blob(etag) = f else { continue };
        let (dir_rel, name) = rel
            .rsplit_once('/')
            .map_or(("", rel.as_str()), |(d, n)| (d, n));
        let dir = format!(
            "{base}/snapshots/{commit}{}{dir_rel}",
            if dir_rel.is_empty() { "" } else { "/" }
        );
        let parent = mkdirs(vfs, &dir).await?;
        let depth = 2 + rel.matches('/').count();
        let target = format!("{}blobs/{etag}", "../".repeat(depth));
        match vfs
            .symlink(parent, name.as_bytes(), target.as_bytes())
            .await
        {
            Ok(_) | Err(NestError::Exists) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

async fn write_small(vfs: &Vfs, path: &str, body: &[u8]) -> NestResult<bool> {
    let (dir, name) = path.rsplit_once('/').unwrap_or(("", path));
    let parent = mkdirs(vfs, dir).await?;
    match vfs
        .create(
            parent,
            name.as_bytes(),
            0o644,
            // Exclusive: another host may have just written this ref (hosts
            // import the same repos at once); never take over its file.
            nest_data::vfs::oflags::WRONLY | nest_data::vfs::oflags::EXCL,
        )
        .await
    {
        Ok((_, fh, _)) => {
            let r = vfs.write(fh, 0, body.to_vec()).await;
            vfs.release(fh, None).await;
            r.map(|_| true)
        }
        Err(NestError::Exists) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Let hf finish one revision against the mount; `Err` carries why not.
async fn hf_finalize(
    hf: &Path,
    mount_hub: &Path,
    repo: &SrcRepo,
    commit: &str,
    files: &[(String, SnapFile)],
) -> Result<(), String> {
    let names: Vec<&str> = files
        .iter()
        .filter(|(_, f)| matches!(f, SnapFile::Blob(_)))
        .map(|(r, _)| r.as_str())
        .collect();
    for chunk in names.chunks(200) {
        let mut cmd = tokio::process::Command::new(hf);
        cmd.arg("download")
            .arg(&repo.repo_id)
            .args(chunk)
            .args(["--revision", commit, "--repo-type", repo.repo_type])
            .env("HF_HUB_CACHE", mount_hub)
            .env("HF_HUB_DISABLE_PROGRESS_BARS", "1")
            .env("HF_HUB_DISABLE_TELEMETRY", "1")
            .kill_on_drop(true);
        let out = output(&mut cmd)
            .await
            .map_err(|e| format!("running {}: {e}", hf.display()))?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            let last = err
                .lines()
                .rev()
                .find(|l| !l.trim().is_empty())
                .unwrap_or("failed");
            return Err(last.trim().chars().take(240).collect());
        }
    }
    Ok(())
}

pub async fn run(
    vfs: Arc<Vfs>,
    opts: HfImportOptions,
    progress: Arc<Mutex<ImportProgress>>,
    outcomes: Arc<Mutex<Vec<RepoOutcome>>>,
    spread: Option<Arc<crate::placer::Placer>>,
) -> NestResult<()> {
    let archive = match &opts.archive {
        Some(name) => Some(archive_here(&vfs, name)?),
        None => None,
    };
    if archive.is_some() && spread.is_some() {
        return Err(NestError::Invalid(
            "an import goes into an archive or is spread over hosts, not both".into(),
        ));
    }
    // A spread import's handing-out of the previous batch, running while
    // the next batch copies.
    let mut handing: Option<tokio::task::JoinHandle<NestResult<()>>> = None;
    if opts.r#move && opts.mount_hub.is_none() {
        return Err(NestError::Invalid(
            "--move leaves a link to sparknest's hub behind, so this node must have its mount"
                .into(),
        ));
    }
    let src = opts.src.clone();
    let (cache, repos, single) = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
        let (cache, dirs, single) = find_repos(&src)?;
        let repos: Vec<SrcRepo> = dirs.iter().filter_map(|d| scan_repo(d).ok()).collect();
        Ok((cache, repos, single))
    })
    .await
    .expect("blocking task")
    .map_err(|e| NestError::Invalid(format!("{}: {e}", opts.src.display())))?;
    if repos.is_empty() {
        return Err(NestError::Invalid(format!(
            "no models--*, datasets--* or spaces--* directories in {}",
            opts.src.display()
        )));
    }
    {
        let mut p = progress.lock();
        for r in &repos {
            let used = used_blobs(r);
            p.total_files += used.len() as u64 + plain_count(r);
            p.total_bytes += used.iter().map(|e| r.blobs[*e].1).sum::<u64>();
        }
    }
    let hub = opts.hub.trim_end_matches('/').to_string();
    let mut all_verified = true;
    let mut verified_dirs: Vec<(usize, PathBuf)> = Vec::new();
    // Verified repos whose blobs are on hosts: converted to the shared
    // store at the end (`share`).
    let mut shared_names = Vec::new();
    for r in &repos {
        if progress.lock().cancelled {
            all_verified = false;
            break;
        }
        let base = format!("{hub}/{}", r.name);
        let mut out = RepoOutcome {
            repo: r.repo_id.clone(),
            status: "done".into(),
            ..Default::default()
        };
        // 1. Blobs (and plain snapshot files) into place.
        let mut entries: Vec<Entry> = used_blobs(r)
            .into_iter()
            .map(|etag| Entry {
                src: r.blobs[etag].0.clone(),
                dst: format!("{base}/blobs/{etag}"),
                seal: true,
            })
            .collect();
        for (commit, files) in &r.snapshots {
            for (rel, f) in files {
                if let SnapFile::Plain(p) = f {
                    entries.push(Entry {
                        src: p.clone(),
                        dst: format!("{base}/snapshots/{commit}/{rel}"),
                        seal: true,
                    });
                }
            }
        }
        let errs_before = progress.lock().errors.len();
        // A repo that fails is reported and the import moves on.
        let placed = match &spread {
            None => {
                import_entries(&vfs, entries, false, opts.copy, archive.as_ref(), &progress).await
            }
            Some(p) => place_spread(&vfs, p, entries, opts.copy, &progress, &mut handing).await,
        };
        if let Err(e) = placed {
            out.status = "failed".into();
            out.note = format!("placing blobs: {e}");
            progress
                .lock()
                .errors
                .push(format!("{}: {}", out.repo, out.note));
            all_verified = false;
            outcomes.lock().push(out);
            continue;
        }
        if progress.lock().errors.len() > errs_before {
            out.status = "failed".into();
            out.note = "some blobs could not be placed (see errors)".into();
            all_verified = false;
            outcomes.lock().push(out);
            continue;
        }
        if progress.lock().cancelled {
            all_verified = false;
            break;
        }
        // 2. Snapshots: hf where possible, else the source's links.
        for (commit, files) in &r.snapshots {
            if progress.lock().cancelled {
                break;
            }
            let via_hf = match (&opts.hf, &opts.mount_hub, &archive) {
                (Some(hf), Some(mh), None) => hf_finalize(hf, mh, r, commit, files).await,
                _ => Err("offline".into()),
            };
            if progress.lock().cancelled {
                break;
            }
            if let Err(why) = via_hf {
                if why != "offline" {
                    tracing::info!(repo = %r.repo_id, %commit, %why, "hf could not finalize; mirroring the snapshot");
                    out.note = format!("hf: {why}; snapshot links mirrored");
                }
                out.status = "mirrored".into();
                if let Err(e) = mirror_snapshot(&vfs, &base, commit, files).await {
                    out.status = "failed".into();
                    out.note = format!("mirroring snapshot {commit}: {e}");
                }
            }
        }
        if progress.lock().cancelled {
            all_verified = false;
            break;
        }
        for (name, commit) in &r.refs {
            if progress.lock().cancelled {
                break;
            }
            if let Err(e) =
                write_small(&vfs, &format!("{base}/refs/{name}"), commit.as_bytes()).await
            {
                out.status = "failed".into();
                out.note = format!("writing refs/{name}: {e}");
            }
        }
        if progress.lock().cancelled {
            all_verified = false;
            break;
        }
        // 3. Verify every source snapshot file.
        let mut bad = Vec::new();
        for (commit, files) in &r.snapshots {
            for (rel, f) in files {
                let want = match f {
                    SnapFile::Blob(e) => r.blobs[e].1,
                    SnapFile::Plain(p) => std::fs::metadata(p).map(|m| m.len()).unwrap_or(0),
                };
                if settled_size(&vfs, &format!("{base}/snapshots/{commit}/{rel}"))
                    .ok()
                    .flatten()
                    != Some(want)
                {
                    bad.push(rel.clone());
                }
            }
        }
        if bad.is_empty() && out.status != "failed" {
            // This host has the weights; give it its own copy of the repo's
            // small files other hosts wrote (refs, trees/*.json, configs), so
            // it counts as holding the whole model. Into an archive, the
            // weights are not here and the small files stay where they are.
            if archive.is_none() {
                fill_small_files(&vfs, &base, &progress).await;
            }
            // Snapshots were mirrored, not hf's: that is the expected path.
            if archive.is_some() && out.status == "mirrored" && out.note.is_empty() {
                out.status = "done".into();
            }
            let idx = {
                let mut o = outcomes.lock();
                o.push(out);
                o.len() - 1
            };
            verified_dirs.push((idx, r.dir.clone()));
            if archive.is_none() {
                shared_names.push(r.name.clone());
            }
        } else {
            all_verified = false;
            out.status = "failed".into();
            // A step before failed (its note says why): keep that note.
            if !bad.is_empty() {
                out.note = format!(
                    "{} file(s) did not verify, e.g. {}",
                    bad.len(),
                    bad.first().cloned().unwrap_or_default()
                );
            }
            progress
                .lock()
                .errors
                .push(format!("{}: {}", out.repo, out.note));
            outcomes.lock().push(out);
        }
    }
    finish_handoff(&mut handing, &progress).await;
    // 4. Move: swap in links to sparknest's hub. Ask again right before
    // touching any source: a cancel may have arrived while waiting for the
    // last handoff above, or between repos (#1456).
    let mut swapped = SwapResult::default();
    if opts.r#move
        && !verified_dirs.is_empty()
        && !progress.lock().cancelled
        && let Some(mh) = &opts.mount_hub
    {
        let whole = all_verified && !single;
        let dirs: Vec<PathBuf> = verified_dirs.iter().map(|(_, d)| d.clone()).collect();
        let mh = mh.clone();
        let cache2 = cache.clone();
        let prog = progress.clone();
        swapped = tokio::task::spawn_blocking(move || {
            swap_in_links(&cache2, &dirs, &mh, whole, || prog.lock().cancelled)
        })
        .await
        .expect("blocking task");
        record_swap(&outcomes, &verified_dirs, &swapped, &progress);
    }
    // 5. Share: the blobs land in each repo's own blobs/ (the layout before
    // huggingface_hub 1.32); convert them to the hub's shared store, as an
    // hf ≥ 1.32 download would have left them. Renames on the mount: no
    // data moves. Needs this node's mount and hf; a repo hf cannot convert
    // keeps its blobs (`nest hf share` can retry it).
    if let Some(mh) = &opts.mount_hub
        && !shared_names.is_empty()
        && !progress.lock().cancelled
    {
        share_imported(opts.hf.as_deref(), mh, &shared_names, &outcomes, || {
            progress.lock().cancelled
        })
        .await;
    }
    if progress.lock().cancelled {
        return Err(NestError::Io(cancelled_message(&swapped, repos.len())));
    }
    Ok(())
}

/// The import's last step: `share` each repo in `names` (directory names),
/// noting on its outcome what moved into the shared store or why nothing
/// did. Never fails the import: the files are in place either way.
async fn share_imported(
    hf: Option<&Path>,
    mount_hub: &Path,
    names: &[String],
    outcomes: &Mutex<Vec<RepoOutcome>>,
    cancelled: impl Fn() -> bool,
) {
    for name in names {
        if cancelled() {
            break;
        }
        // Only repos still holding their own blobs (an hf ≥ 1.32 source,
        // or `hf download` finishing it, already shared them).
        let (mh, n) = (mount_hub.to_path_buf(), name.clone());
        let own = tokio::task::spawn_blocking(move || {
            std::fs::read_dir(mh.join(&n).join("blobs")).is_ok_and(|d| {
                d.flatten().any(|b| {
                    b.file_type().is_ok_and(|t| t.is_file())
                        && b.metadata().is_ok_and(|m| m.len() >= 1 << 20)
                })
            })
        })
        .await
        .unwrap_or(false);
        if !own {
            continue;
        }
        let note = match share(hf, mount_hub, name, false, false, |_| {}).await {
            Ok(o) if o.moved + o.linked > 0 => format!(
                "{} blob(s) into the shared store{}",
                o.moved + o.linked,
                if o.skipped.is_empty() {
                    String::new()
                } else {
                    format!(", {} kept in the repo", o.skipped.len())
                }
            ),
            Ok(o) if !o.skipped.is_empty() => format!(
                "blobs kept in the repo ({}); `nest hf share` retries",
                o.skipped[0]
            ),
            Ok(_) => continue,
            Err(e) => format!("blobs kept in the repo: {e}"),
        };
        tracing::info!(repo = %name, %note, "hf import: shared");
        if let Some((id, _)) = repo_meta(name) {
            for x in outcomes.lock().iter_mut().filter(|x| x.repo == id) {
                x.note = if x.note.is_empty() {
                    note.clone()
                } else {
                    format!("{}; {note}", x.note)
                };
            }
        }
    }
}

fn used_blobs(r: &SrcRepo) -> Vec<&String> {
    let mut v: Vec<&String> = r
        .snapshots
        .iter()
        .flat_map(|(_, f)| f.iter())
        .filter_map(|(_, f)| match f {
            SnapFile::Blob(e) => Some(e),
            _ => None,
        })
        .collect();
    v.sort();
    v.dedup();
    v
}

fn plain_count(r: &SrcRepo) -> u64 {
    r.snapshots
        .iter()
        .flat_map(|(_, f)| f.iter())
        .filter(|(_, f)| matches!(f, SnapFile::Plain(_)))
        .count() as u64
}

/// What `swap_in_links` actually changed at the source directories.
#[derive(Debug, Default)]
struct SwapResult {
    /// The whole cache directory itself was replaced by a symlink.
    whole_cache: bool,
    /// Source repo directories now replaced by symlinks (directly, or because
    /// the whole cache was replaced).
    moved: Vec<PathBuf>,
    /// Set only when creating the replacement symlink failed and renaming the
    /// original directory back from its `.sparknest-moved-*` staging name also
    /// failed.
    aside_left: Option<PathBuf>,
    /// First I/O error encountered while swapping or removing the old tree.
    error: Option<std::io::Error>,
}

/// Replace `dir` with a symlink to `target`. The old tree is renamed aside
/// first and removed only after the link is in place.
///
/// Returns `(swapped, aside_left, error)`: `swapped` is true as soon as `dir`
/// is a symlink to `target` (even if removing the renamed-aside old tree then
/// fails); `aside_left` is set only if `symlink` failed and restoring `aside`
/// back to `dir` also failed.
fn swap_one(
    dir: &Path,
    target: &Path,
    stamp: u64,
) -> (bool, Option<PathBuf>, Option<std::io::Error>) {
    let aside = dir.with_file_name(format!(
        ".{}.sparknest-moved-{stamp}",
        dir.file_name().unwrap_or_default().to_string_lossy()
    ));
    if let Err(e) = std::fs::rename(dir, &aside) {
        return (false, None, Some(e));
    }
    if let Err(e) = std::os::unix::fs::symlink(target, dir) {
        // Put it back rather than leave nothing behind.
        if let Err(restore) = std::fs::rename(&aside, dir) {
            return (
                false,
                Some(aside.clone()),
                Some(std::io::Error::new(
                    e.kind(),
                    format!(
                        "{e} (could not restore {} from {}: {restore})",
                        dir.display(),
                        aside.display()
                    ),
                )),
            );
        }
        return (false, None, Some(e));
    }
    (true, None, std::fs::remove_dir_all(&aside).err())
}

/// Replace verified sources with links into sparknest's hub: the whole
/// cache when `whole`, else each repo. Stops before swapping anything (or
/// before the next repo) once `cancelled` is true, and always reports every
/// source that was already replaced, even on cancellation or error.
fn swap_in_links(
    cache: &Path,
    repos: &[PathBuf],
    mount_hub: &Path,
    whole: bool,
    mut cancelled: impl FnMut() -> bool,
) -> SwapResult {
    if repos.is_empty() || cancelled() {
        return SwapResult::default();
    }
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    if whole {
        let (swapped, aside_left, error) = swap_one(cache, mount_hub, stamp);
        return SwapResult {
            whole_cache: swapped,
            moved: if swapped { repos.to_vec() } else { Vec::new() },
            aside_left,
            error,
        };
    }
    let mut moved = Vec::new();
    let mut aside_left = None;
    let mut error = None;
    for d in repos {
        if cancelled() {
            break;
        }
        let name = d.file_name().unwrap_or_default();
        let (swapped, left, err) = swap_one(d, &mount_hub.join(name), stamp);
        if swapped {
            moved.push(d.clone());
        }
        if let Some(p) = left {
            aside_left = Some(p);
        }
        if let Some(e) = err {
            error = Some(e);
            break;
        }
    }
    SwapResult {
        whole_cache: false,
        moved,
        aside_left,
        error,
    }
}

/// Mark every actually-swapped repo in `outcomes` and record any move error.
fn record_swap(
    outcomes: &Mutex<Vec<RepoOutcome>>,
    verified_dirs: &[(usize, PathBuf)],
    swapped: &SwapResult,
    progress: &Mutex<ImportProgress>,
) {
    if !swapped.moved.is_empty() {
        let mut o = outcomes.lock();
        for d in &swapped.moved {
            for (idx, vd) in verified_dirs {
                if vd == d
                    && let Some(x) = o.get_mut(*idx)
                {
                    x.moved = true;
                }
            }
        }
    }
    if let Some(e) = &swapped.error {
        progress.lock().errors.push(format!("moving: {e}"));
    }
}

/// Cancellation summary reflecting what really happened at the sources.
fn cancelled_message(swapped: &SwapResult, total_repos: usize) -> String {
    let mut msg = if swapped.whole_cache {
        "cancelled; repos already imported stay, source cache replaced by a link".to_string()
    } else if !swapped.moved.is_empty() {
        let names: Vec<String> = swapped
            .moved
            .iter()
            .map(|d| {
                let name = d
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned();
                repo_meta(&name).map_or(name, |(id, _)| id)
            })
            .collect();
        if swapped.moved.len() < total_repos && swapped.aside_left.is_none() {
            format!(
                "cancelled; repos already imported stay, sources replaced by links before it stopped: {} (the rest left alone)",
                names.join(", ")
            )
        } else {
            format!(
                "cancelled; repos already imported stay, sources replaced by links before it stopped: {}",
                names.join(", ")
            )
        }
    } else if let Some(aside) = &swapped.aside_left {
        format!(
            "cancelled; repos already imported stay, source moved aside at {}",
            aside.display()
        )
    } else {
        "cancelled; repos already imported stay, sources untouched".to_string()
    };
    if let Some(e) = &swapped.error {
        msg.push_str(&format!(" (moving: {e})"));
    }
    msg
}

async fn finish_handoff(
    handing: &mut Option<tokio::task::JoinHandle<NestResult<()>>>,
    progress: &Mutex<ImportProgress>,
) {
    if let Some(h) = handing.take() {
        match h.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => progress
                .lock()
                .errors
                .push(format!("handing out blobs: {e}")),
            Err(e) => progress
                .lock()
                .errors
                .push(format!("handing out blobs: {e}")),
        }
    }
}

/// Copy onto this host the files under `base` it lacks that are small
/// (repo metadata another host wrote); large ones stay where they are.
async fn fill_small_files(vfs: &Arc<Vfs>, base: &str, progress: &Mutex<ImportProgress>) {
    const SMALL: u64 = 16 << 20;
    let (me, base) = (vfs.data().id(), base.to_string());
    let lacking = vfs.data().walk(move |c| {
        let mut m = crate::selector::resolve_tree(c, &base)?;
        // On any of this host's disks counts (ADR-073).
        m.entries.retain(|e| {
            e.stable
                && e.size <= SMALL
                && !nest_meta::query::host_holds(c, e.file, e.generation, me).unwrap_or(true)
        });
        Ok(m.entries)
    });
    for e in lacking.await.unwrap_or_default() {
        if progress.lock().cancelled {
            break;
        }
        if let Err(err) = vfs.replicate_here(e.file).await {
            tracing::debug!(path = %e.path, error = %err, "could not copy a small file here");
        }
    }
}

/// Place `entries` in batches of about `SPREAD_BATCH`: each batch is copied
/// here, then handed to other hosts (`Placer::spread`) while the next one
/// copies. At most two batches are staged here at once.
async fn place_spread(
    vfs: &Arc<Vfs>,
    placer: &Arc<crate::placer::Placer>,
    entries: Vec<Entry>,
    copy: bool,
    progress: &Arc<Mutex<ImportProgress>>,
    handing: &mut Option<tokio::task::JoinHandle<NestResult<()>>>,
) -> NestResult<()> {
    let mut batch: Vec<Entry> = Vec::new();
    let mut bytes = 0u64;
    let mut rest = entries.into_iter().peekable();
    while let Some(e) = rest.next() {
        if progress.lock().cancelled {
            break;
        }
        bytes += std::fs::metadata(&e.src).map(|m| m.len()).unwrap_or(0);
        batch.push(e);
        if bytes < SPREAD_BATCH && rest.peek().is_some() {
            continue;
        }
        let this = std::mem::take(&mut batch);
        bytes = 0;
        import_entries(vfs, this.clone(), false, copy, None, progress).await?;
        if progress.lock().cancelled {
            break;
        }
        // The files this batch left on this host (new, or adopted here).
        let me = vfs.data().id().live_store();
        let files: Vec<(FileId, u64)> = vfs
            .data()
            .walk(move |c| {
                Ok(this
                    .iter()
                    .filter_map(|e| {
                        let (id, _) = crate::selector::resolve_path(c, &e.dst).ok()?;
                        let a = nest_meta::query::getattr(c, id).ok()??;
                        nest_meta::query::has_live_replica(c, id, a.generation, me)
                            .ok()?
                            .then_some((id, a.size))
                    })
                    .collect())
            })
            .await?;
        // Wait for the previous batch's hand-out before starting this one.
        finish_handoff(handing, progress).await;
        if progress.lock().cancelled {
            break;
        }
        let (p, prog) = (placer.clone(), progress.clone());
        *handing = Some(tokio::spawn(async move { p.spread(files, &prog).await }));
    }
    Ok(())
}

/// Archive store `name`, which this host must be a healthy gateway of.
pub fn archive_here(vfs: &Vfs, name: &str) -> NestResult<Arc<nest_data::Archive>> {
    let rows = vfs
        .data()
        .with_reader(nest_meta::query::stores)
        .map_err(sql)?;
    let row = rows
        .into_iter()
        .find(|r| r.name == name && nest_data::is_archive(r.id))
        .ok_or_else(|| NestError::Invalid(format!("no archive store named {name}")))?;
    let cfg: nest_data::ArchiveConfig = serde_json::from_str(&row.config)
        .map_err(|e| NestError::Io(format!("archive {name}: {e}")))?;
    if !cfg.gateways.contains(&vfs.data().id()) {
        return Err(NestError::Invalid(format!(
            "this host is not a gateway of archive {name}; run it on one of its gateways"
        )));
    }
    vfs.data().archive(row.id).ok_or_else(|| {
        NestError::Invalid(format!(
            "archive {name} is not healthy here (is {} mounted?)",
            cfg.path
        ))
    })
}

/// The `hf` program: on PATH, else where Homebrew or pip put it (the
/// daemon's system unit has a minimal PATH).
pub fn find_hf() -> Option<PathBuf> {
    let mut dirs: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|p| std::env::split_paths(&p).collect())
        .unwrap_or_default();
    dirs.push("/home/linuxbrew/.linuxbrew/bin".into());
    if let Some(home) = std::env::var_os("HOME") {
        dirs.push(PathBuf::from(home).join(".local/bin"));
    }
    dirs.into_iter().map(|d| d.join("hf")).find(|p| p.is_file())
}

/// A repo as people paste it: `org/name`, `org/name@branch`, `hf:...`, or
/// a huggingface.co link (`https://huggingface.co/org/name`,
/// `.../tree/<branch>`, `.../blob/<branch>/<file>`, `datasets/...`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepoRef {
    pub repo: String,
    /// The branch, tag or commit named, if any.
    pub revision: Option<String>,
    /// Named as a dataset (`hf-dataset:`, `datasets/` in a link).
    pub dataset: bool,
}

pub fn parse_repo_ref(s: &str) -> RepoRef {
    let mut t = s.trim();
    let mut dataset = false;
    for p in ["https://", "http://"] {
        t = t.strip_prefix(p).unwrap_or(t);
    }
    for p in ["huggingface.co/", "hf.co/", "hf:"] {
        t = t.strip_prefix(p).unwrap_or(t);
    }
    if let Some(r) = t.strip_prefix("hf-dataset:") {
        (t, dataset) = (r, true);
    }
    let t = t.split(['?', '#']).next().unwrap_or(t).trim_matches('/');
    let (t, mut revision) = match t.split_once('@') {
        Some((r, v)) => (r, Some(v.to_string())),
        None => (t, None),
    };
    let t = match t.strip_prefix("datasets/") {
        Some(r) => {
            dataset = true;
            r
        }
        None => t.strip_prefix("models/").unwrap_or(t),
    };
    let parts: Vec<&str> = t.split('/').collect();
    // org/name/tree/<branch>[/dir...], or a legacy name/tree/<branch>.
    let at = parts
        .iter()
        .position(|p| matches!(*p, "tree" | "blob" | "resolve"))
        .filter(|&i| i >= 1 && i + 1 < parts.len());
    let repo = parts[..at.unwrap_or(parts.len()).min(2)].join("/");
    if let Some(i) = at {
        // A branch with a / in it ("refs/pr/1") is only reachable as
        // repo@branch: a link cannot tell where it ends.
        revision = Some(parts[i + 1].replace("%2F", "/"));
    }
    RepoRef {
        repo,
        revision: revision.filter(|r| !r.is_empty()),
        dataset,
    }
}

/// `rm_target`, except that a target naming one revision
/// (`hf:org/m@3.0bpw`, a commit) removes only that revision: hf takes the
/// commit, which the cache's `refs/<branch>` gives for a branch. hf then
/// drops the snapshot, the refs pointing at it, and the blobs nothing else
/// uses. A branch the cache does not hold is an error, never the repo.
pub fn rm_target_in(mount_hub: &Path, t: &str) -> NestResult<String> {
    let r = parse_repo_ref(t);
    let Some(rev) = r.revision else {
        return Ok(rm_target(t));
    };
    if is_commit(&rev) {
        return Ok(rev);
    }
    let kind = if r.dataset || t.trim().starts_with("dataset/") {
        "dataset"
    } else {
        "model"
    };
    let repo = r
        .repo
        .trim_start_matches("model/")
        .trim_start_matches("dataset/");
    let dir = mount_hub.join(repo_dir(kind, repo));
    // A snapshot of that name is the revision itself (some caches name
    // snapshots by 64-hex ids no ref points at).
    if !rev.contains('/') && dir.join("snapshots").join(&rev).is_dir() {
        return Ok(rev);
    }
    let commit = std::fs::read_to_string(dir.join("refs").join(&rev)).unwrap_or_default();
    let commit = commit.trim();
    if !is_commit(commit) {
        return Err(NestError::NotFound);
    }
    Ok(commit.to_string())
}

fn is_commit(r: &str) -> bool {
    r.len() == 40 && r.bytes().all(|b| b.is_ascii_hexdigit())
}

/// A repo target for `hf cache rm`: `model/org/name`, `dataset/org/name`
/// (also accepts the selectors `hf:org/name` and `hf-dataset:org/name`,
/// `org/name`, `datasets/org/name`; a `@revision` is dropped: the repo
/// goes).
pub fn rm_target(t: &str) -> String {
    let t = t.trim();
    let t = t.split_once('@').map_or(t, |(r, _)| r);
    if let Some(rest) = t.strip_prefix("hf-dataset:") {
        return format!("dataset/{rest}");
    }
    let t = t.trim_start_matches("hf:");
    for (plural, single) in [
        ("models/", "model/"),
        ("datasets/", "dataset/"),
        ("spaces/", "space/"),
    ] {
        if let Some(rest) = t.strip_prefix(plural) {
            return format!("{single}{rest}");
        }
    }
    if ["model/", "dataset/", "space/"]
        .iter()
        .any(|p| t.starts_with(p))
    {
        t.to_string()
    } else {
        format!("model/{t}")
    }
}

/// What every hf run gets: the hub (through this node's mount) as its
/// cache and HF_HOME, and the user's token where hf found it before HF_HOME
/// moved into sparknest.
/// Start hf or the fetch driver at the default OOM score. The unit
/// protects the daemon (`OOMScoreAdjust=-500`: on a Spark, GPU memory is
/// not charged to the process holding it, so the kernel sees sparknestd as
/// the largest task) and children inherit it; a download is ordinary work
/// the kernel may stop first. Raising the score needs no privilege.
fn spawn(cmd: &mut tokio::process::Command) -> std::io::Result<tokio::process::Child> {
    let child = cmd.spawn()?;
    if let Some(pid) = child.id() {
        let _ = std::fs::write(format!("/proc/{pid}/oom_score_adj"), "0");
    }
    Ok(child)
}

/// `Command::output`, through [`spawn`].
async fn output(cmd: &mut tokio::process::Command) -> std::io::Result<std::process::Output> {
    use std::process::Stdio;
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    spawn(cmd)?.wait_with_output().await
}

fn hf_env(cmd: &mut tokio::process::Command, mount_hub: &Path) {
    if let Some(home) = mount_hub.parent() {
        cmd.env("HF_HOME", home);
    }
    cmd.env("HF_HUB_CACHE", mount_hub)
        .env("HF_HUB_DISABLE_TELEMETRY", "1")
        .env("HF_HUB_DISABLE_PROGRESS_BARS", "1");
    if std::env::var_os("HF_TOKEN_PATH").is_none()
        && let Some(home) = std::env::var_os("HOME")
    {
        let t = PathBuf::from(home).join(".cache/huggingface/token");
        if t.is_file() {
            cmd.env("HF_TOKEN_PATH", t);
        }
    }
}

/// Run hf; its last JSON line, or the error it printed.
async fn hf_json(mut cmd: tokio::process::Command, what: &str) -> NestResult<serde_json::Value> {
    let out = output(&mut cmd)
        .await
        .map_err(|e| NestError::Io(format!("running hf: {e}")))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        let msg = err
            .lines()
            .chain(stdout.lines())
            .rfind(|l| !l.trim().is_empty())
            .unwrap_or("failed");
        return Err(NestError::Invalid(format!("{what}: {}", msg.trim())));
    }
    Ok(stdout
        .lines()
        .rev()
        .find_map(|l| serde_json::from_str::<serde_json::Value>(l.trim()).ok())
        .unwrap_or(serde_json::Value::Null))
}

/// `model` or `dataset` for hf's --repo-type.
fn repo_type(kind: &str) -> &'static str {
    if kind.starts_with("dataset") {
        "dataset"
    } else {
        "model"
    }
}

/// Search the Hub (most downloaded first).
pub async fn search(hf: &Path, kind: &str, q: &str, limit: u32) -> NestResult<serde_json::Value> {
    let mut cmd = tokio::process::Command::new(hf);
    cmd.arg(if repo_type(kind) == "dataset" {
        "datasets"
    } else {
        "models"
    })
    .args([
        "ls",
        "--search",
        q,
        "--sort",
        "downloads",
        "--json",
        "--limit",
    ])
    .arg(limit.to_string())
    .env("HF_HUB_DISABLE_TELEMETRY", "1");
    hf_json(cmd, "hf search").await
}

/// "548.1M" (hf's human sizes, decimal) in bytes.
fn parse_size(s: &str) -> u64 {
    let s = s.trim();
    let (num, mult) = match s.chars().last() {
        Some('K') => (&s[..s.len() - 1], 1e3),
        Some('M') => (&s[..s.len() - 1], 1e6),
        Some('G') => (&s[..s.len() - 1], 1e9),
        Some('T') => (&s[..s.len() - 1], 1e12),
        Some('P') => (&s[..s.len() - 1], 1e15),
        _ => (s, 1.0),
    };
    (num.parse::<f64>().unwrap_or(0.0) * mult) as u64
}

/// Files and bytes a download of `repo` would fetch in all (hf's dry run).
/// A repo on the Hub against what the hub cache holds (hf's dry run).
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct DownloadSize {
    /// Files in the repo (at the revision).
    pub files: u64,
    /// Files and bytes hf would download: not in the cache anywhere in the
    /// cluster.
    pub missing_files: u64,
    pub missing_bytes: u64,
}

/// The hub directory of a repo: `models--org--name` or `datasets--org--name`.
pub fn repo_dir(kind: &str, repo: &str) -> String {
    format!(
        "{}s--{}",
        repo_type(kind),
        repo.split('@').next().unwrap_or(repo).replace('/', "--")
    )
}

/// The commit the hub cache's `refs/<branch>` names (`branch` may be nested,
/// `keep/x`), or none.
pub fn cached_ref(mount_hub: &Path, repo: &str, kind: &str, branch: &str) -> Option<String> {
    if branch
        .split('/')
        .any(|p| p.is_empty() || p == "." || p == "..")
    {
        return None;
    }
    let dir = repo_dir(kind, repo);
    let r = std::fs::read_to_string(mount_hub.join(dir).join("refs").join(branch)).ok()?;
    let r = r.trim();
    is_commit(r).then(|| r.to_string())
}

/// The revision the hub cache holds of `repo` (its `refs/main`), so that
/// finishing a download fetches the files of that snapshot, not a newer one.
pub fn cached_revision(mount_hub: &Path, repo: &str, kind: &str) -> Option<String> {
    cached_ref(mount_hub, repo, kind, "main")
}

/// What updating a branch does with the commit it named before (ADR-095).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Previous {
    /// Remove it (`hf cache rm`) once the new one is whole and the branch
    /// names it; blobs the new one shares stay.
    Replace,
    /// Keep it, named by `refs/keep/sparknest-<branch>-<sha7>`, a model row
    /// of its own.
    Keep,
}

impl std::str::FromStr for Previous {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "replace" => Ok(Previous::Replace),
            "keep" => Ok(Previous::Keep),
            _ => Err(format!("{s:?}: expected replace or keep")),
        }
    }
}

/// The ref that keeps `branch`'s previous commit `old` (relative to `refs/`).
pub fn keep_ref(branch: &str, old: &str) -> String {
    format!(
        "keep/sparknest-{}-{}",
        branch.replace('/', "-"),
        &old[..old.len().min(7)]
    )
}

/// The refs under `refs` (nested, as hf reads them) naming `commit`.
pub fn refs_naming(refs: &Path, commit: &str) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, commit: &str, out: &mut Vec<String>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(root, &p, commit, out);
            } else if std::fs::read_to_string(&p).is_ok_and(|c| c.trim() == commit)
                && let Ok(rel) = p.strip_prefix(root)
            {
                out.push(rel.to_string_lossy().into_owned());
            }
        }
    }
    let mut out = Vec::new();
    walk(refs, refs, commit, &mut out);
    out.sort();
    out
}

/// The revision a download or sizing of `repo` uses (ADR-095). A commit is
/// itself. Without `update`, a branch the hub caches is the commit its ref
/// names (finishing never jumps to a newer one, ADR-043), and no revision is
/// the cached main; anything else is resolved on the Hub. With `update`, the
/// branch (default main) is the Hub's: its newest commit.
pub fn resolve_revision(
    mount_hub: &Path,
    repo: &str,
    kind: &str,
    revision: Option<&str>,
    update: bool,
) -> Option<String> {
    match revision {
        Some(r) if is_commit(r) => Some(r.to_string()),
        Some(b) if update => Some(b.to_string()),
        None if update => Some("main".to_string()),
        Some(b) => cached_ref(mount_hub, repo, kind, b).or_else(|| Some(b.to_string())),
        None => cached_revision(mount_hub, repo, kind),
    }
}

pub async fn download_size(
    hf: &Path,
    mount_hub: &Path,
    repo: &str,
    kind: &str,
    revision: Option<&str>,
    update: bool,
) -> NestResult<DownloadSize> {
    let revision = resolve_revision(mount_hub, repo, kind, revision, update);
    // hf's dry run still writes refs/<branch> into the cache it reads, so
    // looking at a model left a repo of nothing but a ref (hf then ignores
    // it). Given a commit it writes nothing: resolve a branch on the Hub
    // first (repo_plan reads no cache).
    let commit = match revision.as_deref() {
        Some(r) if is_commit(r) => r.to_string(),
        r => repo_plan(None, mount_hub, repo, kind, r).await?.sha,
    };
    let mut cmd = tokio::process::Command::new(hf);
    cmd.args([
        "download",
        repo,
        "--repo-type",
        repo_type(kind),
        "--dry-run",
        "--json",
        "--revision",
        &commit,
    ])
    .arg("--cache-dir")
    .arg(mount_hub);
    hf_env(&mut cmd, mount_hub);
    let v = hf_json(cmd, "hf download --dry-run").await?;
    let files = v.as_array().cloned().unwrap_or_default();
    let mut s = DownloadSize {
        files: files.len() as u64,
        ..Default::default()
    };
    // A file the cache holds is listed with size "-".
    for f in &files {
        let size = f["size"].as_str().unwrap_or("0").trim();
        if size != "-" {
            s.missing_files += 1;
            s.missing_bytes += parse_size(size);
        }
    }
    Ok(s)
}

/// Run `hf download` into the hub through this node's mount (so the files
/// are written here first); `stop` is polled to cancel.
pub async fn download(
    hf: &Path,
    mount_hub: &Path,
    repo: &str,
    kind: &str,
    revision: Option<&str>,
    stop: impl Fn() -> bool,
) -> NestResult<()> {
    let revision = resolve_revision(mount_hub, repo, kind, revision, false);
    let mut cmd = tokio::process::Command::new(hf);
    cmd.args(["download", repo, "--repo-type", repo_type(kind)])
        .arg("--cache-dir")
        .arg(mount_hub)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if let Some(r) = &revision {
        cmd.args(["--revision", r]);
    }
    hf_env(&mut cmd, mount_hub);
    let mut child = spawn(&mut cmd).map_err(|e| NestError::Io(format!("running hf: {e}")))?;
    let mut stderr = child.stderr.take();
    let tail = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(e) = stderr.as_mut() {
            use tokio::io::AsyncReadExt;
            let _ = e.read_to_end(&mut buf).await;
        }
        buf
    });
    let status = loop {
        tokio::select! {
            s = child.wait() => break s.map_err(|e| NestError::Io(e.to_string()))?,
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {
                if stop() {
                    let _ = child.kill().await;
                    return Err(NestError::Io("cancelled; what finished stays".into()));
                }
            }
        }
    };
    let err = tail.await.unwrap_or_default();
    if status.success() {
        return Ok(());
    }
    let err = String::from_utf8_lossy(&err);
    let msg = err
        .lines()
        .rfind(|l| !l.trim().is_empty())
        .unwrap_or("failed");
    Err(NestError::Invalid(format!("hf download: {}", msg.trim())))
}

/// Run `hf cache rm` on sparknest's hub (through this node's mount, so the
/// files go on every host and archive), with HF_HOME pointing at it: hf
/// knows which of the hub's shared blobs other repos still use. Returns
/// hf's JSON summary.
pub async fn remove(
    hf: &Path,
    mount_hub: &Path,
    targets: &[String],
    dry_run: bool,
) -> NestResult<serde_json::Value> {
    let targets = targets
        .iter()
        .map(|t| rm_target_in(mount_hub, t))
        .collect::<NestResult<Vec<_>>>()?;
    let mut cmd = tokio::process::Command::new(hf);
    cmd.arg("cache")
        .arg("rm")
        .args(&targets)
        .arg("--cache-dir")
        .arg(mount_hub)
        .arg("--json")
        .arg(if dry_run { "--dry-run" } else { "--yes" });
    hf_env(&mut cmd, mount_hub);
    let out = output(&mut cmd)
        .await
        .map_err(|e| NestError::Io(format!("running {}: {e}", hf.display())))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let summary = stdout
        .lines()
        .rev()
        .find_map(|l| serde_json::from_str::<serde_json::Value>(l.trim()).ok());
    match (out.status.success(), summary) {
        (true, Some(v)) => Ok(v),
        (true, None) => Ok(serde_json::json!({ "output": stdout.trim() })),
        (false, _) => {
            let err = String::from_utf8_lossy(&out.stderr);
            let msg = err
                .lines()
                .chain(stdout.lines())
                .rfind(|l| !l.trim().is_empty())
                .unwrap_or("failed");
            Err(NestError::Invalid(format!("hf cache rm: {}", msg.trim())))
        }
    }
}

/// What `share` did (or, dry, would do) to one repo.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ShareOutcome {
    pub repo: String,
    /// Blobs moved into the shared store, linked to an identical one
    /// already there (this copy dropped), kept in the repo (files in git,
    /// as hf keeps them), and not converted (with why, per blob).
    pub moved: u64,
    pub linked: u64,
    pub kept: u64,
    pub skipped: Vec<String>,
    pub bytes: u64,
    pub freed: u64,
    pub warnings: Vec<String>,
}

/// Repos in `mount_hub` whose blobs are their own (the layout before
/// huggingface_hub 1.32): `models--org--name` directories with a regular
/// file of at least 1 MiB under `blobs/`.
pub fn unshared_repos(mount_hub: &Path) -> NestResult<Vec<String>> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(mount_hub).map_err(|e| NestError::Io(e.to_string()))? {
        let Ok(e) = e else { continue };
        let name = e.file_name().to_string_lossy().into_owned();
        if !(name.starts_with("models--") || name.starts_with("datasets--")) {
            continue;
        }
        let Ok(blobs) = std::fs::read_dir(e.path().join("blobs")) else {
            continue;
        };
        let own = blobs.flatten().any(|b| {
            b.file_type().is_ok_and(|t| t.is_file())
                && b.metadata().is_ok_and(|m| m.len() >= 1 << 20)
        });
        if own {
            out.push(name);
        }
    }
    out.sort();
    Ok(out)
}

/// Move `repo`'s own blobs into the hub's shared store with hf's own code
/// (its lock and `.refs` manifest), leaving relative symlinks: renames on
/// the mount, so no data moves and every copy stays where it is. `each`
/// sees every blob converted (its bytes).
pub async fn share(
    hf: Option<&Path>,
    mount_hub: &Path,
    repo: &str,
    dry_run: bool,
    verify: bool,
    mut each: impl FnMut(u64) + Send,
) -> NestResult<ShareOutcome> {
    use tokio::io::AsyncBufReadExt;
    let (py, drv) = driver(hf)?;
    let mut cmd = tokio::process::Command::new(py);
    cmd.arg(drv)
        .args(["share", repo, "--cache-dir"])
        .arg(mount_hub)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if dry_run {
        cmd.arg("--dry-run");
    }
    if verify {
        cmd.arg("--verify");
    }
    hf_env(&mut cmd, mount_hub);
    let mut child =
        spawn(&mut cmd).map_err(|e| NestError::Io(format!("running sparknest-hf-fetch: {e}")))?;
    let mut lines = tokio::io::BufReader::new(child.stdout.take().expect("piped")).lines();
    let mut o = ShareOutcome {
        repo: repo.to_string(),
        ..Default::default()
    };
    let mut done = false;
    while let Ok(Some(l)) = lines.next_line().await {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&l) else {
            continue;
        };
        if let Some(w) = v["warning"].as_str() {
            o.warnings.push(w.to_string());
        } else if v["done"].as_bool() == Some(true) {
            o.kept = v["kept"].as_u64().unwrap_or(0);
            o.freed = v["freed"].as_u64().unwrap_or(0);
            done = true;
        } else {
            let size = v["size"].as_u64().unwrap_or(0);
            match v["action"].as_str() {
                Some("move") => o.moved += 1,
                Some("link") => o.linked += 1,
                _ => {
                    o.skipped.push(format!(
                        "{}: {}",
                        v["name"].as_str().or(v["blob"].as_str()).unwrap_or("?"),
                        v["why"].as_str().unwrap_or("skipped")
                    ));
                    continue;
                }
            }
            o.bytes += size;
            each(size);
        }
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| NestError::Io(e.to_string()))?;
    if !out.status.success() || !done {
        let err = String::from_utf8_lossy(&out.stderr);
        let msg = err
            .lines()
            .rfind(|l| !l.trim().is_empty())
            .unwrap_or("failed");
        return Err(NestError::Io(format!("sharing {repo}: {}", msg.trim())));
    }
    Ok(o)
}

/// `hf cache prune` on the hub: revisions no ref points at (detached) and
/// incomplete downloads go, with any blob only they used; hf keeps what a
/// current snapshot or another repo still links. With `dry_run`, hf's own
/// report of what would go. Repos hf ignores (`repair`) are not seen.
pub async fn prune(hf: &Path, mount_hub: &Path, dry_run: bool) -> NestResult<serde_json::Value> {
    let mut cmd = tokio::process::Command::new(hf);
    cmd.args(["cache", "prune", "--cache-dir"])
        .arg(mount_hub)
        .arg("--json")
        .arg(if dry_run { "--dry-run" } else { "--yes" });
    hf_env(&mut cmd, mount_hub);
    let out = output(&mut cmd)
        .await
        .map_err(|e| NestError::Io(format!("running {}: {e}", hf.display())))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        let msg = err
            .lines()
            .chain(stdout.lines())
            .rfind(|l| !l.trim().is_empty())
            .unwrap_or("failed");
        return Err(NestError::Invalid(format!(
            "hf cache prune: {}",
            msg.trim()
        )));
    }
    Ok(stdout
        .lines()
        .rev()
        .find_map(|l| serde_json::from_str::<serde_json::Value>(l.trim()).ok())
        .unwrap_or_else(|| serde_json::json!({ "output": stdout.trim() })))
}

/// One change `repair` makes (or would make) to a repo hf ignores.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairStep {
    /// `models--org--name`.
    pub repo: String,
    /// "point" (a ref to the repo's only snapshot), "drop-ref" (a ref to a
    /// commit not held, beside a good one), "remove-repo" (no snapshot at
    /// all: only refs) or "report" (left alone: someone must decide).
    pub action: String,
    /// The ref changed or dropped, if any.
    #[serde(default)]
    pub r#ref: String,
    /// The commit it named, and the one it names after.
    #[serde(default)]
    pub from: String,
    #[serde(default)]
    pub to: String,
    pub why: String,
}

/// Repos hf ignores because a ref names a commit the hub has no snapshot
/// of, or the repo has no snapshots, and how to make each true again from
/// what the hub holds: never from the Hub (its main may have moved on
/// since the download). A ref to the repo's only snapshot when every ref
/// is stale; a stale ref dropped beside a good one; a repo of nothing but
/// refs removed; several snapshots and no good ref only reported. Model
/// files are never touched. With `apply`, makes the changes.
pub fn repair(mount_hub: &Path, apply: bool) -> NestResult<Vec<RepairStep>> {
    let mut out = Vec::new();
    let mut dirs: Vec<_> = std::fs::read_dir(mount_hub)
        .map_err(|e| NestError::Io(e.to_string()))?
        .flatten()
        .filter(|e| {
            let n = e.file_name();
            let n = n.to_string_lossy();
            (n.starts_with("models--") || n.starts_with("datasets--"))
                && e.file_type().is_ok_and(|t| t.is_dir())
        })
        .collect();
    dirs.sort_by_key(|e| e.file_name());
    let io = |e: std::io::Error| NestError::Io(e.to_string());
    for d in dirs {
        let repo = d.file_name().to_string_lossy().into_owned();
        let dir = d.path();
        let snaps: Vec<String> = std::fs::read_dir(dir.join("snapshots"))
            .map(|r| {
                r.flatten()
                    .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        let mut refs: Vec<(String, String)> = Vec::new();
        refs_under(&dir.join("refs"), "", &mut refs);
        refs.sort();
        let stale: Vec<&(String, String)> =
            refs.iter().filter(|(_, c)| !snaps.contains(c)).collect();
        let step = |action: &str, r: &str, from: &str, to: &str, why: String| RepairStep {
            repo: repo.clone(),
            action: action.into(),
            r#ref: r.into(),
            from: from.into(),
            to: to.into(),
            why,
        };
        // Only refs and nothing else: what a look at a model (hf's dry run)
        // or a download that fetched nothing left behind.
        if snaps.is_empty() {
            let only_refs = std::fs::read_dir(&dir).map_err(io)?.flatten().all(|e| {
                matches!(
                    e.file_name().to_str(),
                    Some("refs" | "snapshots" | ".locks")
                )
            });
            let blobs_empty = std::fs::read_dir(dir.join("blobs"))
                .map(|mut r| r.next().is_none())
                .unwrap_or(true);
            if !refs.is_empty() && only_refs && blobs_empty {
                out.push(step(
                    "remove-repo",
                    "",
                    "",
                    "",
                    "no snapshot: only refs, nothing downloaded".into(),
                ));
                if apply {
                    std::fs::remove_dir_all(&dir).map_err(io)?;
                }
            } else if !refs.is_empty() || !only_refs {
                out.push(step(
                    "report",
                    "",
                    "",
                    "",
                    "no snapshot, but more than refs: look at it".into(),
                ));
            }
            continue;
        }
        if stale.is_empty() {
            continue;
        }
        let good = refs.len() - stale.len();
        for (r, c) in stale {
            if good > 0 {
                out.push(step(
                    "drop-ref",
                    r,
                    c,
                    "",
                    format!("names {} which is not here; another ref is good", short(c)),
                ));
                if apply {
                    std::fs::remove_file(dir.join("refs").join(r)).map_err(io)?;
                }
            } else if snaps.len() == 1 {
                let to = &snaps[0];
                out.push(step(
                    "point",
                    r,
                    c,
                    to,
                    format!(
                        "names {} which is not here; the only snapshot is {}",
                        short(c),
                        short(to)
                    ),
                ));
                if apply {
                    let path = dir.join("refs").join(r);
                    let tmp = path.with_extension("repair.tmp");
                    std::fs::write(&tmp, to).map_err(io)?;
                    std::fs::rename(&tmp, &path).map_err(io)?;
                }
            } else {
                out.push(step(
                    "report",
                    r,
                    c,
                    "",
                    format!(
                        "names {} which is not here; {} snapshots to choose from",
                        short(c),
                        snaps.len()
                    ),
                ));
            }
        }
    }
    Ok(out)
}

/// Every ref under `refs/` (branch names may hold slashes): (name, commit).
fn refs_under(dir: &Path, prefix: &str, out: &mut Vec<(String, String)>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let name = format!("{prefix}{}", e.file_name().to_string_lossy());
        match e.file_type() {
            Ok(t) if t.is_dir() => refs_under(&e.path(), &format!("{name}/"), out),
            Ok(t) if t.is_file() => {
                if let Ok(c) = std::fs::read_to_string(e.path()) {
                    out.push((name, c.trim().to_string()));
                }
            }
            _ => {}
        }
    }
}

fn short(c: &str) -> &str {
    &c[..c.len().min(12)]
}

#[cfg(test)]
mod repair_tests {
    use super::*;

    fn repo(hub: &Path, name: &str, refs: &[(&str, &str)], snaps: &[&str]) -> PathBuf {
        let d = hub.join(name);
        std::fs::create_dir_all(d.join("refs")).unwrap();
        for (r, c) in refs {
            std::fs::write(d.join("refs").join(r), c).unwrap();
        }
        for s in snaps {
            std::fs::create_dir_all(d.join("snapshots").join(s)).unwrap();
            std::fs::write(d.join("snapshots").join(s).join("config.json"), "{}").unwrap();
            std::fs::create_dir_all(d.join("blobs")).unwrap();
        }
        d
    }

    #[test]
    fn stale_refs_are_made_true_from_what_the_hub_holds() {
        let t = tempfile::tempdir().unwrap();
        let hub = t.path();
        let (a, b, c) = ("a".repeat(40), "b".repeat(40), "c".repeat(40));
        // Finish rewrote main to the Hub's newer commit.
        let one = repo(hub, "models--o--one", &[("main", &b)], &[&a]);
        // A later download's main beside a good branch.
        let two = repo(hub, "models--o--two", &[("2bpw", &a), ("main", &b)], &[&a]);
        // A look at a model: only a ref.
        let three = repo(hub, "models--o--three", &[("main", &a)], &[]);
        // Several snapshots and none is main's: someone decides.
        let four = repo(hub, "models--o--four", &[("main", &c)], &[&a, &b]);
        // Healthy.
        repo(hub, "models--o--five", &[("main", &a)], &[&a]);
        let plan = repair(hub, false).unwrap();
        let got: Vec<(&str, &str, &str)> = plan
            .iter()
            .map(|s| (s.repo.as_str(), s.action.as_str(), s.r#ref.as_str()))
            .collect();
        assert_eq!(
            got,
            [
                ("models--o--four", "report", "main"),
                ("models--o--one", "point", "main"),
                ("models--o--three", "remove-repo", ""),
                ("models--o--two", "drop-ref", "main"),
            ]
        );
        // A dry run changes nothing.
        assert_eq!(std::fs::read_to_string(one.join("refs/main")).unwrap(), b);
        assert!(three.exists());

        repair(hub, true).unwrap();
        assert_eq!(std::fs::read_to_string(one.join("refs/main")).unwrap(), a);
        assert!(one.join("snapshots").join(&a).join("config.json").exists());
        assert!(!two.join("refs/main").exists());
        assert_eq!(std::fs::read_to_string(two.join("refs/2bpw")).unwrap(), a);
        assert!(!three.exists());
        assert_eq!(std::fs::read_to_string(four.join("refs/main")).unwrap(), c);
        // Nothing left to do but the report.
        let again = repair(hub, false).unwrap();
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].action, "report");
    }

    /// With hf and the Hub reachable: sizing a model by its branch (what
    /// the Download dialog does on every pick) leaves the hub as it was.
    /// hf's own dry run writes refs/<branch>, which left repos of nothing
    /// but a ref that hf then ignores.
    #[tokio::test]
    async fn sizing_a_model_writes_nothing_into_the_hub() {
        let Some(hf) = find_hf() else { return };
        if fetch_driver().is_none() && std::env::var_os("SPARKNEST_HF_FETCH").is_none() {
            return;
        }
        let t = tempfile::tempdir().unwrap();
        let r = download_size(
            &hf,
            t.path(),
            "hf-internal-testing/tiny-random-gpt2",
            "model",
            Some("main"),
            false,
        )
        .await;
        let Ok(s) = r else { return }; // offline
        assert!(s.files > 0 && s.missing_files == s.files, "{s:?}");
        let left: Vec<_> = std::fs::read_dir(t.path())
            .unwrap()
            .flatten()
            .map(|e| e.file_name())
            .filter(|n| n.to_string_lossy().starts_with("models--"))
            .collect();
        assert!(left.is_empty(), "sizing left {left:?} in the hub");
    }

    #[test]
    fn a_repo_without_snapshots_but_with_files_is_only_reported() {
        let t = tempfile::tempdir().unwrap();
        let d = repo(t.path(), "models--o--m", &[("main", &"a".repeat(40))], &[]);
        std::fs::create_dir_all(d.join("blobs")).unwrap();
        std::fs::write(d.join("blobs/x"), "data").unwrap();
        let plan = repair(t.path(), true).unwrap();
        assert_eq!(plan.len(), 1);
        assert_eq!(plan[0].action, "report");
        assert!(d.join("blobs/x").exists());
    }
}

#[cfg(test)]
mod rm_tests {
    /// With hf installed: a repo's own Xet blob moves into the shared store
    /// (a relative symlink left, the .refs manifest naming it), a file kept
    /// in git stays, and an identical blob in a second repo is linked to the
    /// store entry and its copy dropped.
    #[tokio::test]
    async fn share_moves_xet_blobs_into_the_store() {
        let Some(hf) = super::find_hf() else { return };
        if super::fetch_driver().is_none() && std::env::var_os("SPARKNEST_HF_FETCH").is_none() {
            // SAFETY: tests in this module set it once, before any thread
            // reads it.
            unsafe {
                std::env::set_var(
                    "SPARKNEST_HF_FETCH",
                    concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/../../tools/hf-fetch/sparknest-hf-fetch"
                    ),
                )
            };
        }
        let hub = std::env::temp_dir().join(format!("nest-hf-share-{}/hub", std::process::id()));
        let xet = "ab".repeat(32);
        let weights = vec![7u8; 2 << 20];
        // Its sha256, the blob's name (an LFS file's etag).
        let sha = "c406296b30d433e27c08e2989ad557c7e9ae7825d1bea14c42aa4ef53c9e8a9d";
        for (n, repo) in ["models--org--a", "models--org--b"].iter().enumerate() {
            let r = hub.join(repo);
            std::fs::create_dir_all(r.join("blobs")).unwrap();
            std::fs::create_dir_all(r.join("snapshots/c0ffee")).unwrap();
            std::fs::create_dir_all(r.join("trees")).unwrap();
            std::fs::write(r.join("blobs").join(sha), &weights).unwrap();
            std::fs::write(r.join("blobs/g1"), b"{}").unwrap();
            std::os::unix::fs::symlink(
                format!("../../blobs/{sha}"),
                r.join("snapshots/c0ffee/model.bin"),
            )
            .unwrap();
            let tree = serde_json::json!({"format_version": 1, "files": {
                "model.bin": {"size": weights.len(), "blob_id": "x", "lfs_sha256": sha, "xet_hash": xet},
                "config.json": {"size": 2, "blob_id": "g1"},
            }});
            std::fs::write(r.join(format!("trees/c0ffee{n}.json")), tree.to_string()).unwrap();
        }
        assert_eq!(
            super::unshared_repos(&hub).unwrap(),
            ["models--org--a", "models--org--b"]
        );
        let dry = super::share(Some(&hf), &hub, "models--org--a", true, false, |_| {})
            .await
            .unwrap();
        assert_eq!((dry.moved, dry.kept), (1, 1), "{dry:?}");
        assert!(
            !hub.join("models--org--a/blobs").join(sha).is_symlink(),
            "dry run changes nothing"
        );

        let a = super::share(Some(&hf), &hub, "models--org--a", false, true, |_| {})
            .await
            .unwrap();
        assert_eq!((a.moved, a.linked, a.kept), (1, 0, 1), "{a:?}");
        let store = hub.join("blobs").join(&xet[..2]).join(&xet);
        assert_eq!(std::fs::read(&store).unwrap(), weights);
        let link = hub.join("models--org--a/blobs").join(sha);
        assert_eq!(
            std::fs::read_link(&link).unwrap(),
            std::path::Path::new("../../blobs")
                .join(&xet[..2])
                .join(&xet)
        );
        assert!(
            !hub.join("models--org--a/blobs/g1").is_symlink(),
            "git files stay"
        );
        let refs = std::fs::read_to_string(store.with_file_name(format!("{xet}.refs"))).unwrap();
        assert!(
            refs.contains(&format!("models--org--a/blobs/{sha}")),
            "{refs}"
        );
        assert_eq!(
            std::fs::read(hub.join("models--org--a/snapshots/c0ffee/model.bin")).unwrap(),
            weights
        );

        let b = super::share(Some(&hf), &hub, "models--org--b", false, false, |_| {})
            .await
            .unwrap();
        assert_eq!(
            (b.moved, b.linked, b.freed),
            (0, 1, weights.len() as u64),
            "{b:?}"
        );
        assert!(hub.join("models--org--b/blobs").join(sha).is_symlink());
        assert!(super::unshared_repos(&hub).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(hub.parent().unwrap());
    }

    /// With hf installed: an import's last step shares each repo still
    /// holding its own blobs and says so on its outcome; a repo already
    /// shared (or holding only small files) is left without a note.
    #[tokio::test]
    async fn an_import_ends_by_sharing_its_repos() {
        let Some(_) = super::find_hf() else { return };
        let drv = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tools/hf-fetch/sparknest-hf-fetch"
        );
        if super::fetch_driver().is_none() && std::env::var_os("SPARKNEST_HF_FETCH").is_none() {
            // SAFETY: as in share_moves_xet_blobs_into_the_store.
            unsafe { std::env::set_var("SPARKNEST_HF_FETCH", drv) };
        }
        let t = tempfile::tempdir().unwrap();
        let hub = t.path().join("hub");
        let xet = "cd".repeat(32);
        let weights = vec![9u8; 2 << 20];
        let sha = "1a4d7e1a1ffa2b4d8f8d1d0b3c5a6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f";
        let r = hub.join("models--org--big");
        std::fs::create_dir_all(r.join("blobs")).unwrap();
        std::fs::create_dir_all(r.join("snapshots/c0ffee")).unwrap();
        std::fs::create_dir_all(r.join("trees")).unwrap();
        std::fs::write(r.join("blobs").join(sha), &weights).unwrap();
        std::os::unix::fs::symlink(
            format!("../../blobs/{sha}"),
            r.join("snapshots/c0ffee/model.bin"),
        )
        .unwrap();
        let tree = serde_json::json!({"format_version": 1, "files": {
            "model.bin": {"size": weights.len(), "blob_id": "x", "lfs_sha256": sha, "xet_hash": xet},
        }});
        std::fs::write(r.join("trees/c0ffee.json"), tree.to_string()).unwrap();
        let small = hub.join("models--org--small");
        std::fs::create_dir_all(small.join("blobs")).unwrap();
        std::fs::write(small.join("blobs/g1"), b"{}").unwrap();

        let outcomes = parking_lot::Mutex::new(
            ["org/big", "org/small"]
                .map(|r| super::RepoOutcome {
                    repo: r.into(),
                    status: "mirrored".into(),
                    ..Default::default()
                })
                .to_vec(),
        );
        let names = ["models--org--big".to_string(), "models--org--small".into()];
        super::share_imported(None, &hub, &names, &outcomes, || false).await;
        let o = outcomes.lock();
        assert_eq!(o[0].note, "1 blob(s) into the shared store", "{o:?}");
        assert!(o[1].note.is_empty(), "{o:?}");
        assert!(r.join("blobs").join(sha).is_symlink());
        assert_eq!(
            std::fs::read(hub.join("blobs").join(&xet[..2]).join(&xet)).unwrap(),
            weights
        );
        assert!(super::unshared_repos(&hub).unwrap().is_empty());
    }

    /// With hf installed: a dry run reports, a delete removes the repo.
    #[tokio::test]
    async fn hf_removes_a_repo_from_a_hub() {
        let Some(hf) = super::find_hf() else { return };
        let hub = std::env::temp_dir().join(format!("nest-hf-rm-{}/hub", std::process::id()));
        let r = hub.join("models--org--tiny");
        std::fs::create_dir_all(r.join("blobs")).unwrap();
        std::fs::create_dir_all(r.join("snapshots/abc")).unwrap();
        std::fs::create_dir_all(r.join("refs")).unwrap();
        std::fs::write(r.join("blobs/e1"), b"weights").unwrap();
        std::os::unix::fs::symlink("../../blobs/e1", r.join("snapshots/abc/model.bin")).unwrap();
        std::fs::write(r.join("refs/main"), b"abc").unwrap();
        let t = vec!["hf:org/tiny".to_string()];
        let d = super::remove(&hf, &hub, &t, true).await.unwrap();
        assert_eq!(d["repos"], 1, "{d}");
        assert!(r.exists());
        let v = super::remove(&hf, &hub, &t, false).await.unwrap();
        assert_eq!(v["repos_deleted"], 1, "{v}");
        assert!(!r.exists());
        let _ = std::fs::remove_dir_all(hub.parent().unwrap());
    }

    /// With hf installed: removing `repo@branch` removes that branch's
    /// snapshot and ref only; the other branch and its files stay.
    #[tokio::test]
    async fn hf_removes_one_branch() {
        let Some(hf) = super::find_hf() else { return };
        let hub = std::env::temp_dir().join(format!("nest-hf-rmb-{}/hub", std::process::id()));
        let r = hub.join("models--org--quants");
        let (a, b) = ("a".repeat(40), "b".repeat(40));
        for (sha, blob, body) in [(&a, "e1", "small"), (&b, "e2", "bigger")] {
            std::fs::create_dir_all(r.join("blobs")).unwrap();
            std::fs::create_dir_all(r.join(format!("snapshots/{sha}"))).unwrap();
            std::fs::write(r.join("blobs").join(blob), body).unwrap();
            std::os::unix::fs::symlink(
                format!("../../blobs/{blob}"),
                r.join(format!("snapshots/{sha}/model.safetensors")),
            )
            .unwrap();
        }
        std::fs::create_dir_all(r.join("refs")).unwrap();
        std::fs::write(r.join("refs/2bpw"), &a).unwrap();
        std::fs::write(r.join("refs/6bpw"), &b).unwrap();
        // A snapshot no ref names is removed by its directory name.
        let odd = "c".repeat(64);
        std::fs::create_dir_all(r.join(format!("snapshots/{odd}"))).unwrap();
        assert_eq!(
            super::rm_target_in(&hub, &format!("hf:org/quants@{odd}")).unwrap(),
            odd
        );
        std::fs::remove_dir(r.join(format!("snapshots/{odd}"))).unwrap();
        // A branch the cache does not have is refused, not the repo.
        let gone = vec!["hf:org/quants@4bpw".to_string()];
        assert!(super::remove(&hf, &hub, &gone, true).await.is_err());
        let t = vec!["hf:org/quants@2bpw".to_string()];
        let d = super::remove(&hf, &hub, &t, true).await.unwrap();
        assert_eq!(
            (d["repos"].as_u64(), d["revisions"].as_u64()),
            (Some(0), Some(1)),
            "{d}"
        );
        let v = super::remove(&hf, &hub, &t, false).await.unwrap();
        assert_eq!(v["revisions_deleted"], 1, "{v}");
        assert!(!r.join(format!("snapshots/{a}")).exists());
        assert!(!r.join("refs/2bpw").exists());
        assert!(!r.join("blobs/e1").exists());
        assert!(r.join(format!("snapshots/{b}/model.safetensors")).exists());
        assert!(r.join("refs/6bpw").exists());
        let _ = std::fs::remove_dir_all(hub.parent().unwrap());
    }

    /// ADR-095: a cached branch is finished at its cached commit unless
    /// updating; an update takes the branch (default main) from the Hub.
    #[test]
    fn a_cached_branch_resolves_to_its_commit_unless_updating() {
        use super::{Previous, keep_ref, refs_naming, resolve_revision};
        let t = tempfile::tempdir().unwrap();
        let (old, other) = ("a".repeat(40), "b".repeat(40));
        let refs = t.path().join("models--org--m/refs");
        std::fs::create_dir_all(refs.join("keep")).unwrap();
        std::fs::write(refs.join("main"), &old).unwrap();
        std::fs::write(refs.join("2.0bpw"), format!("{other}\n")).unwrap();
        std::fs::write(refs.join("keep/x"), &old).unwrap();
        let r = |rev: Option<&str>, up| resolve_revision(t.path(), "org/m", "model", rev, up);
        assert_eq!(r(None, false), Some(old.clone()));
        assert_eq!(r(Some("main"), false), Some(old.clone()));
        assert_eq!(r(Some("2.0bpw"), false), Some(other.clone()));
        assert_eq!(r(Some("keep/x"), false), Some(old.clone()));
        assert_eq!(r(Some("4.0bpw"), false), Some("4.0bpw".into()));
        assert_eq!(r(Some(&other), false), Some(other.clone()));
        assert_eq!(r(None, true), Some("main".into()));
        assert_eq!(r(Some("2.0bpw"), true), Some("2.0bpw".into()));
        assert_eq!(r(Some(&other), true), Some(other.clone()));
        assert_eq!(
            r(Some("../x"), false),
            Some("../x".into()),
            "never read outside refs/"
        );
        // A repo the hub lacks: the Hub's main.
        let none = resolve_revision(t.path(), "org/new", "model", None, false);
        assert_eq!(none, None);
        // Every ref naming a commit, nested ones too.
        assert_eq!(refs_naming(&refs, &old), vec!["keep/x", "main"]);
        assert_eq!(refs_naming(&refs, &other), vec!["2.0bpw"]);
        assert_eq!(keep_ref("main", &old), "keep/sparknest-main-aaaaaaa");
        assert_eq!(keep_ref("a/b", &old), "keep/sparknest-a-b-aaaaaaa");
        assert_eq!("keep".parse::<Previous>(), Ok(Previous::Keep));
        assert!("drop".parse::<Previous>().is_err());
        assert_eq!(
            serde_json::from_str::<Previous>("\"replace\"").unwrap(),
            Previous::Replace
        );
    }

    #[test]
    fn hf_sizes_parse() {
        assert_eq!(super::parse_size("548.1M"), 548_100_000);
        assert_eq!(super::parse_size("445.0"), 445);
        assert_eq!(super::parse_size("8.1K"), 8_100);
        assert_eq!(super::parse_size("1.5T"), 1_500_000_000_000);
    }

    #[test]
    fn targets_are_what_hf_expects() {
        use super::rm_target;
        assert_eq!(rm_target("hf:Qwen/Qwen3-8B"), "model/Qwen/Qwen3-8B");
        assert_eq!(rm_target("Qwen/Qwen3-8B"), "model/Qwen/Qwen3-8B");
        assert_eq!(rm_target("gpt2"), "model/gpt2");
        assert_eq!(rm_target("datasets/cais/mmlu"), "dataset/cais/mmlu");
        assert_eq!(rm_target("dataset/cais/mmlu"), "dataset/cais/mmlu");
        assert_eq!(rm_target("hf-dataset:cais/mmlu"), "dataset/cais/mmlu");
        assert_eq!(rm_target("hf:org/m@main"), "model/org/m");
    }

    #[test]
    fn repo_refs_parse_from_ids_and_links() {
        use super::{RepoRef, parse_repo_ref as p};
        let r = |repo: &str, v: Option<&str>, dataset: bool| RepoRef {
            repo: repo.into(),
            revision: v.map(str::to_string),
            dataset,
        };
        let q = "turboderp/Qwen3-0.6B-exl3";
        assert_eq!(p(q), r(q, None, false));
        assert_eq!(p("hf:org/m@3.0bpw"), r("org/m", Some("3.0bpw"), false));
        assert_eq!(
            p("https://huggingface.co/turboderp/Qwen3-0.6B-exl3/tree/2.75bpw_H5"),
            r(q, Some("2.75bpw_H5"), false)
        );
        assert_eq!(
            p("https://huggingface.co/turboderp/Qwen3-0.6B-exl3/tree/3.0bpw/sub/dir?x=1"),
            r(q, Some("3.0bpw"), false)
        );
        assert_eq!(
            p("huggingface.co/org/m/blob/main/config.json"),
            r("org/m", Some("main"), false)
        );
        assert_eq!(p("https://huggingface.co/org/m/"), r("org/m", None, false));
        assert_eq!(
            p("https://huggingface.co/datasets/cais/mmlu/tree/v2"),
            r("cais/mmlu", Some("v2"), true)
        );
        assert_eq!(
            p("hf-dataset:cais/mmlu@v2"),
            r("cais/mmlu", Some("v2"), true)
        );
        assert_eq!(p("gpt2"), r("gpt2", None, false));
        assert_eq!(
            p("https://huggingface.co/gpt2/tree/main"),
            r("gpt2", Some("main"), false)
        );
        assert_eq!(p("org/m@"), r("org/m", None, false));
        // A repo whose name is "tree" is still a repo.
        assert_eq!(p("org/tree"), r("org/tree", None, false));
    }
}

// ------------------------------------------------------------ fetch driver
//
// Downloads go through `sparknest-hf-fetch` (tools/hf-fetch), a small
// Python program run with the interpreter of the `hf` command, so it uses
// the same huggingface_hub and hf_xet. It plans a repo (its files and sizes
// at one commit) and fetches a list of files one after another, reporting
// bytes as they arrive. The host that runs it writes the files through its
// mount, so that is where their first copy lands.

/// The Python interpreter of the `hf` command (from its `#!` line).
pub fn hf_python(hf: &Path) -> Option<PathBuf> {
    let head = std::fs::read(hf).ok()?;
    let line = head.split(|b| *b == b'\n').next()?;
    let line = std::str::from_utf8(line).ok()?.strip_prefix("#!")?.trim();
    // `#!/usr/bin/env python3` names the interpreter after env.
    let mut words = line.split_whitespace();
    let first = words.next()?;
    let py = if first.ends_with("/env") {
        words.next()?
    } else {
        first
    };
    let p = PathBuf::from(py);
    if p.is_absolute() {
        p.is_file().then_some(p)
    } else {
        std::env::var_os("PATH").and_then(|path| {
            std::env::split_paths(&path)
                .map(|d| d.join(py))
                .find(|c| c.is_file())
        })
    }
}

/// The driver: `$SPARKNEST_HF_FETCH`, beside this executable, or in
/// `../libexec/sparknest/` (the Homebrew layout). Beside the path the
/// daemon was started by, too: `current_exe` resolves Homebrew's
/// `opt/sparknest` link to the versioned keg, which an upgrade deletes
/// while the old daemon still runs; the unresolved path follows the link
/// to the new keg.
pub fn fetch_driver() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("SPARKNEST_HF_FETCH") {
        let p = PathBuf::from(p);
        return p.is_file().then_some(p);
    }
    let started = std::env::args_os()
        .next()
        .map(PathBuf::from)
        .filter(|p| p.is_absolute());
    std::env::current_exe()
        .ok()
        .into_iter()
        .chain(started)
        .filter_map(|exe| exe.parent().map(Path::to_path_buf))
        .flat_map(|dir| {
            [
                dir.join("sparknest-hf-fetch"),
                dir.join("../libexec/sparknest/sparknest-hf-fetch"),
            ]
        })
        .find(|p| p.is_file())
}

/// The interpreter and driver to run, or why there are none.
pub fn driver(hf: Option<&Path>) -> NestResult<(PathBuf, PathBuf)> {
    let hf = hf
        .map(Path::to_path_buf)
        .filter(|p| p.is_file())
        .or_else(find_hf)
        .ok_or_else(|| NestError::Invalid("hf is not installed on this host".into()))?;
    let py = hf_python(&hf).ok_or_else(|| {
        NestError::Invalid(format!("cannot tell which Python runs {}", hf.display()))
    })?;
    let drv = fetch_driver().ok_or_else(|| {
        NestError::Invalid("sparknest-hf-fetch is not installed beside sparknestd".into())
    })?;
    Ok((py, drv))
}

/// Hub downloads running from one node, by (kind, repo, commit).
#[derive(Default)]
pub struct Running(std::collections::HashMap<(String, String, String), u64>);

impl Running {
    /// The job for `key`: the one already running (`live` says whether it
    /// still is), joined, or a new id from `next`. True when joined.
    pub fn claim(
        &mut self,
        key: &(String, String, String),
        live: impl FnOnce(u64) -> bool,
        next: impl FnOnce() -> u64,
    ) -> (u64, bool) {
        if let Some(&j) = self.0.get(key)
            && live(j)
        {
            return (j, true);
        }
        let j = next();
        self.0.insert(key.clone(), j);
        (j, false)
    }

    /// `job` ended; forget it unless a later one took its key.
    pub fn release(&mut self, key: &(String, String, String), job: u64) {
        if self.0.get(key) == Some(&job) {
            self.0.remove(key);
        }
    }
}

/// A repo at one commit: its files and their sizes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepoPlan {
    pub sha: String,
    pub files: Vec<PlanFile>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlanFile {
    pub name: String,
    pub size: u64,
    /// Its blob's name in a repo's `blobs/` (an LFS file's sha256, else its
    /// git blob id): a file whose blob the hub already has (another revision
    /// shares it) is only linked, never fetched. Absent from older drivers.
    #[serde(default)]
    pub blob: Option<String>,
}

/// List `repo` at `revision` (default: its main branch) on the Hub.
pub async fn repo_plan(
    hf: Option<&Path>,
    mount_hub: &Path,
    repo: &str,
    kind: &str,
    revision: Option<&str>,
) -> NestResult<RepoPlan> {
    let (py, drv) = driver(hf)?;
    let mut cmd = tokio::process::Command::new(py);
    cmd.arg(drv)
        .args(["plan", repo, "--repo-type", repo_type(kind)]);
    if let Some(r) = revision {
        cmd.args(["--revision", r]);
    }
    hf_env(&mut cmd, mount_hub);
    let v = hf_json(cmd, "sparknest-hf-fetch plan").await?;
    serde_json::from_value(v).map_err(|e| NestError::Io(format!("unexpected plan: {e}")))
}

/// A repo's branches and tags on the Hub, each with its commit.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RepoRefs {
    pub branches: Vec<HubRef>,
    pub tags: Vec<HubRef>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HubRef {
    pub name: String,
    pub sha: String,
}

/// List `repo`'s branches and tags on the Hub.
pub async fn repo_refs(mount_hub: &Path, repo: &str, kind: &str) -> NestResult<RepoRefs> {
    let (py, drv) = driver(None)?;
    let mut cmd = tokio::process::Command::new(py);
    cmd.arg(drv)
        .args(["refs", repo, "--repo-type", repo_type(kind)]);
    hf_env(&mut cmd, mount_hub);
    let v = hf_json(cmd, "sparknest-hf-fetch refs").await?;
    serde_json::from_value(v).map_err(|e| NestError::Io(format!("unexpected refs: {e}")))
}

/// One host's share of a download, as it goes.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FetchProgress {
    pub files: Vec<FetchFile>,
    pub finished: bool,
    pub cancelled: bool,
    /// The driver itself failed (not one file).
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FetchFile {
    pub name: String,
    pub size: u64,
    pub done: u64,
    pub state: FetchState,
    pub error: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FetchState {
    #[default]
    Queued,
    Running,
    Done,
    Failed,
}

impl FetchProgress {
    pub fn new(files: &[(String, u64)]) -> FetchProgress {
        FetchProgress {
            files: files
                .iter()
                .map(|(name, size)| FetchFile {
                    name: name.clone(),
                    size: *size,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    /// Apply one line the driver printed; false if it was not one of its
    /// reports.
    pub fn apply(&mut self, line: &str) -> bool {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
            return false;
        };
        let Some(name) = v["file"].as_str() else {
            return false;
        };
        let Some(f) = self.files.iter_mut().find(|f| f.name == name) else {
            return false;
        };
        if let Some(e) = v["error"].as_str() {
            f.state = FetchState::Failed;
            f.error = e.to_string();
        } else if v["ok"].as_bool() == Some(true) {
            f.state = FetchState::Done;
            f.done = f.size.max(f.done);
        } else if let Some(d) = v["done"].as_u64() {
            f.state = FetchState::Running;
            f.done = d;
            if let Some(t) = v["total"].as_u64().filter(|t| *t > 0) {
                f.size = t;
            }
        }
        true
    }

    pub fn done_bytes(&self) -> u64 {
        self.files.iter().map(|f| f.done.min(f.size)).sum()
    }
}

/// Fetch `progress`'s files of `repo` at commit `sha` into the hub through
/// this host's mount, one after another, until done or cancelled.
pub async fn fetch_files(
    hf: Option<&Path>,
    mount_hub: &Path,
    repo: &str,
    kind: &str,
    sha: &str,
    progress: Arc<Mutex<FetchProgress>>,
) -> NestResult<()> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let (py, drv) = driver(hf)?;
    let mut cmd = tokio::process::Command::new(py);
    cmd.arg(drv)
        .args([
            "fetch",
            repo,
            "--repo-type",
            repo_type(kind),
            "--revision",
            sha,
        ])
        .arg("--cache-dir")
        .arg(mount_hub)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    hf_env(&mut cmd, mount_hub);
    let mut child =
        spawn(&mut cmd).map_err(|e| NestError::Io(format!("running sparknest-hf-fetch: {e}")))?;
    let names: String = progress
        .lock()
        .files
        .iter()
        .map(|f| format!("{}\n", f.name))
        .collect();
    let mut stdin = child.stdin.take().expect("piped");
    stdin
        .write_all(names.as_bytes())
        .await
        .map_err(|e| NestError::Io(e.to_string()))?;
    drop(stdin);
    let mut stderr = child.stderr.take().expect("piped");
    let tail = tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf).await;
        buf
    });
    let mut lines = tokio::io::BufReader::new(child.stdout.take().expect("piped")).lines();
    loop {
        tokio::select! {
            l = lines.next_line() => match l {
                Ok(Some(l)) => { progress.lock().apply(&l); }
                _ => break,
            },
            _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => {}
        }
        if progress.lock().cancelled {
            let _ = child.kill().await;
            return Err(NestError::Io("cancelled".into()));
        }
    }
    let status = child
        .wait()
        .await
        .map_err(|e| NestError::Io(e.to_string()))?;
    if !status.success() {
        let err = tail.await.unwrap_or_default();
        let err = String::from_utf8_lossy(&err);
        let msg = err
            .lines()
            .rfind(|l| !l.trim().is_empty())
            .unwrap_or("failed")
            .to_string();
        return Err(NestError::Io(format!("sparknest-hf-fetch: {msg}")));
    }
    Ok(())
}

/// Hosts to fetch files on, each with room to fill (free space above its
/// margin) and what it was given so far.
#[derive(Clone, Debug)]
pub struct FetchHost {
    pub name: String,
    pub room: u64,
}

/// Assign files to hosts: largest first, each to the host with the least
/// assigned so far that has room for it. Returns host indexes per file (in
/// the order given), or None for a file no host has room for.
pub fn assign_files(files: &[(String, u64)], hosts: &[FetchHost]) -> Vec<Option<usize>> {
    let mut order: Vec<usize> = (0..files.len()).collect();
    order.sort_by(|&a, &b| {
        files[b]
            .1
            .cmp(&files[a].1)
            .then(files[a].0.cmp(&files[b].0))
    });
    let mut given = vec![0u64; hosts.len()];
    let mut out = vec![None; files.len()];
    for i in order {
        let size = files[i].1;
        let best = (0..hosts.len())
            .filter(|&h| hosts[h].room.saturating_sub(given[h]) >= size)
            .min_by_key(|&h| (given[h], h));
        if let Some(h) = best {
            given[h] += size;
            out[i] = Some(h);
        }
    }
    out
}

/// Which host fetches which file next: batches per host (a big file
/// alone, a host's small files together), retries, and hosts that keep
/// failing. A failed file is retried once on its host, then on another; a
/// host that fails twice in a row (it cannot reach the Hub, say) gets no
/// more files and its queued ones move to the others at once.
pub struct Schedule {
    pub hosts: Vec<FetchHost>,
    /// Bytes and files each host is to hold (assigned, plus moved in,
    /// minus moved out).
    pub given: Vec<u64>,
    pub given_files: Vec<u64>,
    pub bad: Vec<bool>,
    strikes: Vec<u32>,
    queue: std::collections::VecDeque<(usize, Vec<(String, u64)>)>,
    attempts: std::collections::HashMap<String, u32>,
    /// Files given up on.
    pub failed: Vec<String>,
    /// What people should know (hosts dropped).
    pub notes: Vec<String>,
}

/// Files below this go in one batch per host.
const SMALL_FILE: u64 = 64 << 20;
/// Failures in a row that drop a host.
const STRIKES: u32 = 2;

impl Schedule {
    pub fn new(
        hosts: Vec<FetchHost>,
        files: &[(String, u64)],
        assigned: &[Option<usize>],
    ) -> Schedule {
        let n = hosts.len();
        let mut given = vec![0u64; n];
        let mut given_files = vec![0u64; n];
        let mut small: std::collections::BTreeMap<usize, Vec<(String, u64)>> = Default::default();
        let mut big: Vec<(usize, (String, u64))> = Vec::new();
        for (f, a) in files.iter().zip(assigned) {
            let Some(h) = *a else { continue };
            given[h] += f.1;
            given_files[h] += 1;
            if f.1 >= SMALL_FILE {
                big.push((h, f.clone()));
            } else {
                small.entry(h).or_default().push(f.clone());
            }
        }
        big.sort_by_key(|b| std::cmp::Reverse(b.1.1));
        let mut queue: std::collections::VecDeque<_> = small.into_iter().collect();
        queue.extend(big.into_iter().map(|(h, f)| (h, vec![f])));
        Schedule {
            hosts,
            given,
            given_files,
            bad: vec![false; n],
            strikes: vec![0; n],
            queue,
            attempts: Default::default(),
            failed: Vec::new(),
            notes: Vec::new(),
        }
    }

    /// The next batch to start, never on a dropped host.
    pub fn next_batch(&mut self) -> Option<(usize, Vec<(String, u64)>)> {
        while let Some((h, files)) = self.queue.pop_front() {
            if !self.bad[h] {
                return Some((h, files));
            }
            for f in files {
                self.move_away(h, f);
            }
        }
        None
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn done(&mut self, host: usize) {
        self.strikes[host] = 0;
    }

    /// `file` failed on `host` (or the host could not be asked).
    pub fn failed(&mut self, host: usize, file: (String, u64), why: &str) {
        let n = {
            let a = self.attempts.entry(file.0.clone()).or_default();
            *a += 1;
            *a
        };
        self.strikes[host] += 1;
        if self.strikes[host] >= STRIKES && !self.bad[host] {
            self.bad[host] = true;
            self.notes.push(format!(
                "{}: {} fetches failed in a row ({why}); its files go to other hosts",
                self.hosts[host].name, self.strikes[host]
            ));
            // Its queued files move now, not when their turn comes.
            let mine: Vec<_> = self
                .queue
                .iter()
                .filter(|(h, _)| *h == host)
                .cloned()
                .collect();
            self.queue.retain(|(h, _)| *h != host);
            for (_, fs) in mine {
                for f in fs {
                    self.move_away(host, f);
                }
            }
        }
        if n >= 3 {
            self.failed.push(file.0);
        } else if n == 1 && !self.bad[host] {
            self.queue.push_back((host, vec![file]));
        } else {
            self.move_away(host, file);
        }
    }

    /// Give `file` to the least loaded other good host with room.
    fn move_away(&mut self, from: usize, file: (String, u64)) {
        let to = (0..self.hosts.len())
            .filter(|&h| h != from && !self.bad[h])
            .filter(|&h| self.hosts[h].room.saturating_sub(self.given[h]) >= file.1)
            .min_by_key(|&h| self.given[h]);
        match to {
            Some(to) => {
                self.given[from] = self.given[from].saturating_sub(file.1);
                self.given[to] += file.1;
                self.given_files[from] = self.given_files[from].saturating_sub(1);
                self.given_files[to] += 1;
                self.queue.push_back((to, vec![file]));
            }
            None => self.failed.push(file.0),
        }
    }
}

#[cfg(test)]
mod fetch_tests {
    use super::*;

    #[test]
    fn files_are_spread_evenly_largest_first_within_room() {
        let gb = 1u64 << 30;
        let files: Vec<(String, u64)> = (0..6)
            .map(|i| (format!("model-{i}.safetensors"), 5 * gb))
            .chain([("config.json".to_string(), 1000)])
            .collect();
        let hosts = vec![
            FetchHost {
                name: "a".into(),
                room: 100 * gb,
            },
            FetchHost {
                name: "b".into(),
                room: 100 * gb,
            },
            FetchHost {
                name: "c".into(),
                room: 7 * gb,
            },
        ];
        let got = assign_files(&files, &hosts);
        let per = |h| got.iter().filter(|g| **g == Some(h)).count();
        // c has room for one shard; a and b share the rest evenly.
        assert_eq!(per(2), 2, "{got:?}"); // one shard and the config
        assert_eq!(per(0) + per(1), 5);
        assert!(per(0).abs_diff(per(1)) <= 1);
        // Nobody has room: unplaced.
        let none = assign_files(&[("huge".into(), 500 * gb)], &hosts);
        assert_eq!(none, vec![None]);
    }

    #[test]
    fn driver_lines_update_progress() {
        let mut p = FetchProgress::new(&[("a".into(), 100), ("b".into(), 50)]);
        assert!(p.apply(r#"{"file": "a", "done": 40, "total": 100}"#));
        assert_eq!(p.files[0].state, FetchState::Running);
        assert!(p.apply(r#"{"file": "a", "ok": true}"#));
        assert!(p.apply(r#"{"file": "b", "error": "HTTPError: 404"}"#));
        assert!(!p.apply("warning: something"));
        assert!(!p.apply(r#"{"file": "zzz", "ok": true}"#));
        assert_eq!(p.done_bytes(), 100);
        assert_eq!(p.files[1].state, FetchState::Failed);
        assert_eq!(p.files[1].error, "HTTPError: 404");
    }

    #[test]
    fn asking_again_for_a_running_download_joins_it() {
        let k = |sha: &str| ("model".to_string(), "org/a".to_string(), sha.to_string());
        let mut r = Running::default();
        assert_eq!(r.claim(&k("s1"), |_| true, || 7), (7, false));
        assert_eq!(r.claim(&k("s1"), |j| j == 7, || 8), (7, true));
        // Another commit of the same repo is its own download.
        assert_eq!(r.claim(&k("s2"), |_| true, || 9), (9, false));
        // A cancelled or finished one is not joined; a new one starts.
        assert_eq!(r.claim(&k("s1"), |_| false, || 10), (10, false));
        // The old job ending does not forget the new one.
        r.release(&k("s1"), 7);
        assert_eq!(r.claim(&k("s1"), |j| j == 10, || 11), (10, true));
        r.release(&k("s1"), 10);
        assert_eq!(r.claim(&k("s1"), |_| true, || 12), (12, false));
    }

    fn hosts(n: usize) -> Vec<FetchHost> {
        (0..n)
            .map(|i| FetchHost {
                name: format!("h{i}"),
                room: 1 << 40,
            })
            .collect()
    }

    #[test]
    fn a_host_that_keeps_failing_is_dropped_and_its_files_move() {
        let gb = 1u64 << 30;
        let files: Vec<(String, u64)> = (0..6).map(|i| (format!("f{i}"), gb)).collect();
        let assigned: Vec<Option<usize>> = (0..6).map(|i| Some(i % 2)).collect();
        let mut s = Schedule::new(hosts(2), &files, &assigned);
        // Host 1 cannot reach the Hub: its first file fails twice.
        let mut on = std::collections::HashMap::new();
        while let Some((h, fs)) = s.next_batch() {
            for f in fs {
                *on.entry(h).or_insert(0) += 1;
                if h == 1 {
                    s.failed(h, f, "LocalEntryNotFoundError");
                } else {
                    s.done(h);
                }
            }
        }
        assert!(s.bad[1] && !s.bad[0]);
        assert!(
            s.failed.is_empty(),
            "everything ended up on host 0: {:?}",
            s.failed
        );
        assert_eq!(on[&0], 6, "{on:?}");
        assert_eq!(on[&1], 2, "host 1 was tried twice, then dropped");
        assert_eq!(s.given, vec![6 * gb, 0]);
        assert_eq!(s.given_files, vec![6, 0]);
        assert!(s.notes[0].starts_with("h1: 2 fetches failed"));
    }

    #[test]
    fn one_failure_retries_on_the_same_host_and_all_bad_gives_up() {
        let mut s = Schedule::new(hosts(2), &[("a".into(), 100 << 20)], &[Some(0)]);
        let (h, fs) = s.next_batch().unwrap();
        s.failed(h, fs[0].clone(), "timeout");
        assert_eq!(
            s.next_batch().unwrap().0,
            0,
            "a single failure stays on its host"
        );
        // Both hosts fail: given up after three tries, not lost silently.
        let mut s = Schedule::new(hosts(2), &[("a".into(), 100 << 20)], &[Some(0)]);
        while let Some((h, fs)) = s.next_batch() {
            for f in fs {
                s.failed(h, f, "down");
            }
        }
        assert_eq!(s.failed, vec!["a".to_string()]);
    }
}

#[cfg(test)]
mod move_cancel_tests {
    use super::*;

    fn make_repo(cache: &Path, name: &str, body: &[u8]) -> PathBuf {
        let d = cache.join(name);
        std::fs::create_dir_all(d.join("blobs")).unwrap();
        std::fs::write(d.join("blobs/etag-1"), body).unwrap();
        d
    }

    #[test]
    fn swap_in_links_does_nothing_when_cancelled_before_start() {
        for whole in [true, false] {
            let t = tempfile::tempdir().unwrap();
            let cache = t.path().join("hub");
            let mount_hub = t.path().join("mnt/hub");
            let r1 = make_repo(&cache, "models--org--a", b"weights-a");
            let r2 = make_repo(&cache, "datasets--org--b", b"weights-b");

            let res = swap_in_links(&cache, &[r1.clone(), r2.clone()], &mount_hub, whole, || {
                true
            });
            assert!(!res.whole_cache);
            assert!(res.moved.is_empty());
            assert!(res.aside_left.is_none());
            assert!(res.error.is_none());

            assert!(cache.symlink_metadata().unwrap().is_dir());
            assert!(r1.symlink_metadata().unwrap().is_dir());
            assert!(r2.symlink_metadata().unwrap().is_dir());
            assert!(
                r1.join("blobs/etag-1")
                    .symlink_metadata()
                    .unwrap()
                    .is_file()
            );
            assert!(
                r2.join("blobs/etag-1")
                    .symlink_metadata()
                    .unwrap()
                    .is_file()
            );
            assert_eq!(
                cancelled_message(&res, 2),
                "cancelled; repos already imported stay, sources untouched"
            );
        }
    }

    #[test]
    fn swap_in_links_stops_between_repos_on_cancel_and_reports_partial_swap() {
        let t = tempfile::tempdir().unwrap();
        let cache = t.path().join("hub");
        let mount_hub = t.path().join("mnt/hub");
        // Same repo_id across model and dataset to verify exact path matching
        // in record_swap as well.
        let r1 = make_repo(&cache, "models--org--shared", b"model-weights");
        let r2 = make_repo(&cache, "datasets--org--shared", b"dataset-weights");

        // Cancel becomes true right after the first repo is replaced by a link.
        let res = swap_in_links(&cache, &[r1.clone(), r2.clone()], &mount_hub, false, || {
            r1.symlink_metadata()
                .is_ok_and(|m| m.file_type().is_symlink())
        });
        assert!(!res.whole_cache);
        assert_eq!(res.moved, vec![r1.clone()]);
        assert!(res.error.is_none());

        assert!(cache.symlink_metadata().unwrap().is_dir());
        assert_eq!(
            std::fs::read_link(&r1).unwrap(),
            mount_hub.join("models--org--shared")
        );
        assert!(r2.symlink_metadata().unwrap().is_dir());
        assert!(
            r2.join("blobs/etag-1")
                .symlink_metadata()
                .unwrap()
                .is_file()
        );
        assert_eq!(
            std::fs::read(r2.join("blobs/etag-1")).unwrap(),
            b"dataset-weights"
        );

        let outcomes = Mutex::new(vec![
            RepoOutcome {
                repo: "org/shared".into(),
                status: "mirrored".into(),
                ..Default::default()
            },
            RepoOutcome {
                repo: "org/shared".into(),
                status: "mirrored".into(),
                ..Default::default()
            },
        ]);
        let verified = vec![(0, r1.clone()), (1, r2.clone())];
        let progress = Mutex::new(ImportProgress::default());
        record_swap(&outcomes, &verified, &res, &progress);
        let o = outcomes.lock();
        assert!(o[0].moved, "swapped repo must be marked moved");
        assert!(
            !o[1].moved,
            "unswapped sibling with same repo_id must stay unmoved"
        );
        assert!(progress.lock().errors.is_empty());

        let msg = cancelled_message(&res, 2);
        assert!(!msg.contains("sources untouched"), "{msg}");
        assert!(
            msg.contains("org/shared") && msg.contains("the rest left alone"),
            "{msg}"
        );
    }

    #[test]
    fn swap_in_links_retains_moved_repos_when_a_later_repo_fails() {
        let t = tempfile::tempdir().unwrap();
        let cache = t.path().join("hub");
        let mount_hub = t.path().join("mnt/hub");
        let r1 = make_repo(&cache, "models--org--first", b"first");
        let r2 = cache.join("models--org--missing"); // does not exist: rename fails

        let res = swap_in_links(&cache, &[r1.clone(), r2.clone()], &mount_hub, false, || {
            false
        });
        assert!(!res.whole_cache);
        assert_eq!(res.moved, vec![r1.clone()]);
        assert!(res.error.is_some());
        assert_eq!(
            std::fs::read_link(&r1).unwrap(),
            mount_hub.join("models--org--first")
        );

        let outcomes = Mutex::new(vec![
            RepoOutcome {
                repo: "org/first".into(),
                status: "mirrored".into(),
                ..Default::default()
            },
            RepoOutcome {
                repo: "org/missing".into(),
                status: "mirrored".into(),
                ..Default::default()
            },
        ]);
        let verified = vec![(0, r1.clone()), (1, r2.clone())];
        let progress = Mutex::new(ImportProgress::default());
        record_swap(&outcomes, &verified, &res, &progress);
        assert!(outcomes.lock()[0].moved);
        assert!(!outcomes.lock()[1].moved);
        assert_eq!(progress.lock().errors.len(), 1);
        assert!(progress.lock().errors[0].starts_with("moving: "));

        let msg = cancelled_message(&res, 2);
        assert!(!msg.contains("sources untouched"), "{msg}");
        assert!(
            msg.contains("org/first") && msg.contains("(moving: "),
            "{msg}"
        );
    }

    #[test]
    fn swap_in_links_swaps_whole_cache_or_verified_repos_when_not_cancelled() {
        // Whole cache swap.
        let t = tempfile::tempdir().unwrap();
        let cache = t.path().join("hub");
        let mount_hub = t.path().join("mnt/hub");
        let r1 = make_repo(&cache, "models--org--a", b"a");
        let r2 = make_repo(&cache, "datasets--org--b", b"b");
        let res = swap_in_links(&cache, &[r1.clone(), r2.clone()], &mount_hub, true, || {
            false
        });
        assert!(res.whole_cache);
        assert_eq!(res.moved, vec![r1.clone(), r2.clone()]);
        assert!(res.error.is_none());
        assert_eq!(std::fs::read_link(&cache).unwrap(), mount_hub);

        // If a cancel arrives after whole-cache swap (e.g. during share_imported),
        // the summary must say the source cache was replaced, never untouched.
        let msg = cancelled_message(&res, 2);
        assert!(!msg.contains("sources untouched"), "{msg}");
        assert!(msg.contains("source cache replaced by a link"), "{msg}");

        // Per-repo swap (e.g. single repo or partial verification).
        let t2 = tempfile::tempdir().unwrap();
        let cache2 = t2.path().join("hub");
        let r3 = make_repo(&cache2, "models--org--only", b"only");
        let res2 = swap_in_links(
            &cache2,
            std::slice::from_ref(&r3),
            &mount_hub,
            false,
            || false,
        );
        assert!(!res2.whole_cache);
        assert_eq!(res2.moved, vec![r3.clone()]);
        assert!(res2.error.is_none());
        assert!(cache2.symlink_metadata().unwrap().is_dir());
        assert_eq!(
            std::fs::read_link(&r3).unwrap(),
            mount_hub.join("models--org--only")
        );

        let msg2 = cancelled_message(&res2, 1);
        assert!(!msg2.contains("sources untouched"), "{msg2}");
        assert!(!msg2.contains("the rest left alone"), "{msg2}");
        assert!(msg2.contains("org/only"), "{msg2}");
    }

    #[test]
    fn cancelled_message_handles_unrestored_aside_directory() {
        let res = SwapResult {
            whole_cache: false,
            moved: Vec::new(),
            aside_left: Some(PathBuf::from("/tmp/.hub.sparknest-moved-1")),
            error: Some(std::io::Error::other("symlink failed")),
        };
        let msg = cancelled_message(&res, 1);
        assert!(!msg.contains("sources untouched"), "{msg}");
        assert!(
            msg.contains("/tmp/.hub.sparknest-moved-1") && msg.contains("(moving: symlink failed)"),
            "{msg}"
        );
    }
}
