//! Safety guards for `import --move` and `hf import --move` (#1512, #1530).
//!
//! Moving or deleting files from inside SparkNest's own state directory,
//! object/data directories, extra disks, archive stores, or FUSE mount
//! (including through symlinks, relative paths, bind mounts, or parent
//! directories containing them) can destroy live cluster data.
//!
//! Both the `nest` CLI (client-side) and the daemon (`nest-api` / `nest-place`)
//! call the helpers in this module so refusal behavior stays identical across
//! every entry point.

use crate::{NestError, NestResult};
use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::{CString, OsString};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

/// Linux `FUSE_SUPER_MAGIC` (`statfs::f_type` for all FUSE filesystems).
pub const FUSE_SUPER_MAGIC: i64 = 0x6573_5546;

/// Marker file written in every host's object data directory (ADR-094).
pub const HOST_MARKER: &str = ".sparknest-host";

/// Marker file written in every extra disk store and archive store.
pub const STORE_MARKER: &str = ".sparknest-store";

/// Default SparkNest daemon state directory.
pub const DEFAULT_STATE_DIR: &str = "/srv/sparknest";

/// Maximum symlink hops followed during path resolution (matches Linux `MAXSYMLINKS`).
const MAX_SYMLINKS: usize = 40;

/// What kind of SparkNest-owned location a [`ProtectedRoot`] protects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProtectedKind {
    StateDir,
    DataDir,
    DiskStore(String),
    ArchiveStore(String),
    Mountpoint,
    FuseMount,
}

impl ProtectedKind {
    pub fn label(&self) -> String {
        match self {
            ProtectedKind::StateDir => "SparkNest state directory".into(),
            ProtectedKind::DataDir => "SparkNest data directory".into(),
            ProtectedKind::DiskStore(name) => format!("SparkNest disk store '{name}'"),
            ProtectedKind::ArchiveStore(name) => format!("SparkNest archive store '{name}'"),
            ProtectedKind::Mountpoint => "SparkNest FUSE mountpoint".into(),
            ProtectedKind::FuseMount => "FUSE mount".into(),
        }
    }

    fn is_store_root(&self) -> bool {
        matches!(
            self,
            ProtectedKind::StateDir
                | ProtectedKind::DataDir
                | ProtectedKind::DiskStore(_)
                | ProtectedKind::ArchiveStore(_)
        )
    }
}

/// A filesystem root that `import --move` must never move from, move inside,
/// or move a parent of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtectedRoot {
    pub kind: ProtectedKind,
    pub path: PathBuf,
}

impl ProtectedRoot {
    pub fn new(kind: ProtectedKind, path: impl Into<PathBuf>) -> Self {
        Self {
            kind,
            path: path.into(),
        }
    }
}

pub fn is_fuse_magic(f_type: i64) -> bool {
    f_type == FUSE_SUPER_MAGIC
}

/// Decode `/proc/mounts` octal escape sequences (`\040`, `\011`, `\012`, `\134`, …).
fn unescape_proc_mount_field(raw: &str) -> PathBuf {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && (b'0'..=b'3').contains(&bytes[i + 1])
            && (b'0'..=b'7').contains(&bytes[i + 2])
            && (b'0'..=b'7').contains(&bytes[i + 3])
        {
            let val =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(val);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    PathBuf::from(OsString::from_vec(out))
}

/// Parse `/proc/mounts` contents and return all active (or dead) FUSE mounts.
///
/// `fuse.sparknest` mounts are tagged [`ProtectedKind::Mountpoint`]; other
/// `fuse` / `fuse.*` mounts are tagged [`ProtectedKind::FuseMount`].
/// `fusectl` (`/sys/fs/fuse/connections`) is not a FUSE filesystem and is ignored.
pub fn parse_fuse_mounts(proc_mounts: &str) -> Vec<ProtectedRoot> {
    let mut out = Vec::new();
    for line in proc_mounts.lines() {
        let mut fields = line.split(' ');
        let Some(_source) = fields.next() else {
            continue;
        };
        let Some(raw_mp) = fields.next() else {
            continue;
        };
        let Some(fstype) = fields.next() else {
            continue;
        };
        if fstype == "fuse.sparknest" {
            out.push(ProtectedRoot::new(
                ProtectedKind::Mountpoint,
                unescape_proc_mount_field(raw_mp),
            ));
        } else if fstype == "fuse" || fstype.starts_with("fuse.") {
            out.push(ProtectedRoot::new(
                ProtectedKind::FuseMount,
                unescape_proc_mount_field(raw_mp),
            ));
        }
    }
    out
}

/// Read a mount table file (such as `/proc/mounts`) and return all FUSE
/// mountpoints, failing closed if the file cannot be read.
pub fn read_fuse_mounts_from(path: &Path) -> NestResult<Vec<ProtectedRoot>> {
    let text = std::fs::read_to_string(path).map_err(|e| {
        NestError::Invalid(format!(
            "refusing import --move: cannot verify active FUSE mounts ({}): {e}",
            path.display()
        ))
    })?;
    Ok(parse_fuse_mounts(&text))
}

/// Read `/proc/mounts` on this host and return all FUSE mountpoints, failing
/// closed if `/proc/mounts` cannot be read.
pub fn system_fuse_mounts() -> NestResult<Vec<ProtectedRoot>> {
    read_fuse_mounts_from(Path::new("/proc/mounts"))
}

#[derive(Clone, Debug)]
enum Step {
    Root,
    Cur,
    Parent,
    Normal(OsString),
}

fn push_components_front(queue: &mut VecDeque<Step>, path: &Path) {
    let steps: Vec<Step> = path
        .components()
        .filter_map(|c| match c {
            Component::RootDir => Some(Step::Root),
            Component::CurDir => Some(Step::Cur),
            Component::ParentDir => Some(Step::Parent),
            Component::Normal(s) => Some(Step::Normal(s.to_os_string())),
            Component::Prefix(_) => None,
        })
        .collect();
    for s in steps.into_iter().rev() {
        queue.push_front(s);
    }
}

/// Resolve `path` relative to `base` component-by-component, following
/// symlinks left-to-right before collapsing `..`, while still producing a
/// normalized absolute path when trailing components (or symlink targets) do
/// not exist yet.
///
/// Fails closed on empty paths, NUL bytes, or symlink loops (> 40 hops).
pub fn resolve_path_with_base(path: &Path, base: &Path) -> NestResult<PathBuf> {
    if path.as_os_str().is_empty() {
        return Err(NestError::Invalid(
            "cannot verify import --move source: path is empty".into(),
        ));
    }
    if path.as_os_str().as_bytes().contains(&0) {
        return Err(NestError::Invalid(format!(
            "cannot verify import --move source {}: path contains NUL byte",
            path.display()
        )));
    }

    let mut queue = VecDeque::new();
    if path.is_absolute() {
        push_components_front(&mut queue, path);
    } else {
        push_components_front(&mut queue, path);
        push_components_front(&mut queue, base);
    }

    let mut cur = PathBuf::from("/");
    let mut hops = 0usize;
    while let Some(step) = queue.pop_front() {
        match step {
            Step::Root => cur = PathBuf::from("/"),
            Step::Cur => {}
            Step::Parent => {
                cur.pop();
            }
            Step::Normal(seg) => {
                let next = cur.join(&seg);
                match std::fs::symlink_metadata(&next) {
                    Ok(md) if md.file_type().is_symlink() => {
                        hops += 1;
                        if hops > MAX_SYMLINKS {
                            return Err(NestError::Invalid(format!(
                                "cannot verify import --move source {}: too many levels of symbolic links",
                                path.display()
                            )));
                        }
                        let target = std::fs::read_link(&next).map_err(|e| {
                            NestError::Invalid(format!(
                                "cannot verify import --move source {}: readlink {} failed: {e}",
                                path.display(),
                                next.display()
                            ))
                        })?;
                        if target.is_absolute() {
                            cur = PathBuf::from("/");
                        }
                        push_components_front(&mut queue, &target);
                    }
                    Ok(_) | Err(_) => {
                        cur = next;
                    }
                }
            }
        }
    }
    Ok(cur)
}

/// Resolve `path` against the current working directory, following existing
/// symlinks left-to-right and tolerating non-existent trailing components.
pub fn resolve_path_allowing_missing(path: &Path) -> NestResult<PathBuf> {
    if path.is_absolute() {
        resolve_path_with_base(path, Path::new("/"))
    } else {
        let cwd = std::env::current_dir().map_err(|e| {
            NestError::Invalid(format!(
                "cannot verify import --move source {}: current_dir failed: {e}",
                path.display()
            ))
        })?;
        resolve_path_with_base(path, &cwd)
    }
}

fn normalize_root_path(kind: &ProtectedKind, path: &Path, base: &Path) -> NestResult<PathBuf> {
    resolve_path_with_base(path, base).map_err(|e| {
        NestError::Invalid(format!(
            "refusing import --move: cannot resolve protected {} ({}): {e}",
            kind.label(),
            path.display()
        ))
    })
}

/// Fail closed unless `path` can be `statfs`'d and confirmed not to lie on a
/// FUSE filesystem.
pub fn check_not_fuse_path(path: &Path) -> NestResult<()> {
    let c = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
        NestError::Invalid(format!(
            "cannot verify import --move source {}: path contains NUL byte",
            path.display()
        ))
    })?;
    let mut st = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: `c` is a valid NUL-terminated path and `st` points to writable
    // `libc::statfs` storage for the duration of the call.
    let rc = unsafe { libc::statfs(c.as_ptr(), st.as_mut_ptr()) };
    if rc != 0 {
        let e = std::io::Error::last_os_error();
        return Err(NestError::Invalid(format!(
            "cannot verify import --move source {}: statfs failed: {e}",
            path.display()
        )));
    }
    // SAFETY: `statfs` returned 0, so `st` is initialized.
    let f_type = unsafe { st.assume_init().f_type };
    #[allow(clippy::unnecessary_cast)]
    if is_fuse_magic(f_type as i64) {
        return Err(NestError::Invalid(format!(
            "refusing import --move from FUSE filesystem ({}): moving from a FUSE mount (such as SparkNest, a symlink to it, or a bind mount of it) could delete cluster data",
            path.display()
        )));
    }
    Ok(())
}

/// Normalized protected roots ready for repeated containment and inode checks.
#[derive(Clone, Debug)]
struct NormalizedRoot {
    kind: ProtectedKind,
    path: PathBuf,
}

fn prepare_roots(roots: &[ProtectedRoot], base: &Path) -> NestResult<Vec<NormalizedRoot>> {
    let mut out = Vec::with_capacity(roots.len());
    for r in roots {
        let norm = normalize_root_path(&r.kind, &r.path, base)?;
        out.push(NormalizedRoot {
            kind: r.kind.clone(),
            path: norm.clone(),
        });
        // If the configured root itself is a symlink (e.g. `/srv/sparknest`
        // -> `/data/sparknest`), also keep its parent-resolved link path so
        // moving `/srv` refuses rather than unlinking the `/srv/sparknest`
        // symlink itself.
        if let (Some(parent), Some(name)) = (r.path.parent(), r.path.file_name()) {
            let parent_in = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            let norm_parent = normalize_root_path(&r.kind, parent_in, base)?;
            let link_path = norm_parent.join(name);
            if link_path != norm {
                out.push(NormalizedRoot {
                    kind: r.kind.clone(),
                    path: link_path,
                });
            }
        }
    }
    Ok(out)
}

/// Check BOTH containment directions between `resolved_src` and every
/// protected root:
/// - equal (`resolved_src == root`)
/// - child/descendant (`resolved_src.starts_with(root)`)
/// - parent/ancestor (`root.starts_with(resolved_src)`)
///
/// Uses component-wise [`Path::starts_with`], so sibling paths sharing a string
/// prefix (such as `/srv/sparknest-backup` vs `/srv/sparknest`) are allowed.
fn check_containment(resolved_src: &Path, roots: &[NormalizedRoot]) -> NestResult<()> {
    // Prefer the deepest (most specific) matching root when `resolved_src` is
    // equal to or inside multiple roots (e.g., a FUSE mountpoint nested under
    // a test state dir reports the FUSE mountpoint).
    let mut inside_match: Option<(usize, bool, &NormalizedRoot)> = None;
    let mut parent_match: Option<&NormalizedRoot> = None;

    for r in roots {
        if resolved_src == r.path {
            let depth = r.path.components().count();
            if inside_match.is_none_or(|(d, eq, _)| !eq || depth > d) {
                inside_match = Some((depth, true, r));
            }
        } else if resolved_src.starts_with(&r.path) {
            let depth = r.path.components().count();
            if inside_match.is_none_or(|(d, eq, _)| !eq && depth > d) {
                inside_match = Some((depth, false, r));
            }
        } else if r.path.starts_with(resolved_src) && parent_match.is_none() {
            parent_match = Some(r);
        }
    }

    if let Some((_, true, r)) = inside_match {
        return Err(NestError::Invalid(format!(
            "refusing import --move from {} ({}): moving or deleting files in the SparkNest store or mount could destroy cluster data",
            resolved_src.display(),
            r.kind.label()
        )));
    }
    if let Some((_, false, r)) = inside_match {
        return Err(NestError::Invalid(format!(
            "refusing import --move from {} (inside {} {}): moving or deleting files in the SparkNest store or mount could destroy cluster data",
            resolved_src.display(),
            r.kind.label(),
            r.path.display()
        )));
    }
    if let Some(r) = parent_match {
        return Err(NestError::Invalid(format!(
            "refusing import --move from {} (contains {} {}): moving a parent directory of the SparkNest store or mount could destroy cluster data",
            resolved_src.display(),
            r.kind.label(),
            r.path.display()
        )));
    }
    Ok(())
}

/// Map `(st_dev, st_ino)` of every existing protected root directory (plus
/// `objects` and `staging` subdirs for store roots) to its description, so
/// bind mounts of a protected directory are caught even at an unrelated path.
fn protected_dir_inodes(roots: &[NormalizedRoot]) -> HashMap<(u64, u64), (String, PathBuf)> {
    let mut map = HashMap::new();
    for r in roots {
        if let Ok(md) = std::fs::metadata(&r.path)
            && md.is_dir()
        {
            map.entry((md.dev(), md.ino()))
                .or_insert_with(|| (r.kind.label(), r.path.clone()));
        }
        if r.kind.is_store_root() {
            for sub in ["objects", "staging"] {
                let sub_path = r.path.join(sub);
                if let Ok(md) = std::fs::metadata(&sub_path)
                    && md.is_dir()
                {
                    map.entry((md.dev(), md.ino()))
                        .or_insert_with(|| (r.kind.label(), r.path.clone()));
                }
            }
        }
    }
    map
}

fn dir_has_sparknest_marker(dir: &Path) -> Option<&'static str> {
    if dir.join(HOST_MARKER).is_file() {
        Some(HOST_MARKER)
    } else if dir.join(STORE_MARKER).is_file() {
        Some(STORE_MARKER)
    } else {
        None
    }
}

/// Check `real` and every ancestor directory against protected directory inodes
/// (catching bind mounts) and SparkNest host/store markers (catching any
/// SparkNest store directory on disk, even from an unconfigured instance).
fn check_markers_and_inodes(real: &Path, roots: &[NormalizedRoot]) -> NestResult<()> {
    let inodes = protected_dir_inodes(roots);
    for anc in real.ancestors() {
        if let Ok(md) = std::fs::metadata(anc)
            && md.is_dir()
        {
            if let Some((label, root_path)) = inodes.get(&(md.dev(), md.ino())) {
                return Err(NestError::Invalid(format!(
                    "refusing import --move from {} (resolves to {} {}): moving or deleting files in the SparkNest store or mount could destroy cluster data",
                    real.display(),
                    label,
                    root_path.display()
                )));
            }
            if let Some(marker) = dir_has_sparknest_marker(anc) {
                return Err(NestError::Invalid(format!(
                    "refusing import --move from {} (inside SparkNest store directory {} carrying {marker}): moving or deleting files in the SparkNest store or mount could destroy cluster data",
                    real.display(),
                    anc.display()
                )));
            }
        }
    }
    Ok(())
}

fn all_roots_with_system(
    extra_roots: &[ProtectedRoot],
    base: &Path,
) -> NestResult<Vec<NormalizedRoot>> {
    let fuse_mounts = system_fuse_mounts()?;
    let mut combined = Vec::with_capacity(extra_roots.len() + fuse_mounts.len());
    combined.extend_from_slice(extra_roots);
    combined.extend(fuse_mounts);
    prepare_roots(&combined, base)
}

/// Return the `(st_dev, st_ino)` set of every existing protected root directory
/// (plus `objects` and `staging` subdirs for store roots) and active FUSE mount.
pub fn protected_dir_inode_set(extra_roots: &[ProtectedRoot]) -> NestResult<HashSet<(u64, u64)>> {
    let norm_roots = all_roots_with_system(extra_roots, Path::new("/"))?;
    Ok(protected_dir_inodes(&norm_roots).into_keys().collect())
}

/// Core `import --move` source validation with an explicit base directory for
/// relative paths and an explicit list of protected roots (without merging
/// host `/proc/mounts` unless the caller included them).
pub fn check_move_source_exact(
    path: &Path,
    base: &Path,
    roots: &[ProtectedRoot],
) -> NestResult<PathBuf> {
    let norm_roots = prepare_roots(roots, base)?;
    let resolved = resolve_path_with_base(path, base)?;
    check_containment(&resolved, &norm_roots)?;

    let abs_input = if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    };
    let real = std::fs::canonicalize(&abs_input).map_err(|e| {
        NestError::Invalid(format!(
            "cannot verify import --move source {}: {e}",
            path.display()
        ))
    })?;
    check_containment(&real, &norm_roots)?;
    check_not_fuse_path(&real)?;
    check_markers_and_inodes(&real, &norm_roots)?;
    Ok(real)
}

/// Fail closed unless `path` can be resolved and confirmed not to overlap any
/// SparkNest state/data/disk/archive directory, configured mountpoint, active
/// FUSE mount, bind mount of a protected directory, or FUSE filesystem.
///
/// Returns the canonicalized source path on success.
pub fn check_move_source_with_roots(
    path: &Path,
    extra_roots: &[ProtectedRoot],
) -> NestResult<PathBuf> {
    let cwd = if path.is_absolute() {
        PathBuf::from("/")
    } else {
        std::env::current_dir().map_err(|e| {
            NestError::Invalid(format!(
                "cannot verify import --move source {}: current_dir failed: {e}",
                path.display()
            ))
        })?
    };
    let fuse_mounts = system_fuse_mounts()?;
    let mut combined = Vec::with_capacity(extra_roots.len() + fuse_mounts.len());
    combined.extend_from_slice(extra_roots);
    combined.extend(fuse_mounts);
    check_move_source_exact(path, &cwd, &combined)
}

fn is_hf_repo_name(name: &str) -> bool {
    name.starts_with("models--") || name.starts_with("datasets--") || name.starts_with("spaces--")
}

fn dir_has_hf_repos(dir: &Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|rd| {
        rd.flatten()
            .any(|e| is_hf_repo_name(&e.file_name().to_string_lossy()))
    })
}

fn leftover_move_asides_for(path: &Path) -> Vec<PathBuf> {
    let clean = path.components().as_path();
    let mut out = Vec::new();
    for cand in [clean.to_path_buf(), clean.join("hub")] {
        let (Some(parent), Some(base)) = (cand.parent(), cand.file_name()) else {
            continue;
        };
        let prefix = format!(".{}.sparknest-moved-", base.to_string_lossy());
        if let Ok(rd) = std::fs::read_dir(parent) {
            for e in rd.flatten() {
                if e.file_name().to_string_lossy().starts_with(&prefix) {
                    out.push(e.path());
                }
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

fn attach_leftover_asides(err: NestError, path: &Path, base: &Path) -> NestError {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    };
    let leftovers = leftover_move_asides_for(&abs);
    if leftovers.is_empty() {
        return err;
    }
    let list: Vec<String> = leftovers.iter().map(|p| p.display().to_string()).collect();
    match err {
        NestError::Invalid(msg) => NestError::Invalid(format!(
            "{msg} (leftover old tree from an interrupted move: {}; inspect or recover before removing)",
            list.join(", ")
        )),
        other => other,
    }
}

/// Validate a source path for `hf import --move` with an explicit base
/// directory and protected root list, returning the canonicalized source path.
///
/// Enforces every [`check_move_source_exact`] invariant on `path` itself AND,
/// when `path` is an `HF_HOME` container (holding a `hub` child rather than
/// `models--*` directories directly), also enforces every invariant on
/// `<real>/hub` so a previously-moved or symlinked `hub/` pointing into the
/// SparkNest mount or store is refused fail-closed (#1512, #1524).
///
/// If a `.sparknest-moved-*` set-aside tree from an interrupted move sits
/// beside `path` (or `<path>/hub`), its exact path is included in any refusal
/// error so the operator knows where the original files remain.
pub fn check_hf_import_move_source_exact(
    path: &Path,
    base: &Path,
    roots: &[ProtectedRoot],
) -> NestResult<PathBuf> {
    let real = check_move_source_exact(path, base, roots)
        .map_err(|e| attach_leftover_asides(e, path, base))?;
    let is_single_repo = real
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(is_hf_repo_name);
    if !is_single_repo && real.is_dir() && !dir_has_hf_repos(&real) {
        let hub_child = real.join("hub");
        if hub_child.symlink_metadata().is_ok() {
            check_move_source_exact(&hub_child, base, roots)
                .map_err(|e| attach_leftover_asides(e, path, base))?;
        }
    }
    Ok(real)
}

/// Shared guard for `hf import --move`:
/// - When `mv == false`, returns `Ok(())` (plain non-`--move` imports may read
///   from anywhere without modifying sources).
/// - When `mv == true`, enforces [`check_hf_import_move_source_exact`].
pub fn check_hf_import_move_exact(
    path: &Path,
    mv: bool,
    base: &Path,
    roots: &[ProtectedRoot],
) -> NestResult<()> {
    if !mv {
        return Ok(());
    }
    check_hf_import_move_source_exact(path, base, roots).map(|_| ())
}

/// Validate a source path for `hf import --move`, merging system
/// `/proc/mounts` FUSE mounts and resolving relative paths against the current
/// working directory. Returns the canonicalized source path on success.
pub fn check_hf_import_move_source_with_roots(
    path: &Path,
    extra_roots: &[ProtectedRoot],
) -> NestResult<PathBuf> {
    let cwd = if path.is_absolute() {
        PathBuf::from("/")
    } else {
        std::env::current_dir().map_err(|e| {
            NestError::Invalid(format!(
                "cannot verify import --move source {}: current_dir failed: {e}",
                path.display()
            ))
        })?
    };
    let fuse_mounts = system_fuse_mounts()?;
    let mut combined = Vec::with_capacity(extra_roots.len() + fuse_mounts.len());
    combined.extend_from_slice(extra_roots);
    combined.extend(fuse_mounts);
    check_hf_import_move_source_exact(path, &cwd, &combined)
}

/// Shared guard for `hf import --move` merging system `/proc/mounts` FUSE
/// mounts and resolving relative paths against the current working directory.
pub fn check_hf_import_move_with_roots(
    path: &Path,
    mv: bool,
    extra_roots: &[ProtectedRoot],
) -> NestResult<()> {
    if !mv {
        return Ok(());
    }
    check_hf_import_move_source_with_roots(path, extra_roots).map(|_| ())
}

/// Walk `root` without following symlinks and fail closed if the root or any
/// nested directory is on FUSE, is a dead FUSE mount (`ENOTCONN`), overlaps a
/// protected root (including via a bind mount matching `(st_dev, st_ino)`), or
/// carries a SparkNest host/store marker.
pub fn check_move_tree_with_roots(
    root: &Path,
    root_dev: u64,
    extra_roots: &[ProtectedRoot],
) -> NestResult<()> {
    check_not_fuse_path(root)?;
    let norm_roots = all_roots_with_system(extra_roots, Path::new("/"))?;
    let inodes = protected_dir_inodes(&norm_roots);
    check_containment(root, &norm_roots)?;

    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            let md = match std::fs::symlink_metadata(&p) {
                Ok(md) => md,
                Err(err) if err.raw_os_error() == Some(libc::ENOTCONN) => {
                    return Err(NestError::Invalid(format!(
                        "refusing import --move from {} (contains disconnected FUSE mount {}): moving from a FUSE mount could delete cluster data",
                        root.display(),
                        p.display()
                    )));
                }
                Err(_) => continue,
            };
            if md.file_type().is_symlink() {
                // `import::run` only unlinks symlinks themselves (never follows them).
                continue;
            }
            if md.dev() != root_dev {
                check_not_fuse_path(&p)?;
            }
            if md.is_dir() {
                check_containment(&p, &norm_roots)?;
                if let Some((label, root_path)) = inodes.get(&(md.dev(), md.ino())) {
                    return Err(NestError::Invalid(format!(
                        "refusing import --move from {} (contains {} {} at {}): moving a directory containing the SparkNest store or mount could destroy cluster data",
                        root.display(),
                        label,
                        root_path.display(),
                        p.display()
                    )));
                }
                if let Some(marker) = dir_has_sparknest_marker(&p) {
                    return Err(NestError::Invalid(format!(
                        "refusing import --move from {} (contains SparkNest store directory {} carrying {marker}): moving a directory containing the SparkNest store or mount could destroy cluster data",
                        root.display(),
                        p.display()
                    )));
                }
                stack.push(p);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;

    #[test]
    fn fuse_magic_and_proc_mounts_parsing() {
        assert!(is_fuse_magic(0x6573_5546));
        assert!(!is_fuse_magic(0xef53)); // ext4
        assert!(!is_fuse_magic(0x0102_1994)); // tmpfs
        assert!(!is_fuse_magic(0x9123_683e)); // btrfs

        let sample = "\
/dev/nvme0n1p1 / ext4 rw,relatime 0 0
fusectl /sys/fs/fuse/connections fusectl rw,nosuid,nodev,noexec,relatime 0 0
portal /run/user/1000/doc fuse.portal rw,nosuid,nodev 0 0
sparknest /mnt/sparknest fuse.sparknest rw,nosuid,nodev 0 0
sparknest /tmp/my\\040nest fuse.sparknest rw 0 0
sshfs /mnt/remote fuse.sshfs rw 0 0
";
        let mounts = parse_fuse_mounts(sample);
        assert_eq!(
            mounts,
            vec![
                ProtectedRoot::new(ProtectedKind::FuseMount, "/run/user/1000/doc"),
                ProtectedRoot::new(ProtectedKind::Mountpoint, "/mnt/sparknest"),
                ProtectedRoot::new(ProtectedKind::Mountpoint, "/tmp/my nest"),
                ProtectedRoot::new(ProtectedKind::FuseMount, "/mnt/remote"),
            ]
        );
    }

    #[test]
    fn containment_symlinks_relatives_missing_and_siblings() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let state = base.join("srv/sparknest");
        let data = base.join("nvme/sparknest-data");
        let mount = base.join("mnt/sparknest");
        let external = base.join("srv/sparknest-backup");
        let objects = state.join("objects/00");
        let meta = state.join("meta.sqlite");

        fs::create_dir_all(&objects).unwrap();
        fs::create_dir_all(data.join("objects")).unwrap();
        fs::create_dir_all(&mount).unwrap();
        fs::create_dir_all(&external).unwrap();
        fs::write(&meta, b"sqlite").unwrap();
        fs::write(external.join("keep.bin"), b"ok").unwrap();

        let sym_state = base.join("link-to-state");
        let sym_child = base.join("link-to-objects");
        let sym_chain = base.join("link-chain");
        let sym_dangling = base.join("link-dangling-inside-state");
        let sym_parent = base.join("link-to-parent");
        let sym_mount = base.join("link-to-mount");
        let sym_loop_a = base.join("loop-a");
        let sym_loop_b = base.join("loop-b");

        symlink(&state, &sym_state).unwrap();
        symlink(&objects, &sym_child).unwrap();
        symlink(&sym_child, &sym_chain).unwrap();
        symlink(state.join("future/leaf"), &sym_dangling).unwrap();
        symlink(base.join("srv"), &sym_parent).unwrap();
        symlink(&mount, &sym_mount).unwrap();
        symlink(&sym_loop_b, &sym_loop_a).unwrap();
        symlink(&sym_loop_a, &sym_loop_b).unwrap();

        let roots = vec![
            ProtectedRoot::new(ProtectedKind::StateDir, &state),
            ProtectedRoot::new(ProtectedKind::DataDir, &data),
            ProtectedRoot::new(ProtectedKind::Mountpoint, &mount),
        ];

        // Refused: equal, child, file inside, non-existent child, parent, symlinks,
        // symlink + `..`, dangling symlink inside state, symlink loop, mountpoint.
        let refused_cases: Vec<(PathBuf, &Path, &str)> = vec![
            (state.clone(), &base, "state directory"),
            (objects.clone(), &base, "state directory"),
            (meta.clone(), &base, "state directory"),
            (state.join("missing/deep/leaf"), &base, "state directory"),
            (base.join("srv"), &base, "contains"),
            (base.clone(), &base, "contains"),
            (data.clone(), &base, "data directory"),
            (data.join("objects"), &base, "data directory"),
            (base.join("nvme"), &base, "contains"),
            (mount.clone(), &base, "FUSE"),
            (mount.join("hub/model"), &base, "FUSE"),
            (base.join("mnt"), &base, "FUSE"),
            (sym_state.clone(), &base, "state directory"),
            (sym_child.clone(), &base, "state directory"),
            (sym_chain.clone(), &base, "state directory"),
            (sym_child.join(".."), &base, "state directory"),
            (sym_dangling.clone(), &base, "state directory"),
            (sym_parent.clone(), &base, "contains"),
            (sym_mount.clone(), &base, "FUSE"),
            // Relative paths from inside state_dir and sibling dir.
            (PathBuf::from("."), &state, "state directory"),
            (PathBuf::from("./objects/00"), &state, "state directory"),
            (PathBuf::from(".."), &state, "contains"),
            (
                PathBuf::from("../sparknest/meta.sqlite"),
                &external,
                "state directory",
            ),
            (
                PathBuf::from("srv/sparknest/nonexistent"),
                &base,
                "state directory",
            ),
        ];

        for (src, cwd, expect) in &refused_cases {
            let err = check_move_source_exact(src, cwd, &roots)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("refusing import --move") && err.contains(expect),
                "import --move src={} cwd={} -> {err}",
                src.display(),
                cwd.display()
            );

            let hf_err = check_hf_import_move_exact(src, true, cwd, &roots)
                .unwrap_err()
                .to_string();
            assert!(
                hf_err.contains("refusing import --move") && hf_err.contains(expect),
                "hf import --move src={} cwd={} -> {hf_err}",
                src.display(),
                cwd.display()
            );
        }

        // Symlink loop fails closed.
        assert!(matches!(
            check_move_source_exact(&sym_loop_a, &base, &roots),
            Err(NestError::Invalid(_))
        ));
        assert!(matches!(
            check_hf_import_move_exact(&sym_loop_a, true, &base, &roots),
            Err(NestError::Invalid(_))
        ));

        // Non-existent path OUTSIDE protected roots fails closed for both.
        let missing_ext = base.join("does-not-exist");
        assert!(matches!(
            check_move_source_exact(&missing_ext, &base, &roots),
            Err(NestError::Invalid(_))
        ));
        assert!(matches!(
            check_hf_import_move_exact(&missing_ext, true, &base, &roots),
            Err(NestError::Invalid(_))
        ));

        // HF_HOME whose `hub` child is a symlink (live or dangling) to mount or
        // state_dir is refused by `hf import --move` (#1512, #1524), and any
        // leftover `.hub.sparknest-moved-*` tree beside it is named explicitly.
        let hf_home_mnt = base.join("hf-home-sym-mnt");
        fs::create_dir_all(&hf_home_mnt).unwrap();
        let leftover_aside = hf_home_mnt.join(".hub.sparknest-moved-42");
        fs::create_dir_all(&leftover_aside).unwrap();
        symlink(mount.join("hub"), hf_home_mnt.join("hub")).unwrap();
        let hf_mnt_err = check_hf_import_move_exact(&hf_home_mnt, true, &base, &roots)
            .unwrap_err()
            .to_string();
        assert!(
            hf_mnt_err.contains("refusing import --move")
                && hf_mnt_err.contains("FUSE")
                && hf_mnt_err.contains(&leftover_aside.display().to_string()),
            "{hf_mnt_err}"
        );
        let hf_hub_err = check_hf_import_move_exact(&hf_home_mnt.join("hub"), true, &base, &roots)
            .unwrap_err()
            .to_string();
        assert!(
            hf_hub_err.contains("refusing import --move")
                && hf_hub_err.contains(&leftover_aside.display().to_string()),
            "{hf_hub_err}"
        );
        let hf_home_state = base.join("hf-home-sym-state");
        fs::create_dir_all(&hf_home_state).unwrap();
        symlink(&state, hf_home_state.join("hub")).unwrap();
        let hf_state_err = check_hf_import_move_exact(&hf_home_state, true, &base, &roots)
            .unwrap_err()
            .to_string();
        assert!(
            hf_state_err.contains("refusing import --move")
                && hf_state_err.contains("state directory"),
            "{hf_state_err}"
        );
        let hf_home_loop = base.join("hf-home-sym-loop");
        fs::create_dir_all(&hf_home_loop).unwrap();
        symlink(&sym_loop_a, hf_home_loop.join("hub")).unwrap();
        assert!(matches!(
            check_hf_import_move_exact(&hf_home_loop, true, &base, &roots),
            Err(NestError::Invalid(_))
        ));

        // Sibling with shared string prefix (`/srv/sparknest-backup` vs `/srv/sparknest`):
        // succeeds for `import --move`, `hf import --move`, and `hf import` without `--move`.
        let ok = check_move_source_exact(&external, &base, &roots).unwrap();
        assert_eq!(ok, external);
        let hf_ok = check_hf_import_move_source_exact(&external, &base, &roots).unwrap();
        assert_eq!(hf_ok, external);
        assert!(check_hf_import_move_exact(&external, true, &base, &roots).is_ok());
        assert!(check_hf_import_move_exact(&external, false, &base, &roots).is_ok());

        // Relative path to legitimate sibling succeeds.
        let ok_rel =
            check_move_source_exact(Path::new("srv/sparknest-backup"), &base, &roots).unwrap();
        assert_eq!(ok_rel, external);

        // If the configured state_dir path itself is a symlink (`/link-parent/sparknest`
        // -> `/real-parent/sparknest`), moving EITHER parent directory is refused.
        let real_parent = base.join("real-parent");
        let real_state = real_parent.join("sparknest");
        let link_parent = base.join("link-parent");
        let link_state = link_parent.join("sparknest");
        fs::create_dir_all(&real_state).unwrap();
        fs::create_dir_all(&link_parent).unwrap();
        symlink(&real_state, &link_state).unwrap();
        let sym_root = vec![ProtectedRoot::new(ProtectedKind::StateDir, &link_state)];
        for p in [&real_parent, &real_state, &link_parent, &link_state] {
            let err = check_move_source_exact(p, &base, &sym_root)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("refusing import --move") && err.contains("state directory"),
                "{}: {err}",
                p.display()
            );
        }
    }

    #[test]
    fn sparknest_markers_refused_even_without_explicit_roots() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let host_store = base.join("unconfigured-host-store");
        let disk_store = base.join("unconfigured-disk-store");
        fs::create_dir_all(host_store.join("objects/00")).unwrap();
        fs::create_dir_all(disk_store.join("objects/01")).unwrap();
        fs::write(host_store.join(HOST_MARKER), "cluster=c host=1\n").unwrap();
        fs::write(disk_store.join(STORE_MARKER), "cluster=c store=1 name=d\n").unwrap();

        for p in [
            host_store.clone(),
            host_store.join("objects/00"),
            disk_store.clone(),
            disk_store.join("objects/01"),
        ] {
            let err = check_move_source_exact(&p, &base, &[])
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("refusing import --move") && err.contains("SparkNest store"),
                "{}: {err}",
                p.display()
            );
        }

        // Parent directory containing a store with a marker is caught by tree walk.
        let md = fs::metadata(&base).unwrap();
        let err = check_move_tree_with_roots(&base, md.dev(), &[])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("refusing import --move") && err.contains("SparkNest store"),
            "{err}"
        );
    }

    #[test]
    fn unresolvable_protected_roots_and_unreadable_proc_mounts_fail_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let external = base.join("safe-external");
        fs::create_dir_all(&external).unwrap();

        // A protected root pointing at a symlink loop must fail closed rather
        // than being silently dropped.
        let loop_a = base.join("root-loop-a");
        let loop_b = base.join("root-loop-b");
        symlink(&loop_b, &loop_a).unwrap();
        symlink(&loop_a, &loop_b).unwrap();
        let loop_roots = vec![ProtectedRoot::new(ProtectedKind::StateDir, &loop_a)];

        let err = check_move_source_exact(&external, &base, &loop_roots)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("refusing import --move") && err.contains("cannot resolve protected"),
            "{err}"
        );
        let hf_err = check_hf_import_move_exact(&external, true, &base, &loop_roots)
            .unwrap_err()
            .to_string();
        assert!(
            hf_err.contains("refusing import --move")
                && hf_err.contains("cannot resolve protected"),
            "{hf_err}"
        );

        // An empty protected root path also fails closed.
        let empty_roots = vec![ProtectedRoot::new(ProtectedKind::StateDir, "")];
        let err = check_move_source_exact(&external, &base, &empty_roots)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("refusing import --move") && err.contains("cannot resolve protected"),
            "{err}"
        );

        // An unreadable mount table fails closed rather than returning empty.
        let missing_mounts = base.join("no-such-proc-mounts");
        let err = read_fuse_mounts_from(&missing_mounts)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("refusing import --move") && err.contains("cannot verify active FUSE"),
            "{err}"
        );
    }
}
