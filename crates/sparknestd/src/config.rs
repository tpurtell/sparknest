//! `node.toml`: identity, cluster membership, listeners, paths.

use anyhow::{Context, Result, bail};
use nest_types::NodeId;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub node: NodeSection,
    pub cluster: ClusterSection,
    #[serde(default)]
    pub fabric: FabricSection,
    #[serde(default)]
    pub fuse: FuseSection,
    #[serde(default)]
    pub hf: HfSection,
    #[serde(default)]
    pub push: PushSection,
}

/// Push loads (ADR-063): the socket engines connect to.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushSection {
    /// `@name` for an abstract socket (reachable from containers sharing
    /// the host's network namespace), else a path. Empty: no push.
    #[serde(default = "default_push_socket")]
    pub socket: String,
}

fn default_push_socket() -> String {
    nest_push::proto::SOCKET.to_string()
}

impl Default for PushSection {
    fn default() -> Self {
        PushSection {
            socket: default_push_socket(),
        }
    }
}

/// Hugging Face: where HF_HOME lives in the namespace. Point HF_HOME at the
/// same path under the mount (e.g. /mnt/sparknest/hf-home); huggingface_hub
/// keeps its cache in `<home>/hub`, and also writes tokens and the Xet
/// cache under HF_HOME, which is why it is a directory of its own and not
/// the namespace root.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HfSection {
    #[serde(default = "default_hf_home")]
    pub home: String,
}

impl Default for HfSection {
    fn default() -> Self {
        HfSection {
            home: default_hf_home(),
        }
    }
}

fn default_hf_home() -> String {
    "/hf-home".into()
}

impl HfSection {
    /// The hub cache inside HF_HOME, as a namespace path.
    pub fn hub(&self) -> String {
        format!("{}/hub", self.home.trim_end_matches('/'))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeSection {
    pub id: NodeId,
    pub name: String,
    /// Root of all node-local state: databases, Raft log, snapshots,
    /// usage, backups, sockets; and the objects too unless `data_dir`
    /// names a folder for them.
    pub state_dir: PathBuf,
    /// Where this host keeps its copies (`objects/`, `staging/`) when not
    /// in `state_dir` (ADR-094): bulk data on its own disks, everything
    /// else on the state dir's. Free space, the data reserve and the disk
    /// read rate are those of this folder. It must carry this host's
    /// marker (`.sparknest-host`, written on a start without `data_dir`):
    /// a folder without it (an unmounted disk) is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<PathBuf>,
    /// Copies written into each of this host's disks at once (default 8,
    /// for SSDs). On spinning disks 2: each file lands in long runs and
    /// the disk never waits for the network.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_transfers: Option<usize>,
    /// Where the filesystem is mounted. Omit to run without a mount
    /// (metadata/data service only).
    pub mountpoint: Option<PathBuf>,
    /// Control-plane listener: Raft RPC, data-service control, fabric bootstrap.
    pub listen: SocketAddr,
    /// Management API listener on the network (bearer auth). The Unix
    /// socket `<state_dir>/api.sock` is always served.
    pub api_listen: Option<SocketAddr>,
    /// Space object data must leave free on its filesystem (the data
    /// dir's), for metadata and the Raft log when they share it (writes
    /// past it get ENOSPC).
    #[serde(default = "default_reserve_gib")]
    pub data_reserve_gib: u64,
    /// `fabric` (default) or `offgrid`: a host reaching the cluster over
    /// the LAN only (ADR-047). It joins as a learner, dials the members
    /// listed here at their LAN addresses and keeps those connections
    /// open, and reads its own copies first.
    #[serde(default)]
    pub role: Role,
    /// Where TCP lanes to off-grid hosts are accepted (ADR-048); defaults
    /// to `listen` with the port plus 2.
    #[serde(default)]
    pub lanes_listen: Option<SocketAddr>,
    /// TCP lanes this host keeps to each host it dials (off-grid hosts).
    #[serde(default = "default_lanes")]
    pub lanes: usize,
    /// Standby TCP lanes between fabric hosts on the LAN (ADR-057), used
    /// when the RDMA link to the peer is down; dialled by the lower id of
    /// each pair, to members with a `lan` address. 0: none.
    #[serde(default = "default_lanes_fabric")]
    pub lanes_fabric: usize,
    /// RDMA counters as JSON over HTTP (ADR-051); loopback only. The
    /// binary stream is always at `<state_dir>/run/rdma-counters.sock` (ADR-052).
    #[serde(default = "default_counters_listen")]
    pub counters_listen: Option<SocketAddr>,
}

fn default_counters_listen() -> Option<SocketAddr> {
    Some(SocketAddr::from(([127, 0, 0, 1], 7403)))
}

fn default_lanes() -> usize {
    4
}

fn default_lanes_fabric() -> usize {
    1
}

impl NodeSection {
    /// The folder holding this host's objects and staging.
    pub fn data_dir(&self) -> &Path {
        self.data_dir.as_deref().unwrap_or(&self.state_dir)
    }

    /// True when the objects live apart from the state dir.
    pub fn split(&self) -> bool {
        self.data_dir
            .as_deref()
            .is_some_and(|d| d != self.state_dir)
    }

    pub fn lanes_listen(&self) -> SocketAddr {
        self.lanes_listen
            .unwrap_or_else(|| port_plus_2(self.listen))
    }
}

pub(crate) fn port_plus_2(a: SocketAddr) -> SocketAddr {
    SocketAddr::new(a.ip(), a.port().wrapping_add(2))
}

/// Where a host sits (ADR-047).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// On the RDMA fabric; votes.
    #[default]
    Fabric,
    /// LAN only; a Raft learner that dials out.
    Offgrid,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterSection {
    /// Distinguishes clusters sharing hosts (e.g. `trial` vs `prod`).
    pub name: String,
    /// File holding the shared secret for control-plane authentication.
    pub secret_file: PathBuf,
    /// Initial membership used only to bootstrap a brand-new cluster.
    pub members: Vec<Member>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub id: NodeId,
    pub name: String,
    pub addr: SocketAddr,
    #[serde(default = "default_true")]
    pub voter: bool,
    /// Its TCP lanes address, when it is not `addr` with the port plus 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lanes: Option<SocketAddr>,
    /// Its 10G LAN address (port as `addr`): the standby for the control
    /// connection and data lanes when the fabric fails (ADR-057). Fabric
    /// hosts only; an off-grid host's `addr` already is a LAN address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lan: Option<SocketAddr>,
}

impl Member {
    pub fn lanes(&self) -> SocketAddr {
        self.lanes.unwrap_or_else(|| port_plus_2(self.addr))
    }

    /// Its standby lanes address on the LAN: `lan` with the port plus 2.
    pub fn lan_lanes(&self) -> Option<SocketAddr> {
        self.lan.map(port_plus_2)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FabricSection {
    #[serde(default)]
    pub mode: FabricMode,
    /// Optional verbs device / netdev / address filter (e.g. `["mlx5_0"]`).
    #[serde(default)]
    pub devices: Vec<String>,
    /// Deprecated: the incast cap as a count of 4 MiB chunks (read as
    /// `inflight_mib = 4 × max_inflight`). 0: unset.
    #[serde(default)]
    pub max_inflight: u32,
    /// Remote reads outstanding at once from this host, MiB (the incast
    /// cap). 0: 2 ms of this host's links, at least 64 MiB.
    #[serde(default)]
    pub inflight_mib: u64,
    /// The TOS byte on this host's RDMA packets (ADR-084): 72 (DSCP 18,
    /// SparkNest's own class) unless set; 0 sends them unmarked. Every host
    /// should agree, and the fabric be tuned for it (`docs/LOSSLESS.md`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traffic_class: Option<u8>,
}

impl FabricSection {
    /// The TOS byte for RDMA packets.
    pub fn traffic_class(&self) -> u8 {
        self.traffic_class.unwrap_or(nest_fabric::TRAFFIC_CLASS)
    }

    /// The incast cap in bytes (0: the fabric's default).
    pub fn inflight_bytes(&self) -> u64 {
        match (self.inflight_mib, self.max_inflight) {
            (0, 0) => 0,
            (0, n) => n as u64 * (4 << 20),
            (m, _) => m << 20,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum FabricMode {
    /// RDMA when both ends can, TCP otherwise.
    #[default]
    Auto,
    Rdma,
    Tcp,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FuseSection {
    #[serde(default = "default_true")]
    pub allow_other: bool,
    /// Kernel entry/attr cache TTL in milliseconds.
    #[serde(default = "default_ttl_ms")]
    pub ttl_ms: u64,
    /// FUSE over io_uring when the kernel offers it (Linux 6.14+ with
    /// `fuse.enable_uring=1`); otherwise /dev/fuse, with a warning.
    #[serde(default = "default_true")]
    pub io_uring: bool,
    /// Mount even if the mountpoint directory has files in it (they would be
    /// hidden under the mount). Off: such a mount is refused and reported.
    #[serde(default)]
    pub allow_nonempty: bool,
    /// Move files written into the bare mountpoint aside and import them into
    /// /.lost+found/<run>/<host>/unmounted/ instead of refusing to mount
    /// (up to 16 GiB / 200k entries).
    #[serde(default = "default_true")]
    pub rescue_unmounted: bool,
    /// Whether a sealed file with a local copy is handed to the kernel:
    /// "always" or "never" ("sole" is read as "always" since ADR-065: the
    /// daemon no longer spreads a local file's reads over other copies).
    #[serde(default)]
    pub passthrough: nest_data::Passthrough,
    /// Retired (ADR-065): reads are no longer spread by the daemon's
    /// readahead. Accepted so existing configs load.
    #[serde(default = "default_true")]
    pub balance_reads: bool,
}

impl Default for FuseSection {
    fn default() -> Self {
        Self {
            allow_other: true,
            ttl_ms: default_ttl_ms(),
            io_uring: true,
            allow_nonempty: false,
            rescue_unmounted: true,
            passthrough: Default::default(),
            balance_reads: true,
        }
    }
}

fn default_reserve_gib() -> u64 {
    4
}

fn default_true() -> bool {
    true
}
fn default_ttl_ms() -> u64 {
    1000
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let cfg: Config =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        let mut ids: Vec<_> = self.cluster.members.iter().map(|m| m.id).collect();
        ids.sort();
        ids.dedup();
        if ids.len() != self.cluster.members.len() {
            bail!("duplicate node ids in cluster.members");
        }
        if self.node.id.0 == 0 {
            bail!("node.id must be non-zero");
        }
        if self.node.disk_transfers == Some(0) {
            bail!("node.disk_transfers must be at least 1");
        }
        if let Some(a) = self.node.counters_listen
            && !a.ip().is_loopback()
        {
            bail!(
                "node.counters_listen must be a loopback address (got {a}): the counters are unauthenticated"
            );
        }
        if self.node.role == Role::Offgrid {
            if self
                .cluster
                .members
                .iter()
                .any(|m| m.id == self.node.id && m.voter)
            {
                bail!(
                    "an off-grid host (node.role = \"offgrid\") cannot be a voter: set voter = false"
                );
            }
            if !self.cluster.members.iter().any(|m| m.id != self.node.id) {
                bail!(
                    "an off-grid host needs the fabric hosts in cluster.members, at their LAN addresses"
                );
            }
        }
        // sockaddr_un holds 108 bytes including the terminating NUL.
        let sock = self.api_socket();
        if sock.as_os_str().len() >= 108 {
            bail!(
                "node.state_dir is too long for the management socket {} (Unix socket paths are limited to 107 bytes)",
                sock.display()
            );
        }
        Ok(())
    }

    pub fn api_socket(&self) -> PathBuf {
        self.node.state_dir.join("api.sock")
    }

    /// The RDMA counters stream (ADR-051).
    pub fn counters_socket(&self) -> PathBuf {
        self.node.state_dir.join("run").join("rdma-counters.sock")
    }
}

/// Compare this host's `node.toml` voters against the running cluster's
/// committed Raft voters (`id -> BasicNode.addr`). Returns `None` when they
/// agree (or before a cluster has any voters), else a concise summary of the
/// drift (#1429).
///
/// Fabric hosts compare both voter ids and fabric addresses; off-grid hosts
/// list voters at their LAN addresses, so they compare voter ids only.
pub fn voter_config_drift(cfg: &Config, raft_voters: &BTreeMap<u64, String>) -> Option<String> {
    if raft_voters.is_empty() {
        return None;
    }
    let cfg_voters: BTreeMap<u64, String> = cfg
        .cluster
        .members
        .iter()
        .filter(|m| m.voter)
        .map(|m| (m.id.0, m.addr.to_string()))
        .collect();
    let cfg_ids: BTreeSet<u64> = cfg_voters.keys().copied().collect();
    let raft_ids: BTreeSet<u64> = raft_voters.keys().copied().collect();
    let missing: Vec<u64> = raft_ids.difference(&cfg_ids).copied().collect();
    let extra: Vec<u64> = cfg_ids.difference(&raft_ids).copied().collect();
    let mut changed: Vec<String> = Vec::new();
    if cfg.node.role == Role::Fabric {
        for (&id, raft_addr) in raft_voters {
            if let Some(cfg_addr) = cfg_voters.get(&id)
                && cfg_addr != raft_addr
            {
                changed.push(format!("{id}: node.toml={cfg_addr} cluster={raft_addr}"));
            }
        }
    }
    if missing.is_empty() && extra.is_empty() && changed.is_empty() {
        return None;
    }
    let mut parts = Vec::new();
    if !missing.is_empty() {
        parts.push(format!("missing voters {missing:?}"));
    }
    if !extra.is_empty() {
        parts.push(format!("stale voters {extra:?}"));
    }
    if !changed.is_empty() {
        parts.push(format!("address mismatch [{}]", changed.join(", ")));
    }
    Some(parts.join("; "))
}

/// Rewrite only the `members = [...]` block inside `[cluster]` of a
/// `node.toml` string to match `voters`, validating the resulting `Config`
/// before returning (#1429).
pub fn sync_voters_text(text: &str, voters: &[nest_place::admin::VoterEntry]) -> Result<String> {
    if voters.is_empty() {
        bail!("refusing to write empty voter list to node.toml");
    }
    let cur: Config = toml::from_str(text).context("parsing current node.toml")?;
    let existing: HashMap<u64, &Member> = cur.cluster.members.iter().map(|m| (m.id.0, m)).collect();
    let mut sorted = voters.to_vec();
    sorted.sort_by_key(|v| v.id);
    let mut lines = Vec::with_capacity(sorted.len() + 3);
    lines.push("members = [".to_string());
    for v in &sorted {
        let prev = existing.get(&v.id).copied();
        let lanes = prev.and_then(|m| m.lanes);
        let name = if v.name.is_empty() || v.name == format!("node{}", v.id) {
            prev.map(|m| m.name.as_str()).unwrap_or(&v.name)
        } else {
            v.name.as_str()
        };
        if cur.node.role == Role::Offgrid {
            let addr = match v.lan.as_deref() {
                Some(l) => l.to_string(),
                None => match prev.filter(|m| m.voter) {
                    Some(m) => m.addr.to_string(),
                    None => bail!(
                        "no LAN address known for voter {name} (id {}); update this off-grid host's node.toml manually",
                        v.id
                    ),
                },
            };
            let mut row = format!("  {{ id = {}, name = {:?}, addr = {:?}", v.id, name, addr);
            if let Some(l) = lanes {
                row.push_str(&format!(", lanes = {:?}", l.to_string()));
            }
            row.push_str(" },");
            lines.push(row);
        } else {
            let lan = v
                .lan
                .clone()
                .or_else(|| prev.and_then(|m| m.lan).map(|a| a.to_string()));
            let mut row = format!("  {{ id = {}, name = {:?}, addr = {:?}", v.id, name, v.addr);
            if let Some(l) = lanes {
                row.push_str(&format!(", lanes = {:?}", l.to_string()));
            }
            if let Some(l) = lan {
                row.push_str(&format!(", lan = {:?}", l));
            }
            row.push_str(" },");
            lines.push(row);
        }
    }
    if cur.node.role == Role::Offgrid
        && let Some(self_entry) = cur
            .cluster
            .members
            .iter()
            .find(|m| m.id == cur.node.id && !m.voter)
    {
        let mut row = format!(
            "  {{ id = {}, name = {:?}, addr = {:?}, voter = false",
            self_entry.id.0,
            self_entry.name,
            self_entry.addr.to_string()
        );
        if let Some(l) = self_entry.lanes {
            row.push_str(&format!(", lanes = {:?}", l.to_string()));
        }
        row.push_str(" },");
        lines.push(row);
    }
    lines.push("]".to_string());
    let updated = replace_members_block(text, &lines.join("\n"))?;
    let parsed: Config = toml::from_str(&updated).context("validating updated node.toml")?;
    parsed
        .validate()
        .context("validating updated node.toml constraints")?;
    Ok(updated)
}

/// Process-wide lock serializing read-modify-write-rename updates to
/// `node.toml` so overlapping syncs in one daemon cannot race or lose updates.
static SYNC_VOTERS_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
static SYNC_VOTERS_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Removes the temporary file on drop unless disarmed after a successful
/// `rename` onto the destination path.
struct TempFileGuard(Option<PathBuf>);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// Atomically rewrite `cluster.members` in `path` to match `voters`, leaving
/// the file untouched if unchanged or invalid (#1429). Serializes overlapping
/// syncs with a process-wide mutex, creates a unique temp file per call with
/// `O_CREAT | O_EXCL`, syncs the temp file before renaming, and syncs the
/// parent directory after so neither concurrent syncs nor a power cut can
/// leave an empty or torn `node.toml`.
pub fn sync_voters_file(path: &Path, voters: &[nest_place::admin::VoterEntry]) -> Result<()> {
    use std::io::Write;
    #[cfg(unix)]
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    let _guard = SYNC_VOTERS_LOCK.lock();
    let current =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let updated = sync_voters_text(&current, voters)?;
    if updated == current {
        return Ok(());
    }
    let perms = std::fs::metadata(path).ok().map(|m| m.permissions());
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("node.toml");
    let pid = std::process::id();

    let mut opened = None;
    for _ in 0..64 {
        let seq = SYNC_VOTERS_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nonce: u64 = rand::random();
        let candidate = parent.join(format!(".{name}.tmp.{pid}.{seq}.{nonce:016x}"));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        if let Some(ref p) = perms {
            opts.mode(p.mode());
        }
        match opts.open(&candidate) {
            Ok(f) => {
                opened = Some((candidate, f));
                break;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("creating temp file for {}", path.display()));
            }
        }
    }
    let (tmp_path, mut f) = opened.ok_or_else(|| {
        anyhow::anyhow!(
            "failed to create unique temp file for {} after 64 attempts",
            path.display()
        )
    })?;
    let mut tmp_guard = TempFileGuard(Some(tmp_path.clone()));

    let write_and_rename = || -> std::io::Result<()> {
        if let Some(p) = perms {
            f.set_permissions(p)?;
        }
        f.write_all(updated.as_bytes())?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp_path, path)?;
        // Temp file now lives at `path`; disarm cleanup before syncing `parent`.
        tmp_guard.0 = None;
        std::fs::File::open(parent)?.sync_all()?;
        Ok(())
    };
    write_and_rename().with_context(|| format!("writing {}", path.display()))?;
    Ok(())
}

/// Replace the `members = [...]` assignment inside `[cluster]`.
fn replace_members_block(text: &str, replacement: &str) -> Result<String> {
    let mut in_cluster = false;
    let mut start = None;
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        if trimmed.starts_with('[') && !trimmed.starts_with("[[") {
            let header = trimmed.split('#').next().unwrap_or("").trim();
            if header == "[cluster]" {
                in_cluster = true;
            } else if in_cluster {
                break;
            }
        } else if in_cluster
            && let Some(rest) = trimmed.strip_prefix("members")
            && rest.trim_start().starts_with('=')
        {
            start = Some(offset);
            break;
        }
        offset += line.len();
    }
    let Some(start) = start else {
        bail!("no `members = [...]` entry found in [cluster]");
    };
    let bytes = text.as_bytes();
    let mut i = start;
    while i < bytes.len() && bytes[i] != b'[' {
        i += 1;
    }
    if i >= bytes.len() {
        bail!("unterminated `members` array in [cluster]");
    }
    let mut depth = 0usize;
    let mut in_str = false;
    let mut esc = false;
    let mut in_comment = false;
    let mut end = None;
    while i < bytes.len() {
        let b = bytes[i];
        if in_comment {
            if b == b'\n' {
                in_comment = false;
            }
        } else if in_str {
            if esc {
                esc = false;
            } else if b == b'\\' {
                esc = true;
            } else if b == b'"' {
                in_str = false;
            }
        } else {
            match b {
                b'"' => in_str = true,
                b'#' => in_comment = true,
                b'[' => depth += 1,
                b']' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        end = Some(i + 1);
                        break;
                    }
                }
                _ => {}
            }
        }
        i += 1;
    }
    let Some(end) = end else {
        bail!("unclosed `members = [...]` array in [cluster]");
    };
    let mut out = String::with_capacity(text.len() + replacement.len());
    out.push_str(&text[..start]);
    out.push_str(replacement);
    out.push_str(&text[end..]);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offgrid_sample_parses_and_offgrid_hosts_cannot_vote() {
        let text = include_str!("../../../packaging/config/node-offgrid.toml.sample");
        let cfg: Config = toml::from_str(text).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.node.role, Role::Offgrid);
        let voting = text.replace(
            r#"addr = "172.22.2.7:7400", voter = false"#,
            r#"addr = "172.22.2.7:7400""#,
        );
        let cfg: Config = toml::from_str(&voting).unwrap();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn members_may_name_a_lan_standby() {
        let text = include_str!("../../../packaging/config/node.toml.sample");
        let cfg: Config = toml::from_str(text).unwrap();
        let ostrich = &cfg.cluster.members[1];
        assert_eq!(ostrich.lan, Some("172.22.2.1:7410".parse().unwrap()));
        assert_eq!(
            ostrich.lan_lanes(),
            Some("172.22.2.1:7412".parse().unwrap())
        );
        assert_eq!(cfg.node.lanes_fabric, 1);
        // A 0.4 config (no `lan`) still parses, and writes none back.
        let old = r#"
            [node]
            id = 1
            name = "a"
            state_dir = "/tmp/x"
            listen = "10.55.0.22:7400"
            [cluster]
            name = "c"
            secret_file = "/tmp/s"
            members = [{ id = 1, name = "a", addr = "10.55.0.22:7400" }]
        "#;
        let cfg: Config = toml::from_str(old).unwrap();
        assert_eq!(cfg.cluster.members[0].lan, None);
        assert!(!toml::to_string(&cfg).unwrap().contains("lan ="));
    }

    #[test]
    fn rdma_traffic_is_marked_dscp_18_unless_set() {
        let base = r#"
            [node]
            id = 1
            name = "a"
            state_dir = "/tmp/x"
            listen = "10.55.0.22:7400"
            [cluster]
            name = "c"
            secret_file = "/tmp/s"
            members = [{ id = 1, name = "a", addr = "10.55.0.22:7400" }]
        "#;
        let cfg: Config = toml::from_str(base).unwrap();
        assert_eq!(cfg.fabric.traffic_class(), 18 << 2);
        assert!(!toml::to_string(&cfg).unwrap().contains("traffic_class"));
        let off: Config =
            toml::from_str(&format!("{base}\n[fabric]\ntraffic_class = 0\n")).unwrap();
        assert_eq!(off.fabric.traffic_class(), 0);
    }

    #[test]
    fn sample_config_parses() {
        let text = include_str!("../../../packaging/config/node.toml.sample");
        let cfg: Config = toml::from_str(text).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.cluster.members.len(), 7);
    }

    #[test]
    fn voter_config_drift_detects_missing_extra_and_changed_addresses() {
        let fabric_text = r#"
            [node]
            id = 1
            name = "raptor"
            state_dir = "/tmp/x"
            listen = "0.0.0.0:7400"
            [cluster]
            name = "c"
            secret_file = "/tmp/s"
            members = [
              { id = 1, name = "raptor", addr = "10.55.0.22:7400", lan = "172.22.2.12:7400" },
              { id = 2, name = "ostrich", addr = "10.55.0.1:7400", lan = "172.22.2.1:7400" },
              { id = 3, name = "dodo", addr = "10.55.0.2:7400", lan = "172.22.2.2:7400" },
            ]
        "#;
        let fabric: Config = toml::from_str(fabric_text).unwrap();
        // Empty Raft membership (pre-bootstrap): no warning.
        assert_eq!(voter_config_drift(&fabric, &BTreeMap::new()), None);
        // Exact match: no warning.
        let exact: BTreeMap<u64, String> = [
            (1, "10.55.0.22:7400".into()),
            (2, "10.55.0.1:7400".into()),
            (3, "10.55.0.2:7400".into()),
        ]
        .into();
        assert_eq!(voter_config_drift(&fabric, &exact), None);
        // Promoted voter 8, removed voter 3, changed address on 2.
        let drifted: BTreeMap<u64, String> = [
            (1, "10.55.0.22:7400".into()),
            (2, "10.55.0.99:7400".into()),
            (8, "10.55.0.8:7400".into()),
        ]
        .into();
        let msg = voter_config_drift(&fabric, &drifted).unwrap();
        assert!(msg.contains("missing voters [8]"), "{msg}");
        assert!(msg.contains("stale voters [3]"), "{msg}");
        assert!(
            msg.contains("2: node.toml=10.55.0.1:7400 cluster=10.55.0.99:7400"),
            "{msg}"
        );

        // Off-grid host lists voters at their LAN addresses: matching voter ids
        // must NOT warn even though Raft stores fabric addresses.
        let offgrid_text = r#"
            [node]
            id = 8
            name = "kakapo"
            role = "offgrid"
            state_dir = "/tmp/x"
            listen = "0.0.0.0:7400"
            [cluster]
            name = "c"
            secret_file = "/tmp/s"
            members = [
              { id = 1, name = "raptor", addr = "172.22.2.12:7400" },
              { id = 2, name = "ostrich", addr = "172.22.2.1:7400" },
              { id = 3, name = "dodo", addr = "172.22.2.2:7400" },
            ]
        "#;
        let offgrid: Config = toml::from_str(offgrid_text).unwrap();
        assert_eq!(voter_config_drift(&offgrid, &exact), None);
        let msg = voter_config_drift(&offgrid, &drifted).unwrap();
        assert!(msg.contains("missing voters [8]"), "{msg}");
        assert!(msg.contains("stale voters [3]"), "{msg}");
        assert!(!msg.contains("address mismatch"), "{msg}");
    }

    #[test]
    fn sync_voters_updates_fabric_and_offgrid_configs_preserving_settings() {
        use nest_place::admin::VoterEntry;
        let fabric_in = "# Keep this header\n\
[node]\n\
id = 1\n\
name = \"raptor\"\n\
state_dir = \"/tmp/x\"\n\
listen = \"0.0.0.0:7400\"\n\
\n\
[cluster]\n\
name = \"sparknest\"\n\
secret_file = \"/tmp/s\"\n\
members = [\n\
  { id = 1, name = \"raptor\", addr = \"10.55.0.22:7400\", lan = \"172.22.2.12:7400\" },\n\
  { id = 2, name = \"ostrich\", addr = \"10.55.0.1:7400\", lanes = \"10.55.0.1:7402\", lan = \"172.22.2.1:7400\" },\n\
  { id = 3, name = \"dodo\", addr = \"10.55.0.2:7400\", lan = \"172.22.2.2:7400\" },\n\
]\n\
\n\
[fabric]\n\
mode = \"auto\"\n";
        // Remove 3, promote 8 (with recorded LAN addr); 1 and 2 have no Raft
        // lan@<id> record so their existing node.toml `lan` and `lanes` stay.
        let voters = vec![
            VoterEntry {
                id: 1,
                name: "raptor".into(),
                addr: "10.55.0.22:7400".into(),
                lan: None,
            },
            VoterEntry {
                id: 2,
                name: "ostrich".into(),
                addr: "10.55.0.1:7400".into(),
                lan: None,
            },
            VoterEntry {
                id: 8,
                name: "kakapo".into(),
                addr: "10.55.0.8:7400".into(),
                lan: Some("172.22.2.7:7400".into()),
            },
        ];
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.toml");
        std::fs::write(&path, fabric_in).unwrap();
        sync_voters_file(&path, &voters).unwrap();
        let after = std::fs::read_to_string(&path).unwrap();
        assert!(after.starts_with("# Keep this header\n"), "{after}");
        assert!(after.contains("[fabric]\nmode = \"auto\"\n"), "{after}");
        let cfg = Config::load(&path).unwrap();
        let ids: Vec<u64> = cfg.cluster.members.iter().map(|m| m.id.0).collect();
        assert_eq!(ids, [1, 2, 8]);
        assert_eq!(
            cfg.cluster.members[0].lan,
            Some("172.22.2.12:7400".parse().unwrap())
        );
        assert_eq!(
            cfg.cluster.members[1].lanes,
            Some("10.55.0.1:7402".parse().unwrap())
        );
        assert_eq!(
            cfg.cluster.members[2].lan,
            Some("172.22.2.7:7400".parse().unwrap())
        );
        // Second call is an exact no-op, and no temp files are left behind.
        sync_voters_file(&path, &voters).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), after);
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .collect();
        assert!(leftovers.is_empty(), "stray temp files: {leftovers:?}");

        // Off-grid node.toml uses LAN addresses and preserves its own voter=false entry.
        let og_in = "[node]\n\
id = 10\n\
name = \"cassowary\"\n\
role = \"offgrid\"\n\
state_dir = \"/tmp/x\"\n\
listen = \"0.0.0.0:7400\"\n\
\n\
[cluster]\n\
name = \"sparknest\"\n\
secret_file = \"/tmp/s\"\n\
members = [\n\
  { id = 1, name = \"raptor\", addr = \"172.22.2.12:7400\" },\n\
  { id = 2, name = \"ostrich\", addr = \"172.22.2.1:7400\" },\n\
  { id = 3, name = \"dodo\", addr = \"172.22.2.2:7400\" },\n\
  { id = 10, name = \"cassowary\", addr = \"172.22.2.8:7400\", voter = false },\n\
]\n";
        let og_out = sync_voters_text(og_in, &voters).unwrap();
        let og_cfg: Config = toml::from_str(&og_out).unwrap();
        og_cfg.validate().unwrap();
        let addrs: Vec<(u64, String, bool)> = og_cfg
            .cluster
            .members
            .iter()
            .map(|m| (m.id.0, m.addr.to_string(), m.voter))
            .collect();
        assert_eq!(
            addrs,
            vec![
                (1, "172.22.2.12:7400".into(), true),
                (2, "172.22.2.1:7400".into(), true),
                (8, "172.22.2.7:7400".into(), true),
                (10, "172.22.2.8:7400".into(), false),
            ]
        );

        // Off-grid refuses a newly promoted voter with no known LAN address
        // (never silently writes a fabric IP into an off-grid node.toml).
        let no_lan = vec![
            voters[0].clone(),
            VoterEntry {
                id: 9,
                name: "mystery".into(),
                addr: "10.55.0.9:7400".into(),
                lan: None,
            },
        ];
        assert!(sync_voters_text(og_in, &no_lan).is_err());
    }

    #[test]
    fn sync_voters_file_handles_overlapping_concurrent_syncs_without_corruption() {
        use nest_place::admin::VoterEntry;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Barrier};

        let initial = "# Header comment\n\
[node]\n\
id = 1\n\
name = \"raptor\"\n\
state_dir = \"/tmp/x\"\n\
listen = \"0.0.0.0:7400\"\n\
\n\
[cluster]\n\
name = \"sparknest\"\n\
secret_file = \"/tmp/s\"\n\
members = [\n\
  { id = 1, name = \"raptor\", addr = \"10.55.0.22:7400\", lan = \"172.22.2.12:7400\" },\n\
  { id = 2, name = \"ostrich\", addr = \"10.55.0.1:7400\", lanes = \"10.55.0.1:7402\", lan = \"172.22.2.1:7400\" },\n\
  { id = 3, name = \"dodo\", addr = \"10.55.0.2:7400\", lan = \"172.22.2.2:7400\" },\n\
]\n\
\n\
[fabric]\n\
mode = \"auto\"\n";

        let set_a = Arc::new(vec![
            VoterEntry {
                id: 1,
                name: "raptor".into(),
                addr: "10.55.0.22:7400".into(),
                lan: None,
            },
            VoterEntry {
                id: 2,
                name: "ostrich".into(),
                addr: "10.55.0.1:7400".into(),
                lan: None,
            },
            VoterEntry {
                id: 3,
                name: "dodo".into(),
                addr: "10.55.0.2:7400".into(),
                lan: Some("172.22.2.2:7400".into()),
            },
        ]);
        let set_b = Arc::new(vec![
            VoterEntry {
                id: 1,
                name: "raptor".into(),
                addr: "10.55.0.22:7400".into(),
                lan: None,
            },
            VoterEntry {
                id: 2,
                name: "ostrich".into(),
                addr: "10.55.0.1:7400".into(),
                lan: None,
            },
            VoterEntry {
                id: 8,
                name: "kakapo".into(),
                addr: "10.55.0.8:7400".into(),
                lan: Some("172.22.2.7:7400".into()),
            },
        ]);

        let dir = tempfile::tempdir().unwrap();
        let path = Arc::new(dir.path().join("node.toml"));
        std::fs::write(path.as_ref(), initial).unwrap();

        let writers = 8usize;
        let readers = 2usize;
        let iters = 30usize;
        let start = Arc::new(Barrier::new(writers + readers));
        let done = Arc::new(AtomicBool::new(false));

        let mut writer_handles = Vec::with_capacity(writers);
        for tid in 0..writers {
            let p = path.clone();
            let a = set_a.clone();
            let b = set_b.clone();
            let start = start.clone();
            writer_handles.push(std::thread::spawn(move || {
                start.wait();
                for iter in 0..iters {
                    let voters = if (tid + iter) % 2 == 0 { &a } else { &b };
                    sync_voters_file(&p, voters)
                        .unwrap_or_else(|e| panic!("writer {tid} iter {iter} failed: {e:#}"));
                    // Every completed call leaves valid, non-truncated TOML on disk.
                    let text = std::fs::read_to_string(&*p).unwrap();
                    let cfg: Config = toml::from_str(&text)
                        .unwrap_or_else(|e| panic!("corrupt node.toml after write: {e}\n{text}"));
                    cfg.validate().unwrap();
                    let ids: Vec<u64> = cfg.cluster.members.iter().map(|m| m.id.0).collect();
                    assert!(
                        ids == [1, 2, 3] || ids == [1, 2, 8],
                        "unexpected member ids: {ids:?}"
                    );
                }
            }));
        }

        let mut reader_handles = Vec::with_capacity(readers);
        for _ in 0..readers {
            let p = path.clone();
            let start = start.clone();
            let done = done.clone();
            reader_handles.push(std::thread::spawn(move || {
                start.wait();
                while !done.load(Ordering::Acquire) {
                    let text = std::fs::read_to_string(&*p).unwrap();
                    let cfg: Config = toml::from_str(&text)
                        .unwrap_or_else(|e| panic!("corrupt node.toml during read: {e}\n{text}"));
                    cfg.validate().unwrap();
                    assert!(text.starts_with("# Header comment\n"), "{text}");
                    assert!(text.contains("[fabric]\nmode = \"auto\"\n"), "{text}");
                    let ids: Vec<u64> = cfg.cluster.members.iter().map(|m| m.id.0).collect();
                    assert!(
                        ids == [1, 2, 3] || ids == [1, 2, 8],
                        "unexpected concurrent member ids: {ids:?}"
                    );
                }
            }));
        }

        for h in writer_handles {
            h.join().unwrap();
        }
        done.store(true, Ordering::Release);
        for h in reader_handles {
            h.join().unwrap();
        }

        // Final deterministic write converges cleanly and leaves zero temp files.
        sync_voters_file(&path, &set_b).unwrap();
        let final_cfg = Config::load(&path).unwrap();
        let final_ids: Vec<u64> = final_cfg.cluster.members.iter().map(|m| m.id.0).collect();
        assert_eq!(final_ids, [1, 2, 8]);
        assert_eq!(
            final_cfg.cluster.members[1].lanes,
            Some("10.55.0.1:7402".parse().unwrap())
        );

        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .collect();
        assert!(leftovers.is_empty(), "stray temp files: {leftovers:?}");
    }
}
