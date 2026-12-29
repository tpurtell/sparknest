//! The management API (ADR-006): HTTP+JSON served by every daemon on a
//! local Unix socket (`<state_dir>/api.sock`, mode 0600). The `nest` CLI
//! and (later) the web UI use only this.
//!
//! Paths in requests are namespace paths ("/hub/...") or paths under this
//! node's mountpoint, which are translated.

pub mod counters;
mod events;
mod transfer;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use nest_data::Vfs;
use nest_meta::{SealPolicy, query};
use nest_place::import::{ImportOptions, SealMode};
use nest_place::placer::semver;
use nest_place::selector::{self, Manifest};
use nest_place::{Placer, RuleSpec, Selector};
use nest_types::{FileKind, GenState, NestError, StoreId};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Clone)]
pub struct Api {
    pub vfs: Arc<Vfs>,
    /// Push loads (ADR-063), for status.
    pub push: Option<Arc<nest_data::push::Push>>,
    pub placer: Arc<Placer>,
    pub mountpoint: Option<String>,
    pub hub: String,
    /// Bearer token for the network listener (and the web UI).
    pub web_token: String,
    /// Network listener address, if any (for `nest ui`).
    pub web_addr: Option<std::net::SocketAddr>,
    /// This host's name (for lost+found).
    pub host: String,
    /// Live updates for web UI subscribers.
    pub events: Arc<events::Events>,
    /// Hub refs already read, by file and version (`hub_refs`).
    pub refs_cache: Arc<RefsCache>,
}

/// Each hub ref's commit against the version of its file that held it,
/// and how many refs have been read through the VFS (for tests).
#[derive(Default)]
pub struct RefsCache {
    known: std::sync::Mutex<HashMap<nest_types::FileId, (RefVersion, String)>>,
    reads: std::sync::atomic::AtomicU64,
}

/// A file's generation, size, mtime and ctime: any change to it, made on
/// any host, changes one of them.
type RefVersion = (u64, u64, i64, i64);

impl RefsCache {
    pub fn reads(&self) -> u64 {
        self.reads.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// The web/API bearer token: HMAC of a fixed label under the cluster secret,
/// so every node accepts the same token and it never equals the secret.
pub fn web_token(secret: &[u8]) -> String {
    use hmac::Mac;
    let mut m = hmac::Hmac::<sha2::Sha256>::new_from_slice(secret).expect("any key length");
    m.update(b"sparknest-web-v1");
    m.finalize()
        .into_bytes()
        .iter()
        .take(20)
        .map(|b| format!("{b:02x}"))
        .collect()
}

const INDEX_HTML: &str = include_str!("../web/index.html");

/// Which web UI this daemon serves: a page that reconnects to a daemon
/// serving another reloads itself rather than run stale code against it.
pub(crate) fn ui_id() -> &'static str {
    static ID: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    ID.get_or_init(|| {
        use sha2::Digest;
        sha2::Sha256::digest(INDEX_HTML.as_bytes())
            .iter()
            .take(8)
            .map(|b| format!("{b:02x}"))
            .collect()
    })
}

#[derive(Debug)]
pub(crate) struct ApiError(pub(crate) StatusCode, pub(crate) String);

impl From<NestError> for ApiError {
    fn from(e: NestError) -> Self {
        let code = match &e {
            NestError::NotFound => StatusCode::NOT_FOUND,
            NestError::Exists | NestError::Stale | NestError::Busy(_) => StatusCode::CONFLICT,
            NestError::Invalid(_)
            | NestError::NotDir
            | NestError::IsDir
            | NestError::NameTooLong => StatusCode::BAD_REQUEST,
            NestError::NotPermitted(_) => StatusCode::FORBIDDEN,
            NestError::NoQuorum | NestError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        ApiError(code, e.to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

pub(crate) type R<T> = Result<Json<T>, ApiError>;

pub(crate) fn bad(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, msg.into())
}

impl Api {
    /// Namespace path for a namespace path or a path under our mountpoint.
    pub(crate) fn ns(&self, p: &str) -> String {
        if let Some(mp) = &self.mountpoint {
            let mp = mp.trim_end_matches('/');
            if let Some(rest) = p.strip_prefix(mp)
                && (rest.is_empty() || rest.starts_with('/'))
            {
                return if rest.is_empty() {
                    "/".into()
                } else {
                    rest.to_string()
                };
            }
        }
        p.to_string()
    }

    fn selector(&self, s: &str) -> Result<Selector, ApiError> {
        let s = if s.starts_with('/') {
            self.ns(s)
        } else {
            s.to_string()
        };
        Selector::parse(&s, &self.hub).map_err(bad)
    }

    /// A selector as typed, with mountpoint paths mapped into the namespace.
    fn selector_string(&self, s: &str) -> String {
        if s.starts_with('/') {
            self.ns(s)
        } else {
            s.to_string()
        }
    }

    pub(crate) fn conn(&self) -> Result<rusqlite::Connection, ApiError> {
        self.vfs
            .data()
            .meta()
            .open_reader()
            .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
    }
}

pub fn router(api: Api) -> Router {
    Router::new()
        .route("/v1/status", get(status))
        .route("/v1/ls", get(ls))
        .route("/v1/seal", post(seal))
        .route("/v1/rm", post(remove))
        .route("/v1/fsck", post(fsck))
        .route("/v1/seal-policy", post(seal_policy))
        .route(
            "/v1/passthrough",
            get(get_passthrough).post(set_passthrough),
        )
        .route("/v1/where", get(where_))
        .route("/v1/replicate", post(replicate))
        .route("/v1/evict", post(evict))
        .route("/v1/small-files", get(small_files).post(repair_small_files))
        .route("/v1/rules", get(rules))
        .route("/v1/rules/{name}", put(set_rule).delete(delete_rule))
        .route("/v1/reconcile", post(reconcile))
        .route("/v1/jobs", get(jobs))
        .route("/v1/jobs/{id}", get(job))
        .route("/v1/jobs/{id}/cancel", post(cancel_job))
        .route("/v1/import", post(import))
        .route("/v1/stores", get(stores).post(add_store))
        .route("/v1/stores/adopt", post(adopt_store))
        .route("/v1/disks", get(disks).post(add_disk))
        .route("/v1/disks/{name}", delete(remove_disk))
        .route("/v1/disks/{name}/drain", post(drain_disk))
        .route("/v1/disks/{host}/new-files", put(set_new_files))
        .route("/v1/offload", post(offload))
        .route("/v1/plans", post(make_plan))
        .route("/v1/plans/{id}", get(get_plan))
        .route("/v1/plans/{id}/select", post(select_plan))
        .route("/v1/plans/{id}/apply", post(apply_plan))
        .route("/v1/groups", get(groups))
        .route("/v1/groups/{name}", put(set_group).delete(delete_group))
        .route("/v1/settings", get(settings))
        .route(
            "/v1/settings/{name}",
            put(set_setting).delete(reset_setting),
        )
        .route("/v1/backups", get(backups).post(backup_create))
        .route("/v1/backups/{id}/restore", post(backup_restore))
        .route("/v1/backups/{id}", axum::routing::delete(backup_delete))
        .route("/v1/backups/meta", post(meta_snapshot))
        .route("/v1/hf", get(hf_repos))
        .route("/v1/hf/detail", get(hf_detail))
        .route("/v1/hf/import", post(hf_import))
        .route("/v1/hf/remove", post(hf_remove))
        .route("/v1/hf/share", post(hf_share))
        .route("/v1/hf/repair", post(hf_repair))
        .route("/v1/hf/prune", post(hf_prune))
        .route("/v1/hf/refs", get(hf_refs))
        .route("/v1/hf/search", get(hf_search))
        .route("/v1/hf/size", get(hf_size))
        .route("/v1/hf/download", post(hf_download))
        .route("/v1/logs", get(logs))
        .route("/v1/space/tree", get(space_tree))
        .route("/v1/download", get(transfer::download))
        .route("/v1/ws", get(events::ws))
        .route(
            "/v1/upload",
            put(transfer::upload).layer(axum::extract::DefaultBodyLimit::disable()),
        )
        .route("/v1/mkdir", post(transfer::mkdir))
        .route("/v1/drop-caches", post(drop_caches))
        .route("/v1/web", get(web_info))
        .route("/v1/cluster", get(cluster))
        .route("/v1/cluster/raft", get(cluster_raft))
        .route("/v1/net", get(net))
        .route("/v1/push", get(push_status))
        .route("/v1/push/loads", get(push_loads))
        .route("/v1/push/loads/{group}", get(push_load))
        .route("/v1/cluster/remove", post(cluster_remove))
        .route("/v1/cluster/role", post(cluster_role))
        .route("/v1/cluster/add", post(cluster_add))
        .route("/v1/cluster/sync-configs", post(cluster_sync_configs))
        .route("/v1/cluster/activate-listings", post(activate_listings))
        .route("/v1/cluster/release", post(cluster_release))
        .with_state(api)
}

/// Serve the web UI and the token-protected API on a TCP listener.
pub async fn serve_tcp(api: Api, addr: std::net::SocketAddr) -> anyhow::Result<()> {
    use axum::middleware::{self, Next};
    let token = api.web_token.clone();
    let protected = router(api).layer(middleware::from_fn(
        move |req: axum::extract::Request, next: Next| {
            let token = token.clone();
            async move {
                let ok = req
                    .headers()
                    .get(axum::http::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v.strip_prefix("Bearer ").is_some_and(|t| t == token))
                    // A download link and a WebSocket cannot send a
                    // header: they may carry the token in the query.
                    || (matches!(req.uri().path(), "/v1/download" | "/v1/ws")
                        && req.uri().query().is_some_and(|q| {
                            q.split('&').any(|kv| kv.strip_prefix("token=") == Some(token.as_str()))
                        }));
                if ok {
                    next.run(req).await
                } else {
                    (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({ "error": "missing or wrong token" })),
                    )
                        .into_response()
                }
            }
        },
    ));
    let app = Router::new()
        .route("/", get(|| async { axum::response::Html(INDEX_HTML) }))
        .merge(protected);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "web UI and API listening");
    axum::serve(listener, app).await?;
    Ok(())
}

/// Serve on a Unix socket until the task is dropped.
pub async fn serve_unix(api: Api, path: std::path::PathBuf) -> anyhow::Result<()> {
    let _ = std::fs::remove_file(&path);
    let listener = tokio::net::UnixListener::bind(&path)?;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    tracing::info!(socket = %path.display(), "management API listening");
    axum::serve(listener, router(api)).await?;
    Ok(())
}

/// Push loads this host takes part in, and what it has sent (ADR-063).
async fn push_status(State(api): State<Api>) -> R<serde_json::Value> {
    let Some(p) = &api.push else {
        return Ok(Json(json!({"groups": [], "rdma_slots": 0, "rpc_slots": 0})));
    };
    let st = p.stats();
    Ok(Json(json!({
        "groups": p
            .groups()
            .into_iter()
            .map(|(g, role)| json!({"group": g, "role": role}))
            .collect::<Vec<_>>(),
        "rdma_slots": st.rdma_slots,
        "rpc_slots": st.rpc_slots,
    })))
}

/// Every host's recent push loads (ADR-063), newest first, without their
/// time bins.
async fn push_loads(State(api): State<Api>) -> R<serde_json::Value> {
    let v = api.placer.push_loads(None).await?;
    let loads: Vec<_> = v.iter().map(|r| r.json()).collect();
    Ok(Json(json!({ "loads": loads })))
}

/// One push load with its time bins: bytes from each source to each rank.
async fn push_load(
    State(api): State<Api>,
    axum::extract::Path(group): axum::extract::Path<u64>,
) -> R<serde_json::Value> {
    let v = api.placer.push_loads(Some(group)).await?;
    match v.into_iter().find(|r| r.group == group) {
        Some(r) => Ok(Json(r.json())),
        None => Err(ApiError(StatusCode::NOT_FOUND, "no such load".into())),
    }
}

async fn status(State(api): State<Api>) -> R<serde_json::Value> {
    Ok(Json(status_json(&api).await?))
}

pub(crate) async fn status_json(api: &Api) -> Result<serde_json::Value, ApiError> {
    status_json_with(api, api.placer.status().await?).await
}

/// For live views: busy hosts answer from their last report.
pub(crate) async fn status_json_live(api: &Api) -> Result<serde_json::Value, ApiError> {
    status_json_with(api, api.placer.status_live().await?).await
}

async fn status_json_with(
    api: &Api,
    nodes: Vec<nest_place::placer::NodeStatus>,
) -> Result<serde_json::Value, ApiError> {
    let d = api.vfs.data();
    let t = api.vfs.statfs().map(|(_, n)| n).unwrap_or(0);
    Ok(json!({
        "me": d.id(),
        // This host serves: caught up, admitted after any recovery, lease valid.
        "serving": d.caught_up() && d.lease_valid(),
        "leader": d.meta().leader(),
        "listing_ids_active": d.with_reader(nest_meta::query::listing_ids_enabled).map_err(|e| NestError::Io(e.to_string()))?,
        "applied": d.meta().applied_index(),
        "mountpoint": api.mountpoint,
        "entries": t,
        "nodes": nodes,
        "rules": api.placer.rules()?.len(),
    }))
}

#[derive(Deserialize)]
struct PathQ {
    path: String,
}

#[derive(Serialize)]
struct LsEntry {
    name: String,
    kind: FileKind,
    size: u64,
    sealed: bool,
    writing_on: Option<String>,
    hosts: Vec<String>,
    target: Option<String>,
}

async fn ls(State(api): State<Api>, Query(q): Query<PathQ>) -> R<serde_json::Value> {
    let path = api.ns(&q.path);
    // Store ids to names: nodes' live stores and archive stores.
    let mut names: HashMap<u64, String> = api
        .placer
        .places()?
        .into_iter()
        .map(|h| (h.node.0, h.name))
        .collect();
    names.extend(
        api.placer
            .archive_stores()?
            .into_iter()
            .map(|(id, name, _)| (id.0, name)),
    );
    let at = path.clone();
    let list = move |c: &rusqlite::Connection| list(c, &at, &names);
    let entries = api.vfs.data().walk(list).await?;
    Ok(Json(json!({ "path": path, "entries": entries })))
}

/// The entries of the directory at `path`, or the file there.
fn list(
    c: &rusqlite::Connection,
    path: &str,
    names: &HashMap<u64, String>,
) -> nest_types::NestResult<Vec<LsEntry>> {
    let sql = |e: rusqlite::Error| NestError::Io(e.to_string());
    let (id, _) = selector::resolve_path(c, path)?;
    let host = |n: u64| names.get(&n).cloned().unwrap_or_else(|| format!("node{n}"));
    let entry = |name: String, a: nest_types::FileAttr| -> nest_types::NestResult<LsEntry> {
        let hosts = query::replicas(c, a.id)
            .map_err(sql)?
            .into_iter()
            .filter(|r| r.generation == a.generation)
            .map(|r| host(r.store.0))
            .collect();
        Ok(LsEntry {
            name,
            kind: a.kind,
            size: a.size,
            sealed: a.sealed,
            writing_on: (a.gen_state == GenState::Owned)
                .then(|| host(a.owner.map(|o| o.0).unwrap_or(0))),
            hosts,
            target: query::readlink(c, a.id)
                .ok()
                .flatten()
                .map(|t| String::from_utf8_lossy(&t).into_owned()),
        })
    };
    let a = query::getattr(c, id)
        .map_err(sql)?
        .ok_or(NestError::NotFound)?;
    let mut out = Vec::new();
    if a.kind == FileKind::Directory {
        let mut after = 0;
        loop {
            let batch = query::readdir(c, id, after, 1024).map_err(sql)?;
            if batch.is_empty() {
                break;
            }
            for (cookie, e) in batch {
                after = cookie;
                if let Some(ea) = query::getattr(c, e.id).map_err(sql)? {
                    out.push(entry(String::from_utf8_lossy(&e.name).into_owned(), ea)?);
                }
            }
        }
    } else {
        out.push(entry(path.rsplit('/').next().unwrap_or("").to_string(), a)?);
    }
    Ok(out)
}

#[derive(Deserialize)]
struct FsckReq {
    /// Apply the standard, non-destructive resolutions.
    #[serde(default)]
    repair: bool,
    #[serde(default)]
    deep: bool,
    /// With `deep`: hash copies already verified again.
    #[serde(default)]
    recheck: bool,
}

/// Check this host's objects against the metadata (ADR-026).
async fn fsck(State(api): State<Api>, Json(r): Json<FsckReq>) -> R<serde_json::Value> {
    use nest_data::fsck::{FsckOptions, Orphans};
    let rep = api
        .vfs
        .fsck(&FsckOptions {
            repair: r.repair,
            // Never delete what might be the only copy of data the metadata
            // forgot: keep it in lost+found.
            orphans: if r.repair {
                Orphans::Quarantine
            } else {
                Orphans::Report
            },
            deep: r.deep,
            recheck: r.recheck,
            settle_owned: false,
            min_age: std::time::Duration::from_secs(600),
            host: api.host.clone(),
            stamp: nest_data::fsck::stamp_now(),
        })
        .await?;
    Ok(Json(serde_json::json!({
        "host": api.host,
        "objects": rep.objects,
        "hashed": rep.hashed,
        "already_verified": rep.already_verified,
        "lost": rep.lost(),
        "findings": rep.findings,
    })))
}

#[derive(Deserialize)]
struct RmReq {
    path: String,
    #[serde(default)]
    recursive: bool,
    #[serde(default)]
    dry_run: bool,
}

/// Remove a file or (recursive) a tree, many entries per commit.
async fn remove(State(api): State<Api>, Json(r): Json<RmReq>) -> R<serde_json::Value> {
    let path = api.ns(&r.path);
    // A hub repo's weights are in the shared store, not under its folder:
    // removing the folder would leave them, unlinked (ADR-079). Such
    // deletes go through hf, which removes the blobs no other repo uses.
    if !r.dry_run
        && let Some(repo) = hub_repo_dir(&api.hub, &path)
    {
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!(
                "{path} is a Hugging Face repo: delete it as a model (POST /v1/hf/remove {{\"targets\": [\"{repo}\"]}}, `nest hf rm {repo}`, or Delete model in the UI) so its shared blobs go too"
            ),
        ));
    }
    let name = path
        .rsplit('/')
        .find(|c| !c.is_empty())
        .ok_or_else(|| NestError::Invalid("refusing to remove the root".into()))?
        .as_bytes()
        .to_vec();
    let (_, parent) = selector::resolve_path(&api.conn()?, &path)?;
    let before = if r.dry_run {
        Default::default()
    } else {
        api.placer.rules_alive().await
    };
    let rep = api
        .vfs
        .remove_tree(parent, &name, r.recursive, r.dry_run)
        .await?;
    let mut v = serde_json::to_value(rep).unwrap_or_default();
    // Rules on what was removed have nothing left to hold.
    if !r.dry_run {
        v["rules_removed"] = json!(api.placer.drop_rules_gone(&before).await);
    }
    // A dry run tells the caller to delete a repo as a model instead.
    if let Some(repo) = hub_repo_dir(&api.hub, &path) {
        v["hub_repo"] = json!(repo);
    }
    Ok(Json(v))
}

/// The selector (`hf:org/name`, `hf-dataset:org/name`) of the hub repo
/// whose folder `path` is, or which `path` contains (a hub of its own
/// included); `None` for anything else, files inside a repo among them.
fn hub_repo_dir(hub: &str, path: &str) -> Option<String> {
    let path = path.trim_end_matches('/');
    let (dir, name) = path.rsplit_once('/')?;
    // The hub itself, or a tree holding it: every repo would lose its
    // blobs' links at once.
    let hub = hub.trim_end_matches('/');
    if hub == path || hub.starts_with(&format!("{path}/")) {
        return Some(hub.to_string());
    }
    if dir.trim_end_matches('/') != hub {
        return None;
    }
    if let Some(r) = name.strip_prefix("models--") {
        Some(format!("hf:{}", r.replacen("--", "/", 1)))
    } else {
        name.strip_prefix("datasets--")
            .map(|r| format!("hf-dataset:{}", r.replacen("--", "/", 1)))
    }
}

#[derive(Deserialize)]
struct SealReq {
    path: String,
    #[serde(default = "yes")]
    sealed: bool,
    #[serde(default)]
    recursive: bool,
}

fn yes() -> bool {
    true
}

async fn seal(State(api): State<Api>, Json(r): Json<SealReq>) -> R<serde_json::Value> {
    let path = api.ns(&r.path);
    let m: Manifest = if r.recursive {
        let at = path.clone();
        let tree = move |c: &rusqlite::Connection| selector::resolve_tree(c, &at);
        api.vfs.data().walk(tree).await?
    } else {
        let (id, _) = selector::resolve_path(&api.conn()?, &path)?;
        Manifest {
            entries: vec![selector::Entry {
                file: id,
                generation: Default::default(),
                size: 0,
                stable: true,
                path: path.clone(),
            }],
            dangling: vec![],
        }
    };
    let mut changed = 0;
    let mut errors = Vec::new();
    for e in m.entries {
        match api.vfs.seal(e.file, r.sealed).await {
            Ok(_) => changed += 1,
            Err(err) => errors.push(format!("{}: {err}", e.path)),
        }
    }
    Ok(Json(json!({ "changed": changed, "errors": errors })))
}

#[derive(Deserialize)]
struct PassthroughReq {
    /// A path (file or tree) or hf:org/name.
    selector: String,
    /// Always passthrough where a complete local copy exists, or back to
    /// each host's policy.
    always: bool,
}

/// The distinct files a selector names.
async fn selected_files(api: &Api, selector: &str) -> Result<Vec<selector::Entry>, ApiError> {
    let sel = api.selector(selector)?;
    let mut entries = api.placer.manifest(&sel).await?.entries;
    entries.sort_by_key(|e| e.file);
    entries.dedup_by_key(|e| e.file);
    Ok(entries)
}

/// Refuse a new kind of log entry until every host runs a version that
/// decodes it (ADR-018): an older host would stop applying the log.
async fn require_every_host_upgraded(api: &Api, what: &str) -> Result<(), ApiError> {
    let mine = env!("CARGO_PKG_VERSION");
    let behind: Vec<String> = api
        .placer
        .status()
        .await?
        .into_iter()
        .filter_map(|n| match &n.info {
            Some(i) if semver(&i.version) >= semver(mine) => None,
            Some(i) => Some(format!("{} runs {}", n.name, i.version)),
            None => Some(format!("{} does not answer", n.name)),
        })
        .collect();
    if behind.is_empty() {
        return Ok(());
    }
    Err(ApiError(
        StatusCode::CONFLICT,
        format!(
            "{what} needs every host on {mine} or later first: {}",
            behind.join(", ")
        ),
    ))
}

/// Mark files always passthrough on hosts with a complete local copy
/// (ADR-053), or return them to each host's policy.
async fn set_passthrough(
    State(api): State<Api>,
    Json(r): Json<PassthroughReq>,
) -> R<serde_json::Value> {
    require_every_host_upgraded(&api, "marking files passthrough").await?;
    let entries = selected_files(&api, &r.selector).await?;
    let mut changed = 0;
    let mut errors = Vec::new();
    for chunk in entries.chunks(512) {
        let cmds = chunk
            .iter()
            .map(|e| nest_meta::Command::SetPassthrough {
                file: e.file,
                always: r.always,
            })
            .collect();
        let nest_meta::Reply::Batch(results) = api
            .vfs
            .data()
            .meta()
            .propose(nest_meta::Command::Batch(cmds))
            .await?
        else {
            return Err(NestError::Io("unexpected reply".into()).into());
        };
        for (res, e) in results.into_iter().zip(chunk) {
            match res {
                Ok(_) => changed += 1,
                Err(err) => errors.push(format!("{}: {err}", e.path)),
            }
        }
    }
    Ok(Json(
        json!({ "files": entries.len(), "changed": changed, "errors": errors }),
    ))
}

/// How many of a selector's files are marked always passthrough.
async fn get_passthrough(State(api): State<Api>, Query(q): Query<DetailQ>) -> R<serde_json::Value> {
    let entries = selected_files(&api, &q.selector).await?;
    let files = entries.len();
    let marked = move |c: &rusqlite::Connection| {
        let mut always = 0;
        for e in &entries {
            let hints = query::read_hints(c, e.file).map_err(|e| NestError::Io(e.to_string()))?;
            always += usize::from(hints.1);
        }
        Ok(always)
    };
    let always = api.vfs.data().walk(marked).await?;
    Ok(Json(json!({ "files": files, "always": always })))
}

#[derive(Deserialize)]
struct PolicyReq {
    path: String,
    policy: SealPolicy,
}

async fn seal_policy(State(api): State<Api>, Json(r): Json<PolicyReq>) -> R<serde_json::Value> {
    let path = api.ns(&r.path);
    let (id, _) = selector::resolve_path(&api.conn()?, &path)?;
    api.vfs
        .data()
        .meta()
        .propose(nest_meta::Command::SetSealPolicy {
            dir: id,
            policy: r.policy,
            now: nest_types::Timestamp::now(),
        })
        .await?;
    Ok(Json(json!({ "path": path, "policy": r.policy })))
}

#[derive(Deserialize)]
struct WhereQ {
    selector: String,
    #[serde(default)]
    hosts: Option<String>,
}

fn split_hosts(h: &Option<String>) -> Vec<String> {
    h.as_deref()
        .map(|s| {
            s.split(',')
                .filter(|x| !x.is_empty())
                .map(String::from)
                .collect()
        })
        .unwrap_or_default()
}

async fn where_(State(api): State<Api>, Query(q): Query<WhereQ>) -> R<serde_json::Value> {
    let sel = api.selector(&q.selector)?;
    let (m, ready) = api.placer.readiness(&sel, &split_hosts(&q.hosts)).await?;
    let m = Arc::new(m);
    let unreachable: Vec<_> = api
        .placer
        .unreachable(&m)
        .await?
        .into_iter()
        .map(|(path, on)| json!({ "path": path, "on": on }))
        .collect();
    Ok(Json(json!({
        "selector": sel.describe(),
        "unreachable": unreachable,
        "files": m.entries.len(),
        "bytes": m.bytes(),
        "writing": m.entries.iter().filter(|e| !e.stable).count(),
        "dangling": m.dangling,
        "hosts": ready,
    })))
}

#[derive(Deserialize)]
struct PlaceReq {
    selector: String,
    hosts: Vec<String>,
    #[serde(default = "par")]
    parallel: usize,
}

fn par() -> usize {
    8
}

async fn replicate(State(api): State<Api>, Json(r): Json<PlaceReq>) -> R<serde_json::Value> {
    let sel = api.selector(&r.selector)?;
    let job = api.placer.replicate(sel, r.hosts, r.parallel).await?;
    Ok(Json(json!({ "job": job })))
}

async fn evict(State(api): State<Api>, Json(r): Json<PlaceReq>) -> R<serde_json::Value> {
    let sel = api.selector(&r.selector)?;
    let reports = api.placer.evict(&sel, &r.hosts).await?;
    Ok(Json(json!({ "hosts": reports })))
}

#[derive(Deserialize)]
struct SmallQ {
    /// Files listed at most; 0: all.
    #[serde(default)]
    limit: usize,
}

/// The small hub files that lack copies (ADR-103).
async fn small_files(
    State(api): State<Api>,
    Query(q): Query<SmallQ>,
) -> R<nest_place::small::SmallFiles> {
    Ok(Json(api.placer.small_files(q.limit).await?))
}

async fn repair_small_files(State(api): State<Api>) -> R<serde_json::Value> {
    Ok(Json(json!({ "job": api.placer.repair_small_files() })))
}

async fn rules(State(api): State<Api>) -> R<serde_json::Value> {
    let mut rules = Vec::new();
    for (name, spec, rev) in api.placer.rules()? {
        // What it covers, for people: the models, files and bytes (a rule
        // on one shared-store blob names the models linking to it).
        // Gone: what it names no longer exists (deleted outside
        // sparknest's own deletes, which remove such rules); it holds
        // nothing and plans pass over it. Checked live, not cached.
        let live = api.placer.rule_manifest(&spec.selector).await;
        let gone = matches!(live, Ok(None));
        let summary = if gone {
            json!({ "error": "holds nothing: what it names is gone" })
        } else {
            selection_summary(&api, &spec.selector.describe(), live.ok().flatten())
                .await
                .unwrap_or_else(|| json!({ "error": "selection not found" }))
        };
        rules.push(json!({ "name": name, "selector": spec.selector.describe(), "hosts": spec.hosts, "auto": spec.auto, "revision": rev, "gone": gone, "summary": summary }));
    }
    Ok(Json(json!({ "rules": rules })))
}

/// The repos (`org/name`) these namespace paths belong to: from a
/// `models--org--name` component, or for a shared-store blob
/// (`.../blobs/xx/<hash>`) the repos whose snapshots link to it.
fn models_of<'a>(c: &rusqlite::Connection, paths: impl Iterator<Item = &'a str>) -> Vec<String> {
    let repo_in = |p: &str| {
        p.split('/').find_map(|seg| {
            seg.strip_prefix("models--")
                .or_else(|| seg.strip_prefix("datasets--"))
                .map(|r| r.replacen("--", "/", 1))
        })
    };
    let mut out = std::collections::BTreeSet::new();
    let mut blobs = std::collections::HashSet::new();
    for p in paths {
        if let Some(r) = repo_in(p) {
            out.insert(r);
            continue;
        }
        let mut up = p.rsplit('/');
        if let (Some(blob), Some(_), Some("blobs")) = (up.next(), up.next(), up.next())
            && blob.len() >= 40
        {
            blobs.insert(blob.as_bytes());
        }
    }
    if blobs.is_empty() {
        return out.into_iter().collect();
    }
    for link in query::links_to(c, &blobs).unwrap_or_default() {
        if let Some(r) = query::path_of(c, link)
            .ok()
            .flatten()
            .and_then(|lp| repo_in(&String::from_utf8_lossy(&lp)))
        {
            out.insert(r);
        }
    }
    out.into_iter().collect()
}

#[derive(Deserialize)]
struct RuleReq {
    selector: String,
    hosts: Vec<String>,
    #[serde(default)]
    auto: bool,
}

async fn set_rule(
    State(api): State<Api>,
    Path(name): Path<String>,
    Json(r): Json<RuleReq>,
) -> R<serde_json::Value> {
    let spec = RuleSpec {
        selector: api.selector(&r.selector)?,
        hosts: r.hosts,
        auto: r.auto,
    };
    let rev = api.placer.set_rule(&name, &spec).await?;
    Ok(Json(json!({ "name": name, "revision": rev })))
}

async fn delete_rule(State(api): State<Api>, Path(name): Path<String>) -> R<serde_json::Value> {
    api.placer.delete_rule(&name).await?;
    Ok(Json(json!({ "deleted": name })))
}

#[derive(Deserialize)]
struct ReconcileReq {
    #[serde(default)]
    name: Option<String>,
    #[serde(default = "par")]
    parallel: usize,
}

async fn reconcile(State(api): State<Api>, Json(r): Json<ReconcileReq>) -> R<serde_json::Value> {
    let jobs = api.placer.reconcile(r.name.as_deref(), r.parallel).await?;
    Ok(Json(json!({ "jobs": jobs })))
}

async fn jobs(State(api): State<Api>) -> R<serde_json::Value> {
    let jobs = api.placer.all_jobs().await;
    let mut out = Vec::with_capacity(jobs.len());
    for j in jobs {
        let mut v = serde_json::to_value(&j).map_err(|e| bad(e.to_string()))?;
        if let Some(sel) = j.what.strip_prefix("replicate ")
            && let Some(sum) = selection_summary(&api, sel, None).await
        {
            v["summary"] = sum;
        }
        out.push(v);
    }
    Ok(Json(json!({ "jobs": out })))
}

/// What a selection covers, for people (`models`, `files`, `bytes`, and
/// every `paths`), remembered by its text: jobs ask for the same ones every
/// few seconds and a finished job's selection is what it was. `live`: what
/// it covers now, if the caller has just looked.
async fn selection_summary(
    api: &Api,
    sel: &str,
    live: Option<Manifest>,
) -> Option<serde_json::Value> {
    type Cache = std::sync::Mutex<HashMap<String, (std::time::Instant, serde_json::Value)>>;
    static CACHE: std::sync::OnceLock<Cache> = std::sync::OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    if let Some((at, v)) = cache.lock().unwrap_or_else(|e| e.into_inner()).get(sel)
        && at.elapsed() < std::time::Duration::from_secs(300)
    {
        return Some(v.clone());
    }
    let m = match live {
        Some(m) => m,
        None => api.placer.manifest(&api.selector(sel).ok()?).await.ok()?,
    };
    let sum = move |c: &rusqlite::Connection| {
        Ok(json!({
            "files": m.entries.len(),
            "bytes": m.bytes(),
            "models": models_of(c, m.entries.iter().map(|e| e.path.as_str())),
            "paths": m.entries.iter().map(|e| &e.path).collect::<Vec<_>>(),
        }))
    };
    let v = api.vfs.data().walk(sum).await.ok()?;
    let mut g = cache.lock().unwrap_or_else(|e| e.into_inner());
    if g.len() > 512 {
        g.retain(|_, (at, _)| at.elapsed() < std::time::Duration::from_secs(300));
    }
    g.insert(sel.to_string(), (std::time::Instant::now(), v.clone()));
    Some(v)
}

async fn job(State(api): State<Api>, Path(id): Path<u64>) -> R<serde_json::Value> {
    let j = api
        .placer
        .find_job(id)
        .await
        .ok_or(ApiError(StatusCode::NOT_FOUND, format!("no job {id}")))?;
    Ok(Json(
        json!({ "job": j, "import": api.placer.import_progress(id) }),
    ))
}

#[derive(Deserialize)]
struct ImportReq {
    src: String,
    dst: String,
    #[serde(default)]
    r#move: bool,
    #[serde(default)]
    seal: Option<SealMode>,
    /// Copy files that cannot be hard-linked (another filesystem).
    #[serde(default)]
    copy: bool,
}

async fn import(State(api): State<Api>, Json(r): Json<ImportReq>) -> R<serde_json::Value> {
    let src: std::path::PathBuf = r.src.into();
    if r.r#move {
        let roots = nest_place::import::protected_roots(&api.vfs, api.mountpoint.as_deref());
        let check = src.clone();
        tokio::task::spawn_blocking(move || {
            nest_place::import::check_move_source_with_roots(&check, &roots)
        })
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    }
    let opts = ImportOptions {
        src,
        dst: api.ns(&r.dst),
        r#move: r.r#move,
        seal: r.seal.unwrap_or(SealMode::Auto),
        copy: r.copy,
    };
    Ok(Json(json!({ "job": api.placer.import(opts) })))
}

#[derive(Deserialize)]
struct DropCachesReq {
    /// Hosts or @groups; every node when empty.
    #[serde(default)]
    hosts: Vec<String>,
}

/// Drop the clean page cache on hosts (benchmarks).
async fn drop_caches(State(api): State<Api>, Json(r): Json<DropCachesReq>) -> R<serde_json::Value> {
    let out: Vec<_> = api
        .placer
        .drop_caches(&r.hosts)
        .await?
        .into_iter()
        .map(|(h, r)| match r {
            Ok(m) => json!({ "host": h, "ok": true, "message": m }),
            Err(e) => json!({ "host": h, "ok": false, "message": e }),
        })
        .collect();
    Ok(Json(json!({ "hosts": out })))
}

#[derive(Deserialize)]
struct HfImportReq {
    src: String,
    #[serde(default)]
    r#move: bool,
    /// The `hf` program to finalize with; absent: mirror snapshots offline.
    hf: Option<String>,
    #[serde(default = "yes")]
    copy: bool,
    /// Place each blob on the host with the most free space.
    #[serde(default)]
    spread: bool,
    /// Put the blobs in this archive store (this node must be a gateway).
    #[serde(default)]
    archive: Option<String>,
}

async fn hf_import(State(api): State<Api>, Json(r): Json<HfImportReq>) -> R<serde_json::Value> {
    let src: std::path::PathBuf = r.src.into();
    let mount_hub = api
        .mountpoint
        .as_ref()
        .map(|m| std::path::Path::new(m).join(api.hub.trim_start_matches('/')));
    if r.r#move {
        let mut roots = nest_place::import::protected_roots(&api.vfs, api.mountpoint.as_deref());
        if let Some(mh) = &mount_hub {
            roots.push(nest_types::move_guard::ProtectedRoot::new(
                nest_types::move_guard::ProtectedKind::Mountpoint,
                mh.clone(),
            ));
        }
        let check = src.clone();
        let res = tokio::task::spawn_blocking(move || {
            nest_types::move_guard::check_hf_import_move_source_with_roots(&check, &roots)
        })
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        if let Err(err) = res {
            return Err(match err {
                NestError::Invalid(msg) => ApiError(StatusCode::BAD_REQUEST, msg),
                other => ApiError::from(other),
            });
        }
        if mount_hub.is_none() {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "--move leaves a link to sparknest's hub behind, so this node must have its mount"
                    .into(),
            ));
        }
    }
    let opts = nest_place::hfimport::HfImportOptions {
        src,
        hub: api.hub.clone(),
        mount_hub,
        hf: r.hf.map(Into::into),
        r#move: r.r#move,
        copy: r.copy,
        spread: r.spread,
        archive: r.archive.filter(|a| !a.is_empty()),
    };
    if let Some(a) = &opts.archive {
        if opts.spread {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "--archive and --spread do not go together".into(),
            ));
        }
        api.placer.archive_here(a)?;
    }
    Ok(Json(json!({ "job": api.placer.hf_import(opts) })))
}

#[derive(Deserialize)]
struct HfRemoveReq {
    /// Repos: `org/name`, `hf:org/name`, `model/org/name`, `dataset/org/name`.
    targets: Vec<String>,
    /// Only report what would go (hf's dry run), synchronously.
    #[serde(default)]
    dry_run: bool,
    /// The `hf` program; absent: found on this node.
    hf: Option<String>,
}

/// Delete Hugging Face repos properly: `hf cache rm` on sparknest's hub
/// (through this node's mount), which knows the hub's shared blobs.
async fn hf_remove(State(api): State<Api>, Json(r): Json<HfRemoveReq>) -> R<serde_json::Value> {
    let mount_hub = api
        .mountpoint
        .as_ref()
        .map(|m| std::path::Path::new(m).join(api.hub.trim_start_matches('/')))
        .ok_or_else(|| ApiError(StatusCode::CONFLICT, "this node has no mount".into()))?;
    let hf =
        r.hf.map(std::path::PathBuf::from)
            .or_else(nest_place::hfimport::find_hf)
            .ok_or_else(|| {
                ApiError(
                    StatusCode::CONFLICT,
                    "hf is not installed on this node".into(),
                )
            })?;
    if r.targets.is_empty() {
        return Err(ApiError(StatusCode::BAD_REQUEST, "no repos given".into()));
    }
    if r.dry_run {
        let v = nest_place::hfimport::remove(&hf, &mount_hub, &r.targets, true).await?;
        return Ok(Json(json!({ "dry_run": v })));
    }
    Ok(Json(
        json!({ "job": api.placer.hf_remove(hf, mount_hub, r.targets) }),
    ))
}

#[derive(Deserialize)]
struct HfShareReq {
    /// Repo directories (`models--org--name`) or `org/name`; empty: every
    /// repo with its own blobs.
    #[serde(default)]
    repos: Vec<String>,
    /// Report what would change, per repo, synchronously.
    #[serde(default)]
    dry_run: bool,
    /// Check each blob's sha256 before moving it (reads every file).
    #[serde(default)]
    verify: bool,
    hf: Option<String>,
}

/// Move repos' own blobs into the hub's shared store (the layout
/// huggingface_hub ≥ 1.32 writes, ADR-010), with hf's own code, through
/// this node's mount.
async fn hf_share(State(api): State<Api>, Json(r): Json<HfShareReq>) -> R<serde_json::Value> {
    let hub = mount_hub(&api)?;
    let hf = r.hf.map(std::path::PathBuf::from);
    let repos: Vec<String> = r
        .repos
        .iter()
        .map(|t| {
            if t.starts_with("models--") || t.starts_with("datasets--") {
                t.clone()
            } else {
                let p = nest_place::hfimport::parse_repo_ref(t);
                let kind = if p.dataset { "dataset" } else { "model" };
                nest_place::hfimport::repo_dir(kind, &p.repo)
            }
        })
        .collect();
    if r.dry_run {
        let repos = if repos.is_empty() {
            let h = hub.clone();
            tokio::task::spawn_blocking(move || nest_place::hfimport::unshared_repos(&h))
                .await
                .map_err(|e| NestError::Io(e.to_string()))??
        } else {
            repos
        };
        let mut out = Vec::new();
        for repo in repos {
            out.push(
                match nest_place::hfimport::share(hf.as_deref(), &hub, &repo, true, false, |_| {})
                    .await
                {
                    Ok(o) => serde_json::to_value(o).expect("plain JSON"),
                    Err(e) => json!({ "repo": repo, "error": e.to_string() }),
                },
            );
        }
        return Ok(Json(json!({ "dry_run": out })));
    }
    Ok(Json(
        json!({ "job": api.placer.hf_share(hf, hub, repos, r.verify) }),
    ))
}

#[derive(Deserialize, Default)]
struct HfRepairReq {
    /// Report what would change; change nothing.
    #[serde(default)]
    dry_run: bool,
}

/// Make the hub's refs true again where hf ignores a repo (a ref naming a
/// commit with no snapshot, or a repo of only refs), from what the hub
/// holds, never the Hub. Model files are never touched.
async fn hf_repair(
    State(api): State<Api>,
    body: Option<Json<HfRepairReq>>,
) -> R<serde_json::Value> {
    let r = body.map(|Json(b)| b).unwrap_or_default();
    let hub = mount_hub(&api)?;
    let apply = !r.dry_run;
    let steps = tokio::task::spawn_blocking(move || nest_place::hfimport::repair(&hub, apply))
        .await
        .map_err(|e| NestError::Io(e.to_string()))??;
    if apply {
        tracing::info!(steps = steps.len(), "hf repair applied");
    }
    Ok(Json(json!({ "dry_run": r.dry_run, "steps": steps })))
}

#[derive(Deserialize, Default)]
struct HfPruneReq {
    /// hf's report of what would go; nothing is deleted.
    #[serde(default)]
    dry_run: bool,
    hf: Option<String>,
}

/// `hf cache prune` on the hub: detached revisions and incomplete
/// downloads, with blobs only they used.
async fn hf_prune(State(api): State<Api>, body: Option<Json<HfPruneReq>>) -> R<serde_json::Value> {
    let r = body.map(|Json(b)| b).unwrap_or_default();
    let hub = mount_hub(&api)?;
    let hf =
        r.hf.map(std::path::PathBuf::from)
            .or_else(nest_place::hfimport::find_hf)
            .ok_or_else(|| {
                ApiError(
                    StatusCode::CONFLICT,
                    "hf is not installed on this node".into(),
                )
            })?;
    let before = if r.dry_run {
        Default::default()
    } else {
        api.placer.rules_alive().await
    };
    let v = nest_place::hfimport::prune(&hf, &hub, r.dry_run).await?;
    let mut out = json!({ "dry_run": r.dry_run, "report": v });
    if !r.dry_run {
        tracing::info!(report = %v, "hf cache prune applied");
        // Rules on pruned revisions (or their blobs) hold nothing now.
        out["rules_removed"] = json!(api.placer.drop_rules_gone(&before).await);
    }
    Ok(Json(out))
}

fn mount_hub(api: &Api) -> Result<std::path::PathBuf, ApiError> {
    api.mountpoint
        .as_ref()
        .map(|m| std::path::Path::new(m).join(api.hub.trim_start_matches('/')))
        .ok_or_else(|| ApiError(StatusCode::CONFLICT, "this node has no mount".into()))
}

/// Every hub repo's refs: repo directory → commit → the branch and tag
/// names (`refs/<name>`, `refs/pr/1`) naming it. The files are listed from
/// the metadata, and a ref's commit is remembered against its file's
/// version (generation, size, mtime, ctime): only a ref changed since, by
/// any host, is read again, through the VFS and several at once. A ref
/// still being written is read each time and not remembered.
pub async fn hub_refs(api: &Api) -> HashMap<String, HashMap<String, Vec<String>>> {
    let cache = &api.refs_cache;
    let Ok(c) = api.conn() else {
        return HashMap::new();
    };
    let hub = api.hub.clone();
    // (repo directory, ref name, file, version, settled)
    let listed = tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        let Ok((hub_id, _)) = selector::resolve_path(&c, &hub) else {
            return out;
        };
        for (_, name, a) in query::readdir_attrs(&c, hub_id, 0, 100_000).unwrap_or_default() {
            let dir = String::from_utf8_lossy(&name).into_owned();
            if a.kind != FileKind::Directory
                || !(dir.starts_with("models--") || dir.starts_with("datasets--"))
            {
                continue;
            }
            let Ok(Some(refs)) = query::lookup(&c, a.id, b"refs") else {
                continue;
            };
            let mut stack = vec![(refs, String::new())];
            while let Some((d, prefix)) = stack.pop() {
                for (_, n, a) in query::readdir_attrs(&c, d, 0, 10_000).unwrap_or_default() {
                    let n = String::from_utf8_lossy(&n).into_owned();
                    let rel = if prefix.is_empty() {
                        n
                    } else {
                        format!("{prefix}/{n}")
                    };
                    match a.kind {
                        FileKind::Directory => stack.push((a.id, rel)),
                        FileKind::Regular => out.push((
                            dir.clone(),
                            rel,
                            a.id,
                            (a.generation.0, a.size, a.mtime.0, a.ctime.0),
                            a.gen_state == GenState::Stable,
                        )),
                        _ => {}
                    }
                }
            }
        }
        out
    })
    .await
    .unwrap_or_default();
    let mut commits: HashMap<nest_types::FileId, String> = HashMap::new();
    let mut stale = Vec::new();
    {
        let mut m = cache.known.lock().unwrap_or_else(|e| e.into_inner());
        let live: std::collections::HashSet<_> = listed.iter().map(|l| l.2).collect();
        m.retain(|id, _| live.contains(id));
        for (_, _, id, v, settled) in &listed {
            match m.get(id) {
                Some((had, commit)) if had == v && *settled => {
                    commits.insert(*id, commit.clone());
                }
                _ => stale.push((*id, *v, *settled)),
            }
        }
    }
    use futures::StreamExt;
    let read: Vec<_> = futures::stream::iter(stale)
        .map(|(id, v, settled)| async move {
            let (fh, _) = api.vfs.open(id, 0).await.ok()?;
            let body = api.vfs.read(fh, 0, 256).await;
            api.vfs.release(fh, None).await;
            Some((
                id,
                v,
                settled,
                String::from_utf8_lossy(&body.ok()?).trim().to_string(),
            ))
        })
        .buffer_unordered(16)
        .filter_map(|r| async move { r })
        .collect()
        .await;
    cache
        .reads
        .fetch_add(read.len() as u64, std::sync::atomic::Ordering::Relaxed);
    {
        let mut m = cache.known.lock().unwrap_or_else(|e| e.into_inner());
        for (id, v, settled, commit) in read {
            if settled {
                m.insert(id, (v, commit.clone()));
            }
            commits.insert(id, commit);
        }
    }
    let mut out: HashMap<String, HashMap<String, Vec<String>>> = HashMap::new();
    for (dir, name, id, _, _) in listed {
        if let Some(commit) = commits.get(&id) {
            out.entry(dir)
                .or_default()
                .entry(commit.clone())
                .or_default()
                .push(name);
        }
    }
    // main first, then by name: the first names a revision's selector.
    for m in out.values_mut() {
        for v in m.values_mut() {
            v.sort_by(|a, b| (a != "main").cmp(&(b != "main")).then(a.cmp(b)));
        }
    }
    out
}

fn hf_program(given: Option<String>) -> Result<std::path::PathBuf, ApiError> {
    given
        .map(std::path::PathBuf::from)
        .filter(|p| p.is_file())
        .or_else(nest_place::hfimport::find_hf)
        .ok_or_else(|| {
            ApiError(
                StatusCode::CONFLICT,
                "hf is not installed on this node".into(),
            )
        })
}

#[derive(Deserialize)]
struct HfSearchQ {
    q: String,
    #[serde(default)]
    kind: String,
    limit: Option<u32>,
}

/// Search the Hub through hf (most downloaded first).
async fn hf_search(State(_api): State<Api>, Query(q): Query<HfSearchQ>) -> R<serde_json::Value> {
    let hf = hf_program(None)?;
    let v =
        nest_place::hfimport::search(&hf, &q.kind, &q.q, q.limit.unwrap_or(20).min(100)).await?;
    Ok(Json(json!({ "results": v })))
}

#[derive(Deserialize)]
struct HfSizeQ {
    repo: String,
    #[serde(default)]
    kind: String,
    revision: Option<String>,
    /// Size the branch's newest commit on the Hub, not the one the hub
    /// caches (ADR-095).
    #[serde(default)]
    update: bool,
}

/// A repo as given (an id, `repo@branch`, or a huggingface.co link), with
/// a revision and kind given separately winning over those in the text.
fn repo_ref(
    repo: &str,
    kind: &str,
    revision: Option<String>,
) -> Result<(String, String, Option<String>), ApiError> {
    let r = nest_place::hfimport::parse_repo_ref(repo);
    if r.repo.is_empty() {
        return Err(ApiError(StatusCode::BAD_REQUEST, "no repo given".into()));
    }
    let kind = if kind.is_empty() && r.dataset {
        "dataset".to_string()
    } else {
        kind.to_string()
    };
    Ok((
        r.repo,
        kind,
        revision.filter(|v| !v.is_empty()).or(r.revision),
    ))
}

/// Files and bytes of a repo on the Hub (hf's dry run).
async fn hf_size(State(api): State<Api>, Query(q): Query<HfSizeQ>) -> R<serde_json::Value> {
    let hf = hf_program(None)?;
    let (repo, kind, revision) = repo_ref(&q.repo, &q.kind, q.revision)?;
    let s = nest_place::hfimport::download_size(
        &hf,
        &mount_hub(&api)?,
        &repo,
        &kind,
        revision.as_deref(),
        q.update,
    )
    .await?;
    Ok(Json(json!({
        "repo": repo,
        "kind": kind,
        "revision": revision,
        "files": s.files,
        "missing_files": s.missing_files,
        "missing_bytes": s.missing_bytes,
    })))
}

#[derive(Deserialize)]
struct HfRefsQ {
    repo: String,
    #[serde(default)]
    kind: String,
}

/// A repo's branches and tags on the Hub, each marked with whether the
/// hub here holds it (its `refs/<name>` names the same commit) .
async fn hf_refs(State(api): State<Api>, Query(q): Query<HfRefsQ>) -> R<serde_json::Value> {
    let (repo, kind, named) = repo_ref(&q.repo, &q.kind, None)?;
    let hub = mount_hub(&api)?;
    let r = nest_place::hfimport::repo_refs(&hub, &repo, &kind).await?;
    let dir = hub
        .join(nest_place::hfimport::repo_dir(&kind, &repo))
        .join("refs");
    // Read through the mount: off the async executor.
    let (branches, tags) = tokio::task::spawn_blocking(move || {
        let mark = |v: Vec<nest_place::hfimport::HubRef>| -> Vec<serde_json::Value> {
            v.into_iter()
                .map(|b| {
                    let have = std::fs::read_to_string(dir.join(&b.name)).ok();
                    let have = have.as_deref().map(str::trim);
                    let cached = match have {
                        Some(c) if c == b.sha => "current",
                        Some(_) => "older",
                        None => "",
                    };
                    json!({ "name": b.name, "sha": b.sha, "cached": cached, "have": have })
                })
                .collect()
        };
        (mark(r.branches), mark(r.tags))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(json!({
        "repo": repo,
        "kind": kind,
        "named": named,
        "branches": branches,
        "tags": tags,
    })))
}

#[derive(Deserialize)]
struct HfDownloadReq {
    repo: String,
    #[serde(default)]
    kind: String,
    /// One place to download everything to: a host, one of its disks, or
    /// an off-grid host (ADR-075).
    #[serde(default)]
    host: String,
    /// Places or @groups to spread the files over (default: every serving
    /// fabric host, unless `host` is given).
    #[serde(default)]
    hosts: Vec<String>,
    revision: Option<String>,
    /// Files downloading at once across the cluster (default 4).
    in_flight: Option<usize>,
    /// Download into this archive store instead of hosts (this node must
    /// be one of its gateways).
    #[serde(default)]
    archive: Option<String>,
    /// Unused (the daemon finds hf itself); kept for older CLIs.
    #[allow(dead_code)]
    hf: Option<String>,
    /// Update the branch (default main) to its newest commit on the Hub,
    /// doing this with the commit it named before (ADR-095). Without it a
    /// branch the hub caches is finished at its cached commit.
    #[serde(default)]
    update: Option<nest_place::hfimport::Previous>,
}

/// Download a repo: the files no host has, spread over the hosts (or on
/// one), each written through the mount of the host it is assigned to, so
/// its first copy lands there; nothing the cluster holds moves. Returns the
/// job (on this node), with byte progress per host.
async fn hf_download(State(api): State<Api>, Json(r): Json<HfDownloadReq>) -> R<serde_json::Value> {
    let (repo, kind, revision) = repo_ref(&r.repo, &r.kind, r.revision)?;
    let r = HfDownloadReq {
        kind,
        revision,
        ..r
    };
    if let Some(archive) = r.archive.filter(|a| !a.is_empty()) {
        if r.update.is_some() {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "an update downloads onto hosts; offload it into the archive afterwards".into(),
            ));
        }
        if !r.host.is_empty() || !r.hosts.is_empty() {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "a download goes into an archive or onto hosts, not both".into(),
            ));
        }
        let job = api
            .placer
            .hf_download_archive(api.hub.clone(), repo, r.kind, r.revision, archive)
            .await?;
        return Ok(Json(json!({ "job": job })));
    }
    let hosts = if r.host.is_empty() {
        r.hosts
    } else {
        vec![r.host]
    };
    let (job, attached) = api
        .placer
        .hf_download_spread(
            api.hub.clone(),
            repo,
            r.kind,
            r.revision,
            hosts,
            r.in_flight.unwrap_or(4).clamp(1, 16),
            r.update,
        )
        .await?;
    Ok(Json(json!({ "job": job, "attached": attached })))
}

async fn cluster(State(api): State<Api>) -> R<serde_json::Value> {
    Ok(Json(api.placer.membership()?))
}

/// This host's view of each Raft peer (ADR-057): round trips its Raft
/// network measured per kind of request, and replication progress when it
/// leads.
async fn cluster_raft(State(api): State<Api>) -> R<serde_json::Value> {
    let meta = api.vfs.data().meta();
    let m = meta.metrics();
    Ok(Json(json!({
        "me": meta.id(),
        "leader": m.current_leader,
        "term": m.current_term,
        "peers": meta.raft_peers(),
    })))
}

/// Every host's view of the network: control path, RDMA link, TCP lanes,
/// Raft round trips, NIC loss counters (ADR-057).
async fn net(State(api): State<Api>) -> R<Vec<nest_place::placer::NetStatus>> {
    Ok(Json(api.placer.net().await?))
}

#[derive(Deserialize)]
struct RemoveReq {
    host: String,
    /// The host is gone for good: drop the copies recorded on it first.
    #[serde(default)]
    forget_copies: bool,
}

#[derive(Deserialize)]
struct RoleReq {
    host: String,
    /// "offgrid" or "fabric".
    role: String,
    /// Role "fabric": its control address on the fabric. Role "offgrid":
    /// its LAN control address, where every host dials it (ADR-071);
    /// defaults to the recorded one (ADR-097), else none (behind NAT).
    #[serde(default)]
    addr: Option<String>,
    /// Role "fabric": its LAN control address, recorded so off-grid hosts
    /// keep reaching it there (ADR-097). Defaults to the recorded one, else
    /// its current address when it is an off-grid host on the LAN.
    #[serde(default)]
    lan: Option<String>,
}

/// How long hosts take to act on a new LAN record: their peer loop runs
/// every 2 s (ADR-097).
const LAN_RECORD_SETTLE: std::time::Duration = std::time::Duration::from_secs(5);

/// The LAN address recorded for `node` (ADR-097).
fn recorded_lan(
    api: &Api,
    node: nest_types::NodeId,
) -> Result<Option<std::net::SocketAddr>, ApiError> {
    let key = nest_types::LanAddr::key(node);
    Ok(api
        .vfs
        .data()
        .with_reader(query::settings)
        .map_err(|e| NestError::Io(format!("metadata: {e}")))?
        .into_iter()
        .find(|(k, _)| *k == key)
        .map(|(_, v)| nest_types::LanAddr::decode(v)))
}

async fn record_lan(
    api: &Api,
    node: nest_types::NodeId,
    lan: Option<std::net::SocketAddr>,
) -> Result<(), ApiError> {
    let value = match lan {
        Some(a) => Some(
            nest_types::LanAddr::encode(a).ok_or(bad("the LAN address must be IPv4 (ip:port)"))?,
        ),
        None => None,
    };
    api.vfs
        .data()
        .meta()
        .propose(nest_meta::Command::SetSetting {
            name: nest_types::LanAddr::key(node),
            value,
        })
        .await?;
    Ok(())
}

/// Move a host onto the RDMA fabric or off it (ADR-050, ADR-097). Onto the
/// fabric: its LAN address is recorded first and every host given time to
/// pin it, so off-grid hosts, which cannot reach fabric addresses, never
/// lose it; then it gets its fabric address and becomes a voter. Off: it
/// stops voting and every host dials it at its LAN address. Either way it
/// may keep running; it restarts afterwards with the matching node.toml.
async fn cluster_role(State(api): State<Api>, Json(r): Json<RoleReq>) -> R<serde_json::Value> {
    let h = api
        .placer
        .resolve_hosts(std::slice::from_ref(&r.host))?
        .pop()
        .ok_or(bad("unknown host"))?;
    use nest_place::admin::MembershipChange;
    let parse = |a: &str, what: &str| {
        a.parse::<std::net::SocketAddr>()
            .map_err(|_| bad(format!("{what} is ip:port")))
    };
    // Every host must follow LAN records (ADR-097): an older off-grid host
    // would lose a host that moved onto the fabric. One that does not answer
    // cannot be checked, but does not block: the host being moved off the
    // fabric may be the one that is down. It is named in the reply.
    let mine = env!("CARGO_PKG_VERSION");
    let mut silent = Vec::new();
    let mut behind = Vec::new();
    for n in api.placer.status().await? {
        match &n.info {
            Some(i) if semver(&i.version) >= semver(mine) => {}
            Some(i) => behind.push(format!("{} runs {}", n.name, i.version)),
            None => silent.push(n.name),
        }
    }
    if !behind.is_empty() {
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!(
                "moving a host between the fabric and off-grid needs every host on {mine} or later first: {}",
                behind.join(", ")
            ),
        ));
    }
    let recorded = recorded_lan(&api, h.node)?;
    let (current, voter) = {
        let m = api.vfs.data().meta().metrics();
        let mc = m.membership_config.membership();
        let current = mc
            .nodes()
            .find(|(i, _)| **i == h.node.0)
            .and_then(|(_, n)| n.addr.parse::<std::net::SocketAddr>().ok());
        (current, mc.voter_ids().any(|v| v == h.node.0))
    };
    let (change, lan) = match r.role.as_str() {
        "fabric" => {
            let addr = parse(
                r.addr.as_deref().ok_or(bad(
                    "role fabric needs addr, its control address on the fabric (ip:port)",
                ))?,
                "addr",
            )?;
            let lan = match r.lan.as_deref() {
                Some(l) => Some(parse(l, "lan")?),
                None => recorded.or(if voter { None } else { current }),
            }
            .ok_or(bad(
                "give lan, its LAN control address: off-grid hosts reach it there",
            ))?;
            if lan == addr {
                return Err(bad("addr (fabric) and lan are the same address"));
            }
            if recorded != Some(lan) {
                record_lan(&api, h.node, Some(lan)).await?;
                tokio::time::sleep(LAN_RECORD_SETTLE).await;
            }
            (
                MembershipChange::SetRole {
                    node: h.node,
                    addr: addr.to_string(),
                },
                Some(lan),
            )
        }
        "offgrid" => {
            let addr = match r.addr.as_deref() {
                Some(a) => Some(parse(a, "addr")?),
                None => recorded,
            };
            let change = match addr {
                // On the LAN: every host dials it there (ADR-071).
                Some(a) => MembershipChange::OffgridAt {
                    node: h.node,
                    addr: a.to_string(),
                },
                // Behind NAT: it dials in.
                None => MembershipChange::SetRole {
                    node: h.node,
                    addr: String::new(),
                },
            };
            (change, addr)
        }
        _ => return Err(bad("role is offgrid or fabric")),
    };
    api.placer.change_membership(change).await?;
    Ok(Json(json!({
        "host": h.name,
        "role": r.role,
        "lan": lan.map(|a| a.to_string()),
        // Hosts whose version could not be checked (they did not answer).
        "unchecked": silent,
    })))
}

fn kept_copies_message(count: usize, first: &str) -> String {
    format!(
        "Could not confirm another copy for {count} file records (first: {first}). Bring the other holders online and retry."
    )
}

#[test]
fn unconfirmed_copies_prompt_recovery() {
    let message = kept_copies_message(2, "/data/example");
    assert!(message.contains("2 file records (first: /data/example)"));
    assert!(message.contains("Bring the other holders online and retry"));
    assert!(!message.contains("remove") && !message.contains("last copy"));
}

fn remove_sync_error(host: &str, forgot: Option<u64>, err: NestError) -> ApiError {
    let ApiError(code, reason) = ApiError::from(err);
    let removed = match forgot {
        Some(n) => format!("removed {host} (forgot {n} copies) from the cluster"),
        None => format!("removed {host} from the cluster"),
    };
    ApiError(
        code,
        format!(
            "{removed}, but node.toml was not updated ({reason}); run `nest cluster sync-configs`"
        ),
    )
}

async fn finish_remove_voter_sync<B, BFut, S, SFut>(
    host: &str,
    forgot: Option<u64>,
    was_voter: bool,
    barrier: B,
    sync_voters: S,
) -> Result<(Vec<String>, Vec<(String, String)>), ApiError>
where
    B: FnOnce() -> BFut,
    BFut: std::future::Future<Output = nest_types::NestResult<()>>,
    S: FnOnce() -> SFut,
    SFut:
        std::future::Future<Output = nest_types::NestResult<(Vec<String>, Vec<(String, String)>)>>,
{
    if !was_voter {
        return Ok((Vec::new(), Vec::new()));
    }
    if let Err(e) = barrier().await {
        return Err(remove_sync_error(host, forgot, e));
    }
    sync_voters()
        .await
        .map_err(|e| remove_sync_error(host, forgot, e))
}

async fn run_sync_configs<B, BFut, S, SFut>(barrier: B, sync_voters: S) -> R<serde_json::Value>
where
    B: FnOnce() -> BFut,
    BFut: std::future::Future<Output = nest_types::NestResult<()>>,
    S: FnOnce() -> SFut,
    SFut:
        std::future::Future<Output = nest_types::NestResult<(Vec<String>, Vec<(String, String)>)>>,
{
    barrier().await?;
    let (node_toml_updated, node_toml_unreachable) = sync_voters().await?;
    let unreachable_json: Vec<serde_json::Value> = node_toml_unreachable
        .into_iter()
        .map(|(host, reason)| json!({ "host": host, "reason": reason }))
        .collect();
    Ok(Json(json!({
        "node_toml_updated": node_toml_updated,
        "node_toml_unreachable": unreachable_json,
    })))
}

async fn cluster_remove(State(api): State<Api>, Json(r): Json<RemoveReq>) -> R<serde_json::Value> {
    let h = api
        .placer
        .resolve_hosts(std::slice::from_ref(&r.host))?
        .pop()
        .ok_or(bad("unknown host"))?;
    if h.node == api.vfs.data().id() {
        return Err(bad(
            "refusing to remove the node serving this request; ask another node",
        ));
    }
    let mut forgot = json!(null);
    let mut forgot_count = None;
    if r.forget_copies {
        let (retired, kept) = api.placer.forget_copies(&h).await?;
        if let Some(first) = kept.first() {
            let label = api
                .conn()
                .ok()
                .and_then(|c| query::path_of(&c, *first).ok().flatten())
                .map(|path| String::from_utf8_lossy(&path).into_owned())
                .unwrap_or_else(|| format!("file {}", first.0));
            return Err(bad(kept_copies_message(kept.len(), &label)));
        }
        forgot = json!(retired);
        forgot_count = Some(retired);
    }
    let m = api.vfs.data().meta().metrics();
    let was_voter = m
        .membership_config
        .membership()
        .voter_ids()
        .any(|v| v == h.node.0)
        || m.committed_membership_config
            .membership()
            .voter_ids()
            .any(|v| v == h.node.0);
    api.placer
        .change_membership(nest_place::admin::MembershipChange::Remove { node: h.node })
        .await?;
    // Its LAN record goes with it (ADR-097): nothing pins a departed host.
    if recorded_lan(&api, h.node)?.is_some() {
        record_lan(&api, h.node, None).await?;
    }
    let (node_toml_updated, node_toml_unreachable) = finish_remove_voter_sync(
        &h.name,
        forgot_count,
        was_voter,
        || api.vfs.data().meta().barrier(),
        || api.placer.sync_voters(),
    )
    .await?;
    let unreachable_json: Vec<serde_json::Value> = node_toml_unreachable
        .into_iter()
        .map(|(host, reason)| json!({ "host": host, "reason": reason }))
        .collect();
    Ok(Json(json!({
        "removed": h.name,
        "forgot_copies": forgot,
        "node_toml_updated": node_toml_updated,
        "node_toml_unreachable": unreachable_json,
    })))
}

async fn cluster_sync_configs(State(api): State<Api>) -> R<serde_json::Value> {
    run_sync_configs(
        || api.vfs.data().meta().barrier(),
        || api.placer.sync_voters(),
    )
    .await
}

#[cfg(test)]
mod voter_sync_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn sync_configs_propagates_barrier_failure_without_syncing_voters() {
        let synced = AtomicBool::new(false);
        let err = run_sync_configs(
            || async { Err(NestError::NoQuorum) },
            || async {
                synced.store(true, Ordering::SeqCst);
                Ok((vec!["raptor".into()], vec![]))
            },
        )
        .await
        .expect_err("barrier failure must fail sync-configs");
        assert!(
            !synced.load(Ordering::SeqCst),
            "must not sync after barrier failure"
        );
        assert_eq!(err.0, StatusCode::SERVICE_UNAVAILABLE);
        assert!(err.1.contains("no metadata quorum"), "{}", err.1);
    }

    #[tokio::test]
    async fn remove_reports_removed_and_sync_configs_needed_when_barrier_fails() {
        let synced = AtomicBool::new(false);
        let err = finish_remove_voter_sync(
            "dodo",
            None,
            true,
            || async { Err(NestError::NoQuorum) },
            || async {
                synced.store(true, Ordering::SeqCst);
                Ok((vec!["raptor".into()], vec![]))
            },
        )
        .await
        .unwrap_err();
        assert!(
            !synced.load(Ordering::SeqCst),
            "must not sync after barrier failure"
        );
        assert_eq!(err.0, StatusCode::SERVICE_UNAVAILABLE);
        assert!(err.1.contains("removed dodo from the cluster"), "{}", err.1);
        assert!(err.1.contains("node.toml was not updated"), "{}", err.1);
        assert!(err.1.contains("nest cluster sync-configs"), "{}", err.1);
        assert!(err.1.contains("no metadata quorum"), "{}", err.1);

        let err_forgot = finish_remove_voter_sync(
            "dodo",
            Some(3),
            true,
            || async { Err(NestError::Unavailable("leader timed out".into())) },
            || async { Ok((vec![], vec![])) },
        )
        .await
        .unwrap_err();
        assert_eq!(err_forgot.0, StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            err_forgot
                .1
                .contains("removed dodo (forgot 3 copies) from the cluster"),
            "{}",
            err_forgot.1
        );
        assert!(
            err_forgot.1.contains("nest cluster sync-configs"),
            "{}",
            err_forgot.1
        );
    }

    #[tokio::test]
    async fn remove_reports_removed_and_sync_configs_needed_when_sync_voters_fails() {
        let err = finish_remove_voter_sync(
            "emu",
            None,
            true,
            || async { Ok(()) },
            || async {
                Err(NestError::Busy(
                    "cluster membership is in a joint configuration; retry once the membership change finishes".into(),
                ))
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.0, StatusCode::CONFLICT);
        assert!(err.1.contains("removed emu from the cluster"), "{}", err.1);
        assert!(err.1.contains("node.toml was not updated"), "{}", err.1);
        assert!(err.1.contains("joint configuration"), "{}", err.1);
        assert!(err.1.contains("nest cluster sync-configs"), "{}", err.1);
    }

    #[tokio::test]
    async fn remove_of_non_voter_skips_barrier_and_voter_sync() {
        let barrier_called = AtomicBool::new(false);
        let synced = AtomicBool::new(false);
        let res = finish_remove_voter_sync(
            "kakapo",
            None,
            false,
            || async {
                barrier_called.store(true, Ordering::SeqCst);
                Err(NestError::NoQuorum)
            },
            || async {
                synced.store(true, Ordering::SeqCst);
                Ok((vec![], vec![]))
            },
        )
        .await
        .unwrap();
        assert_eq!(res, (Vec::new(), Vec::new()));
        assert!(!barrier_called.load(Ordering::SeqCst));
        assert!(!synced.load(Ordering::SeqCst));
    }
}

#[derive(Deserialize)]
struct AddReq {
    id: u64,
    addr: String,
    #[serde(default = "yes")]
    voter: bool,
}

async fn activate_listings(
    State(api): State<Api>,
    Json(_): Json<serde_json::Value>,
) -> R<serde_json::Value> {
    api.placer
        .change_membership(nest_place::admin::MembershipChange::ActivateListings)
        .await?;
    Ok(Json(json!({"listing_ids_active":true})))
}

async fn cluster_add(State(api): State<Api>, Json(r): Json<AddReq>) -> R<serde_json::Value> {
    api.placer
        .change_membership(nest_place::admin::MembershipChange::Add {
            node: nest_types::NodeId(r.id),
            addr: r.addr.clone(),
            voter: r.voter,
        })
        .await?;
    Ok(Json(json!({ "added": r.id, "voter": r.voter })))
}

async fn stores(State(api): State<Api>) -> R<serde_json::Value> {
    Ok(Json(
        json!({ "stores": api.placer.stores_listing().await? }),
    ))
}

#[derive(Deserialize)]
struct AddStoreReq {
    name: String,
    path: String,
    gateways: Vec<String>,
}

async fn add_store(State(api): State<Api>, Json(r): Json<AddStoreReq>) -> R<serde_json::Value> {
    let results = api.placer.add_store(&r.name, &r.path, &r.gateways).await?;
    let gateways: Vec<serde_json::Value> = results
        .into_iter()
        .map(|(g, r)| json!({ "gateway": g, "ok": r.is_ok(), "error": r.err() }))
        .collect();
    Ok(Json(json!({ "name": r.name, "gateways": gateways })))
}

#[derive(Deserialize)]
struct ReleaseReq {
    host: String,
    #[serde(default)]
    dry_run: bool,
}

/// Release a held host (ADR-090): it removes what nothing lists in its
/// stores (a dry run only counts it).
async fn cluster_release(
    State(api): State<Api>,
    Json(r): Json<ReleaseReq>,
) -> R<serde_json::Value> {
    let rep = api.placer.release_host(&r.host, r.dry_run).await?;
    Ok(Json(json!({
        "host": r.host,
        "dry_run": r.dry_run,
        "was_held": rep.was_held,
        "unlisted": rep.unlisted,
        "removed": rep.removed,
    })))
}

#[derive(Deserialize)]
struct AdoptStoreReq {
    from: String,
    into: String,
    #[serde(default)]
    dry_run: bool,
}

/// Give an archive store's copies to a host's store whose folder already
/// holds them, and forget the archive (ADR-090).
async fn adopt_store(State(api): State<Api>, Json(r): Json<AdoptStoreReq>) -> R<serde_json::Value> {
    if !r.dry_run {
        require_every_host_upgraded(&api, "adopting a store").await?;
    }
    let copies = api.placer.adopt_store(&r.from, &r.into, r.dry_run).await?;
    Ok(Json(json!({
        "from": r.from,
        "into": r.into,
        "copies": copies,
        "dry_run": r.dry_run,
    })))
}

/// Every host's stores: its live store and extra disks (ADR-073).
async fn disks(State(api): State<Api>) -> R<serde_json::Value> {
    let hosts: Vec<serde_json::Value> = api
        .placer
        .disks()
        .await?
        .into_iter()
        .map(|(h, r)| {
            let nf = api
                .placer
                .new_files(h.node)
                .map(|p| new_files_json(&h.name, p))
                .unwrap_or(serde_json::Value::Null);
            match r {
                Ok(d) => json!({ "host": h.name, "offgrid": h.offgrid, "disks": d, "new_files": nf, "error": null }),
                Err(e) => json!({ "host": h.name, "offgrid": h.offgrid, "disks": [], "new_files": nf, "error": e }),
            }
        })
        .collect();
    Ok(Json(json!({ "hosts": hosts })))
}

/// A host's new-file policy (ADR-077) as the API shows it: a mode and,
/// for a fixed disk, its place name.
pub(crate) fn new_files_json(host: &str, p: nest_types::NewFiles) -> serde_json::Value {
    match p {
        nest_types::NewFiles::Weighted => json!({ "mode": "weighted" }),
        nest_types::NewFiles::MostFree => json!({ "mode": "most-free" }),
        nest_types::NewFiles::Disk(0) => json!({ "mode": "disk", "disk": host }),
        nest_types::NewFiles::Disk(k) => {
            json!({ "mode": "disk", "disk": nest_place::placer::disk_label(host, k as u64) })
        }
    }
}

#[derive(Deserialize)]
struct NewFilesReq {
    /// `weighted`, `most-free`, or a place of the host's (`raptor`,
    /// `raptor (D2)`).
    mode: String,
}

/// Where a host puts files written through its mount (ADR-077). Only that
/// host reads it, so only it must run this version.
async fn set_new_files(
    State(api): State<Api>,
    Path(host): Path<String>,
    Json(r): Json<NewFilesReq>,
) -> R<serde_json::Value> {
    let mine = env!("CARGO_PKG_VERSION");
    let st = api.placer.status().await?;
    match st.iter().find(|n| n.name == host) {
        Some(n) => match &n.info {
            Some(i) if semver(&i.version) >= semver(mine) => {}
            Some(i) => {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    format!("{host} runs {}; it reads this from {mine}", i.version),
                ));
            }
            None => {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    format!("{host} does not answer"),
                ));
            }
        },
        None => return Err(bad(format!("no host {host:?}"))),
    }
    let p = api.placer.set_new_files(&host, &r.mode).await?;
    Ok(Json(
        json!({ "host": host, "new_files": new_files_json(&host, p) }),
    ))
}

#[derive(Deserialize)]
struct AddDiskReq {
    host: String,
    path: String,
    #[serde(default)]
    name: Option<String>,
}

async fn add_disk(State(api): State<Api>, Json(r): Json<AddDiskReq>) -> R<serde_json::Value> {
    require_every_host_upgraded(&api, "adding a disk").await?;
    let id = api
        .placer
        .add_disk(&r.host, &r.path, r.name.as_deref())
        .await?;
    let (_, name, _) = api.placer.find_disk(&id.0.to_string())?;
    Ok(Json(json!({ "store": id.0, "name": name })))
}

#[derive(Deserialize, Default)]
struct DrainReq {
    #[serde(default)]
    to: Option<String>,
}

async fn drain_disk(
    State(api): State<Api>,
    Path(name): Path<String>,
    body: Option<Json<DrainReq>>,
) -> R<serde_json::Value> {
    let to = body.and_then(|Json(b)| b.to);
    Ok(Json(
        json!({ "job": api.placer.drain_disk(&name, to.as_deref()).await? }),
    ))
}

#[derive(Deserialize)]
struct RemoveDiskQ {
    #[serde(default)]
    forget_copies: bool,
}

async fn remove_disk(
    State(api): State<Api>,
    Path(name): Path<String>,
    Query(q): Query<RemoveDiskQ>,
) -> R<serde_json::Value> {
    require_every_host_upgraded(&api, "removing a disk").await?;
    let forgot = api.placer.remove_disk(&name, q.forget_copies).await?;
    Ok(Json(json!({ "removed": name, "forgot": forgot })))
}

#[derive(Deserialize)]
struct OffloadReq {
    selector: String,
    store: String,
    #[serde(default = "par")]
    parallel: usize,
}

async fn offload(State(api): State<Api>, Json(r): Json<OffloadReq>) -> R<serde_json::Value> {
    let sel = api.selector(&r.selector)?;
    Ok(Json(
        json!({ "job": api.placer.offload(sel, r.store, r.parallel).await? }),
    ))
}

/// Every Hugging Face repo in the hub with where it is complete.
/// Usage summed over `files`, per host name: opens, last open, bytes read
/// locally and over the network (other hosts or archives).
fn usage_by_host(
    usage: &HashMap<nest_types::NodeId, HashMap<nest_types::FileId, nest_data::usage::FileUsage>>,
    names: &HashMap<nest_types::NodeId, String>,
    files: &std::collections::HashSet<nest_types::FileId>,
) -> HashMap<String, serde_json::Value> {
    let mut out = HashMap::new();
    for (node, per) in usage {
        let (mut opens, mut last, mut local, mut net) = (0u64, 0u64, 0u64, 0u64);
        for f in files {
            if let Some(u) = per.get(f) {
                opens += u.opens;
                last = last.max(u.last_open_ms);
                local += u.local_bytes;
                net += u.remote_bytes + u.archive_bytes;
            }
        }
        if let Some(n) = names.get(node) {
            out.insert(
                n.clone(),
                json!({ "opens": opens, "last_open_ms": last, "local_bytes": local, "net_bytes": net }),
            );
        }
    }
    out
}

const MONTH_MS: u64 = 30 * 86_400_000;

#[derive(Deserialize)]
struct DetailQ {
    selector: String,
}

/// Everything about one Hugging Face repo: its files as the snapshots name
/// them and where each lives, revisions and the refs pointing at them, the
/// rules that place it, and per-host usage over the last 30 days.
async fn hf_detail(State(api): State<Api>, Query(q): Query<DetailQ>) -> R<serde_json::Value> {
    let sel = Selector::parse(&q.selector, &api.hub).map_err(bad)?;
    let Selector::Hf {
        repo, repo_type, ..
    } = &sel
    else {
        return Err(bad("expected hf:org/name or hf-dataset:org/name"));
    };
    let dir = format!(
        "{}/{}--{}",
        api.hub.trim_end_matches('/'),
        if repo_type == "dataset" {
            "datasets"
        } else {
            "models"
        },
        repo.replace('/', "--")
    );
    let (_m, ready) = api.placer.readiness(&sel, &[]).await?;
    // Files and where they live, from the space tree's models shape.
    let nodes = api.placer.places()?;
    let mut store_names: HashMap<StoreId, String> = nodes
        .iter()
        .map(|h| (StoreId(h.node.0), h.name.clone()))
        .collect();
    store_names.extend(
        api.placer
            .archive_stores()?
            .into_iter()
            .map(|(id, n, _)| (id, n)),
    );
    let all_refs = hub_refs(&api).await;
    let req = nest_place::space::TreeReq {
        store: None,
        weight: nest_place::space::Weight::Logical,
        models: true,
        root: "/".into(),
        depth: 1,
        max_children: 100_000,
        hub: api.hub.clone(),
        store_names,
        refs: all_refs.clone(),
    };
    let c = api.conn()?;
    let want = sel.describe();
    let tree = tokio::task::spawn_blocking(move || nest_place::space::tree(&c, &req))
        .await
        .map_err(|e| bad(e.to_string()))??;
    // The repo, or for repo@branch that branch's revision in it (a repo
    // with one revision is not split: it is that branch).
    let repo_sel = Selector::Hf {
        hub: api.hub.clone(),
        repo: repo.clone(),
        revision: None,
        repo_type: repo_type.clone(),
    }
    .describe();
    let node = tree
        .children
        .into_iter()
        .find(|n| n.selector.as_deref() == Some(repo_sel.as_str()))
        .unwrap_or_default();
    let node = if want == repo_sel {
        node
    } else {
        let split = node.children.iter().any(|c| c.kind == "revision");
        match node
            .children
            .iter()
            .find(|c| c.kind == "revision" && c.selector.as_deref() == Some(want.as_str()))
        {
            Some(r) => nest_place::space::TreeNode {
                name: node.name.clone(),
                path: node.path.clone(),
                kind: "repo".into(),
                selector: Some(want.clone()),
                ..r.clone()
            },
            None if !split => node,
            None => nest_place::space::TreeNode::default(),
        }
    };
    // Revisions and the refs naming them.
    let dir_name = dir.rsplit('/').next().unwrap_or_default();
    let named = all_refs.get(dir_name);
    let mut revisions: Vec<serde_json::Value> = Vec::new();
    {
        let c = api.conn()?;
        if let Ok((sid, _)) = selector::resolve_path(&c, &format!("{dir}/snapshots")) {
            for (_, e) in query::readdir(&c, sid, 0, 1000).map_err(|e| bad(e.to_string()))? {
                let name = String::from_utf8_lossy(&e.name).into_owned();
                if name != "." && name != ".." {
                    let refs = named
                        .and_then(|m| m.get(&name))
                        .cloned()
                        .unwrap_or_default();
                    revisions.push(json!({ "commit": name, "refs": refs }));
                }
            }
        }
    }
    let rules: Vec<_> = api
        .placer
        .rules()?
        .into_iter()
        .filter(|(_, spec, _)| matches!(&spec.selector, Selector::Hf { repo: r, repo_type: t, .. } if r == repo && t == repo_type))
        .map(|(name, spec, _)| json!({ "name": name, "hosts": spec.hosts, "auto": spec.auto }))
        .collect();
    // Usage per host, for the repo and per file.
    let names: HashMap<_, _> = nodes.iter().map(|h| (h.node, h.name.clone())).collect();
    let usage = api
        .placer
        .usage(nest_data::usage::now_ms().saturating_sub(MONTH_MS))
        .await
        .unwrap_or_default();
    fn leaves(n: &nest_place::space::TreeNode, out: &mut Vec<nest_types::FileId>) {
        out.extend(n.file);
        for c in &n.children {
            leaves(c, out);
        }
    }
    let mut ids = Vec::new();
    leaves(&node, &mut ids);
    let all: std::collections::HashSet<_> = ids.iter().copied().collect();
    let per_file: HashMap<String, HashMap<String, serde_json::Value>> = ids
        .iter()
        .map(|f| {
            (
                f.0.to_string(),
                usage_by_host(&usage, &names, &[*f].into_iter().collect())
                    .into_iter()
                    .filter(|(_, v)| {
                        v["opens"].as_u64() != Some(0) || v["net_bytes"].as_u64() != Some(0)
                    })
                    .collect(),
            )
        })
        .collect();
    Ok(Json(json!({
        "repo": repo,
        "kind": repo_type,
        "selector": want,
        "path": dir,
        "hosts": ready,
        "tree": node,
        "revisions": revisions,
        "rules": rules,
        "usage": usage_by_host(&usage, &names, &all),
        "file_usage": per_file,
    })))
}

/// Every repo in the hub folder `hub`: its kind, its name (`org/name`), its
/// folder and the snapshots in it. None if there is no such folder.
#[allow(clippy::type_complexity)]
fn cached_repos(
    c: &rusqlite::Connection,
    hub: &str,
) -> nest_types::NestResult<Vec<(&'static str, String, String, Vec<String>)>> {
    let mut repos = Vec::new();
    let Ok((hub_id, _)) = selector::resolve_path(c, hub) else {
        return Ok(repos);
    };
    let mut after = 0;
    loop {
        let batch =
            query::readdir(c, hub_id, after, 1024).map_err(|e| NestError::Io(e.to_string()))?;
        if batch.is_empty() {
            return Ok(repos);
        }
        for (cookie, e) in batch {
            after = cookie;
            let dir = String::from_utf8_lossy(&e.name).into_owned();
            let (kind, rest) = if let Some(r) = dir.strip_prefix("models--") {
                ("model", r)
            } else if let Some(r) = dir.strip_prefix("datasets--") {
                ("dataset", r)
            } else {
                continue;
            };
            let snaps = selector::resolve_path(c, &format!("{hub}/{dir}/snapshots"))
                .ok()
                .and_then(|(id, _)| query::readdir(c, id, 0, 1000).ok())
                .unwrap_or_default()
                .into_iter()
                .map(|(_, e)| String::from_utf8_lossy(&e.name).into_owned())
                .filter(|n| n != "." && n != "..")
                .collect();
            repos.push((kind, rest.replacen("--", "/", 1), dir, snaps));
        }
    }
}

async fn hf_repos(State(api): State<Api>) -> R<serde_json::Value> {
    let hub = api.hub.clone();
    let names: HashMap<_, _> = api
        .placer
        .nodes()?
        .into_iter()
        .map(|h| (h.node, h.name))
        .collect();
    let usage = api
        .placer
        .usage(nest_data::usage::now_ms().saturating_sub(MONTH_MS))
        .await
        .unwrap_or_default();
    let at = hub.clone();
    let repos = api.vfs.data().walk(move |c| cached_repos(c, &at)).await?;
    let all_refs = hub_refs(&api).await;
    // A repo with several named revisions cached (quant branches,
    // typically) is one row per branch, named and selected by it. Snapshots
    // no ref names are what updates left behind: they stay in the repo's
    // own row, and a repo with fewer than two named ones is not split.
    let mut rows = Vec::new();
    for (kind, repo, dir, snaps) in repos {
        let names = all_refs.get(&dir);
        let named: Vec<&Vec<String>> = snaps
            .iter()
            .filter_map(|s| names.and_then(|m| m.get(s)))
            .filter(|b| !b.is_empty())
            .collect();
        if named.len() < 2 {
            let branches = named.first().map(|b| b.to_vec()).unwrap_or_default();
            rows.push((kind, repo, None, branches, snaps.len()));
            continue;
        }
        for branches in named {
            rows.push((
                kind,
                repo.clone(),
                Some(branches[0].clone()),
                branches.clone(),
                snaps.len(),
            ));
        }
    }
    let mut out = Vec::new();
    for (kind, repo, branch, branches, revisions) in rows {
        let sel = Selector::Hf {
            hub: hub.clone(),
            repo: repo.clone(),
            revision: branch.clone(),
            repo_type: kind.to_string(),
        };
        match api.placer.readiness(&sel, &[]).await {
            Ok((m, ready)) => {
                let files = m.entries.iter().map(|e| e.file).collect();
                let used = usage_by_host(&usage, &names, &files);
                let last = used
                    .values()
                    .filter_map(|u| u["last_open_ms"].as_u64())
                    .max()
                    .unwrap_or(0);
                out.push(json!({
                    "repo": repo,
                    "kind": kind,
                    // Set on a row that is one revision of a repo with
                    // several; `branches` names every ref pointing at it.
                    "branch": branch,
                    "branches": branches,
                    "selector": sel.describe(),
                    "files": m.entries.len(),
                    "bytes": m.bytes(),
                    "writing": m.entries.iter().filter(|e| !e.stable).count(),
                    "revisions": revisions,
                    "hosts": ready,
                    "usage": used,
                    "last_open_ms": last,
                }))
            }
            Err(e) => out.push(json!({ "repo": repo, "kind": kind, "branch": branch, "selector": sel.describe(), "error": e.to_string() })),
        }
    }
    Ok(Json(json!({ "hub": hub, "repos": out })))
}

/// For `nest ui` (Unix socket only): where the web UI is and its token.
async fn web_info(State(api): State<Api>) -> R<serde_json::Value> {
    Ok(Json(
        json!({ "addr": api.web_addr, "token": api.web_token }),
    ))
}

async fn backups(State(api): State<Api>) -> R<serde_json::Value> {
    let stores: HashMap<u64, String> = api
        .placer
        .archive_stores()?
        .into_iter()
        .map(|(id, n, _)| (id.0, n))
        .collect();
    let list: Vec<serde_json::Value> = api
        .placer
        .backups()?
        .into_iter()
        .map(|b| json!({ "id": b.id, "name": b.name, "store": stores.get(&b.store.0), "created": b.created.0 / 1_000_000_000,
            "selector": b.selector, "files": b.files, "bytes": b.bytes }))
        .collect();
    Ok(Json(json!({ "backups": list })))
}

#[derive(Deserialize)]
struct BackupReq {
    selector: String,
    name: String,
    store: String,
}

async fn backup_create(State(api): State<Api>, Json(r): Json<BackupReq>) -> R<serde_json::Value> {
    let sel = api.selector(&r.selector)?;
    Ok(Json(
        json!({ "job": api.placer.backup_create(sel, r.name, r.store).await? }),
    ))
}

#[derive(Deserialize)]
struct RestoreReq {
    dst: String,
}

async fn backup_restore(
    State(api): State<Api>,
    Path(id): Path<u64>,
    Json(r): Json<RestoreReq>,
) -> R<serde_json::Value> {
    Ok(Json(
        json!({ "job": api.placer.backup_restore(id, api.ns(&r.dst)).await? }),
    ))
}

async fn backup_delete(State(api): State<Api>, Path(id): Path<u64>) -> R<serde_json::Value> {
    Ok(Json(
        json!({ "deleted": id, "objects_removed": api.placer.backup_delete(id).await? }),
    ))
}

#[derive(Deserialize)]
struct MetaReq {
    /// An archive store to snapshot into; without it, the backup hosts
    /// (ADR-090).
    #[serde(default)]
    store: Option<String>,
}

async fn meta_snapshot(State(api): State<Api>, Json(r): Json<MetaReq>) -> R<serde_json::Value> {
    if let Some(store) = r.store {
        return Ok(Json(
            json!({ "snapshot": api.placer.meta_snapshot(&store).await? }),
        ));
    }
    let hosts: Vec<serde_json::Value> = api
        .placer
        .meta_backup()
        .await?
        .into_iter()
        .map(|(host, r)| match r {
            Ok(path) => json!({ "host": host, "path": path, "error": null }),
            Err(e) => json!({ "host": host, "path": null, "error": e }),
        })
        .collect();
    Ok(Json(json!({ "hosts": hosts })))
}

/// A goal (`{"goal": "free" | "tidy" | "speedup", ...}`), or the older
/// free-space form without `goal`.
#[derive(Deserialize)]
#[serde(untagged)]
enum PlanReq {
    Goal(nest_place::plan::Goal),
    Free {
        /// (host or @group, desired free bytes)
        free: Vec<(String, u64)>,
        /// Archive stores sole copies may be offloaded into, filled in
        /// order; none means the plan only removes redundant copies.
        #[serde(default)]
        archives: Vec<String>,
    },
}

#[derive(Deserialize)]
struct TreeQ {
    /// A host or archive store name; the whole cluster when absent.
    scope: Option<String>,
    /// `logical` (default) or `copies` (size times copies).
    weight: Option<String>,
    /// `models` (default) or `path`.
    shape: Option<String>,
    root: Option<String>,
    depth: Option<u32>,
    max: Option<usize>,
}

/// A size-weighted tree of what sparknest holds, for treemaps, plus the
/// free space of the stores in scope.
async fn space_tree(State(api): State<Api>, Query(q): Query<TreeQ>) -> R<serde_json::Value> {
    let nodes = api.placer.places()?;
    let archives = api.placer.archive_stores()?;
    let mut names: HashMap<StoreId, String> = nodes
        .iter()
        .map(|h| (StoreId(h.node.0), h.name.clone()))
        .collect();
    names.extend(archives.iter().map(|(id, n, _)| (*id, n.clone())));
    let scope = q.scope.filter(|s| !s.is_empty() && s != "all");
    let store = match &scope {
        None => None,
        Some(s) => Some(
            names
                .iter()
                .find(|(_, n)| *n == s)
                .map(|(id, _)| *id)
                .ok_or_else(|| bad(format!("no host or archive store named {s}")))?,
        ),
    };
    let req = nest_place::space::TreeReq {
        store,
        weight: if q.weight.as_deref() == Some("copies") {
            nest_place::space::Weight::Copies
        } else {
            nest_place::space::Weight::Logical
        },
        models: q.shape.as_deref() != Some("path"),
        root: q.root.unwrap_or_else(|| "/".into()),
        depth: q.depth.unwrap_or(6).min(32),
        max_children: q.max.unwrap_or(150).clamp(2, 2000),
        hub: api.hub.clone(),
        store_names: names,
        refs: if q.shape.as_deref() != Some("path") {
            hub_refs(&api).await
        } else {
            HashMap::new()
        },
    };
    let c = api.conn()?;
    let tree = tokio::task::spawn_blocking(move || nest_place::space::tree(&c, &req))
        .await
        .map_err(|e| bad(e.to_string()))??;
    // Free space of what is in scope: hosts from their status, archives
    // through a healthy gateway.
    let mut free = Vec::new();
    for s in api.placer.status().await? {
        if scope.as_ref().is_none_or(|x| *x == s.name)
            && let Some(i) = &s.info
        {
            free.push(json!({ "name": s.name, "kind": "host", "free": i.free_bytes, "total": i.total_bytes, "held": i.object_bytes }));
        }
    }
    // Each host's extra disks, places of their own (ADR-073).
    for d in api.placer.disks_listing().await.into_values().flatten() {
        if !d.primary && d.healthy && scope.as_ref().is_none_or(|x| *x == d.name) {
            free.push(json!({ "name": d.name, "kind": "host", "free": d.free_bytes, "total": d.total_bytes, "held": d.object_bytes }));
        }
    }
    for st in api.placer.stores().await? {
        if scope.as_ref().is_none_or(|x| *x == st.name)
            && let Some((_, h)) = st.gateways.iter().find(|(_, h)| h.healthy)
        {
            free.push(json!({ "name": st.name, "kind": "archive", "free": h.free_bytes, "total": h.total_bytes, "held": h.object_bytes }));
        }
    }
    Ok(Json(json!({ "tree": tree, "stores": free })))
}

#[derive(Deserialize)]
pub(crate) struct LogsReq {
    /// One host; every node when absent.
    pub(crate) host: Option<String>,
    /// Least severe level shown: error, warn, info (default), debug.
    pub(crate) level: Option<String>,
    /// Case-insensitive text the message or target must contain.
    pub(crate) q: Option<String>,
    pub(crate) limit: Option<usize>,
}

async fn logs(
    State(api): State<Api>,
    axum::extract::Query(r): axum::extract::Query<LogsReq>,
) -> R<serde_json::Value> {
    let (lines, missing) = api
        .placer
        .logs(
            r.host.as_deref().filter(|h| !h.is_empty()),
            nest_place::logs::LogQuery {
                level: r.level,
                contains: r.q.filter(|q| !q.is_empty()),
                after: None,
                since_ms: None,
                limit: r.limit,
            },
        )
        .await?;
    let lines: Vec<_> = lines
        .into_iter()
        .map(|(host, l)| {
            json!({ "host": host, "ts_ms": l.ts_ms, "level": l.level, "target": l.target, "message": l.message })
        })
        .collect();
    Ok(Json(json!({ "lines": lines, "unreachable": missing })))
}

async fn cancel_job(State(api): State<Api>, Path(id): Path<u64>) -> R<serde_json::Value> {
    api.placer.cancel_job(id).await?;
    Ok(Json(json!({ "cancelled": id })))
}

async fn make_plan(State(api): State<Api>, Json(r): Json<PlanReq>) -> R<serde_json::Value> {
    Ok(Json(
        serde_json::to_value(
            api.placer
                .plan_in(
                    match r {
                        PlanReq::Goal(nest_place::plan::Goal::Consolidate {
                            selector,
                            host,
                            ..
                        }) => nest_place::plan::Goal::Consolidate {
                            selector: api.selector_string(&selector),
                            host,
                            hub: api.hub.clone(),
                        },
                        PlanReq::Goal(nest_place::plan::Goal::Place {
                            selector,
                            hosts,
                            factor,
                            by_speed,
                            ..
                        }) => nest_place::plan::Goal::Place {
                            selector: api.selector_string(&selector),
                            hosts,
                            factor,
                            by_speed,
                            hub: api.hub.clone(),
                        },
                        PlanReq::Goal(nest_place::plan::Goal::Offgrid {
                            selector,
                            hosts,
                            spread,
                            ..
                        }) => nest_place::plan::Goal::Offgrid {
                            selector: api.selector_string(&selector),
                            hosts,
                            spread,
                            hub: api.hub.clone(),
                        },
                        PlanReq::Goal(g) => g,
                        PlanReq::Free { free, archives } => {
                            nest_place::plan::Goal::Free { free, archives }
                        }
                    },
                    &api.hub,
                )
                .await?,
        )
        .unwrap_or_default(),
    ))
}

async fn get_plan(State(api): State<Api>, Path(id): Path<u64>) -> R<serde_json::Value> {
    Ok(Json(
        serde_json::to_value(api.placer.get_plan(id)?).unwrap_or_default(),
    ))
}

#[derive(Deserialize)]
struct SelectReq {
    /// One host's copies; every host's when absent.
    #[serde(default)]
    host: Option<String>,
    /// Models (org/name, hf:org/name), directories or files; every copy
    /// (on `host`) when empty.
    #[serde(default)]
    matches: Vec<String>,
    /// true takes copies back into the plan, false skips them.
    on: bool,
}

/// Edit a proposed plan: skip copies or take them back. Returns the plan
/// and how many copies changed.
async fn select_plan(
    State(api): State<Api>,
    Path(id): Path<u64>,
    Json(r): Json<SelectReq>,
) -> R<serde_json::Value> {
    let (plan, changed) = api.placer.select_plan(
        id,
        r.host.as_deref().filter(|h| !h.is_empty()),
        &r.matches,
        r.on,
    )?;
    Ok(Json(json!({ "plan": plan, "changed": changed })))
}

async fn apply_plan(State(api): State<Api>, Path(id): Path<u64>) -> R<serde_json::Value> {
    Ok(Json(json!({ "job": api.placer.apply_plan(id).await? })))
}

async fn groups(State(api): State<Api>) -> R<serde_json::Value> {
    let g: Vec<_> = api
        .placer
        .groups()?
        .into_iter()
        .map(|(n, m)| json!({ "name": n, "members": m }))
        .collect();
    Ok(Json(json!({ "groups": g })))
}

#[derive(Deserialize)]
struct GroupReq {
    members: Vec<String>,
}

async fn set_group(
    State(api): State<Api>,
    Path(name): Path<String>,
    Json(r): Json<GroupReq>,
) -> R<serde_json::Value> {
    api.placer.set_group(&name, r.members).await?;
    Ok(Json(json!({ "group": name })))
}

async fn delete_group(State(api): State<Api>, Path(name): Path<String>) -> R<serde_json::Value> {
    api.placer.delete_group(&name).await?;
    Ok(Json(json!({ "deleted": name })))
}

/// Cluster-wide settings (ADR-056): every known one with its value,
/// default, unit and whether it was set.
async fn settings(State(api): State<Api>) -> R<serde_json::Value> {
    let set: std::collections::HashMap<String, u64> = api
        .vfs
        .data()
        .with_reader(nest_meta::query::settings)
        .map_err(|e| NestError::Io(format!("metadata: {e}")))?
        .into_iter()
        .collect();
    let names: HashMap<u64, String> = api
        .placer
        .nodes()
        .map(|n| n.into_iter().map(|h| (h.node.0, h.name)).collect())
        .unwrap_or_default();
    let all: Vec<_> = nest_types::Setting::ALL
        .iter()
        .map(|s| {
            let (min, max) = s.range();
            let value = set.get(s.name()).copied().unwrap_or(s.default_value());
            json!({
                "name": s.name(),
                "value": value,
                // A host-valued setting: the host's name (none when 0).
                "host": s.is_host().then(|| names.get(&value).cloned()).flatten(),
                "default": s.default_value(),
                "set": set.contains_key(s.name()),
                "unit": s.unit(),
                "min": min,
                "max": max,
                "about": s.about(),
            })
        })
        .collect();
    Ok(Json(json!({ "settings": all })))
}

#[derive(Deserialize)]
struct SettingReq {
    value: SettingValue,
}

/// A number in the setting's unit, or for a host-valued setting
/// (`preferred-leader`) a host name, stored as its node id.
#[derive(Deserialize)]
#[serde(untagged)]
enum SettingValue {
    Number(u64),
    Host(String),
}

fn setting_value(api: &Api, s: nest_types::Setting, v: SettingValue) -> Result<u64, ApiError> {
    match v {
        SettingValue::Host(h) if s.is_host() && h.parse::<u64>().is_err() => {
            let hosts: Vec<(u64, String)> = api
                .placer
                .nodes()?
                .into_iter()
                .map(|h| (h.node.0, h.name))
                .collect();
            host_value(s, SettingValue::Host(h), &hosts)
        }
        v => host_value(s, v, &[]),
    }
}

/// A setting's value from a request: a number, or for a host-valued
/// setting a host's name (or `node<id>`) among `hosts`.
fn host_value(
    s: nest_types::Setting,
    v: SettingValue,
    hosts: &[(u64, String)],
) -> Result<u64, ApiError> {
    match v {
        SettingValue::Number(n) => Ok(n),
        SettingValue::Host(h) if s.is_host() => {
            if let Ok(n) = h.parse() {
                return Ok(n);
            }
            hosts
                .iter()
                .find(|(id, name)| *name == h || format!("node{id}") == h)
                .map(|(id, _)| *id)
                .ok_or_else(|| bad(format!("unknown host {h:?}")))
        }
        SettingValue::Host(h) => Err(bad(format!(
            "{} takes a number ({}), not {h:?}",
            s.name(),
            s.unit()
        ))),
    }
}

#[cfg(test)]
mod setting_tests {
    use super::{SettingValue, host_value};
    use nest_types::Setting;

    fn parse(v: serde_json::Value) -> SettingValue {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn a_host_setting_takes_a_name_or_an_id() {
        let hosts = vec![(1, "raptor".to_string()), (4, "kiwi".to_string())];
        let s = Setting::PreferredLeader;
        let v = |j| host_value(s, parse(j), &hosts).map_err(|e| e.1);
        assert_eq!(v(serde_json::json!("raptor")), Ok(1));
        assert_eq!(v(serde_json::json!("node4")), Ok(4));
        assert_eq!(v(serde_json::json!("4")), Ok(4));
        assert_eq!(v(serde_json::json!(7)), Ok(7));
        assert!(v(serde_json::json!("@all")).is_err());
        assert!(
            v(serde_json::json!("emu"))
                .unwrap_err()
                .contains("unknown host")
        );
        let w = host_value(
            Setting::ReadRecoveryWait,
            parse(serde_json::json!("raptor")),
            &hosts,
        );
        assert!(w.is_err());
        assert_eq!(
            host_value(
                Setting::ReadRecoveryWait,
                parse(serde_json::json!(5000)),
                &[]
            )
            .map_err(|e| e.1),
            Ok(5000)
        );
        assert_eq!(
            host_value(
                Setting::WalCheckpointSecs,
                parse(serde_json::json!(30)),
                &[]
            )
            .map_err(|e| e.1),
            Ok(30)
        );
        assert!(
            host_value(
                Setting::WalCheckpointSecs,
                parse(serde_json::json!("30s")),
                &[]
            )
            .is_err()
        );
    }
}

fn known_setting(name: &str) -> Result<nest_types::Setting, ApiError> {
    nest_types::Setting::parse(name).ok_or_else(|| {
        let names: Vec<_> = nest_types::Setting::ALL.iter().map(|s| s.name()).collect();
        ApiError(
            StatusCode::NOT_FOUND,
            format!("no setting {name:?}; known: {}", names.join(", ")),
        )
    })
}

async fn put_setting(
    api: &Api,
    s: nest_types::Setting,
    value: Option<u64>,
) -> Result<(), ApiError> {
    require_every_host_upgraded(api, "changing a cluster setting").await?;
    api.vfs
        .data()
        .meta()
        .propose(nest_meta::Command::SetSetting {
            name: s.name().into(),
            value,
        })
        .await?;
    Ok(())
}

async fn set_setting(
    State(api): State<Api>,
    Path(name): Path<String>,
    Json(r): Json<SettingReq>,
) -> R<serde_json::Value> {
    let s = known_setting(&name)?;
    let value = setting_value(&api, s, r.value)?;
    let (min, max) = s.range();
    if !(min..=max).contains(&value) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("{name} must be {min}..={max} {}", s.unit()),
        ));
    }
    if s.is_host() && value != 0 {
        let voter = api
            .vfs
            .data()
            .meta()
            .metrics()
            .membership_config
            .membership()
            .voter_ids()
            .any(|v| v == value);
        if !voter {
            return Err(bad(format!(
                "node {value} is not a voter; only a voter can lead"
            )));
        }
    }
    // 0 for a host means none: back to the default.
    let stored = (!(s.is_host() && value == 0)).then_some(value);
    put_setting(&api, s, stored).await?;
    Ok(Json(json!({ "name": name, "value": value })))
}

async fn reset_setting(State(api): State<Api>, Path(name): Path<String>) -> R<serde_json::Value> {
    let s = known_setting(&name)?;
    put_setting(&api, s, None).await?;
    Ok(Json(json!({ "name": name, "value": s.default_value() })))
}

#[cfg(test)]
mod hub_repo_tests {
    use super::hub_repo_dir;

    #[test]
    fn repo_folders_are_recognised() {
        let h = "/hf-home/hub";
        assert_eq!(
            hub_repo_dir(h, "/hf-home/hub/models--org--Name-v1").as_deref(),
            Some("hf:org/Name-v1")
        );
        assert_eq!(
            hub_repo_dir(h, "/hf-home/hub/datasets--org--set/").as_deref(),
            Some("hf-dataset:org/set")
        );
        assert_eq!(
            hub_repo_dir(h, "/hf-home/hub").as_deref(),
            Some("/hf-home/hub")
        );
        assert_eq!(hub_repo_dir(h, "/hf-home").as_deref(), Some("/hf-home/hub"));
        // Files inside a repo, the shared store and other trees stay plain.
        assert_eq!(
            hub_repo_dir(h, "/hf-home/hub/models--org--n/snapshots/abc/x"),
            None
        );
        assert_eq!(hub_repo_dir(h, "/hf-home/hub/blobs/3e"), None);
        assert_eq!(hub_repo_dir(h, "/datasets/imagenet"), None);
    }
}

#[cfg(test)]
mod version_tests {
    #[test]
    fn semver_orders_releases() {
        use nest_place::placer::semver;
        assert!(semver("0.4.1") > semver("0.4.0"));
        assert!(semver("0.10.0") > semver("0.9.9"));
        assert!(semver("1.0.0") >= semver("1.0.0-rc1"));
        assert_eq!(semver("junk"), (0, 0, 0));
    }
}
