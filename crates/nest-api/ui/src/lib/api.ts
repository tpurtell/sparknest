// The daemon's HTTP API, with the bearer token from `nest ui`'s link.

let token = "";

/** `hash` without its `token=` parameter (`#token=…` alone: nothing). */
export function withoutToken(hash: string): string {
  const h = hash.replace(/^#/, "");
  const [path, q = ""] = h.startsWith("token=") ? ["", h] : h.split("?");
  const p = new URLSearchParams(q);
  p.delete("token");
  const qs = p.toString();
  return path || qs ? `#${path}${qs ? "?" + qs : ""}` : "";
}
// Kept in localStorage: iOS Safari discards a background tab and reloads it
// on return, often without its sessionStorage (always, from the home
// screen), which sent the page back to the login form. Forgotten only when
// the node refuses it.
const KEY = "nest-token";
function keep(t: string) {
  try {
    if (t) localStorage.setItem(KEY, t);
    else localStorage.removeItem(KEY);
  } catch {
    /* storage blocked: the token lasts this page view */
  }
}
try {
  const m = location.hash.match(/token=([0-9a-f]+)/);
  if (m) {
    token = m[1];
    keep(token);
    // Drop the token from the address, keeping any route (#/loads?token=…).
    history.replaceState(null, "", location.pathname + location.search + withoutToken(location.hash));
  } else token = localStorage.getItem(KEY) || sessionStorage.getItem(KEY) || "";
} catch {
  /* storage blocked: the login form still works for this page view */
}

export const hasToken = () => token !== "";

/** Whether the node refuses this token (401) over plain HTTP, which can see
 * the status a WebSocket handshake hides. Unknown (a network error, the
 * node restarting) counts as not refused. */
export async function tokenRefused(): Promise<boolean> {
  try {
    const r = await fetch("/v1/status", { headers: { authorization: `Bearer ${token}` } });
    return r.status === 401;
  } catch {
    return false;
  }
}
/** A link that downloads `path` (a file, or a directory as .tar). */
export const downloadUrl = (path: string) =>
  `/v1/download?path=${encodeURIComponent(path)}&token=${encodeURIComponent(token)}`;
export const authHeader = () => "Bearer " + token;
/** The page's WebSocket (a WebSocket cannot send a header). */
export const wsUrl = () =>
  `${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/v1/ws?token=${encodeURIComponent(token)}`;
export function setToken(t: string) {
  token = t.trim();
  keep(token);
}
/** The node refused the token: forget it, so a reload asks for another. */
export function forgetToken() {
  token = "";
  keep("");
}

export class ApiError extends Error {
  constructor(
    message: string,
    public status: number,
  ) {
    super(message);
  }
}

/** Requests in flight and the age of the oldest, for the "API slow" pill. */
export const net = { inflight: new Map<number, number>(), seq: 0 };

type Transport = (method: string, path: string, body: unknown, timeoutMs: number) => Promise<{ status: number; body: any }>;
let transport: Transport | null = null;
/** Every API call travels over the page's WebSocket (state.svelte.ts). */
export const setTransport = (t: Transport) => (transport = t);

export async function api<T = any>(method: string, path: string, body?: unknown, timeoutMs = 20_000): Promise<T> {
  if (!transport) throw new ApiError("not connected", 0);
  const id = ++net.seq;
  net.inflight.set(id, performance.now());
  try {
    const r = await transport(method, path, body, timeoutMs);
    if (r.status >= 400) throw new ApiError(r.body?.error || `HTTP ${r.status}`, r.status);
    return r.body as T;
  } finally {
    net.inflight.delete(id);
  }
}

export const get = <T = any>(p: string) => api<T>("GET", p);
/** Plans and actions may take longer than a status poll. */
export const post = <T = any>(p: string, b: unknown = {}) => api<T>("POST", p, b, 60_000);
export const del = <T = any>(p: string) => api<T>("DELETE", p);

// ---------------------------------------------------------------- types

export interface NodeInfo {
  node: number;
  name: string;
  mountpoint?: string;
  total_bytes: number;
  free_bytes: number;
  objects: number;
  object_bytes: number;
  rails: string[];
  serving: boolean;
  leader?: number;
  applied: number;
  version: string;
  fabric_read_bytes: number;
  fabric_served_bytes: number;
  /** Read from its own disk through sparknest (tracked, not passthrough). */
  local_read_bytes?: number;
  /** Files read directly because reads are scattered (ADR-031). */
  scattered_files?: number;
  /** Readahead chunks fetched and dropped, and bytes of them used. */
  readahead_dropped_bytes?: number;
  readahead_used_bytes?: number;
  /** Read latencies by kind and size, readahead waste: last 10 s, 1 min, 10 min. */
  io_windows?: IoWindow[];
  io?: SourceReport[];
  disk_read_bps?: number;
  link_bps?: number;
}
export interface SourceReport {
  source: "Local" | { Peer: number };
  latency_us: number;
  measured: boolean;
  in_flight: number;
  bytes_per_s: number;
  bytes_total: number;
  reads_total: number;
  errors: number;
}
export interface NodeStatus {
  node: number;
  name: string;
  info?: NodeInfo;
  error?: string;
  /** On the LAN only, not the RDMA fabric (ADR-047). */
  offgrid?: boolean;
}
export interface Status {
  /** This node's id. */
  me?: number;
  leader?: number;
  entries: number;
  nodes: NodeStatus[];
}
export interface StoreHealth {
  healthy: boolean;
  total_bytes: number;
  free_bytes: number;
  objects: number;
  object_bytes: number;
  error?: string;
}
export interface Store {
  id: number;
  name: string;
  path: string;
  gateways: [string, StoreHealth][];
}
/** One of a host's stores: its live store (primary) or an extra disk (ADR-073). */
export interface DiskInfo {
  store: number;
  name: string;
  path: string;
  healthy: boolean;
  total_bytes: number;
  free_bytes: number;
  objects: number;
  object_bytes: number;
  read_bps: number;
  primary: boolean;
}
export interface JobProgress {
  total_files: number;
  done_files: number;
  total_bytes: number;
  done_bytes: number;
  failed: [number, string][];
  finished: boolean;
  cancelled?: boolean;
  /** Bytes already landed of files still being copied (older hosts: absent). */
  partial_bytes?: number;
}
export interface Job {
  id: number;
  what: string;
  hosts: Record<string, JobProgress>;
  pending: number;
  finished: boolean;
  error?: string;
  started_ms: number;
  finished_ms?: number;
  cancelled?: boolean;
  notes?: string[];
  /** The host that runs it. */
  node?: string;
  summary?: SelectionSummary;
}
export interface IoClass {
  kind: "Disk" | "Fabric" | "Served";
  /** Upper bound of the size class, bytes (0: larger). */
  max_bytes: number;
  count: number;
  bytes: number;
  mean_us: number;
  p50_us: number;
  p90_us: number;
  p99_us: number;
}
export interface IoWindow {
  ms: number;
  classes: IoClass[];
  readahead_dropped: number;
  readahead_used: number;
}
export interface Readiness {
  host: string;
  files: number;
  bytes: number;
  missing_files: number;
  missing_bytes: number;
  ready: boolean;
}
export interface HostUsage {
  opens: number;
  last_open_ms: number;
  local_bytes: number;
  net_bytes: number;
}
export interface Repo {
  repo: string;
  kind: "model" | "dataset";
  selector: string;
  files: number;
  bytes: number;
  writing: number;
  revisions: number;
  /** When several revisions are cached, each is its own row: its branch
   *  (or commit) and every ref naming it. */
  branch?: string | null;
  branches?: string[];
  hosts: Readiness[];
  usage: Record<string, HostUsage>;
  last_open_ms: number;
  error?: string;
}
export interface TreeNode {
  name: string;
  path?: string;
  kind: "dir" | "file" | "repo" | "revision" | "group" | "more" | "free";
  selector?: string;
  bytes: number;
  files: number;
  hosts?: string[];
  file?: number;
  children?: TreeNode[];
  truncated?: boolean;
}
export interface SpaceStore {
  name: string;
  kind: "host" | "archive";
  free: number;
  total: number;
  held: number;
}
export interface Copy {
  file: number;
  generation: number;
  size: number;
  path: string;
  why: string;
  /** Removed only once this node holds the file. */
  keeper?: number;
  /** Left out of the plan by the person editing it. */
  skip?: boolean;
  /** Model (org/name) or directory, and the file's name there. */
  group?: string;
  name?: string;
}
export type Step =
  | { kind: "evict"; host: string; bytes: number; copies: Copy[]; requires?: number }
  | { kind: "offload"; host: string; store: string; bytes: number; copies: Copy[] }
  | { kind: "replicate"; host: string; bytes: number; copies: Copy[] };
export interface Plan {
  id: number;
  goal: any;
  hosts: { host: string; free_now: number; target: number; projected_free: number; total: number }[];
  archives: {
    store: string;
    reachable: boolean;
    free_now: number;
    total: number;
    adds: number;
    projected_free: number;
  }[];
  steps: Step[];
  blocked: string[];
  notes: string[];
  feasible: boolean;
}
/** What a rule's or replicate job's selection covers (absent on older hosts). */
export interface SelectionSummary {
  files?: number;
  bytes?: number;
  /** Repos (`org/name`) it belongs to. */
  models?: string[];
  paths?: string[];
  error?: string;
}
export interface Rule {
  name: string;
  selector: string;
  hosts: string[];
  auto: boolean;
  revision: number;
  /** What it names no longer exists: it holds nothing (plans pass over it). */
  gone?: boolean;
  summary?: SelectionSummary;
}
export interface LogLine {
  host: string;
  seq?: number;
  ts_ms: number;
  level: string;
  target: string;
  message: string;
}
