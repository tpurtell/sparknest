#!/usr/bin/env bash
# Move a host between off-grid and the RDMA fabric (ADR-050, ADR-097), from
# raptor. Cutover installs the moved host's new node.toml, changes its role,
# restarts it, and updates cluster.members in node.toml on all other reachable
# hosts (naming any offline hosts whose node.toml still needs updating, #1429).
#
#   scripts/move-host.sh check        HOST fabric --addr 10.55.0.7   ready to move?
#   scripts/move-host.sh render       HOST fabric --addr 10.55.0.7   print it, write nothing
#   scripts/move-host.sh prepare      HOST fabric --addr 10.55.0.7   write node.toml.fabric
#   scripts/move-host.sh cutover      HOST fabric --addr 10.55.0.7 --cleared
#   scripts/move-host.sh verify       HOST fabric
#   scripts/move-host.sh sync-configs [SKIP_HOST]                    sync node.toml voters on reachable hosts
#
# and the same with `offgrid` (no --addr: its LAN address from cluster.env)
# to go back. Onto the fabric: cable it, set its fabric addresses, boot; it
# comes up still off-grid and works. Then check, prepare, and cutover once
# CuteAFD has cleared the restart (containers binding the mount must be
# recreated after it): cutover installs the new node.toml (the old one kept
# as node.toml.<old role>), changes the role (the LAN address is recorded
# first), restarts the daemon, updates node.toml on all other reachable hosts,
# and verifies. A host can stay up on either config for as long as it takes
# between steps.
set -euo pipefail
cd "$(dirname "$0")/.."
source "${SPARKNEST_ENV:-scripts/cluster.env}"

CLUSTER=${SPARKNEST_CLUSTER_NAME:-sparknest}
STATE=${SPARKNEST_STATE:-/srv/sparknest}
MOUNT=${SPARKNEST_MOUNT_PATH:-/mnt/sparknest}
PORT=${SPARKNEST_PORT_NUM:-7400}
BIN=${SPARKNEST_BIN:-/home/linuxbrew/.linuxbrew/opt/sparknest/bin}
if [ -n "${SPARKNEST_SSH:-}" ]; then
  read -r -a SSH <<<"$SPARKNEST_SSH"
else
  SSH=(ssh -o BatchMode=yes -o ConnectTimeout=10)
fi
NEED=0.10.0

usage() { sed -n '2,22p' "$0" >&2; exit 2; }

cmd=${1:-}
[ -n "$cmd" ] || usage
host="" role="" addr="" cleared=0 skip_host=""
if [ "$cmd" = sync-configs ]; then
  skip_host=${2:-}
else
  host=${2:-}; role=${3:-}
  [ -n "$host" ] && [ -n "$role" ] || usage
  shift 3
  while [ $# -gt 0 ]; do
    case "$1" in
      --addr) addr=${2:?--addr needs the fabric IP}; shift 2 ;;
      --cleared) cleared=1; shift ;;
      *) usage ;;
    esac
  done
  case "$role" in fabric|offgrid) ;; *) usage ;; esac
  [ "$role" = fabric ] && [ "$cmd" != verify ] && [ -z "$addr" ] && { echo "fabric needs --addr (its rail 0 fabric IP)" >&2; exit 2; }
  addr=${addr%%:*}
fi

lan_ip() { printf '%s\n' "${SPARKNEST_LAN[@]}" | sed -n "s/^$1://p"; }
LAN=""
if [ -n "$host" ]; then
  LAN=$(lan_ip "$host")
  [ -n "$LAN" ] || { echo "$host has no entry in SPARKNEST_LAN (scripts/cluster.env)" >&2; exit 2; }
fi

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
# Each view to a file of its own (nest net's JSON outgrows an argument).
cluster_json() { "$BIN/nest" --json cluster ls > "$TMP/cluster.json"; echo "$TMP/cluster.json"; }
status_json() { "$BIN/nest" --json status > "$TMP/status.json"; echo "$TMP/status.json"; }
net_json() { "$BIN/nest" --json net > "$TMP/net.json"; echo "$TMP/net.json"; }

fail=0
bad() { echo "  FAIL: $*"; fail=1; }
ok() { echo "  ok: $*"; }

# Cluster-side checks, from raptor.
check_cluster() {
  echo "cluster:"
  local c s
  c=$(cluster_json); s=$(status_json)
  python3 -I - "$host" "$role" "$NEED" "$c" "$s" <<'EOF' || fail=1
import json, sys
host, role, need = sys.argv[1:4]
c = json.load(open(sys.argv[4]))
s = json.load(open(sys.argv[5]))
nodes = {n["name"]: n for n in c["nodes"]}
if host not in nodes:
    print(f"  FAIL: {host} is not a member"); sys.exit(1)
voters = [n for n in c["nodes"] if n["voter"]]
me = nodes[host]
rc = 0
if role == "offgrid" and me["voter"] and len(voters) <= 3:
    print(f"  FAIL: taking {host} off the fabric would leave {len(voters)-1} voters; keep at least three"); rc = 1
elif role == "fabric" and me["voter"]:
    print(f"  note: {host} already votes (re-running a cutover?)")
else:
    print(f"  ok: {len(voters)} voters now, {len(voters) + (1 if role == 'fabric' else -1)} after")
v = lambda x: tuple(int(p) for p in (x.split("-")[0].split(".") + ["0", "0"])[:3])
hosts = s["nodes"] if isinstance(s, dict) and "nodes" in s else s
for h in hosts:
    i = h.get("info") or {}
    if not i:
        print(f"  FAIL: {h['name']} does not answer"); rc = 1
    elif v(i["version"]) < v(need):
        print(f"  FAIL: {h['name']} runs {i['version']}; every host needs {need}+ (older off-grid hosts would lose {host})"); rc = 1
if rc == 0:
    print(f"  ok: every host on {need} or later")
sys.exit(rc)
EOF
}

# Host-side checks, over SSH.
check_host() {
  echo "$host:"
  local out
  out=$("${SSH[@]}" "$host" bash -s -- "$role" "$addr" "$STATE" "$BIN" <<'HOST'
role=$1 addr=$2 state=$3 bin=$4
say() { echo "$1: $2"; }
grep -q '^listen = "0.0.0.0:' "$state/node.toml" && say ok "listens on every address" || say FAIL "node.listen must be 0.0.0.0:7400 (reached on the LAN and the fabric)"
grep -qE '^(lanes_listen|counters_listen) *=' "$state/node.toml" && say FAIL "a lanes_listen override: others dial lanes at the control port + 2" || true
grep -qE '^ *\{.*lanes *=' "$state/node.toml" && say FAIL "a member with a lanes override: lanes are dialled at the control port + 2" || true
[ "$(cat /sys/module/fuse/parameters/enable_uring 2>/dev/null)" = Y ] && say ok "FUSE over io_uring" || say note "fuse.enable_uring is N (works, slower)"
if [ "$role" = fabric ]; then
  dev=$(ip -br -4 addr | awk -v a="$addr" '{for(i=3;i<=NF;i++) if ($i ~ "^"a"/") print $1}')
  if [ -z "$dev" ]; then say FAIL "no interface has $addr (set the fabric addresses first)"; else
    say ok "$addr on $dev ($(cat /sys/class/net/$dev/operstate))"
    [ "$(cat /sys/class/net/$dev/operstate)" = up ] || say FAIL "$dev is not up (cable, switch port)"
  fi
  rail1=$(ip -br -4 addr | grep -oE '10\.55\.1\.[0-9]+' | head -1)
  [ -n "$rail1" ] && say ok "rail 1 at $rail1" || say note "no rail 1 address (10.55.1.N): one rail, ~half the bandwidth"
  for peer in 10.55.0.22 10.55.0.1; do
    ping -c 2 -W 1 -I "${addr}" "$peer" >/dev/null 2>&1 && say ok "reaches $peer on rail 0" || say FAIL "cannot reach $peer from $addr"
  done
  [ -n "$rail1" ] && { ping -c 2 -W 1 -I "$rail1" 10.55.1.22 >/dev/null 2>&1 && say ok "reaches 10.55.1.22 on rail 1" || say FAIL "cannot reach 10.55.1.22 from $rail1"; }
  if [ -n "$dev" ] && command -v rdma >/dev/null; then
    l=$(rdma link 2>/dev/null | grep " netdev $dev\b" || true)
    case "$l" in
      *"state ACTIVE"*) say ok "RDMA device $(echo "$l" | awk '{print $2}') on $dev is ACTIVE" ;;
      "") say FAIL "no RDMA device on $dev (rdma link)" ;;
      *) say FAIL "the RDMA device on $dev is not ACTIVE: $l" ;;
    esac
  fi
  if [ -x "$bin/sparknest-fabric-qos" ]; then
    "$bin/sparknest-fabric-qos" check >/dev/null 2>&1 && say ok "fabric QoS applied (DSCP 18 / PFC class 2)" || say FAIL "fabric QoS not applied: sudo $bin/sparknest-fabric-qos apply"
    systemctl is-enabled sparknest-fabric-qos.service >/dev/null 2>&1 && say ok "fabric QoS reapplied at boot" || say FAIL "fabric QoS not persisted: sudo $bin/sparknest-fabric-qos persist"
  fi
fi
docker ps -q 2>/dev/null | while read -r c; do
  docker inspect -f '{{.Name}} {{range .Mounts}}{{.Source}} {{end}}' "$c" | grep -q ' /mnt/sparknest' && \
    echo "note: container $(docker inspect -f '{{.Name}}' "$c" | sed 's,^/,,') binds the mount: recreate it after the restart"
done
true
HOST
)
  while read -r k msg; do
    case "$k" in
      ok:) ok "$msg" ;;
      FAIL:) bad "$msg" ;;
      note:) echo "  note: $msg" ;;
    esac
  done <<<"$out"
}

# The node.toml for $role, from the host's current one: only the role, the
# member list and the [fabric] section change; its disks, lanes, FUSE and HF
# settings stay.
render() {
  local c
  "${SSH[@]}" "$host" "cat $STATE/node.toml" > "$TMP/node.toml"
  c=$(cluster_json)
  local lans=""
  for e in "${SPARKNEST_LAN[@]}"; do lans+="$e,"; done
  python3 -I - "$host" "$role" "$addr" "$PORT" "$lans" "$TMP/node.toml" "$c" <<'EOF'
import json, re, sys
host, role, addr, port, lans = sys.argv[1:6]
lan = dict(e.split(":") for e in lans.split(",") if e)
cur = open(sys.argv[6]).read()
c = json.load(open(sys.argv[7]))
fabric = [n for n in c["nodes"] if n["voter"] and n["name"] != host]
def lan_of(n):
    if n["name"] in lan: return f'{lan[n["name"]]}:{port}'
    if n.get("lan"): return n["lan"]
    sys.exit(f'no LAN address for {n["name"]} (cluster.env SPARKNEST_LAN)')
lines = []
if role == "fabric":
    rows = sorted([(n["id"], n["name"], n["addr"], lan_of(n)) for n in fabric]
                  + [(next(n["id"] for n in c["nodes"] if n["name"] == host), host, f"{addr}:{port}", f"{lan[host]}:{port}")])
    lines.append("members = [")
    lines += [f'  {{ id = {i}, name = "{nm}", addr = "{a}", lan = "{l}" }},' for i, nm, a, l in rows]
    lines.append("]")
else:
    lines.append("# The fabric hosts at their LAN addresses; this host dials them.")
    lines.append("members = [")
    lines += [f'  {{ id = {n["id"]}, name = "{n["name"]}", addr = "{lan_of(n)}" }},' for n in sorted(fabric, key=lambda n: n["id"])]
    lines.append("]")
members = "\n".join(lines)
out = re.sub(r'(?m)^# The fabric hosts at their LAN addresses.*\n', '', cur)
out = re.sub(r'(?ms)^members = \[\n.*?^\]\n?', members + "\n", out, count=1)
out = re.sub(r'(?m)^role = "[a-z]+"\n', '', out)
if role == "offgrid":
    out = re.sub(r'(?m)^(name = .*\n)', r'\1role = "offgrid"\n', out, count=1)
    out = re.sub(r'(?ms)^\[fabric\]\n.*?(?=^\[|\Z)', '', out)
elif not re.search(r'(?m)^\[fabric\]', out):
    out = re.sub(r'(?m)^\[fuse\]', '[fabric]\nmode = "auto"\n\n[fuse]', out, count=1)
out = re.sub(r'(?m)\A# Generated by .*\n', '', out)
what = "a fabric host" if role == "fabric" else "an off-grid host"
print(f"# Generated by scripts/move-host.sh: {what} (ADR-097).\n" + out.rstrip("\n"))
EOF
}

prepare() {
  local new
  new=$(render)
  printf '%s\n' "$new" | "${SSH[@]}" "$host" "cat > $STATE/node.toml.$role"
  echo "$host: $STATE/node.toml.$role written; against the running node.toml:"
  "${SSH[@]}" "$host" "diff -u $STATE/node.toml $STATE/node.toml.$role" || true
  if "${SSH[@]}" "$host" "$BIN/sparknestd --config $STATE/node.toml.$role --check" >/dev/null; then
    echo "$host: node.toml.$role passes sparknestd --check"
  else
    echo "$host: node.toml.$role FAILS sparknestd --check"; exit 1
  fi
}

update_cluster_env() {
  local arch
  arch=$("${SSH[@]}" "$host" uname -m)
  python3 -I - "$host" "$role" "$addr" "$arch" <<'EOF'
import re, sys
host, role, addr, arch = sys.argv[1:5]
p = "scripts/cluster.env"; s = open(p).read()
def block(name):
    m = re.search(rf'(?ms)^{name}=\(\n(.*?)^\)', s); return m
hosts, off = block("SPARKNEST_HOSTS"), block("SPARKNEST_OFFGRID")
oline = re.search(rf'(?m)^  "{host}:(\d+):(\d+)"\n', off.group(1))
hline = re.search(rf'(?m)^  "{host}:(\d+):[0-9.]+:\w+"\n', hosts.group(1))
if role == "fabric" and oline:
    nid = oline.group(1)
    s = s.replace(oline.group(0), "", 1)
    s = re.sub(r'(?ms)(^SPARKNEST_HOSTS=\(\n.*?)(^\))', lambda m: m.group(1) + f'  "{host}:{nid}:{addr}:{arch}"\n' + m.group(2), s, count=1)
elif role == "offgrid" and hline:
    nid = hline.group(1)
    s = s.replace(hline.group(0), "", 1)
    s = re.sub(r'(?ms)(^SPARKNEST_OFFGRID=\(\n.*?)(^\))', lambda m: m.group(1) + f'  "{host}:{nid}:4"\n' + m.group(2), s, count=1)
else:
    sys.exit(0)
open(p, "w").write(s)
print(f"scripts/cluster.env: {host} listed as {role}; commit it")
EOF
}

# Update cluster.members in node.toml on every reachable peer host (both
# fabric and off-grid) so a full-outage re-found uses the current voters,
# and clearly name any hosts that could not be reached (#1429).
sync_other_configs() {
  local skip=${1:-} c lans="" peer
  c=$(cluster_json)
  for e in "${SPARKNEST_LAN[@]}"; do lans+="$e,"; done
  local peers=()
  while IFS= read -r peer; do
    [ -n "$peer" ] && [ "$peer" != "$skip" ] && peers+=("$peer")
  done < <(
    {
      python3 -I - "$c" <<'EOF'
import json, sys
for n in json.load(open(sys.argv[1])).get("nodes", []):
    if n.get("name"):
        print(n["name"])
EOF
      for e in "${SPARKNEST_HOSTS[@]}"; do printf '%s\n' "${e%%:*}"; done
      for e in "${SPARKNEST_OFFGRID[@]}"; do printf '%s\n' "${e%%:*}"; done
    } | sort -u
  )
  local updated=() unchanged=() unreachable=()
  for peer in "${peers[@]}"; do
    if ! "${SSH[@]}" "$peer" "cat $STATE/node.toml" > "$TMP/peer-$peer.toml" 2>"$TMP/peer-$peer.err"; then
      local why
      why=$(head -1 "$TMP/peer-$peer.err" | tr '\r\n' ' ')
      unreachable+=("$peer (${why:-unreachable via ssh})")
      continue
    fi
    if ! python3 -I - "$PORT" "$lans" "$TMP/peer-$peer.toml" "$c" > "$TMP/peer-$peer.new" 2>"$TMP/peer-$peer.err" <<'EOF'
import json, re, sys, tomllib
port, lans = sys.argv[1:3]
lan = dict(e.split(":") for e in lans.split(",") if e)
cur = open(sys.argv[3]).read()
c = json.load(open(sys.argv[4]))
voters = sorted((n for n in c["nodes"] if n["voter"]), key=lambda n: n["id"])
if not voters:
    sys.exit("no voters in cluster membership")
offgrid = tomllib.loads(cur).get("node", {}).get("role") == "offgrid"
def lan_of(n):
    if n["name"] in lan:
        return f'{lan[n["name"]]}:{port}'
    if n.get("lan"):
        return n["lan"]
    return None
lines = ["members = ["]
for n in voters:
    l = lan_of(n)
    if offgrid:
        if not l:
            sys.exit(f'no LAN address for voter {n["name"]}')
        lines.append(f'  {{ id = {n["id"]}, name = "{n["name"]}", addr = "{l}" }},')
    else:
        lan_part = f', lan = "{l}"' if l else ""
        lines.append(f'  {{ id = {n["id"]}, name = "{n["name"]}", addr = "{n["addr"]}"{lan_part} }},')
lines.append("]")
members = "\n".join(lines)
out, count = re.subn(r'(?ms)^members\s*=\s*\[.*?^\]', members, cur, count=1)
if count != 1:
    sys.exit("no members = [...] block found in node.toml")
sys.stdout.write(out)
EOF
    then
      local why
      why=$(head -1 "$TMP/peer-$peer.err" | tr '\r\n' ' ')
      unreachable+=("$peer (${why:-render failed})")
      continue
    fi
    if cmp -s "$TMP/peer-$peer.toml" "$TMP/peer-$peer.new"; then
      unchanged+=("$peer")
      continue
    fi
    if "${SSH[@]}" "$peer" "cat > $STATE/node.toml.new && $BIN/sparknestd --config $STATE/node.toml.new --check >/dev/null && mv -f $STATE/node.toml.new $STATE/node.toml" < "$TMP/peer-$peer.new" 2>"$TMP/peer-$peer.err"; then
      updated+=("$peer")
    else
      "${SSH[@]}" "$peer" "rm -f $STATE/node.toml.new" >/dev/null 2>&1 || true
      local why
      why=$(head -1 "$TMP/peer-$peer.err" | tr '\r\n' ' ')
      unreachable+=("$peer (${why:-config check or write failed})")
    fi
  done
  if [ ${#updated[@]} -gt 0 ]; then
    echo "updated node.toml on ${#updated[@]} hosts: ${updated[*]}"
  fi
  if [ ${#unchanged[@]} -gt 0 ]; then
    echo "node.toml already current on ${#unchanged[@]} hosts: ${unchanged[*]}"
  fi
  if [ ${#unreachable[@]} -gt 0 ]; then
    echo "WARNING: could not update node.toml on ${#unreachable[@]} hosts:" >&2
    for u in "${unreachable[@]}"; do
      echo "  - $u" >&2
    done
    echo "Update cluster.members in $STATE/node.toml on those hosts when they return (or run \`scripts/move-host.sh sync-configs\`)." >&2
  fi
}

verify() {
  echo "verify $host as $role:"
  local c s n
  c=$(cluster_json); s=$(status_json); n=$(net_json)
  python3 -I - "$host" "$role" "$c" "$s" "$n" <<'EOF' || fail=1
import json, sys
host, role = sys.argv[1:3]
c, s, net = (json.load(open(f)) for f in sys.argv[3:6])
rc = 0
def say(good, msg):
    global rc
    print(("  ok: " if good else "  FAIL: ") + msg)
    rc |= 0 if good else 1
nodes = {x["name"]: x for x in c["nodes"]}
me = nodes[host]
say(me["voter"] == (role == "fabric"), f'{host} is a {"voter" if me["voter"] else "learner"} at {me["addr"]}' + (f' (LAN {me["lan"]})' if me.get("lan") else ""))
hosts = s["nodes"] if isinstance(s, dict) and "nodes" in s else s
info = next((h.get("info") for h in hosts if h["name"] == host), None) or {}
say(bool(info.get("serving")), f'{host} serving, version {info.get("version")}')
if role == "fabric":
    say(bool(info.get("rails")), f'RDMA rails: {", ".join(info.get("rails") or []) or "none"}')
pid = me["id"]
offgrid = [x["name"] for x in c["nodes"] if not x["voter"] and x["name"] != host]
for h in net:
    rep = h.get("report") or {}
    peers = {p["peer"]: p for p in rep.get("peers", [])}
    if h["name"] == host:
        continue
    p = peers.get(pid)
    if p is None:
        say(False, f'{h["name"]}: no connection to {host}'); continue
    if h["name"] in offgrid:
        say(p.get("lanes", 0) > 0, f'{h["name"]} (off-grid): {p.get("lanes", 0)} lanes to {host}')
    elif role == "fabric":
        say(bool(p.get("rdma_link")), f'{h["name"]}: RDMA link to {host}' + (f', standby {p.get("standby_addr")}' if p.get("standby_addr") else ""))
    else:
        say(p.get("lanes", 0) > 0 and not p.get("standby_addr"), f'{h["name"]}: {p.get("lanes", 0)} lanes to {host}, no standby')
sys.exit(rc)
EOF
}

case "$cmd" in
  check)
    check_cluster; check_host
    [ $fail = 0 ] && echo "ready to move $host to $role" || { echo "not ready"; exit 1; } ;;
  render) render ;;
  prepare) prepare ;;
  cutover)
    [ $cleared = 1 ] || { echo "cutover restarts $host's daemon: get CuteAFD's clearance (hwlock), then add --cleared" >&2; exit 2; }
    "${SSH[@]}" "$host" "test -f $STATE/node.toml.$role" || { echo "run prepare first" >&2; exit 1; }
    check_cluster; [ $fail = 0 ] || exit 1
    old=$([ "$role" = fabric ] && echo offgrid || echo fabric)
    "${SSH[@]}" "$host" "cp -p $STATE/node.toml $STATE/node.toml.$old && cp -p $STATE/node.toml.$role $STATE/node.toml"
    echo "$host: node.toml is now the $role config (the $old one kept as node.toml.$old)"
    if [ "$role" = fabric ]; then
      r=$("$BIN/nest" cluster role "$host" fabric --addr "$addr:$PORT" --lan "$LAN:$PORT" 2>&1) || {
        echo "role change failed: $r"; "${SSH[@]}" "$host" "cp -p $STATE/node.toml.$old $STATE/node.toml"; echo "$host: node.toml restored"; exit 1; }
    else
      r=$("$BIN/nest" cluster role "$host" offgrid --addr "$LAN:$PORT" 2>&1) || {
        echo "role change failed: $r"; "${SSH[@]}" "$host" "cp -p $STATE/node.toml.$old $STATE/node.toml"; echo "$host: node.toml restored"; exit 1; }
    fi
    echo "$r"
    "${SSH[@]}" "$host" "sudo -n systemctl restart sparknestd@$CLUSTER && $BIN/nest wait-ready" \
      || { echo "$host: restart or wait-ready failed; it keeps its new role: check it, or cutover back"; exit 1; }
    update_cluster_env
    sync_other_configs "$host"
    sleep 5; verify
    [ $fail = 0 ] && echo "$host moved to $role" || { echo "moved, but verify found problems (above)"; exit 1; } ;;
  sync-configs) sync_other_configs "$skip_host" ;;
  verify) verify; [ $fail = 0 ] || exit 1 ;;
  *) usage ;;
esac
