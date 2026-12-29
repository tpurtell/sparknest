# Installing sparknest

sparknest runs one daemon (`sparknestd`) per host. Together they form a
cluster that mounts one namespace everywhere. `nest` and the web UI manage it.
This guide sets up a new cluster; `docs/ENVIRONMENT.md` records the author's
own hosts.

## Requirements

- Linux with glibc 2.39 or newer (Ubuntu 24.04+), x86_64 or arm64.
- FUSE 3 from the distribution (`sudo apt install fuse3`, for `fusermount3`).
- `python3` (e.g. `sudo apt install python3`) for the `sparknest-rdma-counters`
  and `sparknest-fabric-qos` helper tools.
- RDMA (RoCE v2 or InfiniBand) with rdma-core for fabric-speed transfers.
  Without it, set `fabric.mode = "tcp"`; everything else works.
- An odd number of voting hosts is usual; three tolerate one failure, seven
  tolerate three.

## Install

```sh
brew tap tpurtell/local-ai https://github.com/tpurtell/local-ai-tap.git
brew trust tpurtell/local-ai
brew install tpurtell/local-ai/sparknest
```

The first two lines are needed once. The tap needs its address because its
repository is not named `homebrew-...`, and Homebrew loads formulae only
from taps you trust (an older Homebrew without `brew trust` does not need
that line).

Or unpack a release tarball and put `bin/sparknestd` and `bin/nest` on your
PATH; the tarball's binaries use the system `libibverbs`. For a NAS or
another Docker host that stores and serves as an off-grid host, use the
container image instead: `packaging/docker/README.md`. Homebrew core has
an unrelated `nest` formula that also installs a `nest` executable; the two
cannot be linked together.

## One-time root setup (every host)

```sh
echo user_allow_other | sudo tee -a /etc/fuse.conf   # if fuse.allow_other = true
sudo mkdir -p /mnt/sparknest /srv/sparknest
sudo chown "$USER": /mnt/sparknest /srv/sparknest
sudo loginctl enable-linger "$USER"                   # only for the user unit
```

RDMA pins registered memory: `ulimit -Hl` should print `unlimited` (add
`<user> hard memlock unlimited` under `/etc/security/limits.d/` if not).

## Configure

1. Make one secret and copy it to every host (mode 0600). It authenticates
   all cluster traffic and derives the web UI token.

   ```sh
   head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > /srv/sparknest/cluster.secret
   chmod 600 /srv/sparknest/cluster.secret
   ```

2. Write `/srv/sparknest/node.toml` on each host from `node.toml.sample`
   (Homebrew: `$(brew --prefix sparknest)/share/sparknest/config/`). Only
   `[node]` differs between hosts; `cluster.members` must be identical
   everywhere. The state directory holds metadata and this host's objects,
   so put it on the fast local disk, and keep its path under about 90
   characters (the management socket lives inside it).

3. Check it: `sparknestd --config /srv/sparknest/node.toml --check`.

## Start

Bootstrap the cluster exactly once, on one host, before the services run:

```sh
sparknestd --config /srv/sparknest/node.toml --bootstrap
# wait for "sparknestd running", then Ctrl-C
```

Never pass `--bootstrap` again, and never put it in a unit: a host whose
state was wiped would found a second cluster.

Then install one unit per host from `share/sparknest/systemd/` (Homebrew
has already filled in the binary path; replace `@STATE_DIR@`, `@MOUNT@`,
and for the system unit `@USER@`/`@GROUP@`):

- `sparknestd.service`, a **user** unit
  (`~/.config/systemd/user/`, `systemctl --user enable --now`). No root at
  run time; sealed files are served through the page cache.
- `sparknestd@.service`, a **system** unit running as your user with
  `CAP_SYS_ADMIN` as its only capability. The kernel requires it for FUSE
  passthrough, which reads sealed files at local NVMe speed. The unit also
  raises the mount's readahead. Recommended.

The unit reports ready at once, so boot never waits for the cluster;
`systemctl status` shows what the daemon is doing (catching up, recovering,
serving, or why it is not mounted). It refuses to mount over a mountpoint
that has files in it, since those would be hidden (set
`fuse.allow_nonempty` to override). A service that needs the mount should
wait for it:

```ini
[Unit]
After=sparknestd@main.service
[Service]
ExecStartPre=/home/linuxbrew/.linuxbrew/bin/nest wait-ready
```

`nest status` on any host shows every node; `nest ui` prints a link to the
web UI with its token (`api_listen` must be set for the web UI).

## Hugging Face cache

The cluster keeps a Hugging Face home at `/hf-home` in the namespace
(`[hf] home` in `node.toml`); huggingface_hub's cache is `/hf-home/hub`.
Give the hub a seal policy, bring the existing cache in, and point `HF_HOME`
at it:

```sh
mkdir -p /mnt/sparknest/hf-home/hub && nest policy /hf-home/hub incomplete
nest hf import --wait ~/.cache/huggingface       # add --move once ready to replace with a symlink
export HF_HOME=/mnt/sparknest/hf-home            # e.g. in ~/.profile
export HF_TOKEN_PATH=~/.cache/huggingface/token  # keep your token to yourself
```

`HF_HOME` is shared by every host, and `hf auth login` writes the token
into it; `HF_TOKEN_PATH` keeps it in your home instead. `nest hf import`
hard-links blobs when the cache shares a filesystem with the state
directory and copies them otherwise, then lets `hf download` finish each
snapshot; either cache layout is accepted. On further hosts, blobs the
cluster already has become that host's copies without any transfer. Use
`huggingface_hub` 1.32 or newer (2.0 recommended).
`docs/MIGRATION.md` is the full walk-through for an existing fleet.

## Placement, archives and space

```sh
nest group set gpus hostA,hostB,hostC
nest rule set qwen hf:Qwen/Qwen3-8B --hosts @gpus --auto   # keep copies there
nest store add nas /mnt/nas/sparknest --gateways @all       # archive store
nest offload hf:old/model --store nas                       # free local space
nest hf import /mnt/nas/hf --archive nas --wait             # a cache straight in
nest hf download org/name --archive nas --wait              # from the Hub, straight in
nest plan --free @gpus=500GiB && nest plan apply <id>       # hit free-space targets
nest backup create /projects --name nightly --store nas
```

`--archive` puts a model in an archive store without passing through any
host's disk; run it on one of the archive's gateways. A cache on the
archive's own filesystem is hard-linked in (nothing copied); one elsewhere
is copied in, paced. A download is fetched into a scratch hub on the
archive's filesystem, then linked in. Either way the model reads through
the gateway until `nest replicate` puts copies on hosts.

`nest <command> --help` documents each command.

### Placement from inside the mount

Programs that see only the mount (a container with `/mnt/sparknest` bound
in) can read placement with `getxattr`, without the API socket or `nest`:

| Attribute | On | Value |
|---|---|---|
| `user.sparknest.hosts` | a file | hosts holding a live copy of its current generation, comma-separated, this host first (no archive stores) |
| `user.sparknest.where` | a file | JSON `{size, generation, sealed, copies: [{store, kind}]}`, `kind` = `local`, `fabric`, `offgrid` or `archive` |
| `user.sparknest.cluster` | the mount's root | JSON `{me, leader, hosts: [{name, node, offgrid, me}], archives: [{name, gateways}]}` |

```sh
getfattr --only-values -n user.sparknest.hosts /mnt/sparknest/hf-home/hub/…/model-00001.safetensors
```

They are read-only and never listed, so `cp -a`, `rsync -X` and `tar
--xattrs` do not copy them. On another filesystem the same call fails
with `ENODATA` or `ENOTSUP`, which is how a program tells whether it reads
from sparknest. A snapshot entry is a symlink: `getxattr` follows it to
the blob.

## Upgrades

With Homebrew: `brew update && brew upgrade tpurtell/local-ai/sparknest`, once
the tap is trusted (`brew trust tpurtell/local-ai`); without that, a plain
`brew upgrade` leaves sparknest out with only a warning. A running daemon
keeps its old version until it restarts.

Stop every daemon, replace the binaries, start them again. Our metadata
schema migrates on start. When a release changes the Raft format, the
hosts notice on start, agree once a majority of members run the new build,
and re-found the cluster from the most advanced metadata, and after a clean
stop nothing is lost. The fabric hosts need nothing done by hand; off-grid
hosts are not carried across a Raft format change and have to be added
again (see "Off-grid hosts after a power cut on all hosts"). A host still
on the old build (or down) never counts toward that majority, so upgrading
a minority by accident just leaves those hosts waiting unmounted. Upgrade
all hosts together.

## Power loss and fsck

Metadata commits are not fsynced per write (ADR-026, ADR-123); instead, voters
checkpoint their `meta.sqlite` and `raft.sqlite` WALs periodically every **30 s**
by default (live-configurable across the cluster via
`nest config set wal-checkpoint-secs <N>`, bounds `1..=3600` seconds, with a
32 MiB active-WAL size backstop).

- **Durable at any `wal-checkpoint-secs` setting:** an application's
  `fsync`/`fsyncdir`, replica evictions, `nest import --move`,
  `nest hf import --move`, and orderly daemon shutdowns wait for both
  `meta.sqlite` and `raft.sqlite` WALs to be fsynced on a majority of voters
  (or locally before writing the clean-shutdown marker on stop), so they
  survive an all-host power cut even with `wal-checkpoint-secs` set to 3600.
  Hard-linked store objects and their object directories are fsynced before
  metadata commit and source removal. During a rolling upgrade, the full
  all-host power-cut guarantee (`meta.sqlite` + `raft.sqlite` `Sync` barrier)
  takes effect once every voter runs 0.11.4 or newer (an older voter still
  syncs `raft.sqlite` only).
- **Unsynced loss window:** unsynced metadata changes (names or attributes not
  followed by `fsync`/`fsyncdir`) from up to one `wal-checkpoint-secs` interval
  can be lost if every voter loses power at once (or if two voters fail in
  sequence within one interval and the second loses its unsynced Raft tail).
  File data written before `fsync`/finalize stays on disk and unknown objects
  are quarantined into `/.lost+found`.

A host that went down while running (it notices from the kernel boot id) catches
up with the cluster before it mounts, and checks its objects against the
metadata: copies it lost are retired, damaged copies are replaced from
another host, and files no host holds any more are logged as lost. If most
hosts went down at once, they re-found the cluster from the most advanced
surviving metadata when a majority is back.

If the leader and other fabric hosts lose power while some fabric hosts are
off, the cluster can stay down although a majority is up again: neither the
hosts that kept running nor those that came back are a majority on their own
(#1433). Each host that came back then logs "recovery: waiting for a majority
of members". Switch on one of the hosts that are off, if it was shut down
cleanly; restarting the running daemons does not help. So while fabric hosts
are off, do not take the leader and another one down together.

Nothing that might be the only copy of data is deleted: objects the
metadata no longer knows go to `/.lost+found/<date-time>/<host>/<path>`.

### Keeping `node.toml` voters aligned after moves or removals

A full-outage re-found takes voting members from the seed host's
`node.toml` (`cluster.members`). Both `scripts/move-host.sh` and
`nest cluster remove` update `node.toml` on all reachable hosts (via
`nest cluster sync-configs`) and name any hosts they could not reach. When
a daemon starts against a running cluster, it compares its `node.toml`
voters with committed Raft membership and logs a warning if they differ
(covering hosts that were offline during a move or removal). Run
`nest cluster sync-configs` once an offline host returns (or update its
`node.toml` manually) so a future full power cut uses the current voters.

### Off-grid hosts after a power cut on all hosts

From the release after 0.11.0 onward (#1422, ADR-118), a re-found seeded by
an upgraded fabric host carries committed off-grid hosts (non-voting
learners, both LAN-addressed and dial-in NAT) into the new Raft group.
Off-grid hosts rejoin automatically without `nest cluster add` — including
hosts that were powered off during the outage — while off-grid hosts
removed with `nest cluster remove` stay out. Because the list comes from
the seed's applied metadata, check `nest cluster ls` after an outage if an
off-grid host was removed shortly before under relaxed durability.

Manual re-adding is still needed only when a **0.10.3 or 0.11.0** host
seeds the re-found (upgraded fabric hosts log a warning when that happens)
or when a release changes the Raft format:

- **How to see it:** `nest cluster ls` on a fabric host does not list the
  off-grid host. Its own log repeats "recovery: still waiting to reach the
  cluster".
- **Restarting the host does not help then.** Add it again: run this once for
  each missing off-grid host, on a running fabric host (raptor, say). ID is
  the host's `node.id` in its `node.toml`:

      nest cluster add ID IP:7400 --offgrid   # its LAN address
      nest cluster add ID --offgrid           # behind NAT: it dials in

- The host then joins by itself, usually within a minute; its daemon can keep
  running meanwhile. Check it with `nest status`.
- Its files are intact and stay on its disk. Until it is back, files that only
  this host holds cannot be read.

### Checking the objects

- `nest fsck` checks this host while running (`-y` applies the standard,
  non-destructive fixes; `--deep` verifies Hugging Face blobs against the
  SHA-256 in their names).
- `sparknestd fsck` reports the same without a daemon.

## Disaster recovery

Every six hours the leader has each backup host write a metadata backup
from its own replica into `<state_dir>/backups/meta/` (14 kept): the members
of the `meta-backups` group (`nest group set meta-backups HOST...`), else the
three hosts with the most free space. `nest backup meta` writes one now.
Without any daemon running, `sparknestd export --meta BACKUP --objects
DIR... --out DIR` rebuilds the namespace, or a subtree of it, as ordinary
files from any surviving object directories.
