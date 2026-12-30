# Progress log

Newest first. One entry per meaningful step: what landed, what was measured,
what is next. Keep entries short; link to benchmarks and ADRs.

## 2026-12-30 — Version 0.11.6: release notes

- **Stale SQLite `-shm` recovery and orderly shutdown WAL truncation (#1680):**
  Fixed QNAP `6.6.32-qnap` ZFS restart crash-loops where `ftruncate(shm, 3)`
  left stale page-0 `WalIndexHdr` headers with zeroed page-boundary hash slots
  and caused `SQLITE_ERROR` (`SQL logic error`) on `> 4,062`-frame (`> 16.7 MiB`)
  learner WALs. `nest_meta::schema::{open_existing, open_write}` now scrubs
  stale `-shm` files on unowned databases via `locking_mode = EXCLUSIVE`
  (`WAL_HEAPMEMORY_MODE`) with a DMS byte-128 guard protecting live
  `0.11.4`/`0.11.5` daemons, retries `SQLITE_ERROR` alongside `ReadOnly` when
  `-wal`/`-shm` is present, and sets `SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE` on open
  (clearing it only after validating `user_version <= SCHEMA_VERSION` so
  newer-release metadata and WAL files stay untouched). Kept a persistent
  `sync_fd` for `sync_db_and_wal` (dropped after the SQLite handle) to avoid
  POSIX `fcntl` lock drops, and routed `LogStore::probe()` and offline
  `fsck`/`export` tools through `open_existing()`. On non-fatal orderly
  shutdowns, `RoleState::flush_on_shutdown()` runs bounded best-effort
  `PRAGMA wal_checkpoint(TRUNCATE)` on `meta.sqlite` and `raft.sqlite` before
  `sync_db_and_wal()` (finishing sync/flush on checkpoint error while preserving
  strict meta-before-raft ordering), leaving 0-byte WALs on clean stop and
  `Exit::LeftBehind`.
- **Out-of-band pre-delete replacement sync (#1626):** Moved
  `sync_replacement_before_delete` off the 8 object-write shard queues onto 4
  dedicated file-sharded sync workers (`SYNC_SHARDS = 4`) coordinated by a
  unified `DeleteGate` (monotonic sequence fencing, fail-closed `Claim::look`
  under `DeleteHold::{Meta, ReplacementSync}`, and `shutdown_closed`
  producer-admission fencing on `drain_in_flight()`), preventing heavy
  replacement fsyncs from stalling new object writes on the same shard.
- **Usage test determinism (#1538):** Already included since `0.11.4`/`0.11.5`
  (`e4e4a90`), fixing `usage.rs::make_room_moves_sole_copies_to_hosts_granted_room`
  free-space reporting under parallel test runs.
- **9-voter cluster operations scripts:** Updated `scripts/cluster.env` to move
  `cassowary` (`10.55.0.8`) and `kakapo` (`10.55.0.7`) into `SPARKNEST_HOSTS`
  for the 9-voter RDMA fabric layout, and replaced the fixed 5 s post-restart
  sleep in `scripts/move-host.sh cutover` with a bounded 30 s RDMA link and
  serving verification loop while propagating `nest` CLI failures.

0.11.4, 0.11.5, and 0.11.6 can run together in one cluster (including
rollback); schema version stays 4 and no wire formats break.

## 2026-12-29 — Version 0.11.5: release notes

- **Metadata-durability-gated replica deletes (#1603):** Hold invalidated
  local, archive, and working-object deletes in `DataNode` until a majority of
  voters has durably persisted `meta.sqlite` through the invalidating log index
  (tracking local and cluster majority-durable applied indices via read-only
  `MetaReq::DurableMeta` and `sync_barrier`), while fencing invalidated objects
  immediately. Route startup scans (`reconcile_blocking`, `reconcile_disk`) and
  post-snapshot `SmEvent::Resync` scans through durable-metadata gating, flush
  `meta.sqlite` (`sync_db_and_wal`) before `init_meta_indices` on voter startup,
  skip `is_delete_held` objects in `fsck::check_orphan`, and sync metadata
  before explicit operator `DataNode::release` sweeps. Mixed-version rolling
  upgrade fallback only uses a voter's own durable index when legacy voters
  prevent forming an upgraded quorum.
- **Crash-safe rewrite staging and shared-inode isolation (#1603):** Protect
  non-truncating rewrites in `ObjOp::Prepare` by cloning/copying into
  `staging/` (`reflink_from_no_sync`, `reflink_from_at_no_sync`, and
  `copy_object_no_sync` with `sync_data` before atomic `rename_noreplace`) and
  isolating shared inodes (`st_nlink > 1`) on rewrite (so unsealing still
  succeeds with offline holders). Lowered `REWRITE_COPY_THRESHOLD` to `4 MiB`
  so larger single-link rewrites on non-reflink filesystems (ext4/tmpfs) use
  the bounded metadata-sync + in-place rekey path instead of copying full
  files. Deferred replacement/dir `fsync` from the first-write `Prepare` path
  to pre-delete `sync_before`, reclaimed held deletes on `ENOSPC` (`try_write_now`
  falls back to the async path and `owner_mutate` retries), and preserved
  `prev` during unfinished ownership recovery until metadata is durable
  (`fsck::settle_owned` sync barrier).
- **Fault-log throttling and drain ordering (#1603):** Added per-`(store, key)`
  `FaultLogLimiter` (60 s interval, immediate first log and fault-kind
  transition, suppressed-count tracking, cleared on recovery/unmount) for
  persistent `sync_replacement_before_delete` retries in `ObjOp::Delete`.
  Tightened `release_ready_held_deletes` to enqueue local deletes onto the
  unbounded shard channel while holding `held_deletes`, closing a `drain_ops`
  vs `spawn_delete_releaser` ordering race. Unconditionally clear `fenced` and
  matching `held_deletes` on `Effect::ReplicaPublished`.
- **Deferred from #1603:** `isolate_before_unseal` / `DataReq::IsolateReplica`
  and `ForgetDiskCopies` / `RetiringStore` (whole-store retirement mark on disk
  holders) were trimmed from 0.11.5 and split out to follow-up items.

0.11.4 and 0.11.5 can run together in one cluster (including rollback); schema
version stays 4 and `nest-meta`/`nest-types` are unchanged from 0.11.4.

## 2026-12-29 — Version 0.11.4: release notes

- **Learner disk isolation (#1460):** Non-voting learners keep their Raft log
  in an in-memory overlay with periodic checkpointing paused and run
  `meta.sqlite` (`synchronous=NORMAL`) with threshold-triggered passive
  checkpoints (64 MiB active WAL), avoiding disk-fsync heartbeat and read-lease
  stalls during heavy local writeback while syncing `meta.sqlite` before
  `raft.sqlite` on promotion and orderly shutdown. Repeated WAL checkpoint
  errors over a 60 s continuous streak stop the node cleanly instead of looping
  indefinitely.
- **Re-enabled `nest hf import --move` (#1524):** `hf import --move` is
  re-enabled with zero-checksum structural safety guards: bidirectional
  pre-swap hub/alias canary probes, single-filesystem / `openat2` / `statx`
  mount-ID checks, metadata and remote-holder reachability verification (1-byte
  tail read for non-empty files and `AdminReq::Info` ping for 0-byte files),
  ref commit equality checks, durable `sync_metadata()` before atomic
  `RENAME_EXCHANGE` swap, and fd-anchored staged cleanup.
- **Voter WAL interval, durable `Sync` barriers, and fast imports (#1599,
  ADR-123):** Raised the default voter periodic SQLite WAL checkpoint interval
  from 1 s to 30 s and exposed the live cluster setting `wal-checkpoint-secs`
  (`1..=3600` s, 32 MiB active WAL backstop, bounded 1 s retry on incomplete
  `PASSIVE` checkpoints or errors). Hardened `Sync` durability barriers to wait
  for apply and flush both `meta.sqlite` and `raft.sqlite` across a majority,
  wired batched (~256) barriers into replica evictions and `import --move`, and
  flushed both WALs before writing the clean-shutdown marker on orderly voter
  stops. `import` stages batches without inline fsync and runs object and
  deduplicated shard-dir fsyncs in parallel across 24 threads (~9–10× faster on
  5,000 clean 4 KiB files on local NVMe btrfs: ~2.5–3.5 s vs 26–31 s).
  Interrupted `import --move` retries clean already-imported sources using an
  O(1) `(st_dev, st_ino)` live-store match (no byte-for-byte fallback) and
  report cleaned and remaining skipped counts in job notes.
- **Shared-inode isolation and eviction drain (#1606):** Imports isolate
  shared-inode aliases via O(1) CoW reflinks on reflink-capable filesystems
  (and bounded copies on non-reflink filesystems only for inodes already seen
  in the import or already in the local store, with free-space checks and job
  notes), while preserving ADR-096 sealed no-copy hard-link backing for
  non-`--move` imports. Added `DataNode::drain_ops()` in `hf import --move`
  verification so asynchronous `ObjOp::Delete` unlinks after `--spread`
  evictions settle before strict `st_ctime` auditing.

0.11.3 and 0.11.4 can run together in one cluster (including rollback); the
schema version stays 4 and no wire formats break. The full all-host power-cut
guarantee (`meta.sqlite` + `raft.sqlite` `Sync` barrier) takes effect once
every voter runs 0.11.4 or newer (older voters sync `raft.sqlite` only).

## 2026-12-28 — Version 0.11.3: release notes

- **Import move safety:** `nest import --move` and `nest hf import --move`
  refuse daemon state, split data, extra disk stores, gateway archive stores,
  configured mountpoints, symlinks, parents, bind mounts, and FUSE mounts
  fail-closed, including unresolvable protected roots or unreadable
  `/proc/mounts`. `nest import --move` uses fd-anchored traversal and
  adopting with post-link inode verification and private staged unlinks
  (`RENAME_NOREPLACE`), reporting the actual preserved location if an entry
  changes before unlink. The `hf import --move` refusal text no longer
  hardcodes `0.11.2`.
- **Push source timing and RPC drop cleanup (ADR-122):** `/v1/push/loads`
  records best-effort per-source timing (`source_times`, including waits in
  progress) without holding up loads or breaking push-record layout between
  hosts. `nest-rpc` removes dropped or timed-out requests from a
  connection's waiting table immediately via a drop guard.
- **Packaging and install docs:** Document that `sparknest-rdma-counters`
  and `sparknest-fabric-qos` require `python3`, and guard their `--help`
  checks in `brew test` with `if which("python3")`.
- **Test stability:** Make Raft recovery and append tests control snapshot
  delivery and release delayed requests explicitly.

0.11.2 and 0.11.3 can run together in one cluster (including rollback); the
schema version stays 4. Older hubs safely refuse the new best-effort source
timing message, and sources continue without error.

## 2026-12-28 — A push load's record says where each source spent its time (after 0.11.2; #1526, ADR-122)

Each source's task times its waits for reads, its packing, its waits for
credits and its waits for a send in flight; `/v1/push/loads` shows them
per source as `source_times`. Measured with a private cluster
(benchmarks/M18-PUSH-SOURCE.md): alone a source is as fast as its disk;
holding two grants of a rank a Spark source sends 6.1 GB/s from a disk
that reads 12.3; copying on several tasks gained nothing and is not taken.
Next: read the times of a real load from seven sources.

## 2026-12-28 — Version 0.11.2: release notes

- **Larger push manifests:** `sparknestd` now accepts `Files` manifest
  batches (#1485), so file lists over 128 KiB work once the hub runs 0.11.2;
  the push client reports an explicit version diagnostic against 0.11.1 or
  earlier hubs.
- **Push resilience:** `sparknestd` keeps accepting engines across
  `ENOBUFS`/`EMFILE`, closes the socket on a refused event, and the push
  client retries on no-memory errors with 64 KiB batches (#1480).
- **Voter config sync:** receivers reject stale `sync-configs` voter updates
  under mutex after the barrier (#1486).
- **Cancel safety:** cancelled downloads and local moves settle cleanly and
  register `MoveLocal` host jobs (#1482); `nest hf import` is cancelable and
  reports actual outcomes (#1456).
- **Import safety (#1512):** `nest hf import --move` is disabled in CLI, HTTP
  API, and `hfimport::run`, with a warning not to manually remove the
  SparkNest mount, a symlink to it, or a bind mount of it. `nest import --move`
  refuses FUSE sources fail-closed (including symlinks, bind mounts, and
  nested FUSE mounts).
- **Fabric QoS at boot (#1435, #1513):** `sparknest-fabric-qos` reapplies
  boot tuning across shared-register ConnectX functions and fails closed on
  missing or down saved ports. Installing the package alone does not replace
  `/usr/local/sbin/sparknest-fabric-qos`: rollout must run
  `sparknest-fabric-qos persist` (which runs `systemctl daemon-reload`) and
  verify with `sparknest-fabric-qos check`.
- **FUSE test teardown (#1510):** `nest-testkit` unmounts test
  `fuse.sparknest` mounts cleanly on teardown, including after panic or kill.

0.11.1 and 0.11.2 can run together in one cluster (including rollback); the
schema version stays 4. Because `0.11.1` clients and daemons still allow
`hf import --move`, the disable only protects every host once all hosts run
0.11.2.

## 2026-12-27 — Version 0.11.1, unreleased: release notes

- **Faster push from a host's own disks:** a source keeps its read buffers
  for the whole load (#1432). 7.0 GB/s from raptor's D3 in a test without an
  engine, 3.5 to 4.7 before.
- **Power cuts:** off-grid hosts come back by themselves (#1422);
  `cluster.members` in `node.toml` follows `nest cluster remove` and
  `sync-configs`, with a warning at startup if it differs (#1429).
- **Requests over the whole tree** no longer hold up heartbeats (#1436).
- **Jobs:** a cancelled offload or plan removes nothing more (#1375).
- **Reads:** a short shared ping before a read fails at once after an outage
  (#1420).

0.11.0 and 0.11.1 can run together in one cluster; the schema version stays 4.
Until all voters run 0.11.1, a re-found seeded by a host on 0.11.0 still
needs `nest cluster add --offgrid` for the off-grid hosts.

## 2026-12-27 — A cancelled job removes nothing more (after 0.11.0; #1375, ADR-120)

Fixed: a cancelled offload or plan could go on removing copies. The cancel
was confirmed, but an offload still went on from host to host, and a plan
finished its step. A job now asks again right before it sends anything that
starts or removes copies, and so does an import that spreads files. An
eviction a host is already working on runs to its end. The result of a
cancelled offload or plan says how many copies were removed on which host, and
where there may be more because an answer was lost.
No data was lost by this: an offload removes copies only once the archive has
every file, and no host removes a last copy. 0.10.3 and 0.11.0 have the fault.

## 2026-12-27 — No walk on the runtime's threads (after 0.11.0; #1436, ADR-120)

Requests that go over a tree, all links or all copies no longer run on the
threads that answer heartbeats: `nest where`, `nest ls`, `nest hf ls`,
`nest rm`, plans, rules, replicate, evict, drain and backups. In a debug
build over 43,000 names, the longest a request holds such a thread went from
3.2 s to 51 ms; the requests take as long as before.

## 2026-12-27 — A push source reuses its buffers (after 0.11.0; #1432, ADR-119)

A push source's direct reads went through the page cache, because they read
into pages nothing had touched. It now keeps up to eight 16 MiB read buffers
and its slot buffers for the whole load. Without an engine, cold, onto two
ranks of the source's own host: 7.0 GB/s from raptor's D3 (3.5 to 4.7
before), 7.5 to 7.8 from its main disk (4.3 to 4.4 before), and no byte left
in the page cache (benchmarks/M17-PUSH-LOCAL.md). Not measured yet: a real
engine, and ranks on Sparks.

## 2026-12-27 — Keep `node.toml` voters aligned and warn on startup drift (after 0.11.0; #1429)

`nest cluster remove`, `nest cluster sync-configs` (`POST /v1/cluster/sync-configs`),
and `scripts/move-host.sh` (which calls `nest cluster sync-configs` after
`cutover` and for `sync-configs`) now update `cluster.members` in `node.toml`
on all reachable hosts through one power-cut-safe Rust writer (`sync_all` on
temp file + atomic rename + parent directory sync) and clearly name any hosts
they could not reach. Outside the recovery path, `sparknestd` compares its
`node.toml` voters against committed Raft membership once caught up on startup
and logs one clear warning if they differ, catching hosts that were offline
during a move or removal without touching `recovery.rs`.

## 2026-12-27 — Carry off-grid hosts across a re-found (after 0.11.0; #1422, ADR-118)

A re-found seed now preserves the cluster's committed non-voting learners
(both LAN-addressed and dial-in NAT) in `sm_state['refound_learners']` and
reinstates them alongside the voters when founding the new Raft group.
Off-grid hosts rejoin automatically after a power cut — including hosts
that were offline during the outage — while off-grid hosts removed with
`nest cluster remove` stay out. Ships in the release after 0.11.0
(0.11.0 is `5b133fc`); a re-found seeded by 0.10.3 or
0.11.0 still requires `nest cluster add --offgrid` and triggers a warning
on upgraded voters.

## 2026-12-27 — First read after an outage (#1420, ADR-117)

After all replicas went silent on open connections, the first read after
healing failed in 0.82 ms during an eight-second backoff. A short shared
ping restored that read in 2.35 ms on three local test hosts. Behind 256
reads of a silent peer, a healthy read took 2.82 s under a simulated
18-slot admission budget. Remembering a failed ping briefly cut that to
231 ms. With 257 slots the healthy read took 9.59 ms.

## 2026-12-27 — Listing the rules no longer stops the daemon (#1436)

`nest rule ls` and the rules page searched all links once for every file
with a long name, on a thread that also answers heartbeats. On raptor
(2,756 such files, 37,741 links) the daemon stood still for 10 to 25 s and
the cluster took another leader, about twice a day since 22 December. Now
one pass serves all names (9 ms for the hub's 33,644 shared blobs) and runs
on a blocking thread. `nest jobs` uses the same code. The new test takes
52.8 s before the change in a debug build.

## 2026-12-27 — Check the cluster before asking another host (#1417, ADR-116)

A returning voter or off-grid host checks the running cluster on each
connection before taking a read lease or forwarding a write. Upgraded
receivers also check 0.10.3 callers. Recovery discovers live groups with
HELLO Leads and keeps the restart and join check from #1406.

## 2026-12-27 — Version 0.11.0, unreleased: release notes

Loading a model from one host is faster when several hosts do it, and
removing a copy first makes sure that another one can be read. Hosts can be
upgraded one at a time from 0.10.3, and can go back, until
`nest cluster activate-listings` is run.

### Reads

- Once the reader sees a new session at the source, it checks the cached
  RDMA link before using it again (#1376, ADR-110). A private testkit run
  with simulated queue pairs reproduced the stale send and verified the
  reconnect. Hardware retry time was not measured.
- Large reads other hosts ask for are done by up to 8 kernel worker threads
  per RDMA device, no longer by the one thread that also sends the answers
  (#1367, ADR-108): 4.8 -> 9.3 GB/s for two readers on one machine
  (benchmarks/M16). Not measured between real hosts yet.
- The counters page shows how busy that thread is and how long requests wait
  for it.
- A copy whose size is not the committed one is not served, but read from
  another host (#1358). It stays on disk for recovery.

### Push loads (#1275, ADR-109)

- A source that cannot read its own copy takes the bytes from another holder,
  and the load goes on.
- A host that is not a gateway of an archive uses any of its gateways that
  answers, not only the first.
- When it is unknown whether a host took landing slots back, the load ends and
  names that host. The slots could belong to another writer already.

### Rank startup (#1382, ADR-112)

- A rank now receives its join acknowledgement before the first filled slot,
  even when the hub starts the load before its reply reaches the rank host.

### Copies

- Evict, offload and drain ask another holder for the last byte first, and
  refuse if none has it (#1345). So does `nest cluster remove
  --forget-copies`, for each file. The message names the holders to bring
  back.
- A write from another host goes to an owner that has shown it holds the
  file.
- `nest fsck -y` keeps the bytes of a damaged copy in `/.lost+found` also
  when other copies are listed but none of them can be read.
- A small file is held back only when no source could serve it, whatever
  words are in its name (#1356).

### Metadata (#1360, ADR-107)

- `nest cluster activate-listings` gives every listed copy an identity, so a
  removal that arrives late cannot hit a copy made since. Nothing starts it
  by itself. `nest cluster ls` and `nest status` show whether it is active.
- It needs every member up and on this version, and there is no way back to
  0.10.3 afterwards (schema 4).

### Recovery from a power cut (#1381, ADR-111)

- A daemon that is killed or stopped while it recovers from a power cut
  carries on at its next start. Before, it took the power cut for a plain
  crash and skipped the rest: the host could stay outside the cluster, and
  files whose only copy it held could not be read.
- Metadata of a newer release is refused before anything is moved aside.
  This helps from this version on, not 0.10.3 (see below).
- Do not go back to 0.10.3 in the middle of such a recovery.
- Recovery checks extra disks too (#1412, ADR-115). An unavailable local disk
  keeps it pending. Unknown files saved to `/.lost+found` stay on the disk
  that held them.
- It also checks each listed copy on each extra disk for missing or truncated
  data (#1418), names the disk, and saves what is left of a damaged last copy
  on that disk.
- This is done during recovery only: a manual `nest fsck` still checks the
  primary store alone, not the extra disks.
- A host that was off while the others re-founded the cluster no longer wins
  with its older metadata after the next power cut (#1386, ADR-113). For the
  upgrade itself see "Order of the upgrade" below.
- A host that missed a re-found because it was cut off, started before the
  others, or came back wiped no longer stays outside: once the cluster runs,
  its daemon ends with an error, is started again by systemd, and joins
  (#1406, ADR-114). This is for fabric hosts. Off-grid hosts also have to be
  added again, see "Known limits".

### Order of the upgrade (ADR-113)

What can go wrong: the power fails on every host, one host misses the
re-found, the power fails again everywhere, and that host is there this time.
If a host on 0.10.3 makes the plan, the metadata with the furthest applied
position wins, which can be that of the host that was off. Files created
since the first re-found are then no longer listed. The hosts on this version
that take part log "but that of NAME may be newer". The metadata that lost
stays in `pre-refound-*` or `pre-join-*`.

- **Who plans:** the fabric host with the lowest id among those that are
  recovering, once a majority of the fabric hosts is there and either all of
  them are or 10 s have passed. It need not be the leader. Off-grid hosts
  never plan. By the list in ENVIRONMENT.md: raptor (1), and without it
  ostrich (2), dodo (3), emu (4), kiwi (5), rhea (6), moa (7).
- **Off-grid hosts first, as the trial:** kakapo, cassowary and maxq, for a
  few hours. They never plan, so this changes nothing in who plans.
- **Then the fabric hosts in the order of their ids, raptor first.** The
  planner is then on 0.10.3 only when none of the upgraded fabric hosts takes
  part. Restart raptor when nothing important is reading there. Any other
  off-grid host can follow at any time before activation.
- **Do not start a host that was off while the others recover from a power
  cut.** Wait until `nest status` shows a leader and the running hosts; the
  host then joins that cluster, with either version. This matters also with a
  new planner: a host on 0.10.3 does not say how often its metadata was
  re-founded, so if the cluster had been re-founded before, the applied
  position can still decide.
- **Upgrade a host that was off for long as its first step**, before its
  daemon starts, if that is possible.
- **After a power cut during the upgrade**, look for "may be newer" in the
  logs before anything is written. Keep the `pre-refound-*` and `pre-join-*`
  folders until every host is upgraded and the files are checked.

Known limits:

- Cancelling an offload or a plan that already removes copies does not stop it
  at once: an offload can still remove the copies on the remaining hosts, a
  plan those of its current step, although the cancel was confirmed. Every
  file stays available, but may have to be copied back. 0.10.3 has the same
  fault; fixed in the next version.
- After a power cut on all hosts, off-grid hosts (no vote) stay outside the
  re-founded cluster, and a restart does not help (#1422). 0.10.3 has the same
  fault. Run on a running fabric host, once for each off-grid host:
  `nest cluster add ID IP:7400 --offgrid`, or without the address for a host
  behind NAT: `nest cluster add ID --offgrid`. Its files are intact. See
  INSTALL.md, "Off-grid hosts after a power cut on all hosts".
- While hosts still run 0.10.3, a new host cannot ask them: it refuses to
  evict a copy whose other holders are all on 0.10.3. Upgrade those first,
  or evict afterwards. Hosts on 0.10.3 evict as before, without asking. An
  offload started on one reports success although a new host kept its copies.
- After activation, 0.10.3 does not start on a host that was activated. One
  added while it was off may report running with its Raft stopped until it is
  upgraded.
- If the power fails everywhere after activation and the hosts then start
  with 0.10.3, it re-founds the cluster before it notices the schema: one
  fabric host or all of them move their metadata to `pre-refound-*` and stop.
  The new version does not mend that by itself: those hosts stay without a
  cluster. No data is lost. Stop them, move `meta.sqlite*`, `raft.sqlite*`,
  `snapshots` and `refound` away, put the files from `pre-refound-*` back and
  start the new version.

## 2026-12-26 — Version 0.10.3: release notes

Reads that wait for a host no longer stop everything else on the same CPU,
and a host notices copies and log entries it has lost. The metadata and Raft
formats are those of 0.10.0: hosts can be upgraded one at a time from 0.10.0
or later, and can go back.

### Reads and writes

- Up to 16 reads waiting on one CPU leave room for listings and other reads
  there (#1346, ADR-106): 18 FUSE entries per CPU instead of 2. The buffers
  take up to 18 MiB per CPU, 1.1 GiB on a host with 64.
- Closing a sealed file opened for reading asks the daemon nothing, so a
  killed process does not hang on it (#1344, ADR-099).
- Reads wait up to one lease for a file whose owner is just changing, writes
  up to about two, instead of failing (#1340, #1341, ADR-056).

### Copies

- A small file no host can serve holds up no others: a job tries it again
  after all the rest, and the leader leaves it out of its own passes for 10
  minutes, then longer each time, up to 6 hours (#1356, ADR-103).
- A host that starts without objects it is listed with reports them lost,
  also after its disk was wiped, and creates no empty ones (#1342, ADR-105).
- `nest fsck -y` keeps the bytes of a damaged last copy before it stops
  listing it (#1350). It can now answer `outcome_unknown`: see the daemon log.

### Metadata log

- A host refuses log entries that do not follow on from its own, and does
  not start on a log with a gap (#1348). The message says what to do. Before
  the upgrade, check that the log has none.

Known limits:

- More than 18 reads waiting on one CPU still hold up the rest there, for up
  to 15 s when a host has just gone off.

## 2026-12-26 — Version 0.10.2: release notes

The Hugging Face hub's small files are on every fabric host, and copies,
backups and archives no longer get in each other's way. The metadata and
Raft formats are those of 0.10.0: hosts can be upgraded one at a time from
0.10.0 or 0.10.1, and can go back.

### Small files (ADR-103)

- Files of the hub up to 32 MiB (tokenizers, templates, configs) get a copy
  on every fabric host by themselves, 10 s after they settle or a host comes
  back. Plans, evictions and offloads leave these copies alone.
- `nest small-files` lists the files lacking copies, `--repair` makes them
  now. Read errors and `nest where` name the hosts to bring back.
- The leader makes the copies, and only onto hosts on its own version or
  later. The size is the setting `small-file-mib` (0: off).

### Copies and writes

- `nest replicate` to several hosts finishes every host's part and reports
  the ones that failed. One host failing to start no longer ends the job
  while the others copy on unwatched.
- `nest replicate` right after an eviction copies what was evicted (#1333).
  It could still see the old copy and end with nothing copied.
- `nest disk add` waits until the host knows of the new disk (#1337). It
  could report the path as not usable as a disk.
- A file whose only copy is on another host's extra disk can be written:
  that host first moves the copy to its primary disk. It needs the new
  version.
- Only one operation at a time installs, replaces or deletes an unlisted
  object (ADR-103).
- `nest hf import` and `nest import` take another revision whose blobs are
  in the hub's shared store. Jobs with failed files end as failed.
- A push ends at once and names the source when a posted RDMA write fails
  (ADR-102). Every source needs the new version.

### Reads while a host restarts (#1336, ADR-099)

- Reads of files only one host holds wait for that host until 15 s after it
  last answered, instead of failing at once as in 0.10.1. A host that stays
  off costs one such wait; after it, reads fail at once.

### Backups and archives

- Deleting a backup no longer removes objects of a backup being written to
  the same archive. One backup, restore or deletion runs per archive; a
  second one is refused as busy, to be tried again later. The archive's
  filesystem must support file locks.
- An archive with several gateways no longer loses a copy that one gateway
  lists again while another retires it (ADR-104). All its gateways need the
  new version: until then, no copies into it and no deletions from it.
- `nest fsck` on a gateway reports claims older than an hour that a crash
  may have left. It never removes them.

### Hosts on different versions

- New on the wire is one request, `PrepareOwner`. A host on 0.10.0 or 0.10.1
  answers it with an error and changes nothing: the write fails, as such
  writes could before. Nothing new is stored in the metadata or the log
  except `small-file-mib`, once somebody sets it.
- While a host is older, or down, the newer ones refuse to change a cluster
  setting, `small-file-mib` included. Its default applies meanwhile.

Known limits:

- A host that goes off can hold up reads and listings on the others for up
  to 15 s, once, if many reads want files only it holds.

## 2026-12-26 — Archive claim diagnostics (ADR-104)

On a gateway, `nest fsck` reports old claims even when no new copy
has been attempted. The isolated archive test checks both report and
repair modes.

## 2026-12-26 — Shared archive retirement (ADR-104)

A second gateway could replace a missing copy after the primary had
decided to unlink it. The gateways now share a claim through publication
and retirement. An in-process test stops the primary just before unlink
and verifies the replacement still has its bytes.

## 2026-12-26 — The hub's small files are on every fabric host (ADR-103)

One host down made models unusable that had only their tokenizer or template
there (CuteAFD #1325). Hub files up to 32 MiB (`small-file-mib`) now get a
copy on every fabric host by themselves, and plans, evicts and offloads leave
those alone. `nest small-files [--repair]` lists and repairs; read errors and
`nest where` name the hosts to bring back. Replicate jobs list small files in
groups of up to 256 per metadata commit. The real hub has 20,029 such files
(19.9 GiB per host). Tested in-process, and with real 0.10.0 daemons on one
machine upgraded one by one and one taken back. Every host needs it: older
ones get no copies until then. No deployment yet.

## 2026-12-25 — Importing another revision, and jobs that failed say so

`nest hf import` and `nest import` accept a blob the repo already links into
the hub's shared store, as they do a repo's own (same name, same size). A
link to anything else stays an error. A job with files it did not get done
now ends as failed, not done: imports, `nest hf share`, replicates, applied
plans, and a `nest hf download` that could not write its ref. A plan's
copies kept because a rule now needs them are not failures (CuteAFD #1306).

## 2026-12-25 — End a push when a posted RDMA write fails (ADR-102)

A source now reports its name and ends the group if a posted slot write
fails or times out (CuteAFD #1276). RPC fallback remains for writes that
never posted. Every source host needs this change. No deployment yet.

## 2026-12-25 — Version 0.10.1: release notes

Fixes for clusters with a host switched off, and for push loads that lose an
acknowledgement. The metadata and Raft formats are those of 0.10.0: hosts can
be upgraded one at a time, and can go back.

### Loads by push (`nest push`, engines that start through SparkNest)

- A load no longer fails because one host with a copy is off. The hub asks
  every holder first and uses the nearest copies that answer, off-grid hosts
  included. With a holder switched off, a load starts about 5 s later (10 s if
  it is an off-grid host). Only the hub needs the new version. A source lost
  during a load still ends it, and the message now names the source.
- A slot of data that arrives twice counts once. After a lost RDMA
  acknowledgement a load could report Done although a range was missing. The
  hosts that receive a load need the new version.
- Nothing before the streaming can hang a load any more: every step has a
  limit, and the engine hears from the hub meanwhile.

### Reads through the mount

- A host that is off no longer ties up the mount's reply slots, and is
  asked again when the cluster has its quorum back.
- Cold RDMA links come back by themselves, and a stalled bulk read ends in
  time.

### Placement rules

- A rule whose files are all gone holds nothing and no longer blocks every
  plan. `nest rm`, `nest hf rm` and `nest hf prune` delete a rule together
  with the files it names (ADR-098).

While hosts run different versions, the newer ones refuse to change a cluster
setting until every host is on 0.10.1.

Known limit: a source whose RDMA write gets no completion for 30 s sends the
slot again by RPC, although the first write may still be under way (ADR-100).

## 2026-12-25 — Push loads plan around hosts that are off (ADR-101)

With rhea off, a push could still choose it for every file it had a copy of,
also with a healthy copy elsewhere, and then failed as a whole (CuteAFD
#583). The hub now asks the holders at Start and takes the nearest copies
that answer, off-grid ones included; a slow answer counts (up to 10 s, 20 s
more for the only holder). The stall clock runs only while a load streams,
the engine hears from the hub while it plans, and planning that hangs ends
the load. A source lost during the load still ends it, by name. Ten new
tests. Not yet run between real hosts. Only the hub needs it.

## 2026-12-25 — A push slot that arrives twice counts once (ADR-100)

A slot that arrived twice (its RDMA acknowledgement was lost, so the source
sent it again by RPC) was booked by slot number alone. Booked late, the
second arrival could count for the slot's next grant: that grant's own bytes
were dropped, and a push could report Done with bytes missing. Found in
review and forced in the testkit on 0.10.0. CuteAFD checks every range it
receives and refuses such a load. Now each RDMA grant has its own landing
token, and an arrival is checked, written and booked under one lock. The
wire format is unchanged. Real 0.10.0 and new daemons on one machine, in all
eight mixes of hub, source and rank host: 40 of 40 loads right in every
byte, all by RDMA. Only rank hosts need it.

## 2026-12-23 — Count preferred LAN moves in `nest net` (ADR-068)

The default move onto the LAN went uncounted, so switching control back
to the fabric could show more returns than moves onto the LAN. The quorum
test now waits for both moves before simulating a fabric outage and
checks the failover and recovery separately.

## 2026-12-23 — An offline holder no longer ties up the mount (ADR-099)

A three-node test with the sole holder stopped timed out behind two reads
before the fix. Now 32 reads fail within the test's two-second budget
alongside listings, stat and healthy reads, including through a temporary
FUSE mount. Recovery tests cover a partition before lease expiry, a missed
replica and truncate, a long blackout, all replicas returning together,
a dropped RDMA link rejoining the rotation, and late answers over TCP
and both RDMA read paths.

## 2026-12-19 — A pin on deleted files failed every plan (ADR-098)

Placing Ling-3.2-flash from the UI failed with "/hf-home/hub/blobs/0c/…
not found". Two automatic rules pinned shared-store blobs to raptor whose
Qwen4 repos were deleted on 2026-12-18; every plan resolves every rule
first, so any placement of any model failed. Removed the two rules by hand
(CuteAFD's; definitions kept), then fixed it: a rule whose files are gone
holds nothing, plans note it and go on, listings mark it, and `hf rm`,
`hf prune` and `rm` remove the rules on what they deleted. For 0.10.1.

## 2026-12-13 — Moving a host between off-grid and the fabric (ADR-097)

For cabling kakapo and cassowary into the RDMA switch, and going back if the
house's power can't take it. A host's LAN address is recorded when it moves
onto the fabric, and a peer loop on every host reaches it there from off-grid
hosts and keeps fabric standbys to fabric hosts only, so no other host's
node.toml changes. `nest cluster role` records first, waits, then switches;
`scripts/move-host.sh` checks, writes the new node.toml, cuts over (once
CuteAFD clears the restart) and verifies. Tested in-process with off-grid
nodes that cannot dial fabric addresses at all, both directions, the
in-between states held; `check`, `render` and `verify` run read-only against
the real cluster (kakapo: not cabled yet, every host on 0.9.5, as expected).
No move on the real cluster yet: every host needs 0.10.0 first.
Released as 0.10.0, with the backing attribute below (ADR-096): tap bottles
bottles-20261213-1 (arm64 built on kakapo), installed on all ten brew hosts;
image ghcr.io/tpurtell/sparknest:0.10.0 on aviary and eyrie. All 12 hosts restarted
onto 0.10.0 by 2026-12-13 15:13Z (CuteAFD cleared each), so a move can go ahead.

## 2026-12-13 — The local file behind a sealed copy (ADR-096)

`getfattr -n user.sparknest.backing FILE` on the mount names the object file
behind a sealed copy this host serves: its device, inode and link count, with
the host, file and generation. CuteAFD (#548) uses it after a no-copy import
to confirm sparknest's copy is the source's own inode before removing the
source package (190 GB on maxq). Followed codex's design, with the host added,
ENODATA instead of EIO when the copy goes away mid-stat, and tests for every
case where there is nothing to name (unsealed, directory, no local copy,
evicted, rewritten, deleted, no lease) and for refused set and remove.

## 2026-12-11 — Reads at a file's end from off-grid hosts took 200 ms

Tidy hub timed out: `hf cache prune --dry-run` ran past 10 minutes on 5 s of
CPU. hf reads every shared blob's small `.refs` file to its end, and a read
at the end of a file held only on an off-grid host (maxq holds most of the
hub's, kakapo some) took ~215 ms against 4 ms for the bytes before it; the
fabric hosts answered at once. A lane answers with a header sent MSG_MORE,
then the file by sendfile; with no bytes to follow the header sat corked
until the kernel's 200 ms cork timer. Now a body-less answer is sent
uncorked, and a reader answers a read at or past a stable file's end
itself, with no trip to a holder (so hosts reading from an older server
are fixed too). `lanes_carry_reads_both_ways` now times five reads past
the end: 1.04 s before, milliseconds after.
Released as 0.9.5, with the update below (ADR-095) (tap bottles-20261211-1,
image `ghcr.io/tpurtell/sparknest:0.9.5`); every host has the 0.9.5 keg, the
daemons keep running 0.9.4 (kakapo, cassowary, maxq 0.9.3) until their next
restart. Tidy hub needs only raptor's restart; maxq and kakapo serve
end-of-file reads fast once they restart too.

## 2026-12-11 — Updating a cached model to the Hub's newest commit (ADR-095)

TJ could not download kindlingai/glm-5.3-exlr8-k2-k3-k4's new main: a
cached repo was always sized and fetched at its cached commit, and the
dialog had no way to ask otherwise. TJ ran plain `hf download`, which moved
`refs/main` before fetching and left the old revision detached (TJ is
letting it go). Now the dialog spots a branch the Hub has moved past
(`/v1/hf/refs` returns the cached commit as `have`), sizes only the new
files, and offers Update with Replace (default) or Keep both;
`nest hf download REPO --update replace|keep` does the same. The branch
moves only once the new commit is whole (a cancel or failed file leaves it,
as before this a cancelled download moved it too). Replace then removes the
old revision unless another ref, such as a Cute pin, names it; Keep names it
`refs/keep/sparknest-<branch>-<sha7>`. A cached `repo@branch` now resolves
to its cached commit, so Finish on a per-branch row no longer jumps to the
Hub's newest. Files whose blob the repo already has are linked, not counted
against room. Reviewed by Fable before building; tested on the trial
cluster (see ADR-095). The first Replace run left the old snapshot behind
while reporting it removed; not reproduced in three runs since, and Replace
now checks hf's `revisions_deleted` and says when a revision stayed.

## 2026-11-26 — eyrie: cold storage on a spinning disk

eyrie (QNAP TS-X64, 172.22.1.11, 10 GbE) joined as off-grid host 13 on
0.9.4, split from the start: state on its NVMe mirror
(`/share/ZFS18_DATA/Container/sparknest/state`), copies on one 29 TB
spinning disk (`/share/ZFS20_DATA/models/sparknest`), `disk_transfers = 2`.
Its first start marked the data folder; it serves with 25.2 TiB free. A
1.9 GiB, 22-file test copy took 29 s and was evicted. Not in any other
host's `members` yet (it dials them; add it at their next config change).

Copies onto its disk ran at 87 MB/s with the dataset's `sync=standard`
(the disk full, writing each copy twice through the ZFS intent log); with
`sync=disabled` on zpool3/zfs20 (TJ, QNAP UI) 224-230 MB/s, the disk's own
rate, with `disk_transfers` 1 or 2 alike (2 kept). Reads off it 259 MB/s.
`benchmarks/EYRIE-SPINNING-DISK.md`.

## 2026-11-26 — A host's copies on disks of their own; copies at once per host (ADR-094)

`node.data_dir` puts a host's `objects/` and `staging/` in a folder apart
from its state dir; everything else (metadata, Raft log, snapshots, usage,
HOLD, metadata backups, the disk rate, fsck's verified list) stays in the
state dir, and free space and the reserve are the data dir's. The data dir
carries a `.sparknest-host` marker, written on a host's first 0.9.4 start;
a host with metadata refuses a data dir without its marker (an unmounted
disk) before binding a port. `node.disk_transfers` (default 8) caps the
copies written into each disk at once; 2 for the spinning-disk NAS to come.
Tests: `crates/nest-testkit/tests/datadir.rs` (move an existing host's
copies, refuse a missing or foreign marker, a new host split from the
start, the cap held at 1 across two 8-wide jobs: 6 at once without it).
For aviary: run 0.9.4 once as it is, then move its small files to the NVMe
mirror (`/share/ZFS19_DATA`) and keep the 8.6 TB on ZFS24 as the data dir.
Released as 0.9.4 (tap bottles-20261126-1, image
`ghcr.io/tpurtell/sparknest:0.9.4`); every host has the 0.9.4 keg, the
daemons keep running 0.9.3 (raptor older) until their next restart.

aviary moved the same day: it ran 0.9.4 once as it was (marker written),
then its state (647 MB: metadata, Raft log, snapshots, backups) went to
the NVMe mirror at `/share/ZFS19_DATA/Container/sparknest/state`, with
compose and `.env` beside it; the 8.5 TB of copies stay on ZFS24
(`/share/ZFS24_DATA/models/sparknest`, `data_dir`). Down about a minute;
serving, not held. The archive-era `meta/`, `staging-1/` and the old
compose folder (renamed `sparknest-container.old-0.9.3`) are gone or
retired. The copy across shares left the moved files 0777; reset.

## 2026-11-25 — 0.9.3 on the Sparks

CuteAFD rolled the six Sparks to 0.9.3 (hwlock, one at a time; every
container binding the mount stopped first, since a restart replaces the
io_uring FUSE mount, ADR-059). Daemon RSS went from 3.0-3.7 GB (0.9.1,
up 4 d 20 h) to 1.03 GB at idle, the registered-memory floor
(`benchmarks/ALLOCATOR-JEMALLOC.md`). The after-load census follows the
next weight load. Later that day maxq and cassowary restarted onto 0.9.3
(nothing on their mounts) and aviary's container moved to the 0.9.3 image;
raptor and kakapo wait for Cute to clear their containers.

## 2026-11-24 — sparknestd on jemalloc (ADR-093)

The Sparks' daemons held 3.1-3.8 GB. ostrich's `malloc_info`: 160 glibc
arenas, 2.72 GB free of a 2.86 GB heap, 160 MB live; a `malloc_trim(0)`
by hand returned 1.26 GB. sparknestd now allocates with jemalloc. On the
trial push loads (`benchmarks/ALLOCATOR-JEMALLOC.md`) each Spark's daemon
returned to its ~1.06 GB floor after every load (glibc kept 1.32-1.43
GB), and pushes were no slower (15.0-16.8 vs 13.4-13.5 GB/s). Released
as 0.9.3 (tap bottles-20261124-1, image `ghcr.io/tpurtell/sparknest:0.9.3`),
with the hub's periodic push progress line. Every host has the 0.9.3 keg;
the daemons keep running 0.9.1/0.9.2 until their next restart.

## 2026-11-23 — cassowary's root NVMe hang; a push's progress in the log

cassowary's root NVMe stopped completing I/O at 18:24 (one write in flight,
no interrupts, controller still "live", no driver timeout or reset); ext4's
journal and everything behind it (PID 1, sshd, sparknestd's state dir, a
FUSE read of sealed local files) hung until the box reset itself at 19:09.
SMART, the error log and a short self-test are clean (88 h, 0% used):
likely kernel/platform. If it repeats, try `nvme_core.default_ps_max_latency_us=0`
(APST goes to PS3 after 100 ms idle).

A Step-5 FP8 golden push read as stalled at 174 MB for 9 min: its only
source was aviary (10GbE), and it was moving ~1 GB/s (514 of 591 GiB when
it was killed). The only per-load line was "progress reaching this rank",
logged once. The hub now logs "push group progress" (done, %, elapsed,
MB/s) every 30 s while a load moves.

## 2026-11-22 — A stalling disk no longer stops a host's lease (ADR-092)

Offloads to aviary stalled for 4-13 s every minute or two, and its lease
lapsed with them (once for 13 s). Per-disk sampling on the NAS: its raidz1
of eight SATA SSDs waits on two Transcend SSD230S that go 100% busy while
writing nothing (garbage collection); two 870 QVO (QLC) run 80-100% busy
and cap the pool near 1 GB/s. The disks are TJ's to replace; sparknest's
part was the lease: without io_uring (QNAP's kernel) transfer writes ran
on the async workers, so a stalled disk held them all and the renewal could
not run. They now run on the blocking pool
(`a_stalled_write_leaves_the_runtime_running` fails on 0.9.1). The NAS also
had 802.3x pause on and ECN passive (no ADR-088 tuning): set off and 1 by
hand (not yet persistent); TJ set its MTU to 9000 in the UI. Released as
0.9.2 (tap bottles-20261122-1); aviary's container runs it (13:07). The
other hosts have the 0.9.2 keg but run 0.9.1 until their next restart: they
have io_uring, so the change does not reach them.

## 2026-11-20 — 0.9.1: lane threads, stale dials and lost host jobs (ADR-091)

The first big offload to aviary (Mistral-Large-4, 988 GiB) stalled: the
NAS's daemon died every ~44 min holding ~9 000-16 000 `lane-tx-8`
threads, and after each crash the job polled it for a part it had
forgotten. Cause: kakapo kept dialling the id aviary first had (9) and
dropped each lane after the handshake (the NAS answers as 12), and each
dropped lane leaked its writer thread on the NAS. Fixed (ADR-091):
a killed lane wakes its writer to exit; off-grid hosts stop dialling peers
that left membership; a replication restarts a host's forgotten part
(noting it on the job) and stops polling once cancelled. Tests:
`lanes_dropped_after_the_handshake_leave_no_threads`,
`a_peer_gone_from_membership_is_dialled_no_more`,
`a_replication_survives_its_target_restarting`,
`a_cancelled_replication_finishes_while_its_target_is_down`; each fails
on 0.9.0. Before the release, restarting kakapo, the NAS container and
raptor cleared it in production.

Released 2026-11-20 (tap bottles-20261120-1, image
`ghcr.io/tpurtell/sparknest:0.9.1`); aviary's container moved first, then
kakapo, cassowary, the Sparks and raptor through hwlock (11:40-11:41),
nothing deleted. maxq followed on 2026-11-22 (19:19), once the Hy4 quant had
finished: every host runs 0.9.1.

## 2026-11-20 — aviary serves the models archive itself

The QNAP NAS (aviary) runs sparknest 0.9.0 in Container Station as
off-grid host 12, on the folder that was the `models` archive. Its first
start held itself on the 857 objects it found; `nest store adopt models
aviary` (dry run, then for real) checked every object over raptor's SMB
mount, moved the 857 copies to aviary and dropped the archive, and the
host released with nothing removed. A file whose only copy is on aviary
reads at 377 MB/s cold through raptor's mount, from the NAS over the LAN.
The `models` SMB mount was then removed from every host's
`mount-nas.sh` and unmounted.

Lesson: the sample config said id 9, which was oliver's (retired with
`--forget-copies`, its store record kept). `nest cluster add 9` brought
back the name "oliver"; it was removed at once and aviary added as 12.
The container docs now say to pick an id no host has had.

## 2026-11-19 — 0.9.0: off-grid hosts in a container; adopt; host-held backups

0.9.0 carries ADR-090 (metadata backups on hosts, `nest store adopt`, held
hosts and `nest cluster release`) and the container image
(`packaging/docker`, published to `ghcr.io/tpurtell/sparknest` from each
release). The adoption's new metadata command needs every host on 0.9.0,
so this release rolls with restarts.

Rolled 2026-11-19/20 through hwlock: cassowary, kakapo, maxq, the six
Sparks, raptor last (05:15). Every host came back serving, none held, none
deleted an object. Mid-roll, the 0.9.0 `nest status` panicked against a
0.8.6 daemon: it indexed the info `Map` (`i["held"]`), which panics on a
missing key, where indexing the `Value` reads null. Fixed in the CLI (the
fabric report and import progress had the same pattern); it ships in the
next release.

## 2026-11-19 — Metadata backups on hosts; `nest store adopt` (ADR-090)

Groundwork for running sparknestd on the NAS (aviary, a QNAP 855X: Atom
C5125, 128 GB, kernel 6.6, glibc 2.39, ZFS) as a standard off-grid host in
Docker, with its state dir on the `models` dataset that already holds the
`models` archive's 4.6 TiB of objects, so nothing is copied. Metadata
backups no longer need an archive: the leader has each backup host (the
`meta-backups` group, else the three with the most room) write one from
its own replica into `<state_dir>/backups/meta/`. `nest store adopt FROM
INTO` hands an archive's copies to the host whose folder already holds
them, in one metadata step, after the host confirms it sees the archive's
marker and a gateway checks every object's size; then the archive is gone.
A host whose first start finds objects already in its state dir holds
itself (`<state_dir>/HOLD`): it removes nothing for being unlisted until
`nest cluster release`, which adopt runs at the end. Tests: the metadata
command's refusals, the whole adoption (held first start and restart, a
wrong host and a missing object refused, release, reads from another
host, a stray swept once released), and backups landing on the chosen
hosts. Needs 0.9.0 on every host.

## 2026-11-17 — Hugging Face downloads: plain HTTP ranges, slow connections replaced

`nest hf download` had been crawling through hf_xet for months. Today a
4.96 GB Kimi-K3.1-Pro-DSpark shard took 16 minutes: hf_xet got every range
answered in 45 s, then the bodies trickled and its concurrency fell from
64 to 1. Three hosts gave up on it before raptor finished. ADR-089:
`sparknest-hf-fetch` now fetches Xet files of 64 MiB or more itself, as
32 MiB ranges on 8 connections from the Hub's CDN, drops any connection
far slower than the rest over 15 s and gives its remainder to a fresh one,
checks the sha256, and publishes the blob to the shared store with hf's
own helper. The same shard: 136 s (36 MB/s) on raptor, and hf's dry run
counts it as cached. Anything the direct path can't do falls back to hf;
`SPARKNEST_HF_XET=1` turns it off. Copied into every host's 0.8.5
libexec on 2026-11-18 (the daemon runs the driver per fetch, so no
restart); released in 0.8.6, installed but not restarted onto.

## 2026-11-16 — 0.8.5: RDMA links survive a switch reboot

The fabric switch upgraded itself to RouterOS 7.25.1 on 2026-11-14
(12:49 CST); the reboot flapped every port and the kernels re-added each
host's IPv4 RoCE v2 GID at a new index (ostrich 5, raptor's 10.55.0.22
at 6, the rest 3 or 4). Every daemon kept the index it read at start, so
for two days no RDMA link could be made between any pair and remote reads
ran over TCP on the LAN. Released as 0.8.5 with cacd35f (the GID index
looked up at each connect), the Plans page's disks (ba75196) and imports
ending in the shared blob store (233a176). Bottles `bottles-20261116-1`
(tap CI green on 9b3485f); the tap formula now also installs
`sparknest-fabric-qos`, which the template had since 0.8.0. Rolled the
same day: cassowary, maxq, kakapo, rhea, moa, then the four pool Sparks,
then raptor at 15:29; raptor linked to emu over RDMA within 2 s.

## 2026-11-15 — hf import ends in the shared blob store

Imports placed each repo's blobs in its own `blobs/`, the layout before
huggingface_hub 1.32, so every CuteAFD quant (imported `--offline`) landed
there and needed a `nest hf share` afterwards. An import now finishes by
sharing each verified repo it put on hosts (not into an archive), noting
per repo how many blobs moved; a repo hf cannot convert keeps its blobs
and the import still succeeds. Offline sources without `trees/` get their
file list from the Hub (a listing, no download). The seven quants left in
the old layout (2.8 TiB) were shared by hand the same day, after a prune
of 17 detached revisions and 19 incomplete downloads (140 GiB). The hub's
`hf cache prune --dry-run` takes 6–8 minutes over the mount, past the
web UI's request timeout, so Tidy hub is a command-line job for now.

## 2026-11-12 — RDMA links survive a GID renumbering; plans list disks

The fabric switch lost power on 2026-11-11 (18:19–19:45). When the links
came back the kernel re-added each port's IPv4 RoCE v2 GID, on some hosts
at a new index (kiwi and ostrich now have it at 4, not 3). A daemon that
ran through the outage kept the index it read at start, and every QP
connect then failed RTR with ENODATA (os error 61). rhea, the only daemon
not restarted since, could not make RDMA links for 18 hours, and its
sources fell back to TCP. Reproduced on rhea: `ibv_rc_pingpong -g 4`
(empty) fails RTR, `-g 3` works. Rails now look up their GID's current
index at each connect (`Rail::current_gid_index`), with a test against a
renumbered fake sysfs table. On main, not released; rhea was restarted
onto 0.8.4 meanwhile, which also cleared it.

The Plans page lists a host's extra disks (raptor D2, D3) as places of
their own, so they can shed or take room; the planner already handled
them (ADR-073). Off-grid hosts are labelled.

## 2026-11-12 — LAN congestion: cubic, DSCP, ECN, no 802.3x pause (ADR-088)

A Mistral copy from kakapo to the seven fabric hosts filled the single 10G
LAN port in front of them (about 7 Gb/s): 50–70% ping loss, leases of all
three off-grid hosts flapping, and the plan ending on "not serving right
now". Cause: a host-wide BBR (the engine's `90-cuteafd.conf`, 2026-10-25)
on 28 lanes, sharing one queue with the off-grid hosts' control traffic.
sparknest's sockets now set cubic and a DSCP (control AF41, lanes CS1);
`tools/lan-tcp/sparknest-lan-tcp` sets `tcp_ecn=1` and turns 802.3x pause
off on each host's LAN NIC. CuteAFD was asked to drop its host-wide BBR and
fq. Released as 0.8.4 with 6a908d0's group-progress logging (tap CI green
on the bottle commit). Host policy applied live on all ten hosts; restarted
onto 0.8.4: ostrich, dodo, emu, kiwi, moa, kakapo, cassowary. raptor waits
for CuteAFD's clearance, rhea and maxq for their quants. 802.3x pause off on
moa only so far. Not yet measured: the same copy after the change.

## 2026-11-05 — Push group liveness follows actual delivery (ADR-087)

A single-source Step-5 load exposed a rank-local idle timeout while other
ranks still received bytes. The hub now fans actual aggregate progress to
live rank sockets; the existing sweep reports actual sub-256-MiB advances.
An older rank host's decoder rejection disables fanout for that host only,
without cancelling its load. Tests cover an early-fed rank waiting over
30 seconds, the real v0.8.2 decoder completing a load, monotonic/hub-checked
rank events, and a truly stalled consumer still timing out. `nest push
rank` now skips Progress too. Released as 0.8.3 with the hf-fetch lookup
that survives an upgrade under a running daemon; rolled to every host.

## 2026-11-04 — ECN on SparkNest's class, 8 MiB incast (ADR-086)

0.8.1 rolled to all ten hosts (raptor last, under cuteafd's locks). Muse
max still stalled: the ring traces cleared the engine and the credits, and
the switch's counters showed PFC pausing every class-2 sender at once and
dropping 1.6–2.3 M packets per port. One Muse max load per arm: 8 MiB
incast took it from 15.3 s to 11.2 s; ECN on queue 2 to 11.7 s with 0
drops; both to 11.6 s, 0 drops, 0 resends, ranks within 2 ms. Lossy with
ECN and 8 MiB ran as fast (0–4 resends); at 16 MiB drops rose a hundredfold.
Kept: lossless, ECN on queue 2 (switch set, `sparknest-qos.rsc` updated),
8 MiB the new default (benchmarks/M13-MODEL-LOAD.md). Released as 0.8.2
and installed on every host without restarts: the cluster setting already
holds 8, so running 0.8.1 daemons behave the same until their next restart.

## 2026-11-04 — Push grants follow demand (ADR-085), 0.8.1

Muse max loads after 0.8.0 still paused 0.25–0.75 s about eight times a
load: seven sources stopped together while raptor's ranks received nothing,
and five-rank loads held raptor's disks at 0.4 GB/s for 20 s. Sources now
set up to 32 full slots aside instead of waiting on one rank's credit, and
rank hosts give the budget only to sources with data for the rank within
64 MiB of reads (`PushMsg::Want`). A test with one engine releasing every
30 ms: the fast rank's last slot used to come once the slow one had
released 45 of 49 slots; now well before.

## 2026-11-04 — 0.8.0 released; the fabric tuned for it

ADR-084 below. Switch: `sparknest-qos.rsc` imported (DSCP 18 → class 2,
PFC on classes 2 and 3 on the seven fabric ports). Every fabric host's
NICs: cuteafd's own tuning rolled back, then `sparknest-fabric-qos apply`
and `persist`; each port tuned, its boot unit enabled. 0.8.0 on all ten
hosts, each back in 3–13 s; fabrics log `traffic_class=72 dscp=18`. The
tool's check misread newer iproute2's three-field DSCP entries (fixed
here). Muse max then pushed in 13.8 s at 31.1 GB/s (was 20–25 s at
17–21 GB/s), with 7–12 retransmits per host instead of thousands
(benchmarks/M13-MODEL-LOAD.md).

## 2026-11-04 — SparkNest's own fabric class (ADR-084)

Muse push loads held each rank near 3 GB/s: SparkNest's RDMA was unmarked
(DSCP 0) in the switch's lossy queue, which drops under eight-way incast.
Now every QP is DSCP 18 (`[fabric] traffic_class`, default 72), and
`tools/fabric-qos/` tunes hosts and the switch for it: priority/class 2,
lossless, below the engine's class 3 (`docs/LOSSLESS.md`). Not released.

## 2026-11-03 — 0.7.5 released

ADR-083 below (off by default), with each load's record naming its
lookahead. Rolled to all ten hosts under CuteAFD's locks, raptor last;
each was back in 12–13 s (maxq 3 s).

## 2026-11-03 — Push sources may reorder their files (ADR-083)

`push-reorder-lookahead` (default 0, off): the hub orders each source's
files so the rank furthest behind its planned share is fed next, picking
from each source's next N files. Each file's reads keep rising offsets;
nothing on the wire changes. 2 ms for 3,000 files at the largest
lookahead. `reordered_files_still_land_exactly` loads with it on.
Each load's record (`/v1/push/loads/{group}`) carries
`reorder_lookahead` and `reorder_ms`, so an A/B describes itself.
Not released.

## 2026-11-03 — 0.7.4 released

ADR-081 and ADR-082 below. Rolled to all ten hosts, maxq included, one
at a time under CuteAFD's hardware locks with raptor last; each was back
in 11–13 s. CuteAFD restarts the containers that bound the mount.

## 2026-11-03 — Late push landings keep their grants (ADR-082)

A GLM Flash push stalled after "a slot without a credit": a finished
source's last RDMA landings arrived after the hub's word that it was done,
and the rank host had already taken back their grants (and could grant
them again, mixing slot content). The hub now tells rank hosts how many
slots each finished source sent, and grants come back only once those have
landed. `landings_after_their_source_finished_still_count` stalls the old
code (landings held 50 ms) and completes now;
`a_finished_sources_grants_come_back_only_once_its_slots_landed` covers
re-granting. Not a 0.7 regression: the take-back is from 0.6.1.

## 2026-11-03 — A branch is deleted as a branch (ADR-081)

Branch rows (`repo@branch`) could not be deleted from the UI: hf's dry run
for one branch reports `repos: 0`, which the UI took for "hf cannot see
it". It now goes on to the confirm; Space blocks for a branch offer
"Delete branch…". `hf_removes_one_branch` already covers hf's side.

## 2026-11-03 — 0.7.3 released

ADR-077 to ADR-080 below. Rolled to every host one at a time under
CuteAFD's hardware locks, each back in 12–14 s; maxq followed once TJ's
quant ended. With raptor's I/O pressure still at ~95%, the model
page now answers in 0.28 s (5–7 s before), the models tree in 0.29 s
(4.9 s) and the repo list in 0.55 s (9.8 s).

## 2026-11-02 — Hub refs remembered by file version (ADR-080)

The model page timed out ("did not answer within 20 s") while raptor's
disks moved models: every model view read all 98 refs through the mount
one by one, 4.5 s quiet and over 20 s busy. Refs are now listed from the
metadata and read again only when their file's version changes, sixteen
at a time (`hub_refs_are_read_again_only_when_changed`). Production
before: `/v1/space/tree` 4.9 s against 0.3 s without refs, `/v1/hf` 9.8 s,
`/v1/hf/detail` 5–7 s.

## 2026-11-02 — New files spread over a host's disks; disk-aware import; quiet rules (ADR-077, ADR-078)

- New files written through a mount go to a host's disks by its
  `new-files` policy: weighted by free space (default), most free, or one
  disk. Written there directly, finalized there, found again after a
  crash (`new_files_go_where_their_host_says_and_survive_a_crash_mid_write`).
- Imports hard-link into the store on the source's filesystem, clone
  across btrfs subvolumes, and copy only as a last resort, so a quant in
  `~/Developer` on fast8t links into D2 with nothing copied
  (`an_import_links_into_the_disk_its_files_are_on`,
  `link_from_another_subvolume_clones`).
- Satisfied automatic rules no longer start empty jobs (eight every 17 s
  on production while maxq quantized); hosts keep 200 finished jobs.
- Rules and Jobs show the model, file count and size; full paths in a
  Details dialog.
- Deleting a Hugging Face repo from Space or Files deletes it as a model
  (ADR-079): a folder delete had left GLM-5.2-EXL3-K3's 307 GiB of shared
  blobs on scratch. `/v1/rm` refuses repo folders.
- Reads from a host's extra disks count as local (they counted as archive
  reads, skewing usage and speed-up plans); the I/O view shows each disk.

## 2026-10-31 — 0.7.2 released

ADR-075 and ADR-076 below. Rolled to every host but maxq (a quant running);
maxq follows when it ends.

## 2026-10-31 — The hub's refs stay true; repair and prune (ADR-076)

hf ignored nine repos whose refs named commits with no snapshot, so they
could not be deleted. Sizing a repo (every pick in the Download dialog)
no longer writes a ref, a download writes its ref only once files arrive,
`nest hf repair` makes the refs true from what the hub holds (dry run on
production: five refs pointed, one dropped, two ref-only repos removed,
one dataset reported), and `nest hf prune` runs `hf cache prune` (17
detached revisions, 3.7 GiB). The Models view's "Tidy hub…" runs both.
The Place dialog now opens at one copy of each file.

## 2026-10-31 — Hub downloads onto disks and off-grid hosts (ADR-075)

The Download dialog now has Place's modes (Multi host, Single host,
Off-grid, Archive) over places, so a model can go straight to
`raptor (D2)`/`(D3)` or be spread over off-grid hosts; one copy of each
file, no replicas. Files for an extra disk are fetched through the
host's mount and moved onto the disk as each fetch finishes. Test:
`a_download_for_a_disk_moves_onto_it` (nest-testkit `disks`).

## 2026-10-31 — 0.7.1: remote reads run no metadata queries

- cuteafd's remote random 4 KiB gathers on raptor capped at ~58K reads/s
  with sparknestd spinning on ~48 cores of system time. perf put it in
  SQLite's shared page-cache mutex: each remote read ran about six
  queries to learn there was no copy here. The open handle now remembers
  that per generation until a copy anywhere changes (or 1 s), and a
  remembered local copy is re-checked in memory on every read.
- Trial (`benchmarks/M15-REMOTE-RANDREAD.md`): 64 reader CPUs, every read
  async: 181K reads/s at 5,192% sys on 0.7.0; 1.84M at 21% with the fix.
  A fabric test now requires zero metadata queries per remote read.
- Rolls to every host but maxq tonight; maxq (Step-5 quant running)
  follows when the quant ends.

## 2026-10-29 — 0.7.0: several disks per host (ADR-073, ADR-074)

- For raptor's two new 8 TB PCIe 5 NVMe drives: each extra disk is a
  place of its own, named like `raptor (D2)` (`nest disk add|ls|drain|rm`,
  `/v1/disks`). Copies go to a disk only when it is named or a plan over
  it picks it; `raptor` is its primary disk. A Place spread over raptor,
  D2, D3 and the Sparks puts each file on one of them.
- Writes, ownership and metadata stay on the primary disk. Reads,
  passthrough and push treat a host's disks as local; push runs one
  stream per disk at its own measured rate.
- Startup reconciles each mounted disk; an unmounted disk (marker
  missing) is never read or written and keeps its records until it is
  back. A drain moves a disk's copies to a named disk on the same host.
- UI: each disk is a host card and a Place tile of its own.
- 0.6.7 off-grid fixes (ADR-071, ADR-072) are on kakapo, cassowary and
  maxq; raptor and the Sparks wait for cuteafd's V4 release window, then
  take 0.7.0 directly.
- Raptor's root disk (also /srv/sparknest) fell to 100 GB free from build
  artifacts; `target/` pruned back to 320 GB free.
- Next: install the drives, `nest disk add raptor /srv/sparknest-nvme1`
  (and nvme2), measure a push from raptor's three disks.

## 2026-10-21 — 0.6.0, 0.6.1, 0.6.2 released and deployed; first production push loads

- 0.6.0 on all ten hosts (cassowary joined as an off-grid host, node 10),
  then 0.6.1 and 0.6.2, each from published bottles, rolled host by host
  inside a cuteafd drain window; with bottles installed ahead, each
  restart took ~4 s.
- First production push load (0.6.0) stalled after 9 s: a finished source
  kept collecting ring-slot grants. Fixed in 0.6.1, with ring state in the
  load record and stall reasons. 0.6.2: the preferred-leader handoff
  counted control-on-the-LAN as a degraded link; leadership now returns
  to raptor (~2 min after its restart in production).
- 0.6.2 push of GLM-5.3-Flash EXL3 K3 to two ranks: 107.7 GiB in 7.2 s,
  16.1 GB/s overall, 23 GB/s peak, all RDMA. cuteafd: launch to ready
  47.0 s against 71.3 s through the mount, outputs identical
  (`benchmarks/M13-MODEL-LOAD.md`).
- Control traffic on the LAN: zero heartbeat timeouts since (hundreds per
  link per day before).

## 2026-10-21 — Bulk off the control connection; control on the LAN; hf share (0.6.0 in progress)

- Trial run 2 (6×6, 8 GiB each) stalled 11 s on a simultaneous-dial race
  (two RDMA links per pair; fixed: the lower id's link wins), then ran
  15–19 GB/s at 8 slots in flight per source; now 32. Trial run 3 failed
  outright: a slot whose RDMA write landed but reported failure was sent
  again by RPC and refused. Grants now carry a sequence number and a
  duplicate is dropped (tested with lost acks over real RDMA).
- Push assignment and Place follow disk speed (ADR-066): rhea, moa and
  raptor read 12–13 GB/s, the other Sparks 5.6; an even split left the
  slow disks to finish alone. `nest plan --place … --by-speed`.
- A burst of hand-applied placement plans (2026-10-21 05:12 UTC) starved
  Raft heartbeats on the lossy fabric switch for two minutes; leases
  lapsed cluster-wide and 109 copies were skipped. Now: copies wait out
  a source that cannot serve (up to 2 min), hosts log serving changes,
  push slots without RDMA travel on TCP lanes (ADR-067), and control
  traffic goes on the 10G LAN with the fabric as fallback (ADR-068,
  cluster setting `control-on-lan`, default on).
- Job progress moves within files (`partial_bytes`); the UI shows
  percent, recent rate and time left.
- `nest hf share` converts repos written by huggingface_hub < 1.32 to the
  hub's shared blob store in place: dry run on production finds 57 repos,
  2,361 blobs, 11.6 TiB, no data moved. Homebrew `hf` 2.2.0 on every host;
  cuteafd pinned `huggingface_hub>=2.2`.
- UI: dialogs stay on screen on phones; logs no longer log out on a
  dropped socket; the Logs page no longer crashes Safari.

## 2026-10-21 — Push loads built; the daemon's readahead removed (0.6.0 in progress)

- Push loads (ADR-063): the plan crate (`nest-push`), the hub, sources and
  rank hosts, slots written by the source's NIC straight into the engine's
  ring, O_DIRECT source reads four ahead. Over RDMA loopback on raptor,
  2 GiB from NVMe to two ranks at 4.7 GB/s. First run across the trial
  cluster (6 sources, 6 ranks, 8 GiB each): 6.2 GB/s in all, about
  1.1 GB/s per rank, below target; being worked on.
- Placement readable through the mount (ADR-064): `user.sparknest.hosts`,
  `.where`, `.cluster`.
- The daemon's readahead and read-pattern detector are gone (ADR-065):
  with the mount's 16 MiB kernel window, reading as asked was as fast
  sequentially (2.40–2.67 against 2.32–2.39 GB/s) and 12–17% faster at
  random 4 KiB. `nest read-pattern` and `/v1/read-pattern` removed;
  `passthrough = "sole"` now behaves as `"always"`.
- Fixed three flaky tests (two m8 races replicating before the target
  host saw the file stable; a data-reserve margin on a shared disk).

## 2026-10-21 — Model-load baseline; push loads designed (ADR-063)

- Measured the engine's model loads through the mount with a 1 Hz
  NIC/disk sampler on every host (`benchmarks/M13-MODEL-LOAD.md`): ranks
  move 2–5× the bytes they keep (EXL3 rows interleave every rank's
  columns), and reading through FUSE caps each rank near 5 GB/s peak
  while sources and disks idle. With the engine's random order and
  reader fix, GLM 5.3 K4 went from 143 s to 102 s; Kimi K3 still takes
  ~315 s.
- ADR-063: push loads. The engine sends a strided plan, each source
  store streams its share once in disk order, and each rank receives only
  its own bytes into a ring it owns. Planned for 0.6.0 with the read-only
  placement attributes and the end of the daemon's speculative readahead.

## 2026-10-19 — 0.5.5: the OOM killer passes over the daemon (ADR-062)

- ostrich's daemon was OOM-killed four times in a row while a container
  ran CUDA: Spark GPU memory is not charged to its process, so the
  daemon's pinned RDMA slots made it the largest task. The unit now sets
  `OOMScoreAdjust=-500`; hf children are started back at 0. Installed
  units need the rendered unit copied again.

## 2026-10-18 — 0.5.4: only named branches split a model

- 0.5.3 listed about 25 ordinary repos as several rows: a `main` row
  plus one per snapshot an update left behind (no ref names it, and
  they share most blobs, so the rows repeat sizes). A repo now splits
  only when two or more of its snapshots are named by a branch or tag;
  unnamed snapshots stay in the repo's own row. On production no repo
  splits; on the trial cluster Qwen3-0.6B-exl3 `3.0bpw` and
  `2.75bpw_H5` are still two rows.

## 2026-10-18 — 0.5.3: a snapshot no ref names is still a revision

- After the 0.5.2 rollout five wrldsuksgo2mars repos listed with errors:
  their extra snapshots are named by 64-hex ids that no ref points at,
  and `hf:org/name@<id>` was looked up as a branch in `refs/`. A
  revision that names a snapshot directory is now that snapshot
  (selector resolution and `hf rm`); tests in `m5` and
  `hf_removes_one_branch`.

## 2026-10-18 — 0.5.2: Hugging Face branches as models (ADR-061)

- Several branches of one repo can be downloaded, and each is its own
  model: its own row, size, detail page, placement and delete
  (`hf:org/name@branch`). The download dialog takes `/tree/<branch>`
  links and offers the Hub's branches; `nest hf refs` lists them.
  Checked on the trial cluster with turboderp/Qwen3-0.6B-exl3 `3.0bpw`
  and `2.75bpw_H5` (download both, place one on kiwi, delete one).
- `/v1/hf/refs` reads `refs/` through the mount off the async executor.

## 2026-10-18 — 0.5.1: a stuck TCP lane is replaced; cancel stops mid-file (ADR-060)

- Raptor's reads from oliver hung for 30 s each, three hours after an
  archive sync: six lanes had stopped carrying raptor's requests (NAT on
  the WSL host, most likely) while oliver's answers still flowed, so
  neither end redialled. The Kimi-K3 page (only live copy on oliver)
  opened empty. A read or write left unanswered now closes its lane, and
  lanes set `TCP_USER_TIMEOUT` 10 s plus keepalive. New test
  `a_lane_that_stops_answering_is_replaced` cuts one direction of the
  lanes through a relay; it fails without the fix.
- Cancelling a replicate or offload stops files mid-copy as well (it
  used to let them finish: Kimi-K3 to scratch took about five minutes to
  settle) and removes their partial copies (`cancel_stops_a_file_mid_copy`).

## 2026-10-17 — 0.5.0: a 10G standby, remote writes over RDMA, leader handoff (ADR-057–059)

- **10G standby for the control plane** (ADR-057 1–2). Each fabric pair
  keeps an idle, pinged control connection on the LAN (`Member.lan`; the
  lower id dials). Requests move there only when the fabric connection
  breaks, or nothing arrives on it for 1 s while the standby answers (a
  slow handler never counts: the connection reader answers a probe), and
  move back after 10 s healthy. In-process, cutting every fabric
  connection kept quorum with no election. Requests in flight at a move
  fail `RpcError::Lost` (maybe executed) and Raft resends them.
- **A standby data lane** (ADR-057 3): one TCP lane per fabric pair on the
  LAN (`node.lanes_fabric`); reads use it while an RDMA link is down or
  backing off, never because RDMA is slow.
- **Remote writes over RDMA, pulled by the owner** (ADR-057 4, ADR-058):
  the writer SENDs a 64-byte request naming a remote-readable slot, the
  owner RDMA-READs it into a staging slot (queued when none is free, never
  reserved per writer), applies it and answers. Fabric protocol 3, lane
  frame kind 4 after a probe; 0.4 hosts keep RDMA reads and get writes
  over the control connection. A write whose answer is lost is EIO, never
  resent. raptor loopback, 1 MiB at 8 in flight: 52 GB/s against 13 GB/s
  over TCP; a control call behind them waits p99 115 us instead of
  1.2–3.4 ms ([M12-REMOTE-WRITES](../benchmarks/M12-REMOTE-WRITES.md)).
- **Two data bugs fixed.** Concurrent appends from several hosts could
  overwrite each other at the owner: on the trial cluster a 0.4.4 owner
  kept 563–597 of 600 records, a 0.5.0 owner all 600 (append lock).
  Concurrent first writes to a stable file from two hosts failed with "no
  reachable node holds this file" (EIO); they route again now.
- **Leader handoff** (ADR-057 5–6): a stopping leader hands off to the
  most caught-up voter that can take it (`RaftReq::TransferLeader`, after
  a `Features` probe 0.4.4 refuses). Cluster setting `preferred-leader`
  (`nest config set preferred-leader raptor`): the leader moves there after
  2 min settled, not within 10 min of the last move, and never while that
  host's control requests are on the LAN. Trial cluster: handoff on stop
  23 ms, back to raptor after the settle in 31 ms, term +1 each, no
  election.
- **Served objects close on invalidation** (ADR-057 7): deletion, eviction
  from any host or a new owner's generation closes the cached open file at
  once; idle 2 s (sliding) or open 30 s closes it otherwise.
- **`nest net`** (`GET /v1/net`): per host and peer the control path and
  why it moved, the RDMA link and protocol, TCP lanes, Raft heartbeat
  round trips and lag; each RDMA port's NIC loss counters (out-of-sequence,
  sequence NAKs, RNR NAKs, CNPs). A new admin request rather than new
  `NodeInfo` fields: postcard cannot decode a struct missing trailing
  fields, so a 0.5 host asking a 0.4.4 one would have seen an error.
- **Control path benchmark** ([M12-CONTROL-PATH](../benchmarks/M12-CONTROL-PATH.md)):
  raptor to kiwi, 30 min side by side, fabric p50 246 us, LAN 372 us,
  neither near a heartbeat's 150 ms. The fabric stays primary.
- **Not done:** keeping the mount across a restart (ADR-059: requests on
  the FUSE io_uring ring are lost when the server exits); a live fabric
  link drop on real hardware (needs a quiet window).
- **The OpenAPI document** (ADR-006) is checked in at last:
  `crates/nest-api/openapi.yaml`, with a test that fails when a route is
  not documented.
- `sparknest-add-lan-standby` turns the standby on in `node.toml` after
  the upgrade (0.4.4 refuses to start with `lan`).

## 2026-10-17 — 0.4.4: reads ride out elections, EIO logged, archive snapshots on SMB (ADR-056)

- Investigated a silent EIO during a model load (2026-10-16): the fabric
  switch's upgrade reboot dropped every link twice and metadata quorum was
  lost for ~3 min. Reads now retry through a leader change or lost quorum
  for `read-recovery-wait` (default 5 s; `nest config set
  read-recovery-wait 10s`, a cluster setting every host reads live), and
  every EIO the mount returns is logged, rate-limited.
- Leader heartbeat-timeout storms during heavy runs: the switch tail-drops
  1–5% of egress to 100G hosts under incast; Raft's lost segments waited
  Linux's 200 ms retransmit floor against a 100 ms heartbeat budget. Peer
  connections now set a 5 ms floor (`TCP_RTO_MIN_US`) and heartbeats go
  every 150 ms (elections unchanged).
- Metadata snapshots into the `models` archive (SMB) had never succeeded
  (SQLite cannot lock there); snapshots and backup manifests are now built
  on local disk and copied in, and stale temporaries are swept.

## 2026-10-15 — 0.4.3: Hugging Face imports and downloads into archive stores (ADR-055)

- `nest hf import SRC --archive NAME` and `nest hf download REPO --archive
  NAME` (and the Download dialog's Archive choice) put a model in an
  archive store without it touching a host's disk; a cache on the
  archive's own disk is hard-linked in. Verified with a one-node trial
  daemon: a real download (hf-internal-testing/tiny-random-gpt2) and an
  import of a cache on the archive's filesystem (blobs linked, link count
  2), both reading back through the mount with matching hashes.

## 2026-10-15 — 0.4.2: fast metadata scans (ADR-054)

- LOOKUP and GETATTR are answered on the ring thread that received them
  unless another host owns the file, and listings use READDIRPLUS, so
  stat after readdir costs no request per entry. Before: `du` over the
  mount (24,210 entries) took 0.3–0.8 s on raptor and 5–12 s on the
  Sparks (~400 µs per `stat`, mostly cross-CPU wakeups). After, on the
  fleet: raptor 0.3 s, Sparks and off-grid hosts 0.6–1.6 s.

## 2026-10-15 — 0.4.1: always-passthrough files, counters socket directory, UI fixes

- Files can be marked always passthrough (ADR-053): `nest passthrough
  SEL always|default`, a toggle on a model's page, the Passthrough… menu
  item. Hosts with a complete local copy hand them to the kernel whatever
  their policy. `sole` no longer gives up passthrough over an off-grid copy.
- The counters stream moved to /srv/sparknest/run/rdma-counters.sock so
  containers mount the directory and survive daemon restarts (ADR-052).
- The web UI reloads itself when its node starts serving a different UI,
  and no longer reflows under the pointer when hover content or a
  scrollbar appears (stable scrollbar gutters, fixed-size treemap details,
  no animation on resize).

## 2026-10-15 — 0.4.0: RDMA counters for benchmarking (ADR-051)

- Per RDMA port: payload bytes, operations and estimated packets, sent and
  received, for subtracting sparknest's share from the NIC totals in LLM
  engine benchmarks. JSON snapshot on 127.0.0.1:7403, binary stream on
  /srv/sparknest/rdma-counters.sock (1–20 Hz); docs/RDMA-COUNTERS.md;
  `sparknest-rdma-counters` prints it.

## 2026-10-12 — 0.3.0: off-grid hosts (ADR-047…050)

- Hosts on the LAN only (kakapo, oliver behind WSL NAT) join as Raft
  learners with `role = "offgrid"`: they dial the fabric hosts at pinned
  LAN addresses and every control connection now carries requests both
  ways, so nothing needs to reach them inbound. They never vote, never
  seed a re-found, read their own copies first and never spread reads;
  fabric hosts rank them after fabric holders and leave them out of
  spreads. `nest cluster add ID --offgrid`; sample config in
  `packaging/config/node-offgrid.toml.sample`. Fencing stays cluster-wide.
- RDMA link setup backs off after a failure (1 s doubling to 30 s) and
  logs why, instead of re-dialling on every read.
- LAN TCP measured (benchmarks/M10-LAN-TCP.md): Linux Sparks fill 10GbE
  with 1–2 streams, oliver needs 4–8; oliver tuned (NIC buffers, WSL MTU
  1500); `tcp_slow_start_after_idle=0` on every host. Jumbo frames do not
  pass the LAN switching yet.
- TCP lanes (ADR-048): 4 authenticated connections per peer, dialled by
  the off-grid host, answers sent with MSG_MORE + sendfile; readahead and
  replication use them through a `Bulk` interface beside RDMA. 1.15–1.20
  GB/s (line rate) to oliver and kakapo.
- Placement (ADR-049): Place over fabric hosts only; an Off-grid mode in
  the Place dialog and `nest plan --offgrid`; offload to an off-grid host;
  HF spread downloads skip them. `nest cluster role HOST offgrid|fabric`
  moves a host (ADR-050). `scripts/add-offgrid.sh` onboards one.
- Released 0.3.0 (bottles-20261012-1), installed on nine hosts, fabric
  hosts restarted onto it listening on the LAN. 2026-10-13: kakapo (node
  8) and oliver (node 9, WSL behind NAT) joined off-grid, both with FUSE
  passthrough and io_uring. Reads from fabric NVMe: kakapo 0.84 GB/s one
  stream, 1.13 GB/s two; oliver 0.53 and 0.79 (its quantization job was
  running).
- Next: single-stream reads through the filesystem off the fabric (one
  holder per stream, two copies per chunk), and oliver's WSL path.

## 2026-10-11 — 0.2.2: RDMA lanes no longer leak

- Lanes of replaced or half-built links held their QP and registered ring
  for the life of the process: after a week dodo, emu and kiwi each had
  ~130k QPs and rhea gathered ~8k within hours of a restart, starving other
  RDMA users. Dead lanes are now released by the expiry sweep once a 10 s
  grace has passed (`replaced_links_release_their_lanes`).
- `cargo test` mounts ten FUSE test clusters at once, each with 64 io_uring
  queues: under a 1024 open-file soft limit (an ssh login) queues fail with
  EMFILE and the tests hang. `scripts/build.sh --check` now raises the soft
  limit to the hard one first; the daemon runs with LimitNOFILE=1048576.

## 2026-09-28 — The real cluster; transfers written directly; placing models

- Installed with Homebrew from a local tap on all seven hosts
  (`scripts/install-cluster.sh`); cluster `sparknest` at /mnt/sparknest,
  archives `models` (NAS) and `scratch` (SATA SSD).
- Transfers (ADR-039…042): paced, then written with O_DIRECT through one
  io_uring per process, a fixed window of writes in flight. No page-cache
  floods on SMB, no blocking-pool exhaustion stalling the metadata apply.
  raptor NVMe 5.7–6.0 GB/s (benchmarks/M9-DIRECT-WRITES.md).
- Place (ADR-043): hosts plus a replica factor (1/hosts spreads, 1 copies
  everywhere), the host reading a file most chosen first. Plans are
  edited as a host → model → file tree before applying (UI and
  `nest plan show|skip|unskip`). Finish downloads only files no host has.
- UI: dialogs float on the screen (not the page), the model window fits the
  screen with a treemap, hover details and zoom-out, the animated backdrop
  shows through everywhere, nav links can no longer start a native drag.
- Fixed (ADR-044): opens of sealed files with a local sole copy failed with
  EIO on that host (passthrough answered with a flag the kernel refuses, and
  a new backing file per open). One mode and backing file per open inode.
- Released v0.1.0 (https://github.com/tpurtell/sparknest/releases/tag/v0.1.0)
  and added it to tpurtell/local-ai-tap with Linux ARM64/AMD64 bottles
  (bottles-20260928-2). All seven hosts now install the published bottle
  (`brew install tpurtell/local-ai/sparknest`) instead of the local tap.
- Hugging Face downloads (ADR-045): planned, spread over the hosts by
  default (each file fetched by the host it is assigned to), one file in
  flight across the cluster, byte progress per host, cancel and resume.
- 0.2.1 (ADR-046): four files in flight; stalled fetches are given up on
  and a host that keeps failing (emu without IPv4) hands its files on.
- Next: measure the scratch disk idle; daily fstrim (root checklist).

## 2026-09-27 — Reads from other hosts made fast (ADR-030…035)

- Spread reads (ADR-030): local first, rendezvous stripes, capped by
  measured disk rates; 39.6 GB/s aggregate when all seven hosts load a
  model at once (21.9 local only).
- Fixed: fabric reads were not cancellation-safe (a reused landing slot
  took a late answer: short reads, wrong bytes); unmount hung 90 s.
- Scattered reads (ADR-031/033): files whose readahead goes unused are read
  directly, recorded with the file, back to readahead only for long runs.
- Fabric (ADR-032/034/035): slot tiers (4 KiB / 128 KiB / 4 MiB), a byte
  budget, protocol 2; every served read through io_uring on the completion
  thread; readers of scattered files reply to FUSE from it; rendezvous
  affinity per 1 MiB region; only the RDMA functions a port needs; threads
  awake while hot. Cold 4 KiB rows from other hosts: 128 µs median with one
  reader (was 620+), 66k/s with 32; tensor loads 7.2 GiB/s
  (benchmarks/M9-FABRIC-READS.md).
- I/O page: latency by kind and size over 10 s / 1 min / 10 min, readahead
  waste; Overview: tracked direct reads, crackling bubbles; Jobs across
  hosts; hf import safe to run on all hosts at once.
- ds41rt from other hosts' copies only now matches a local copy: cold
  117.02 (was 72.23), warm 136.75 (local 136–137), Fable 69.7 / 71.1.
- Next: per-file readahead shared across opens; Spark NVMe/CPU power
  settings (root checklist).

## 2026-09-27 — Usage, goal-based plans, space treemaps, hf import, a new UI

- **Usage statistics (ADR-028).** Every host records per file and day:
  opens, last open, bytes read locally / from other hosts / from archives,
  in its own `usage.sqlite` (not replicated; 30 days). Handles count with
  one atomic add; the VFS folds counters every 5 s.
- **Plans have goals:** *free* (least recently used redundant copies
  first), *tidy* (not opened within 1d/1w/1m, down to one copy), *speedup*
  (copy files to hosts that pull them over the network). Every planned copy
  says why. Plans offload only into archives the user picks.
- **Space tree** (`/v1/space/tree`): by model (shared hf 2.0 blobs credited
  to their repo through the snapshot → repo-link → store chain) or by path;
  by size or by cost with copies; per host, per archive or the cluster.
  `/v1/hf/detail` for one repo: files by snapshot name, where each lives,
  revisions and refs, rules, per-host usage.
- **Jobs**: cancellable (no new files start; nothing is evicted after a
  cancelled offload or plan), timed, logged at start; imports mirror their
  progress into the job; failures name the path. A copy no longer fails on
  the first source that answers Stale when the file has not changed.
- **Logs** kept in memory on every node (20,000 lines), merged in the UI
  and `nest logs`.
- **Imports**: relative destinations are inside sparknest; `--copy` copies
  across filesystems straight into the store. **`nest hf import`** brings a
  Hugging Face cache (classic or hf 2.0 shared-blob layout) into the hub:
  blobs placed where huggingface_hub looks, `hf download` finishes each
  snapshot (only what the source never finished is fetched), offline the
  snapshot links are mirrored; refs copied, every file verified; `--move`
  swaps in a symlink to the hub. Live check on the trial: `models--gpt2`
  imported and finalized by hf in 1.1 s; `HF_HUB_OFFLINE=1 hf download`
  resolves it from sparknest.
- **Web UI rewritten** (Svelte 5 + Vite, one embedded file, no CDN): WebGL
  plasma backdrop and a host constellation whose lightning arcs follow real
  fabric traffic; WebGL treemaps with zoom and right-click / long-press
  actions; Models with % of bytes per host, live copy progress, one-click
  copy and a details drawer; Plans by goal with draggable free-space
  handles; upload (files, folders, drag and drop), download (folders as a
  streamed tar) and delete; phones get a top bar with a menu button.
- Tests: 87 (usage + speedup + tidy, space tree incl. hf 2.0 link chains,
  cancelled offload keeps live copies, hf import of both layouts with move,
  copy across filesystems via /dev/shm).

## 2026-09-27 — M8: relaxed durability, automatic recovery, faster metadata

- openraft 0.10 (alpha.35): leader replicates submitted entries, appends
  merge; Raft log and metadata in WAL/NORMAL with our own ~1 s checkpoints;
  votes fsynced (ADR-026). Metadata operations 3–5× faster on the cluster
  (benchmarks/M8-RELAXED-DURABILITY.md); `nest rm -r` removes ~20k
  entries/s.
- File data stays durable: finalize fdatasyncs; application fsync/fdatasync
  pass through plus a majority metadata barrier.
- Crash detection (boot id), recovery fsck before serving, automatic
  re-found after a full outage or a Raft-format upgrade, incarnations,
  /.lost+found/<run>/<host>/<path> (ADR-027). The trial cluster upgraded
  itself from format 1 in place.
- Boot integration: sd_notify readiness and status, `nest wait-ready`,
  mountpoint guard with automatic rescue, fabric re-probe.
- Chaos soak on the new build: 12 kills, 69 GB written, zero corruption.

## 2026-09-27 — M8: io_uring, soak, disk-full reserve

- FUSE over io_uring (ADR-025) on all hosts after the user enabled
  `fuse.enable_uring=1`: single-stream reads 2–8× faster on a Spark
  (benchmarks/M8-FUSE-IO-URING.md).
- 15-minute chaos soak with 21 SIGKILLs: 88 GB written, 84 GB read and
  verified, zero corruption (benchmarks/M8-SOAK.md). The cluster also came
  back intact from a reboot of all seven hosts.
- Data reserve protects metadata from a full disk (ADR-024); import adopts
  existing blobs without copying; the daemon clears dead FUSE mounts.
- The Homebrew formula passes build, test, style and linkage natively on
  raptor (x86_64) and ostrich (arm64).
- Next: cut v0.1.0 when the user wants it published (repo is private).

## 2026-09-27 — M8: release tooling, migration tooling

- Every CLI command prints plain text (`--json` for machines); the web UI
  has a Space view for plans and groups; plans revalidate rules per step.
- `scripts/release.sh` builds v0.1.0 from `git archive`: native x86_64 and
  aarch64 tarballs (max GLIBC_2.39, the tap's ceiling), checksums, and the
  Homebrew formula rendered from `packaging/homebrew/sparknest.rb.in`.
  `scripts/test-formula.sh` builds, tests (a one-node import, offload,
  snapshot and export round trip), audits style, linkage and ABI through a
  throwaway tap: passes on raptor.
- Import adopts blobs the namespace already has (hard link, no transfer),
  so each Spark's existing cache joins without copies or extra space.
- `scripts/cluster.sh` + `scripts/cluster-main.env` run the real cluster
  beside the trial; `cluster.sh bootstrap` founds it once and refuses when
  Raft state exists. `docs/MIGRATION.md` is the user-driven playbook;
  `docs/INSTALL.md` and `docs/RELEASING.md` cover new users and releases.
- Blocked on the user: making the GitHub repo public and publishing the
  release; the root checklist; the switch at 200G for benchmarks.

## 2026-09-27 — Backups, web UI, groups and free-space plans

- M6 finished: versioned backups and restore into archive stores, periodic
  metadata snapshots, and `sparknestd export` for offline recovery
  (ADR-021).
- M7: every daemon serves the web UI and the JSON API (ADR-020); views for
  nodes, models, files, rules and jobs.
- Host groups (`nest group set sparks ostrich,dodo,...`, then `@sparks`
  anywhere a host list is taken) and free-space plans
  (`nest plan --free raptor=800GiB`, `nest plan apply ID`), ADR-022.
- Next: M8 hardening and soak, release packaging for GitHub and the
  `local-ai-tap` formula, migration playbook; the M4 root-level tuning pass
  and the 200G benchmark need the user.

## 2026-09-26 — M6: archive stores on real storage

- Archive stores hold replicas behind gateways, guarded by a marker file
  (ADR-019): offload, reads through gateways, recall, invalidation.
- Trial stores on raptor's `/mnt/scratch` (ntfs3, one gateway) and the NAS
  share (SMB, seven gateways) both healthy; a 35 GiB model offloaded to
  scratch, read from moa through raptor, and recalled to ostrich in 9 s.
- Automatic rules (`--auto`) and `nest cluster` membership commands landed
  (M5 leftovers).
- Not yet: retained versioned backups and metadata snapshots to an archive.
- Next: M7 web UI.

## 2026-09-26 — M5: placement, import and the CLI on the trial cluster

- Directory seal policies (HF rename-from-incomplete, on-finalize); rules;
  selectors and manifests (path trees following symlinks; `hf:org/name@rev`);
  target-pulled whole-file replication over RDMA; eviction with last-copy
  protection; hard-link import; management API on a Unix socket; `nest`
  CLI (ADR-017).
- On-disk format versioning after a trial upgrade crash (ADR-018).
- Real model (`benchmarks/M5-REAL-MODEL.md`): 35 GiB imported in ~1 s,
  replicated at 4.2 GB/s (93% of rdmasync), loaded at 9.6 GB/s cold and
  85 GB/s warm on a node with a copy, 5 GB/s cold from a node without one.
- Still open in M5: automatic reconcile on finalize, `nest cluster`
  membership commands.
- Next: M6 stores/backup/archive, M7 web UI, then the M4 root-level tuning
  pass once the system unit is installed.

## 2026-09-26 — M4 in progress: RDMA fabric live on the trial cluster

- `nest-fabric`: C shim over libibverbs, rail discovery, pull protocol with
  WRITE_WITH_IMM, bounded pools, per-device pollers (ADR-016). Loopback
  20.3 GB/s (raptor), 14.1 GB/s (ostrich).
- Remote reads use RDMA with sequential readahead (stable generations only)
  and fall back to TCP. Fast paths on the FUSE thread after finding that
  Spark deep idle states cost ~0.5 ms per FUSE request.
- Seal from any mount: `user.sparknest.sealed` xattr.
- Numbers in `benchmarks/M4-FIRST-MEASUREMENTS.md`: warm sealed remote
  reads 22 GB/s from page cache; raptor reads Spark-owned files at 4.5 GB/s;
  Spark single streams through the daemon are latency-bound (1.4–2 GB/s).
- Blocked on root for the rest of M4: system unit (passthrough +
  readahead), optional deep-idle experiment, 200G switch setting.
- Next: M5 (placement, replication engine, HF plugin, CLI) while the root
  steps are pending; then return to M4 tuning with the new levers.

## 2026-09-26 — M3: multi-node data plane, first trial on all seven hosts

- Reads route to local copy, owner, or live holder by exact generation;
  mutations route to the owner (this node if it holds or discards the
  content, else a reachable holder); owners fence every member or wait out
  its read lease; leases renew by leader read barriers (ADR-015).
- M3 tests: 7 cross-node scenarios including stale-read regression under
  revocation (disabling fencing makes it fail) and lease-bounded fencing
  with a partitioned holder.
- Trial cluster deployed to raptor + 6 Sparks (native amd64 and arm64
  builds; arm64 on ostrich via rustup), mounted at `~/sparknest-test/mnt`.
  Cross-node create/read/mkdir work; a 1 GiB file written on raptor reads
  byte-identical on ostrich and moa. Hard-killing three Sparks left the
  cluster writable; restarted nodes caught up.
- Remote read over the M3 TCP path: ~640 MB/s single stream (one 1 MiB
  request in flight, latency-bound). M4 adds read-ahead and RDMA.
- Next: M4, the RDMA fabric and bounded prefetcher, with benchmarks against
  rdmasync's measured ceilings.

## 2026-09-26 — M2: FUSE frontend on one node

- `nest-data::Vfs`: all filesystem semantics independent of FUSE;
  owner-on-first-mutation for write/truncate/O_TRUNC, finalize linger,
  fsync, local reads, cluster-wide fcntl/flock locks (ADR-014).
- `nest-fuse`: fuser 0.18 adapter; direct I/O for unsealed files,
  passthrough for sealed local files with page-cache fallback, effect-driven
  kernel cache invalidation on its own thread.
- Real-mount tests: POSIX basics, 64 MiB roundtrip, sparse files, flock,
  sealed immutability plus mmap, explicit timestamps across finalize, 8
  parallel random-offset writers (hf_xet pattern).
- Smoke run with the release daemon: git clone/commit/fsck/gc in the mount;
  a crate compiled with its target dir in the mount (13.4 s vs 5.4 s
  native, metadata-bound); restart reconciled 1026 objects cleanly.
- Baseline (raptor, warm, single stream): FUSE write 3.6 GB/s, FUSE direct
  read 3.9 GB/s (1 MiB) to 4.9 GB/s (4 MiB), native 19 GB/s.
- Passthrough negotiates on kernel 7.0 but backing registration needs
  `CAP_SYS_ADMIN`; verified fallback. Verifying passthrough itself waits on
  installing the system unit (root checklist in `docs/ENVIRONMENT.md`).
- Not done from the M2 list: a pjdfstest subset (most of it needs root);
  covered instead by the tests above.
- Next: M3, multi-node data plane over TCP (remote reads and writes routed
  by ownership, revocation acknowledgements, trial deployment on all nodes).

## 2026-09-26 — M1 complete: replicated metadata and local replica lifecycle

- `nest-meta`: schema, semantic commands, deterministic apply, effects,
  fsck; property test (3000 random sequences) for invariants and replica
  determinism.
- `nest-rpc`: authenticated multiplexed RPC with partition filter (ADR-012).
- `nest-raft`: openraft 0.9.25 over SQLite (ADR-002a): dedup, synchronous
  effect hook, VACUUM INTO snapshots, restore-API installs, forwarding with
  read-your-writes, barriers, leader lease refusal (ADR-013).
- `nest-store`: objects by (file, generation), staging, adoption.
- `nest-data`: effect-driven deletion (immediate, per-file ordered),
  ownership preparation, reconcile-first recovery, caught-up gate, sessions,
  cluster-wide orphans.
- `sparknestd`: node wiring and a daemon that runs; `nest-testkit`: real
  in-process clusters with stop/restart/wipe/partition.
- M1 acceptance (`crates/nest-testkit/tests/m1.rs`), 7 nodes: any three
  down keeps writing; a fourth refuses; restart and snapshot rejoin
  converge; stale replicas are deleted immediately and never served.
- Deferred from M0 to M4: vendored verbs bindings (not needed until the RDMA
  transport). Rust on ostrich via Homebrew hit a ghcr.io download reset;
  retrying.
- Next: M2, the FUSE frontend on one node (namespace ops, handles,
  direct-I/O for unsealed files, passthrough for sealed, locks).

## 2026-09-26 — Design accepted

- Environment surveyed on all seven nodes (`docs/ENVIRONMENT.md`).
- Official proposal written (`PROPOSAL.md`), ADR-001…009 recorded.
- Language: Rust throughout. Consensus: openraft with custom SQLite state
  machine. FUSE: fuser without libfuse. Fabric: verbs FFI ported from
  rdmapipe/rdmasync design.
- Blocking on user: one-time root checklist in `docs/ENVIRONMENT.md`
  (fuse.conf `user_allow_other`, mountpoints, linger).
- Next: M0 skeleton (workspace, build/deploy scripts, packaging samples,
  rustup on raptor + ostrich, vendored verbs bindings).
