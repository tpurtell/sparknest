# M18 — What limits one push source (ADR-122, #1526)

2026-12-28. Real loads of 152 GB from seven sources (0.11.1) gave 3.1 to
4.5 GB/s per source, on disks that read 5.5 to 12.8 GB/s. The runs below
are a private cluster in one process (own folder and sockets, sparknestd's
allocator), with ranks that check each 1 MiB slot and release it at once.
The times are those of the source's one task, taken with a measuring
patch that timed the copy itself and the lock apart. A load's record now
carries coarser ones (`source_times`): its `pack_us` is copying, lock and
any time without a processor together. GB = 10^9 bytes.

What the record's timers cost was not compared on its own. They are a
clock read and an uncontended lock per wait and per 16 MiB read; the
disk-bound run gave 7.0 to 7.1 GB/s before them (M17), with the heavier
measuring patch, and with them (7.06).

## One source alone: its disk, or its grants

| Host, disk | Path | GB/s | Task: reads / copying / credits |
|---|---|---|---|
| raptor D3 (7.1 GB/s), 12.9 GB cold, twice | rank on the same node | 7.11, 7.10 | 45-50 / 46-51 / 0 % |
| raptor D3, files in the page cache | same | 7.11 | 48 / 48 / 0 % (all read from the disk again) |
| raptor D3 | RDMA through its own NIC | 7.05 | 57 / 41 / 0 % |
| moa (12.3 GB/s), 16.1 GB of a real package | RDMA through its own NIC | 11.6 to 11.8 | 2 / 54-57 / 35-39 % |
| kiwi (5.8 GB/s), the same | same | 5.7, 6.6 | 52-59 / 26-31 / 12-14 % |

raptor at a load of 28, the Sparks idle. One task copies 15.5 GB/s on
raptor and 21 to 22 GB/s on a Spark, so alone it is not the limit below a
disk of that speed.

On the Sparks the private cluster's `push-incast-mib` was then lowered, so
that the one source held fewer grants of its rank (the budget plus its
floor of one):

| Grants held | moa, GB/s | kiwi, GB/s | Task waiting for credits |
|---|---|---|---|
| 9 (8 MiB, the default) | 11.6, 11.8 | 5.7, 6.6 | 35-39 %, 12-14 % |
| 5 (4 MiB) | 11.6 | 6.7 | 36 %, 21 % |
| 3 (2 MiB) | 8.0 | 6.7 | 57 %, 48 % |
| 2 (1 MiB), twice | 6.06, 6.09 | 5.94, 6.12 | 68 %, 69-70 % |

With two grants a write took 0.14 ms and a grant's whole round 0.34 ms:
0.2 ms of it is the way back (the landing, the rank host's grant, the
`Credit` message, the source's task waking). In a load from seven sources
each holds about two grants of a rank's host (8 MiB over seven, and its
floor), and across hosts the round is longer than through one NIC. This
is the likely limit of the real loads' Spark sources; it is not measured
there. `source_times` of the next real load says.

## raptor's source while other memory traffic runs

The D3 run again (rank on the same node), while a second private cluster
beside it moved 12 to 16 GB/s between seven sources in memory and two
ranks. Loads of 29 to 37.

| | GB/s | Task: reads / copying / lock |
|---|---|---|
| alone | 7.11, 7.10 | 45-50 / 46-51 / 1 % |
| beside the traffic, four loads | 3.31, 2.78, 3.23, 3.55 | 4 / 63-78 / 14-23 % |

The copy into the slot fell from 15.5 to 4.3-4.7 GB/s, and its processor
time rose with it (0.064 to 0.21-0.23 s per GB): the memory is slower, not
a CPU missing. The second copy of a slot for a rank on its own host, into
the ring under the push state's lock, took 2.1 to 2.4 s instead of 0.5 s
per 12.9 GB, and the task waited for that lock. Processor time of all
threads: 0.18 to 0.20 s per GB alone, 0.51 to 0.55 beside the traffic.
The traffic is made up; a real load's (the NIC, the engine's copies to the
cards) was not measured.

## Tried and not taken: copying on several tasks

Branch `work/claude/nest-1526-copy-tasks` (bcb0cbf): the task walks the
plan and up to four tasks copy each batch of eight slots. Same runs,
before and after in turn:

| Run | Before, GB/s | After, GB/s | Processor time, s per GB |
|---|---|---|---|
| D3, rank on the same node, beside the traffic | 3.26, 3.33, 3.34, 3.67 | 3.13, 3.40, 3.83, 3.55, 3.59, 3.57 | 0.39-0.50 / 0.49-0.62 |
| D3, RDMA, beside the traffic | 5.48, 4.90, 5.18 | 5.40, 4.74, 5.29 | 0.66-0.78 / 0.75-0.86 |
| memory, RDMA, alone | 12.4 to 14.2 | 11.6 to 13.9 | 0.44-0.50 / 0.62-0.68 |

No gain, and 10 to 45 % more processor time: where the copy is the limit
it waits for memory, and more tasks wait for the same memory. What would
help there is a copy less: packing a same-host rank's slot straight into
its ring.

## The thread sampler misleads

A sampler of the daemon's threads (busiest thread per 25 ms) called the
RDMA run on raptor "one thread always full" although the disk was the
limit: the fabric's completion threads (`nf-poll-<device>`) spin while a
load runs. It called the run beside the traffic "no thread full" although
the task was busy or waiting for a lock 96 % of the time: the task changes
threads, and waiting for a lock is not processor time.
