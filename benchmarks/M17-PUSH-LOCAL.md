# M17 — Push to ranks on the source's own host (ADR-119, #1432)

2026-12-27 on raptor (64 CPUs), next to other work. One node in one
process with one or two ranks on it, no mount, no fabric, sparknestd's
allocator, niced. The ranks check each 1 MiB slot and release it at once;
they do not copy it. 3 files of 4 GiB in runs of 128 KiB. Before each load
the files' pages were dropped; the process's own disk reads equalled the
bytes pushed in every run, and nothing else read from the disk. Order old,
new, new, old; each figure is one load of 12.9 GB. Old is ecc3a1a.

| Disk | Ranks | Old, GB/s | New, GB/s | Load |
|---|---|---|---|---|
| D3 (PCIe 4, nest disk ls 7.1 GB/s) | 2 | 3.5, 4.7 | 7.0, 7.0 | 43 to 54 |
| D3 | 1 | 3.6, 4.9 | 7.0, 6.9 | 43 to 54 |
| main (PCIe 5, 12.5 GB/s) | 2 | 4.4, 4.3 | 7.5, 7.8 | 37 to 39 |
| main | 1 | 4.3, 4.7 | 9.7, 11.9 | 37 to 39 |

In the page cache after a load: old 12.5 to 12.9 GB, new 0. Processor time
per load: old 11 to 15 s, new 2 to 4 s.

From D3 the new code is at the disk's own rate. From the main disk with two
ranks it is not: the one task that packs for all ranks is the likely limit.

What this does not show: a load with an engine (its copies to the card, its
plan's shorter runs), ranks on other hosts, and a host under heavier load.
The old code's rate varied through the day, from D3 with two ranks 3.0 to
4.7 GB/s at loads of 30 to 74, and not in step with the load.

## Direct reads that were not direct

An O_DIRECT read of a 1 GiB file on D3 in 16 MiB blocks, 4 threads (btrfs,
Linux 7.0). Buffers with untouched pages: 4.5 GB/s, and the whole file in
the page cache afterwards. The same with every page written once before:
5.9 GB/s, nothing in the cache.
