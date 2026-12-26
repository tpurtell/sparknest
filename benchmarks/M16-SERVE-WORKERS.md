# M16 — Large served reads on the kernel's workers (ADR-107, #1367)

2026-12-26, `crates/nest-fabric/examples/serve_bench.rs` on raptor: one
serving fabric and one to three readers in one process, over RDMA loopback
on the NIC. Held to 8 cores (cgroup cpuset) and niced, next to other work
(load 30 to 50 on 64 CPUs). Files on the NVMe disk; cold means their pages
were dropped first. Old is 0.10.3 (be9cc90). Old and new alternated; medians
of 5 or 6 rounds. Not measured between hosts yet.

| Reads | Old | New |
|---|---|---|
| Cold 1 MiB, 1 reader, 32 in flight | 4.3 GB/s | 9.2 GB/s |
| Cold 1 MiB, 2 readers, 32 each | 4.8 GB/s | 9.3 GB/s |
| Cold 1 MiB, 3 readers, 32 each | 4.7 GB/s | 9.3 GB/s |
| Cached 1 MiB, 1 reader, 32 in flight | 7.4 GB/s | 21.4 GB/s |
| Cold 4 KiB while two readers load, median | 12.0 ms | 1.0 ms |
| Cached 1 MiB, one at a time, median | 156 us | 153 us |
| Cached 64 KiB, one at a time, median | 18 us | 17 us |
| Cached 4 KiB, one at a time, median | 7 us | 7 us |

The completion thread was 100% busy before (measured with the new code and
the workers off) and is 4 to 7% busy now.

The bench takes the size and the number of workers as arguments. Run it in
a container with a cpuset: the workers ignore `taskset`.
