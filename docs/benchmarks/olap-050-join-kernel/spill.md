# Bounded disk-backed join experiment

A standalone Rust executable sorted projected fixed-width rows into local
files and joined the two sorted streams. Each workload used a 1 MiB budget
for core row and I/O buffers. The process also ran under a hard 16 MiB Linux
address-space limit. The benchmark ran on one pinned logical CPU of the
Ryzen 9 8945HS WSL2 host, without using the benchmark guests. The build used
Rust 1.94.1 with `rustc -O`.

| Workload | Physical inputs | Verified output | Median wall time (range) | Peak RSS range | Peak live spill |
| --- | ---: | --- | ---: | ---: | ---: |
| One grouped aggregate | 1,050,001 left, 1,100,003 right | 2,100,002 matches and one group totaling 5,929,314 cents | 0.291 s (0.287–0.308) | 3,272–3,348 KiB | 78,000,168 B |
| Skewed raw export | 3 left, 1,000,003 right | 2,000,004 pairs in 7,783 pages | 0.158 s (0.156–0.167) | 3,184–3,200 KiB | 48,000,216 B |

Each row occupies 24 bytes on disk. The smaller input in the grouped workload
alone occupies 25,200,024 bytes. The single matching right-hand key in the
skewed workload spans 24,000,048 bytes. Each is larger than both the core
buffer budget and the hard process address-space limit.

The sorter limits a run to 32,768 rows and merges at most eight runs at once.
The sort chunk can coexist with one merge, which holds one 8 KiB buffer and
one frontier row per input plus one 8 KiB output buffer. This core workspace
stays below 1 MiB. The run path metadata grows logarithmically with the number
of initial runs. Peak RSS includes the process runtime, stack, row buffers and
allocator overhead. The merge writes its output before removing its inputs.
Peak live spill is the sum of logical file lengths, including both sides of
a merge while its output and inputs coexist. Total bytes written were
154,766,088 B for the grouped workload and 72,000,288 B for the skewed workload.

The grouped fixture pairs each left row with two physical right rows. For its
single constant group, multiplying the left key's exact signed sum and
nonnull count by the right key's multiplicity eliminates pair materialization.
An independent direct calculation over the original ID domain verified the
pair count and sum. The skewed fixture has two left rows and 1,000,002 right
rows for one key, with an unmatched row on each side. The executor walks
both physical coordinates, keeps only a 257-row page and replay buffer, and
seeks into the spilled right-hand span as the cursor advances. It checked the
left and right IDs of every emitted pair against its expected ordinal.
There were 7,782 continuations inside the hot key. Selected repeated page
demands returned identical rows and the same next coordinates. A separate
closed-form calculation confirmed the digest `19833936335709502499`.

The three repetitions include generation, sorting, merging, and in-process
validation. The OS page cache was warm and uncontrolled. Files are flushed
to the OS with buffered I/O, so wall time measures a local filesystem
example and carries no durable-flush or cloud-storage throughput claim. The
experiment uses int64 keys, one constant group or one matching skew key, and
an in-process coordinate cursor. Nabedra's public API, Parquet decoding,
network transfer, persisted checkpoints, quotas, snapshot pins, and failover
remain separate engine qualification work.

From WSL, compile and run each mode in an empty scratch directory.

```sh
rustc --edition 2024 -O spill_join.rs -o spill_join
for mode in grouped skew; do
  scratch=$(mktemp -d)
  (ulimit -v 16384; /usr/bin/time -f 'peak_rss_kib=%M wall_seconds=%e' ./spill_join "$mode" "$scratch")
  rmdir "$scratch"
done
```

[Executable source](spill_join.rs) · [Raw observations](spill_samples.jsonl)
