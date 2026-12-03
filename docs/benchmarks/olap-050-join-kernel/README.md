# SF10 offline join-kernel comparison

| Workload | Data | Client path and contract | Budget | Metric |
| --- | --- | --- | --- | --- |
| Supplier INNER JOIN nation, COUNT(*) and SUM(supplier balance in cents), GROUP BY nation name | TPC-H SF10 supplier and nation exports, unfiltered | In-process Rust over preloaded rows. Preserve duplicate multiplicity, ignore NULL join keys, and return a checked count and nullable sum. | One WSL CPU, warm input, fresh index per call | Paired median elapsed wall time per call over 21 batches of eight iterations. No absolute target. |

## Performance review

The benchmark runs the same supplier-to-nation inner join and aggregates for
each algorithm by right-side nation name. Supplier rows provide the nation
key and signed balance in cents. Each invocation interns nation names to group
IDs and materializes an ordered map of names to count and sum. The dense and
hash indexes retain each matching build row's group ID, preserving multiplicity
when a key repeats with the same name or with different names. The nested loop
scans all build rows for each supplier key. An independent oracle enumerates
matching pairs in nation order and aggregates by name. All 25 SF10 groups
matched the oracle. Their totals were 100,000 pairs and 45,182,517,428 cents.

The dense kernel includes the key-range scan and uses at most 65,536 group-ID
vector headers (1.5 MiB on the measured host), plus storage for the build
rows. It caps the span at four times the build row count, with a minimum
allowance of 64 slots. Span arithmetic is widened before allocation. The SF10
build has keys 0 through 24 and uses 25 slots. The correctness cases cover
duplicate build keys with both equal and different names, one name across
multiple keys, signed and extreme keys, NULL keys and values, unmatched probes,
skew, sparse-range rejection, positive and negative per-group sum overflow,
and cancellation before narrowing to i64. The count narrowing guard is
checked directly with a preassembled accumulator.

## Results

Times are microseconds per invocation. Each sample averages eight invocations
with a fresh index for each invocation. The 21 timed batches per kernel cycle
through all six orders after a correctness pass warms the buffers. The summary
percentiles describe batch averages. At 21 samples the nearest-rank p99 is the
slowest sample, so it provides no precise tail estimate.

| Kernel | Median (µs) | p95 (µs) | p99 (µs) | Range (µs) | Paired median ratio to dense |
| --- | ---: | ---: | ---: | ---: | ---: |
| Bounded direct-address | 327.291 | 373.717 | 423.834 | 280.835–423.834 | 1.00× |
| Rust standard HashMap | 1,368.899 | 1,484.552 | 1,524.360 | 1,327.723–1,524.360 | 4.23× |
| Nested loop | 1,802.486 | 1,943.809 | 1,965.653 | 1,732.015–1,965.653 | 5.60× |

```mermaid
xychart-beta
    title "Median time for 100,000 suppliers joined to 25 nations in memory"
    x-axis ["Direct addressing", "Hash map", "Nested loops"]
    y-axis "Milliseconds" 0 --> 2
    bar [0.327, 1.369, 1.802]
```

Compute each ratio within a round before taking the median. Observed paired
ranges were 3.37–5.14× for hash and 4.29–6.98× for nested. All 63 batches
completed with the expected aggregate. [Raw samples](samples.csv)

## Reproduction

An initial scalar join experiment completed at 17:31:11 UTC. The grouped workload completed on December 3, 2026 at 17:33:11 UTC from checkout
`06e7f85ce46c717b0f303404ddd256d059aaa0ce` with the standalone source in this
directory. The environment was x86-64 WSL2 Linux
`6.18.58.1-microsoft-standard-WSL2`, AMD Ryzen 9 8945HS, rustc 1.94.1
(`e408947bf`), single process pinned to logical CPU 6.

From this directory inside WSL, with the original SF10 exports available:

```bash
set -e
data=/home/dev/nabedra-threevm-dec03/share/data
bin=$(mktemp /tmp/nabedra-join-kernel.XXXXXXXX)
trap 'rm -f -- "$bin"' EXIT
sha256sum "$data"/{supplier,nation}.jsonl
rustc --edition 2024 -O -C target-cpu=native -C overflow-checks=yes join_kernel.rs -o "$bin"
taskset -c 6 "$bin" "$data" > samples.csv
```

| JSONL export | SHA-256 |
| --- | --- |
| supplier.jsonl | `74f40558255128f98845de16827c5c70cd60d9232f12d138cca4d9290cd7fc7f` |
| nation.jsonl | `0041eca71f6b2a48ee27b92f3e52c75dcd2e1db4b547e3bc824cca383622d8a7` |

## Decision and limits

Bounded direct addressing saved about 1.04 ms versus the standard hash index
by the difference in medians. Use it as the candidate fast path for the compact
integer nation dimension and keep hash build/probe for wide integer ranges or
other supported key representations. The dense kernel allocates space
proportional to the key span. The hash index allocates space with the build
size and pays for hashing each probe. Nested loops avoid a join index but
scan the build for every probe, so their work grows with the product of the
input sizes. Apply the engine's existing memory budget when selecting the
dense path. This run covers one warm aggregate workload with a 25-row build.
General joins that emit payload rows need to retain the matching rows or
their ordinals. The run does not estimate those costs or compare specialized
hashers.

The measured interval includes name interning, index building, probing,
aggregation, and construction of the 25 result groups in memory. Fixture I/O
and parsing, planning, table scans, encoding, SDK transport and result decoding
are outside the interval. Use end-to-end SDK elapsed time through result
materialization to judge the 11.58 ms target implied by 100× the measured Spark join speed.
