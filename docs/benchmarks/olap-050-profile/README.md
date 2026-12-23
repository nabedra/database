# OLAP request and bulk write profiles

The read profile reproduced the Nabedra 0.4.0 three-VM supplier benchmark after
restarting the same three guests with the same released server, two remote
workers, and the persisted benchmark store. Each guest had two vCPUs and 4 GiB
RAM. The release executable's SHA-256 was
`0922b88ffcb8cb12f2876f4b005327b46731309676be937dc060d95af55b20d3`.
Spark services were stopped during the profile. The coordinator cold-started a
fresh queue run while retaining the committed 100,000-row supplier tables.

## Synchronous reads

The Python 0.4.0 SDK used `/v1/operations`. The client and coordinator ran on
the same guest. Each sweep reused the original three populated tables, five
repetitions per operation, the original point-key seed, and the exact Python
oracles. Each read included the public SDK call and result materialization.
There was one outstanding request at a time.

| Read | Untraced median and range (ms) | Traced median and range (ms) | Median gap before final lookup (ms) |
| --- | ---: | ---: | ---: |
| Point | 554.56 (542.91–619.50) | 555.40 (547.36–581.60) | 208.26 |
| Filter and projection | 1,059.11 (1,018.67–1,127.45) | 1,075.35 (1,044.73–1,120.34) | 408.03 |
| Count | 1,034.79 (634.49–1,126.50) | 1,064.58 (653.49–1,113.47) | 408.55 |
| Grouped aggregation | 1,051.74 (1,021.12–1,111.34) | 1,058.47 (1,036.85–1,168.25) | 408.20 |

All 120 results matched their oracles. The packet probe retained timestamps,
directions and sizes only. It classified repeated worker exchanges by TCP
payload sizes and delimited requests with UDP markers. The gap measures the
last large reply packet of the penultimate classified lookup through the first
payload packet of the final classified lookup. It includes the coordinator's
poll timer and the work to initiate the next worker lookup. The final marker
was missing on one projection, so the gap analysis uses 59 requests. One point
trace had a classified final lookup about 230 ms before the SDK response, which
limits confidence in the packet signature on individual requests.

The released coordinator observes receipts using 25, 50, 100, 200 and 400 ms
waits. Fourteen of 15 points showed four or five lookup-shaped exchanges.
Forty-four of the 59 complete traces showed six exchanges, including every
grouped query. The final 200 or 400 ms wait can delay surfacing an already
completed request. The traffic timestamps do not expose when the worker
settled, so the gap cannot be treated as removable latency. Cumulative
observation waits overlap worker execution. Each lookup reloads authority and
requires three object GETs, so increasing poll frequency also increases store
traffic while requests are pending. [Supervised observation design](../../../plans/supervised-olap-observation.md)

[Untraced samples](read-timings.jsonl) · [Traced samples](traced-read-timings.jsonl) · [Anonymized relative traffic timings](receipt-timing.jsonl)

## Python bulk write preparation

Four alternating comparisons replayed the same 99,000 supplier rows in twenty
batches of up to 5,000 on one pinned WSL logical CPU using Python 3.14.4. The
timed interval began at public `Table.insert_many` and ended when its HTTP
request reached an in-memory opener. The opener provided a valid acknowledgement
and each batch's outgoing row list was compared to the input. All eight replays
produced the same serialized body digest after excluding request IDs.

| SDK | Median total preparation (ms) | Range across four sweeps (ms) |
| --- | ---: | ---: |
| Released Python 0.4.0 | 733.63 | 717.24–786.62 |
| Checked-schema reuse and batch encoder reuse | 411.30 | 405.60–427.17 |

The median improvement is 322.32 ms, or 43.9% of preparation. Preparation is
only one part of the original 77.49 s median load. This benchmark measures
validation and HTTP request creation using a synthetic acknowledgement.

[Raw preparation samples](write-preparation.jsonl)

## Public SDK bulk loads

The client used the same original Nabedra 0.4.0 supervisor and remote workers
for both SDK variants. The candidate uses the released wheel with its table
and validation modules replaced by the two changed source files. Each arm
created a fresh table, sent 99,000 suppliers in twenty sequential HTTPS
batches, then appended 1,000 suppliers in one batch. The durations sum the
public `insert_many` calls through acknowledgement. Table creation, row
slicing, count verification and final-key verification were outside timing.

The SDK order was base–candidate, candidate–base, and base–candidate. A
missing candidate metadata file stopped the first candidate before it sent
any writes. The restarted candidate completed that first pair after a pause.
The next two pairs ran consecutively without that setup interruption.

| Pair | Base initial (s) | Candidate initial (s) | Candidate minus base (s) | Base append (s) | Candidate append (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 78.921 | 72.531 | −6.390 | 1.210 | 1.201 |
| 2 | 75.383 | 76.177 | +0.794 | 1.210 | 1.211 |
| 3 | 73.732 | 73.221 | −0.512 | 1.238 | 1.206 |

All six loads and six appends acknowledged the expected rows and passed their
visible-count and final-key checks. The two uninterrupted pairs moved in
opposite directions. This run does not establish an end-to-end bulk-load
speedup attributable to the SDK change.

[Raw paired write samples](paired-writes.jsonl)

## Count from the pinned index

The public Python SDK counted the same 100,000 committed suppliers on the
three persisted tables. Each sweep mixed five counts per table with seeded
point reads, filter/projection and grouped counts and sums. Every returned
value matched the original oracle. The client, TLS, store and two workers
used the original three guests. Spark services were stopped. Timings include
the synchronous SDK request and materialization.

The parent and candidate used hosted Rust 1.94.1 release builds. Each arm
started a fresh supervisor with the same persisted store and waited for two
registered workers. Startup and readiness probes were outside the timer.
The order was candidate, parent, parent, candidate. Before those four arms,
the published 0.4.0 executable completed a separate control sweep. The
five sweeps yielded 300 verified reads.

| Median client latency (ms) | Count all | Point | Filter and project | Grouped count and sum |
| --- | ---: | ---: | ---: | ---: |
| Released 0.4.0 replay (15 per operation) | 1,057.34 | 567.92 | 1,063.95 | 1,063.46 |
| Immediate parent (30 per operation) | 518.14 | 271.42 | 512.21 | 517.58 |
| Candidate (30 per operation) | 160.48 | 273.38 | 525.73 | 517.90 |

Count was **3.23× faster than its immediate parent**. The two candidate
count medians were 160.56 and 160.40 ms. The two parent medians were
520.24 and 512.39 ms. Point, filter and grouped controls showed no
speedup from this change. The parent contains intervening commits since
the published 0.4.0 build. Its lower latency on all four operations is
already present before this patch.

The earlier Spark count median was 658 ms, or about **4.1×** the candidate
median. Spark was measured in the original paired experiment with both
systems resident. A 100× result on that workload would require 6.58 ms.
[Original Spark and Nabedra trials](https://github.com/nabedra/database/pull/220)

The [parent build](https://github.com/nabedra/database/actions/runs/47169115662)
was pinned to `b3439ecae1dbf563b4e88c85e7edc8db7ae67cc9`. The
[candidate build](https://github.com/nabedra/database/actions/runs/47168882596)
was pinned to `2aba8785091049559d3aed592cc794111e68d280`. Both report
the development tree's existing 0.4.0 version banner. Source identities
and executable checksums were verified before each arm.

The [read sweep](read_sweep.py) imports the original paired runner and
uses its fixture paths and existing table names. It checks all four
operations after their individual timed calls. Raw sweeps are available
for the [released control](count-release-replay.jsonl), [first candidate](count-candidate-first.jsonl),
[first parent](count-parent-first.jsonl), [second parent](count-parent-second.jsonl)
and [second candidate](count-candidate-second.jsonl).

## Paired candidate and PySpark on the same guests

The original [three-VM runner](https://github.com/nabedra/database/pull/220)
reran the supplier workload with both services resident. Three fresh tables
per engine used the same 99,000-row load, 1,000-row append and five reads
per operation and table. The runner alternated engine order by trial.
The hostnames from the four-task Spark barrier showed two tasks on each
worker. The candidate used server `2aba8785` and the candidate Python
write path. PySpark used version 4.1.3. All 147 observations passed the
same result checks as the original run.

| Median client time | Nabedra candidate | PySpark | Faster engine and factor |
| --- | ---: | ---: | --- |
| Load 99,000 suppliers | 12.43 s | 2.36 s | Spark 5.27× |
| Append 1,000 suppliers | 343 ms | 1,705 ms | Nabedra 4.97× |
| Point lookup | 275 ms | 651 ms | Nabedra 2.37× |
| Filter and project | 521 ms | 671 ms | Nabedra 1.29× |
| Count all suppliers | 168 ms | 649 ms | Nabedra 3.87× |
| Group by nation, count and sum | 519 ms | 770 ms | Nabedra 1.48× |
| Native supplier–nation join and grouping | Unavailable on tested build | 1,127 ms | Open |

These are paired client measurements for this workload. The controlled
parent comparison above isolates the effect of the count patch. The
separate paired SDK-write measurements found no attributable end-to-end
improvement from Python preparation alone. A preliminary Spark startup
attempt exited before recording any observation while the second worker
was registering. The complete run began after both workers were ready.
[All paired samples and topology](candidate-spark-paired.json)

The supplemental SDK-assisted join on the same three candidate tables
returned the expected 25 groups on all 15 executions. Its median was
796 ms. Each timed request included server aggregation, a fresh dimension
read and the join by nation name in Python. Spark's native join median
was 1,127 ms. [SDK-assisted samples](candidate-sdk-assisted-join.json)

## Public native supplier–nation join

The supervisor and both workers ran the release-profile OLAP binary from
`66e44b6c` with `olap-join-preview` enabled. The client ran the branch SDK
from `00f29600`. It called `suppliers.inner_join(nations, ...).collect()`
on the three existing 100,000-row supplier tables and their shared 25-row
dimension. Each of the 15 calls returned all 25 expected counts and sums.
The timer includes the public HTTPS round trip, Python materialization and
normalization. Inputs remained resident in the same store between builds.
The driver below now writes this join as `suppliers.join(nations, on="nation")`.

The native join took **2,987 ms** at the median. PySpark's earlier median on
the same fixture and guests was **1,127 ms**, making Spark **2.65× faster**.
The runs took place at different times on a shared host. The released HTTP
store adapter rejected the new join-intent cleanup path on the first attempt.
That failure produced no timed sample. Switching the benchmark store to the
adapter from the tested commit preserved the SQLite data and allowed every
call to complete. Using the release adapter with this preview is unsupported.
[Native timings](native-supplier-66e44b6cfa9e.json) · [Native driver](native_supplier.py) · [Shared fixture, oracle and Spark driver](https://github.com/nabedra/database/blob/059781e3761ead604469ed62561220468435c2e7/docs/benchmarks/three-vm-olap/benchmark_three_vm.py)

### Bounded join scans

The in-process join was sending small scan slices through the scheduler and
revalidating protected input and authority on each slice. The optimized
build uses up to 8,192 rows per local decoder job and up to 8,192 matched
pairs per compute slice. The byte reservations, checks before protected
object reads, final authorization and complete-result checks still apply.

Each arm cold-started the supervisor and workers, waited for a public table
lookup, and collected all 25 grouped counts and sums 15 times. We ran the
baseline first, the candidate twice, then the baseline again. Each arm used
the same three persisted tables and SDK revision as the first native run.

| Server | First 15-call median | Second 15-call median | Median of all 30 |
| --- | ---: | ---: | ---: |
| Supervised baseline, `d73d4867` | 2,712 ms | 2,714 ms | 2,713 ms |
| Larger bounded slices, `edc4f0c8` | 751 ms | 806 ms | 785 ms |

![Join durations on a log scale. Nabedra baseline median 2.713 s, optimized median 0.785 s, Spark median 1.325 s.](native-join-timings.svg)

Across 30 calls per build the median fell by 71% (a 3.45× speedup). The cross-order
builds also differ in scratch recovery and diagnostics. In a separate join-only
Spark 4.1.3 rerun on its existing Parquet tables, all 15 results matched the
same oracle. Its median was 1,325 ms, or 1.69× the optimized native time. The
earlier mixed-workload Spark median was 1,127 ms, or 1.44× the native time.
Both comparisons include request execution and client materialization. None
measures a distributed shuffle in Nabedra. The native join ran on one admitted
owner in the two-worker deployment. [Baseline first](native-supplier-d73d486793b9-first.json) · [Baseline second](native-supplier-d73d486793b9-second.json) · [Candidate first](native-supplier-edc4f0c87910-first.json) · [Candidate second](native-supplier-edc4f0c87910-second.json) · [Spark samples](spark-supplier-join-only.json) · [Spark driver](spark_supplier.py)

The integrated preview `da625b12`, which also checks HTTP store compatibility
before taking pins, returned all 25 expected groups on each of 15 more calls.
Its median was 792 ms. [Integrated preview samples](native-supplier-da625b12d685-first.json)

## Concurrent supplier writes

On the candidate server and SDK, each arm created a fresh table and wrote
the initial 99,000 suppliers in the same twenty batches of up to 5,000.
One, two or four independent SDK connections submitted disjoint batches.
The timer included all writes through acknowledgement. Outside the timer
the client checked the visible count, all 25 grouped counts and sums, and
the final key of every batch. All 120 batches acknowledged all their rows,
and all six tables passed these checks.

| Concurrent clients | First arm | Reversed-order arm |
| ---: | ---: | ---: |
| 1 | 12.17 s | 14.19 s |
| 2 | 11.12 s | 11.87 s |
| 4 | 9.18 s | 10.71 s |

Four clients took about 75% of the single-client time in both sweeps.
Spark's paired 2.36 s initial load remains faster. This exploratory
measurement used explicit independent writes to the same table. Each
batch had its own commit. The whole load had no atomic commit. The
laptop was shared with other development work. [Script](parallel_load.py)
and [raw samples](parallel-loads.jsonl).

On the integrated `da625b12` preview, ten acknowledged batches of up to
10,000 rows loaded the same 99,000 suppliers in 11.60 and 11.63 s with one
client. Four clients took 7.25 and 7.99 s. Both reversed-order sweeps verified
the row count, grouped sums and last key of each batch. This changes batch
size and concurrency relative to the paired benchmark. Spark's original
2.36 s initial load remains faster. [Raw samples](native-bulk-10000-da625b12.jsonl)
