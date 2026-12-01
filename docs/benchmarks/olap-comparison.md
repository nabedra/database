# OLAP dashboard benchmark

## Errors on main

Nabedra ran on `01ad18826a23777b3e7fbb3180b0a3f06c858c65` with its matching Python ORM. The 10k and 50k windows recorded 3,060 OverloadedError, 3 TransportError. The table covers the Group A windows at every tested budget and separates setup, ingestion and query outcomes. `OverloadedError` maps to HTTP 429 on this server revision.

| Rows | Task budget | Clients | Started | Correct in window | Failed attempts | Late correct | Error class and count |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 512 MiB | 1 | 949 | 948 | 0 | 1 | — |
| 10,000 | 512 MiB | 8 | 6561 | 5599 | 954 | 8 | 954 OverloadedError: request replica capacity exhausted |
| 10,000 | 512 MiB | 32 | 7575 | 5655 | 1888 | 32 | 1,888 OverloadedError: request replica capacity exhausted |
| 50,000 | 512 MiB | 1 | 393 | 392 | 0 | 1 | — |
| 50,000 | 512 MiB | 8 | 1104 | 1095 | 1 | 8 | 1 OverloadedError: request replica capacity exhausted |
| 50,000 | 512 MiB | 32 | 1385 | 1133 | 220 | 32 | 217 OverloadedError: request replica capacity exhausted, 3 TransportError: Response lost during HTTP I/O |
| 100,000 | 512 MiB | — | — | — | — | — | RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded |
| 100,000 | 1 GiB | 1 | 160 | 159 | 0 | 1 | — |
| 100,000 | 1 GiB | 8 | 226 | 207 | 13 | 6 | 13 OverloadedError: worker memory is temporarily unavailable |
| 100,000 | 1 GiB | 32 | 420 | 341 | 48 | 31 | 36 OverloadedError: request replica capacity exhausted, 12 OverloadedError: worker memory is temporarily unavailable |

The measured Nabedra windows recorded zero expired or unavailable receipts.

The stock 100,000-row run stopped during ingest with `RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded`. A separate standalone 1 GiB run keeps the stock failure visible. The `rel-fix-100k` work was in progress during this measurement.

At 10,000 rows and 32 clients in the aggregate-inclusive run, all 2,039 grouped aggregate attempts and all 2,033 projection attempts returned replica-capacity HTTP 429s. The other three query types accounted for all 6,097 correct in-window completions.

This benchmark measures end-to-end dashboard query latency and concurrent query throughput on one machine. It compares Nabedra OLAP with PySpark, DuckDB, ClickHouse and Polars across local storage and a local S3-compatible object store.

## Performance review

The comparison uses a seeded events fact table with a unique event key, epoch-second timestamp, customer ID, country, device, status, amount, quantity and additional strings. At 10,000, 50,000 and 100,000 rows, every engine receives the same logical data. The 1 million and 10 million row tiers are for the alternatives. This first-pass report includes 1 million rows. The 10 million-row tier is marked not run because it was stopped to prioritize the integrated Nabedra build. Nabedra supports up to 100,000 rows and 64 MiB per table and 10,000 rows per collect. The scale tables show “not supported at this size” for Nabedra. The harness runs a separate 100,000-row Nabedra profile with a 1 GiB worker task budget when stock ingestion fails.

The generator uses seed `20261130` and sequential IDs. It writes Snappy-compressed Parquet in files of up to 250,000 rows with row groups of up to 25,000 rows. The dataset manifest records the size and SHA-256 of each file. All fixture columns are non-nullable. The alternatives that scan Parquet read identical bytes for a given size. Native tables ingest the same rows.

| Path | Client and execution | Data source and preparation |
| --- | --- | --- |
| Nabedra OLAP | Python ORM over HTTP to standalone `nabedra-db serve` | Native table written directly to the shared S3 bucket |
| PySpark local and S3 | Python client and one local JVM using `local[*]` | Local Parquet and the same files through Hadoop S3A |
| DuckDB local and S3 | Embedded Python library | Local Parquet and the same files through the `httpfs` extension |
| ClickHouse MergeTree | Python client over HTTP to the Docker server | Parquet imported into a native MergeTree table sorted by event ID |
| ClickHouse S3 | Python client over HTTP to the Docker server | `s3()` table function reading the shared Parquet files |
| Polars local | Embedded Python library | Lazy scan of the local Parquet files |

### Workload and timing

| Group | Query | Materialized result |
| --- | --- | --- |
| A | Point lookup | Full row for one unique event key drawn deterministically from the dataset |
| A | Filter and count | Number of paid events from the US |
| A | Filter and top N | ID, amount, country and device for 20 US events in descending ID order |
| A | Filter and projection | ID, customer ID, device and amount for exactly 1,000 events with projection bucket zero |
| B | Grouped aggregates | For paid events grouped by country and device, row count, sum and average of amount, and minimum and maximum of quantity |

The point lookup draws from 1,024 keys selected without replacement from the whole dataset. In the Group A concurrency mix, the fixed cycling scheme can visit up to 256 of these keys for one client and up to 512 across eight or 32 clients. Projection uses an ID modulus that preserves 1,000 returned rows at every size. Its selectivity falls as the source grows. The run report records the number of rows matched by each dataset's count and projection predicates. The sequential sweep runs both groups on the alternatives and on the integrated Nabedra build.

Timing covers client work through Python result materialization. A common oracle computes expected results from the fixture, using integer cents to derive grouped sums and means. It verifies each returned result outside its latency timer. The run report records the first execution, median and p95 of 12 warm executions per query, and the individual timings. Group A runs in the same seeded query order on every path. Group B runs after Group A, when the process and filesystem may already be warm. Spark starts its JVM and registers an uncached Parquet view with the fixture schema before the timed queries. Spark source registration time appears separately in the run report. The comparison checks sealed-snapshot query correctness and measures latency and goodput without a universal performance target. [Nabedra OLAP guarantees](../testing/guarantees/olap.md)

In the concurrency test, 1, 8 or 32 clients cycle through the four Group A queries for 60 seconds. Group A is the default at every engine and size. A separate run with `--mix a+b` includes the aggregate query when available. Each client submits its next query after the previous one finishes. A client is a Python thread. The runner initializes client sessions one at a time before opening the concurrency window. The reported load test starts with clients ready to issue dashboard queries. DuckDB gives each client its own cursor inside one Python process. Polars collects each client plan using the process's shared thread pool. Each PySpark client uses a separate SQL session in one local Spark application with its FIFO scheduler. For Nabedra and ClickHouse, threads send requests to the local server. The report gives correct completions within the measurement window per second and p50, p95 and p99 latency, with attempt, error and drain counts. Queries in flight at the end of the window drain after it. Raw concurrency latencies are stored in `latencies.jsonl.gz`.

The run records source materialization and native-table ingestion separately. With direct Parquet scans, preparing or uploading the shared files makes the data available for querying. Native tables have additional loading and visibility work. Use these times with their stated boundaries. Before timing native ingestion, the harness checks that the Nabedra ORM can read the empty catalog. The full matrix gates shared Parquet preparation and native table ingestion on the same one-minute load threshold as query measurements.

### Reproduce

Use x86-64 Linux or WSL2 with Docker host networking, OpenJDK 17, Python 3.14 with `venv`, and the repository's pinned Rust toolchain and `cargo-slot` available. Check out the release commit in a separate directory and run from the benchmark checkout.

```sh
python3 scripts/benchmark_olap_compare.py \
  --nabedra-source /path/to/nabedra-release-checkout \
  --work-dir /path/to/local/scratch \
  --sizes 10000 50000 100000 1000000
```

This runs the four-tier comparison from fixture generation through JSON, Markdown and PNG output. It includes up to 93 minutes of configured concurrency windows before the build, fixtures, ingestion, load-gate waits, sequential queries and in-flight drains. Omit `--sizes` to include the 10 million-row alternatives tier, which adds 21 minutes of windows. The actual elapsed time depends on how long the machine takes to reach the load threshold.

To refresh only the launch candidate's Nabedra measurements with its own Python ORM, run this single command from the benchmark checkout.

```sh
python3 scripts/benchmark_olap_compare.py \
  --nabedra-source /path/to/nabedra-release-checkout \
  --work-dir /path/to/local/scratch \
  --engines nabedra nabedra-1gib \
  --sizes 10000 50000 100000
```

The Nabedra-only run has up to nine minutes of configured concurrency windows. When both Nabedra profiles are selected, the 1 GiB profile runs only if stock ingestion fails at 100,000 rows. The 512 MiB and 1 GiB task budgets both use a 64 MiB partition target and an 8 GiB worker accounting budget. The worker count follows the common CPU budget. The runner sets up its Python virtual environment and pinned dependencies and builds a release binary with default Cargo features. It records source revisions, artifact digests, software versions, fixture checksums and machine details.

To reuse a release binary or ORM checkout, add `--nabedra-binary /path/to/nabedra-db` and `--orm-path /path/to/orm/python`. Keep `--nabedra-source` pointed to the binary's source checkout. The binary must include standalone custom S3 endpoint support from `c2dd9d7a` or its integrated equivalent. For comparable loopback client timings, run without an HTTP proxy. The ORM can change its HTTP transport when a proxy is configured. Reports default to `docs/benchmarks/results/<Madrid-date>-<12-digit-sha>/`. Pass `--output` to set a fresh directory for a repeat. A completed matrix with failed cells writes evidence and returns a nonzero exit status.

To regenerate PNGs, run this in the benchmark virtual environment. Pass `--also path/to/other/results.json` once per additional result set to plot separate sessions together. The chart script checks shared fixture hashes and workload settings and rejects overlapping engine and size pairs.

```sh
python scripts/plot_olap_compare.py path/to/results.json
```

## Caveats

- A single shared WSL2 machine hosts the benchmark clients, engines and object store. Each measured path uses the same affinity mask of eight logical CPUs by default. Only one variant is timed at a time. Spark and ClickHouse remain running between their trials. The runner checks that the system's one-minute load average is below six before sessions, and records load at both ends and samples it every five seconds. The full tables flag concurrency trials whose sampled peak reaches the threshold. Memory, disk and host load remain shared, and load can change during a session.
- The store is a single-node RustFS 1.0.7 container. Results reflect loopback networking and one local filesystem with warm OS caches. AWS S3 request latency, regional bandwidth, TLS costs and charges are outside the experiment.
- Nabedra uses its standalone S3 client with `AWS_ENDPOINT_URL_S3` and `NABEDRA_S3_FORCE_PATH_STYLE=true`. The supervised multi-node preview is outside this comparison.
- First execution follows setup on an already running engine. It may include first-use costs such as planning, file metadata and JVM JIT compilation. The setup and preceding queries can warm the page cache and engine caches. The runner leaves engine and OS caches intact.
- Embedded DuckDB and Polars calls include Python materialization. ClickHouse and Nabedra also pay for their HTTP transports and response formats. Spark local mode includes JVM work and the Python/JVM boundary. These deployment differences are part of the measurements.
- MergeTree and Nabedra use native layouts with different indexes, metadata and storage semantics. Direct Parquet paths share bytes and layout. DuckDB S3 expands a file glob while DuckDB local receives an explicit file list. ClickHouse S3 calls its table function per query. The measured storage paths include their metadata and caching behavior. The point query measures indexed lookup where supported and filtering by the same key otherwise.
- Ingest paths have different acknowledgement semantics. The experiment measures load-to-queryable wall time. Crash durability, multi-writer behavior and replication are outside this workload.
- The concurrency test uses closed-loop clients and no think time. Queueing inside each engine counts toward latency, and the offered rate falls when responses slow. Validation is outside the latency timer and still consumes client time before the next request. Python validation and result conversion can limit measured throughput for fast paths. These results characterize this query mix at the chosen client counts only.
- Request deadlines and cancellation differ between network clients and embedded or local JVM readers. Inspect error, drain and sample counts alongside latency and throughput. The latency percentiles summarize correct in-window queries. The 60-second window ends submissions. Waiting for in-flight queries can extend total runtime.
- The retained alternative runs and the integrated Nabedra runs happened in separate sessions on the same host. Both use the same deterministic fixture and CPU affinity. A short run at each load point and a single first execution are sensitive to background work and cache state. Treat a single pass as an observation for its exact source revisions, machine and configuration.

## First-pass measurements

The alternative dataset covers 10,000, 50,000, 100,000 and 1 million rows. All seven alternative paths completed 84 timed concurrency windows. Nabedra is unsupported at 1 million rows. The 10 million-row tier is marked not run in this comparison. The alternative measurements and the integrated Nabedra measurements ran in separate sessions. Shared-size Parquet fixture hashes and workload settings match.

| Rows | Nabedra | Alternatives |
| --- | --- | --- |
| 1,000,000 | not supported at this size | measured |
| 10,000,000 | not supported at this size | not run |

[Alternative tables, hardware and versions](results/2026-11-30-cdfc6763344f/report.md) · [Alternative result JSON](results/2026-11-30-cdfc6763344f/results.json) · [Alternative raw samples](results/2026-11-30-cdfc6763344f/latencies.jsonl.gz)

The stock Nabedra session started `2026-12-01T00:50:42+01:00` and finished `2026-12-01T01:06:47+01:00` after 16.1 minutes, including shared-load waits and excluding the release build. Building `01ad1882` took 3 minutes 18 seconds on this host.

[Nabedra tables, hardware and versions](results/2026-12-01-01ad18826a23/report.md) · [Nabedra result JSON](results/2026-12-01-01ad18826a23/results.json) · [Nabedra raw samples](results/2026-12-01-01ad18826a23/latencies.jsonl.gz) · [1 GiB supplemental tables](results/2026-12-01-01ad18826a23/nabedra-1gib/report.md) · [1 GiB supplemental JSON](results/2026-12-01-01ad18826a23/nabedra-1gib/results.json)

The separate 100k 1 GiB Group A session took 8.5 minutes after the build. The earlier sweep reached the end of the 1 million-row tier after 3 hours 42 minutes on this shared host, including the original Nabedra trials and time waiting for the load gate.

### Aggregate-inclusive concurrency

The separate `--mix a+b` Nabedra run recorded 9 timed windows in 16.1 minutes after build. The 10k and 50k windows recorded 6,311 OverloadedError. Its five-query mix includes the grouped aggregate. The report gives each window and error class separately.

[Aggregate-inclusive tables](results/2026-12-01-01ad18826a23/aggregate-mix/report.md) · [Aggregate-inclusive JSON](results/2026-12-01-01ad18826a23/aggregate-mix/results.json) · [Aggregate-inclusive raw samples](results/2026-12-01-01ad18826a23/aggregate-mix/latencies.jsonl.gz)

### Hardware and versions

AMD Ryzen 9 8945HS w/ Radeon 780M Graphics, 8 cores and 16 logical CPUs. All runs used affinity `[0, 2, 4, 6, 8, 10, 12, 14]`. The guest had 23.5 GiB RAM and an ext4 scratch filesystem on the WSL2 virtual disk. OS `Ubuntu 26.04.1 LTS`, kernel `6.18.58.1-microsoft-standard-WSL2`.

| Component | Version |
| --- | --- |
| Nabedra | nabedra-db 0.3.0 olap |
| Python ORM | 0.3.0 |
| Rust compiler | rustc 1.94.1 (e408947bf 2026-03-25) |
| Python | 3.14.4 |
| RustFS | 1.0.7 |
| ClickHouse | 26.8.51.4 |
| DuckDB | 2.0.1 |
| PySpark | 4.1.3 |
| OpenJDK | 17.0.21.1+2-1-26.04.1-Ubuntu |
| Polars | 2.2.0 |

Full dependency versions, image digests, binary hash, ORM hash, fixture manifests, load samples and device details are in the individual reports and JSON files.

### 100,000-row query latency

Cells give warm median and p95 in milliseconds. The source reports give first execution and all warm runs for both query groups at every applicable size.

| Path | Point lookup | Filter + count | Filter + top N | Filter + projection | Grouped aggregates |
| --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | ingest failed | ingest failed | ingest failed | ingest failed | ingest failed |
| Nabedra OLAP (1 GiB task) | 274.724 / 391.031 | 296.869 / 432.358 | 348.532 / 451.490 | 287.325 / 442.330 | 285.332 / 618.675 |
| PySpark local | 41.453 / 51.404 | 43.530 / 50.767 | 41.442 / 48.356 | 38.135 / 52.407 | 74.409 / 89.517 |
| PySpark S3 | 65.586 / 70.461 | 81.640 / 88.608 | 84.809 / 97.349 | 79.377 / 86.059 | 95.472 / 111.645 |
| DuckDB local | 4.251 / 6.427 | 3.214 / 4.243 | 7.751 / 11.055 | 4.782 / 7.822 | 5.582 / 7.950 |
| DuckDB S3 | 6.945 / 8.911 | 4.288 / 4.938 | 7.430 / 9.207 | 5.537 / 6.799 | 6.038 / 7.413 |
| ClickHouse MergeTree | 5.642 / 7.662 | 6.513 / 7.477 | 4.752 / 6.129 | 9.008 / 10.781 | 11.174 / 13.388 |
| ClickHouse S3 | 20.562 / 26.946 | 23.851 / 26.042 | 32.878 / 36.783 | 27.050 / 29.841 | 26.408 / 30.855 |
| Polars local | 2.332 / 3.768 | 2.519 / 3.579 | 5.116 / 6.015 | 3.127 / 4.181 | 3.722 / 4.488 |

![Warm query median and p95 latency by system and row count](results/2026-12-01-01ad18826a23/comparison/latency.png)

![Correct queries per second by client count and row count](results/2026-12-01-01ad18826a23/comparison/throughput.png)
