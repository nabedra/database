# OLAP dashboard benchmark

See the [standalone warm-read benchmark](olap-warm-reads.md) for matched
automatic, historical, and stock measurements through ordinary `serve`.

## Release results

Nabedra ran on release SHA `2032319d5f172e32b41280b2c85e2b989b638487` using its own Python ORM, a locked default-feature release build, and standalone `nabedra-db serve` against local RustFS. The runner used the same eight-worker concurrency budget and the stock resource and receipt settings.

The host used an AMD Ryzen 9 8945HS w/ Radeon 780M Graphics, 8 cores / 16 threads, eight pinned logical CPUs, 23.5 GiB WSL2 RAM, ext4 on a WSL2 virtual disk.

Versions were Nabedra and its Python ORM 0.3.0 (`2032319d5f17`), RustFS 1.0.7, Python 3.14.4, PySpark 4.1.3 / OpenJDK 17.0.21.1+2-1-26.04.1-Ubuntu, DuckDB 2.0.1, ClickHouse 26.8.51.4, Polars 2.2.0.

Stock 100k ingestion succeeded in 8.56 s.

At 100,000 rows, latency is sequential warm p50 / p95 in milliseconds. The last column gives correct completions per second in the 32-client Group A window.

| System | Point lookup | Filter + count | Filter + top N | Filter + projection | Grouped aggregates | 32 clients, correct queries/s |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 119.41 / 136.74 | 125.15 / 141.10 | 127.48 / 148.06 | 136.84 / 160.89 | 125.22 / 150.41 | 8.03 (3 failed) |
| PySpark local | 41.45 / 51.40 | 43.53 / 50.77 | 41.44 / 48.36 | 38.14 / 52.41 | 74.41 / 89.52 | 74.70 |
| PySpark S3 | 65.59 / 70.46 | 81.64 / 88.61 | 84.81 / 97.35 | 79.38 / 86.06 | 95.47 / 111.65 | 68.53 |
| DuckDB local | 4.25 / 6.43 | 3.21 / 4.24 | 7.75 / 11.06 | 4.78 / 7.82 | 5.58 / 7.95 | 763.62 |
| DuckDB S3 | 6.94 / 8.91 | 4.29 / 4.94 | 7.43 / 9.21 | 5.54 / 6.80 | 6.04 / 7.41 | 654.62 |
| ClickHouse MergeTree | 5.64 / 7.66 | 6.51 / 7.48 | 4.75 / 6.13 | 9.01 / 10.78 | 11.17 / 13.39 | 649.83 |
| ClickHouse S3 | 20.56 / 26.95 | 23.85 / 26.04 | 32.88 / 36.78 | 27.05 / 29.84 | 26.41 / 30.86 | 200.22 |
| Polars local | 2.33 / 3.77 | 2.52 / 3.58 | 5.12 / 6.02 | 3.13 / 4.18 | 3.72 / 4.49 | 1,637.58 |

At 100,000 rows and 32 clients, stock Nabedra Group A request latency was 3,971.13 ms p50 and 4,187.82 ms p95 among correct in-window completions.

The Nabedra Group A pass recorded 9 timed windows in 10.0 minutes after setup began at `2026-12-01T05:11:44+01:00`. The locked release build took 2m 49s. The alternative results reuse 84 windows from the earlier session on the same host. Shared-size fixture hashes and workload settings match.

| Rows | Nabedra | Alternatives |
| --- | --- | --- |
| 1,000,000 | not supported at this size | measured |
| 10,000,000 | not supported at this size | not run |

[Release tables](results/2026-12-01-2032319d5f17/report.md) · [Release JSON](results/2026-12-01-2032319d5f17/results.json) · [Release raw samples](results/2026-12-01-2032319d5f17/latencies.jsonl.gz)

[Alternative tables](results/2026-11-30-cdfc6763344f/report.md) · [Alternative JSON](results/2026-11-30-cdfc6763344f/results.json)

![Warm query median and p95 latency by system and row count](results/2026-12-01-2032319d5f17/comparison/latency.png)

![Correct Group A queries per second by client count and row count](results/2026-12-01-2032319d5f17/comparison/throughput.png)

### Aggregate-inclusive concurrency

The separate `--mix a+b` run recorded 9 timed windows in 9.9 minutes after build. Its five-query mix includes grouped aggregates. The comparison chart uses Group A, the mix shared with the alternatives.

At 10,000 rows and 32 clients, grouped aggregates completed 201 correct in-window requests and projection completed 204. Failed attempts for those query types were 0 and 0, respectively.

[Aggregate-inclusive tables](results/2026-12-01-2032319d5f17/aggregate-mix/report.md) · [Aggregate-inclusive JSON](results/2026-12-01-2032319d5f17/aggregate-mix/results.json) · [Aggregate-inclusive raw samples](results/2026-12-01-2032319d5f17/aggregate-mix/latencies.jsonl.gz)

### Release ingestion and throughput

Throughput is correct completions per second. Parentheses give failed attempts in the same window.

| Mix | Rows | Ingest | 1 client (q/s) | 8 clients (q/s) | 32 clients (q/s) |
| --- | --- | --- | --- | --- | --- |
| A | 10,000 | 0.69 s | 15.90 | 16.75 | 17.00 |
| A | 50,000 | 4.09 s | 5.98 | 6.12 | 6.10 |
| A | 100,000 | 8.56 s | 7.85 | 8.12 | 8.03 (3 failed) |
| A+B | 10,000 | 0.66 s | 16.27 | 16.90 | 16.80 |
| A+B | 50,000 | 4.03 s | 5.95 | 6.02 | 6.15 |
| A+B | 100,000 | 8.49 s | 7.97 | 8.07 | 8.03 (3 failed) |

### Nabedra errors

| Mix | Rows | Phase | Count | Class and message |
| --- | --- | --- | --- | --- |
| A | 100,000 | 32 clients | 3 | LimitExceededError: worker resource limit exceeded |
| A+B | 100,000 | 32 clients | 3 | LimitExceededError: worker resource limit exceeded |

## Performance review

The comparison uses a seeded events fact table with a unique event key, epoch-second timestamp, customer ID, country, device, status, amount, quantity and additional strings. At 10,000, 50,000 and 100,000 rows, every engine receives the same logical data. The 1 million and 10 million row tiers are for the alternatives. This release comparison includes 1 million rows. The 10 million-row tier is marked not run because it was stopped to prioritize the release Nabedra build. The tested Nabedra revision capped each table at 100,000 rows and 64 MiB. This accounts for its unsupported tiers in the scale tables. Format 7 grows tables across shards and retains the 10,000-row collect limit. The release pass uses the stock 512 MiB task budget.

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

The point lookup draws from 1,024 keys selected without replacement from the whole dataset. In the Group A concurrency mix, the fixed cycling scheme can visit up to 256 of these keys for one client and up to 512 across eight or 32 clients. Projection uses an ID modulus that preserves 1,000 returned rows at every size. Its selectivity falls as the source grows. The run report records the number of rows matched by each dataset's count and projection predicates. The sequential sweep runs both groups on the alternatives and on the release Nabedra build.

Timing covers client work through Python result materialization. A common oracle computes expected results from the fixture, using integer cents to derive grouped sums and means. It verifies each returned result outside its latency timer. The run report records the first execution, median and p95 of 12 warm executions per query, and the individual timings. Group A runs in the same seeded query order on every path. Group B runs after Group A, when the process and filesystem may already be warm. Spark starts its JVM and registers an uncached Parquet view with the fixture schema before the timed queries. Spark source registration time appears separately in the run report. The comparison checks sealed-snapshot query correctness and measures latency and goodput without a universal performance target. [Nabedra OLAP guarantees](../testing/guarantees/olap.md)

In the concurrency test, 1, 8 or 32 clients cycle through the four Group A queries for 60 seconds. Group A is the default at every engine and size. A separate run with `--mix a+b` includes the aggregate query when available. Each client submits its next query after the previous one finishes. A client is a Python thread. The runner initializes client sessions one at a time before opening the concurrency window. The reported load test starts with clients ready to issue dashboard queries. DuckDB gives each client its own cursor inside one Python process. Polars collects each client plan using the process's shared thread pool. Each PySpark client uses a separate SQL session in one local Spark application with its FIFO scheduler. For Nabedra and ClickHouse, threads send requests to the local server. The report gives correct completions within the measurement window per second and p50, p95 and p99 latency, with attempt, error and drain counts. Queries in flight at the end of the window drain after it. Raw concurrency latencies are stored in `latencies.jsonl.gz`.

The run records source materialization and native-table ingestion separately. With direct Parquet scans, preparing or uploading the shared files makes the data available for querying. Native tables have additional loading and visibility work. Use these times with their stated boundaries. Before timing native ingestion, the harness checks that the Nabedra ORM can read the empty catalog. The full matrix gates shared Parquet preparation and native table ingestion on the same one-minute load threshold as query measurements.

### Reproduce

Use x86-64 Linux or WSL2 with Docker host networking, OpenJDK 17, Python 3.14 with `venv`, and the repository's pinned Rust toolchain and `cargo-slot` available. Check out the release commit in a separate directory and run from the benchmark checkout.

```sh
python3 scripts/benchmark_olap_compare.py \
  --nabedra-source /path/to/nabedra-release-checkout \
  --work-dir /path/to/local/scratch \
  --engines nabedra spark-local spark-s3 duckdb-local duckdb-s3 clickhouse-mergetree clickhouse-s3 polars-local \
  --sizes 10000 50000 100000 1000000
```

This runs the four-tier comparison from fixture generation through JSON, Markdown and PNG output. It includes up to 93 minutes of configured concurrency windows before the build, fixtures, ingestion, load-gate waits, sequential queries and in-flight drains. Omit `--sizes` to include the 10 million-row alternatives tier, which adds 21 minutes of windows. The actual elapsed time depends on how long the machine takes to reach the load threshold.

To refresh only the launch candidate's Nabedra measurements with its own Python ORM, run this single command from the benchmark checkout.

```sh
python3 scripts/benchmark_olap_compare.py \
  --nabedra-source /path/to/nabedra-release-checkout \
  --work-dir /path/to/local/scratch \
  --engines nabedra \
  --sizes 10000 50000 100000
```

The Nabedra-only run has up to nine minutes of configured concurrency windows. The stock profile uses a 64 MiB partition target, a 512 MiB task budget and an 8 GiB worker accounting budget. Add `--mix a+b --output /path/to/new-results` to reproduce the five-query concurrency session. The worker count follows the common CPU budget. The runner sets up its Python virtual environment and pinned dependencies and builds a release binary with default Cargo features. It records source revisions, artifact digests, software versions, fixture checksums and machine details.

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
- The retained alternative runs and the release Nabedra runs happened in separate sessions on the same host. Both use the same deterministic fixture and CPU affinity. A short run at each load point and a single first execution are sensitive to background work and cache state. Treat a single pass as an observation for its exact source revisions, machine and configuration.

## Historical Nabedra run

The earlier `01ad1882` measurements remain available as pre-release evidence. [Historical tables](results/2026-12-01-01ad18826a23/report.md)
