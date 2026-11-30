# OLAP dashboard benchmark

This benchmark measures end-to-end dashboard query latency and concurrent query throughput on one machine. It compares Nabedra OLAP with PySpark, DuckDB, ClickHouse and Polars across local storage and a local S3-compatible object store.

## Performance review

The comparison uses a seeded events fact table with a unique event key, epoch-second timestamp, customer ID, country, device, status, amount, quantity and additional strings. At 10,000, 50,000 and 100,000 rows, every engine receives the same logical data. The 1 million and 10 million row runs measure only the alternatives. Nabedra supports up to 100,000 rows and 64 MiB per table and 10,000 rows per collect. The scale tables show “not supported at this size” for Nabedra. A separate 100,000-row Nabedra run uses a 1 GiB worker task budget so the stock resource limit remains visible in the main comparison.

The generator uses seed `20261130` and sequential IDs. It writes Snappy-compressed Parquet in files of up to 250,000 rows with row groups of up to 25,000 rows. The dataset manifest records the size and SHA-256 of each file. All fixture columns are non-nullable. The alternatives that scan Parquet read identical bytes for a given size. Native tables ingest the same rows.

| Path | Client and execution | Data source and preparation |
| --- | --- | --- |
| Nabedra OLAP | Python ORM over HTTP to the supervised API and one worker | Native table written through a local object adapter to the shared S3 bucket |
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

The point lookup draws from 1,024 keys selected without replacement from the whole dataset. In the Group A concurrency mix, the fixed cycling scheme can visit up to 256 of these keys for one client and up to 512 across eight or 32 clients. Projection uses an ID modulus that preserves 1,000 returned rows at every size. Its selectivity falls as the source grows. The run report records the number of rows matched by each dataset's count and projection predicates. Nabedra Group B is pending verification on the release revision. An aggregate-branch run carries its own source SHA.

Timing covers client work through Python result materialization. A common oracle computes expected results from the fixture, using integer cents to derive grouped sums and means. It verifies each returned result outside its latency timer. The run report records the first execution, median and p95 of 12 warm executions per query, and the individual timings. Group A runs in the same seeded query order on every path. Group B runs after Group A, when the process and filesystem may already be warm. Spark starts its JVM and registers an uncached Parquet view with the fixture schema before the timed queries. Spark source registration time appears separately in the run report. The comparison checks sealed-snapshot query correctness and measures latency and goodput without a universal performance target. [Nabedra OLAP guarantees](../testing/guarantees/olap.md)

In the concurrency test, 1, 8 or 32 clients cycle through the four Group A queries for 60 seconds. Group A is the default at every engine and size. A separate run with `--mix a+b` includes the aggregate query when available. Each client submits its next query after the previous one finishes. A client is a Python thread. The runner initializes client sessions one at a time before opening the concurrency window. The reported load test starts with clients ready to issue dashboard queries. DuckDB gives each client its own cursor inside one Python process. Polars collects each client plan using the process's shared thread pool. Each PySpark client uses a separate SQL session in one local Spark application with its FIFO scheduler. For Nabedra and ClickHouse, threads send requests to the local server. The report gives correct completions within the measurement window per second and p50, p95 and p99 latency, with attempt, error and drain counts. Queries in flight at the end of the window drain after it. Raw concurrency latencies are stored in `latencies.jsonl.gz`.

The run records source materialization and native-table ingestion separately. With direct Parquet scans, preparing or uploading the shared files makes the data available for querying. Native tables have additional loading and visibility work. Use these times with their stated boundaries. Before timing native ingestion, the harness checks that the Nabedra ORM can read the empty catalog. The full matrix gates shared Parquet preparation and native table ingestion on the same one-minute load threshold as query measurements.

### Reproduce

Use x86-64 Linux or WSL2 with Docker host networking, OpenJDK 17, Python with `venv`, and the repository's pinned Rust toolchain and `cargo-slot` available. Check out the release commit in a separate directory and run from the benchmark checkout.

```sh
python3 scripts/benchmark_olap_compare.py \
  --nabedra-source /path/to/nabedra-release-checkout \
  --work-dir /path/to/local/scratch
```

The runner sets up its Python virtual environment and dependencies, invokes a release build with default Cargo features, and records the source commit, software versions, fixture checksums and machine details. The default run includes both the stock 512 MiB task budget and the 1 GiB supplemental 100,000-row Nabedra configuration. The worker in both uses the documented 64 MiB partition target and 8 GiB total memory-accounting budget. Reports default to `docs/benchmarks/results/<Madrid-date>-<12-digit-sha>/`. Pass `--output` to choose another directory. Use a new results directory for a repeat on the same day and revision. A completed matrix with failed cells writes evidence and returns a nonzero exit status.

To regenerate the PNG files from an existing result, run this in the benchmark virtual environment.

```sh
python scripts/plot_olap_compare.py path/to/results.json
```

## Caveats

- A single shared WSL2 machine hosts the benchmark clients, engines and object store. Each measured path uses the same affinity mask of eight logical CPUs by default. Only one variant is timed at a time. Spark and ClickHouse remain running between their trials. The runner checks that the system's one-minute load average is below six before sessions, and records load at both ends and samples it every five seconds. The full tables flag concurrency trials whose sampled peak reaches the threshold. Memory, disk and host load remain shared, and load can change during a session.
- The store is a single-node RustFS 1.0.7 container. Results reflect loopback networking and one local filesystem with warm OS caches. AWS S3 request latency, regional bandwidth, TLS costs and charges are outside the experiment.
- The fx-sched standalone S3 builder clears custom endpoints. The Nabedra server therefore uses its supported conditional HTTP object interface, with a local adapter forwarding those calls to the same RustFS bucket used by the other S3 paths. The extra HTTP hop and adapter work are included in Nabedra's query and ingest timings. The bridge uses short-lived HTTP connections and runs in the Python load generator process. Its connection acceptance and Python runtime can affect tails at higher concurrency. The alternatives connect directly to RustFS.
- First execution follows setup on an already running engine. It may include first-use costs such as planning, file metadata and JVM JIT compilation. The setup and preceding queries can warm the page cache and engine caches. The runner leaves engine and OS caches intact.
- Embedded DuckDB and Polars calls include Python materialization. ClickHouse and Nabedra also pay for their HTTP transports and response formats. Spark local mode includes JVM work and the Python/JVM boundary. These deployment differences are part of the measurements.
- MergeTree and Nabedra use native layouts with different indexes, metadata and storage semantics. Direct Parquet paths share bytes and layout. DuckDB S3 expands a file glob while DuckDB local receives an explicit file list. ClickHouse S3 calls its table function per query. The measured storage paths include their metadata and caching behavior. The point query measures indexed lookup where supported and filtering by the same key otherwise.
- Ingest paths have different acknowledgement semantics. The experiment measures load-to-queryable wall time. Crash durability, multi-writer behavior and replication are outside this workload.
- The concurrency test uses closed-loop clients and no think time. Queueing inside each engine counts toward latency, and the offered rate falls when responses slow. Validation is outside the latency timer and still consumes client time before the next request. Python validation and result conversion can limit measured throughput for fast paths. These results characterize this query mix at the chosen client counts only.
- Request deadlines and cancellation differ between network clients and embedded or local JVM readers. Inspect error, drain and sample counts alongside latency and throughput. The latency percentiles summarize correct in-window queries. The 60-second window ends submissions. Waiting for in-flight queries can extend total runtime.
- A short run at each load point and a single first execution are sensitive to background work and cache state. Treat a single pass as an observation for its exact source revisions, machine and configuration.

## Aggregate branch evidence

Group B remains pending verification on the release SHA. The combined server and Python ORM revision
`68c4fa0b591c3a5d690768b29df6ebb0d6f30315` was tested separately through the ordinary ORM. Its
12 warm executions at each successful size matched the oracle, including all 24 group rows.
This supplement runs Group B directly after ingestion. In the full comparison, the alternatives run
Group B after Group A. The supplement does not measure the concurrent dashboard mix.

The initial 100,000-row run with a 1 GiB task budget returned an unknown mutation outcome before it
published any Parquet files. A fresh cluster on the same source revision used a successful read-only
catalog readiness probe before ingestion and completed Group B. Both outcomes are recorded. The
512 MiB task budget rejected the next batch after acknowledging 70,000 rows.

| Rows | Worker task budget | First (ms) | Warm median (ms) | Warm p95 (ms) | Outcome |
| --- | --- | --- | --- | --- | --- |
| 10,000 | 512 MiB | 228.075 | 296.825 | 447.030 | verified against the oracle |
| 50,000 | 512 MiB | 461.353 | 455.394 | 493.480 | verified against the oracle |
| 100,000 | 512 MiB | — | — | — | RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: worker resource limit exceeded |
| 100,000 | 1 GiB, initial | — | — | — | UnknownOutcomeError: logical request outcome unavailable |
| 100,000 | 1 GiB, fresh cluster | 581.696 | 597.678 | 709.585 | verified against the oracle |

[Initial aggregate branch report](results/2026-11-30-68c4fa0b591c/report.md) · [100k readiness rerun](results/2026-11-30-68c4fa0b591c/readiness-rerun/report.md)
