# OLAP dashboard benchmark

This benchmark measures end-to-end dashboard query latency and concurrent query throughput on one machine. It compares Nabedra OLAP with PySpark, DuckDB, ClickHouse and Polars across local storage and a local S3-compatible object store.

## Performance review

The comparison uses a seeded events fact table with a unique event key, epoch-second timestamp, customer ID, country, device, status, amount, quantity and additional strings. At 10,000, 50,000 and 100,000 rows, every engine receives the same logical data. The 1 million and 10 million row runs measure only the alternatives. Nabedra supports up to 100,000 rows and 64 MiB per table and 10,000 rows per collect. The scale tables show “not supported at this size” for Nabedra. A separate 100,000-row Nabedra run uses a 1 GiB worker task budget so the stock resource limit remains visible in the main comparison.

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

The point lookup draws from 1,024 keys selected without replacement from the whole dataset. In the Group A concurrency mix, the fixed cycling scheme can visit up to 256 of these keys for one client and up to 512 across eight or 32 clients. Projection uses an ID modulus that preserves 1,000 returned rows at every size. Its selectivity falls as the source grows. The run report records the number of rows matched by each dataset's count and projection predicates. Nabedra Group B is pending on the standalone source until the aggregate branches integrate cleanly. The alternatives run both groups.

Timing covers client work through Python result materialization. A common oracle computes expected results from the fixture, using integer cents to derive grouped sums and means. It verifies each returned result outside its latency timer. The run report records the first execution, median and p95 of 12 warm executions per query, and the individual timings. Group A runs in the same seeded query order on every path. Group B runs after Group A, when the process and filesystem may already be warm. Spark starts its JVM and registers an uncached Parquet view with the fixture schema before the timed queries. Spark source registration time appears separately in the run report. The comparison checks sealed-snapshot query correctness and measures latency and goodput without a universal performance target. [Nabedra OLAP guarantees](../testing/guarantees/olap.md)

In the concurrency test, 1, 8 or 32 clients cycle through the four Group A queries for 60 seconds. Group A is the default at every engine and size. A separate run with `--mix a+b` includes the aggregate query when available. Each client submits its next query after the previous one finishes. A client is a Python thread. The runner initializes client sessions one at a time before opening the concurrency window. The reported load test starts with clients ready to issue dashboard queries. DuckDB gives each client its own cursor inside one Python process. Polars collects each client plan using the process's shared thread pool. Each PySpark client uses a separate SQL session in one local Spark application with its FIFO scheduler. For Nabedra and ClickHouse, threads send requests to the local server. The report gives correct completions within the measurement window per second and p50, p95 and p99 latency, with attempt, error and drain counts. Queries in flight at the end of the window drain after it. Raw concurrency latencies are stored in `latencies.jsonl.gz`.

The run records source materialization and native-table ingestion separately. With direct Parquet scans, preparing or uploading the shared files makes the data available for querying. Native tables have additional loading and visibility work. Use these times with their stated boundaries. Before timing native ingestion, the harness checks that the Nabedra ORM can read the empty catalog. The full matrix gates shared Parquet preparation and native table ingestion on the same one-minute load threshold as query measurements.

### Reproduce

Use x86-64 Linux or WSL2 with Docker host networking, OpenJDK 17, Python with `venv`, and the repository's pinned Rust toolchain and `cargo-slot` available. Check out the release commit in a separate directory and run from the benchmark checkout. The binary must include standalone custom S3 endpoint support from `c2dd9d7a` or its integrated equivalent.

```sh
python3 scripts/benchmark_olap_compare.py \
  --nabedra-source /path/to/nabedra-release-checkout \
  --work-dir /path/to/local/scratch
```

The runner sets up its Python virtual environment and dependencies, invokes a release build with default Cargo features, and records the source commit, software versions, fixture checksums and machine details. The default run includes both the stock 512 MiB task budget and the 1 GiB supplemental 100,000-row Nabedra configuration. The worker in both uses the documented 64 MiB partition target and 8 GiB total memory-accounting budget. The standalone worker count follows the common CPU budget. To test an existing release binary and ORM tree, add `--nabedra-binary /path/to/nabedra-db --orm-path /path/to/orm/python` and keep `--nabedra-source` pointed at the server's checkout for revision metadata. The report records both artifact digests and the ORM revision when it comes from Git. For comparable loopback client timings, run without an HTTP proxy. The ORM can change its HTTP transport when a proxy is configured. Reports default to `docs/benchmarks/results/<Madrid-date>-<12-digit-sha>/`. Pass `--output` to choose another directory. Use a new results directory for a repeat on the same day and revision. A completed matrix with failed cells writes evidence and returns a nonzero exit status.

To regenerate the PNG files from an existing result, run this in the benchmark virtual environment.

```sh
python scripts/plot_olap_compare.py path/to/results.json
```


### Standalone first-pass source

The first pass uses local merge `cdfc6763344f5c90dc7e8b0d897cf763a25fc81c` with
tree `89bf1fabb638dc94eb539816ac9687b0ba3a2031`. Recreate that tree from a
checkout with the two upstream commits available.

```sh
git worktree add --detach /path/to/standalone-benchmark-source b362f9f953fcdd9fc10003ef16fd66eeadd81db9
git -C /path/to/standalone-benchmark-source merge --no-ff 0f557a7f2fea8e3a1659c06ecd5fa29b8c6223ab -m 'Local benchmark merge of fx-sched and standalone fixes'
```

The second parent includes the standalone S3 endpoint fix `c2dd9d7a`. Point
`--nabedra-source` at the scratch checkout. Git can assign a different merge
commit ID when the committer or timestamp differs. The tree and parent IDs
identify the same input source.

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
- A short run at each load point and a single first execution are sensitive to background work and cache state. Treat a single pass as an observation for its exact source revisions, machine and configuration.

## First-pass results

The tables and latency chart below come from the query-and-ingest sweep. The 60-second dashboard windows run separately on the same standalone server and ORM revisions.

Nabedra revision `cdfc6763344f5c90dc7e8b0d897cf763a25fc81c`. Started `2026-11-30T20:19:07+01:00` and finished `2026-11-30T20:35:12+01:00`.

[Full tables at every size](results/2026-11-30-cdfc6763344f/query-ingest/report.md) · [Machine-readable results](results/2026-11-30-cdfc6763344f/query-ingest/results.json)

### Hardware

| Field | Recorded value |
| --- | --- |
| Model name | AMD Ryzen 9 8945HS w/ Radeon 780M Graphics |
| CPU(s) | 16 |
| Thread(s) per core | 2 |
| Core(s) per socket | 8 |
| Socket(s) | 1 |
| affinity | [0, 2, 4, 6, 8, 10, 12, 14] |
| linux | Ubuntu 26.04.1 LTS |
| kernel | 6.18.58.1-microsoft-standard-WSL2 |
| wsl | True |
| architecture | x86_64 |
| visible_ram_bytes | 25201336320 |
| guest block devices | {"blockdevices": [{"model": "Virtual Disk", "name": "sda", "rota": true, "size": "722.9M", "type": "disk"}, {"model": "Virtual Disk", "name": "sdb", "rota": true, "size": "97.4M", "type": "disk"}, {"model": "Virtual Disk", "name": "sdc", "rota": true, "size": "8G", "type": "disk"}, {"model": "Virtual Disk", "name": "sdd", "rota": true, "size": "1T", "type": "disk"}]} |
| scratch filesystem | {"filesystems": [{"fstype": "ext4", "source": "/dev/sdd", "target": "/"}]} |

### Versions

| Field | Recorded value |
| --- | --- |
| python | 3.14.4 |
| python_packages | {"boto3": "1.41.5", "botocore": "1.41.6", "contourpy": "1.4.0", "cycler": "0.12.1", "duckdb": "2.0.1", "fonttools": "4.69.1", "jmespath": "1.1.0", "kiwisolver": "1.5.1", "matplotlib": "3.10.7", "numpy": "2.3.5", "packaging": "26.4", "pillow": "13.0.0", "pip": "25.1.1", "polars": "2.2.0", "polars-runtime-32": "2.2.0", "py4j": "0.10.9.9", "pyarrow": "22.0.0", "pyparsing": "3.3.3", "pyspark": "4.1.3", "python-dateutil": "2.9.0.post0", "s3transfer": "0.15.0", "six": "1.17.0", "urllib3": "2.8.0"} |
| object_store | {"image": "rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774", "version": "1.0.7"} |
| nabedra | {"binary_sha256": "83852d89ee79fd96e183fe7e3e1c89a76edfa60df4ccd31190f16091c58437d7", "build": "external binary supplied", "features": "external binary; inspect build provenance", "orm": "0.2.2", "orm_git_sha": "cdfc6763344f5c90dc7e8b0d897cf763a25fc81c", "orm_python_tree_sha256": "83874b72d4ffef8c55baf95c6fadd4921f1f36f861a7319dde53fe29aeb60731", "partition_mib": 64, "rustc": "rustc 1.94.1 (e408947bf 2026-03-25)", "server": "nabedra-db 0.1.1 olap", "source_parents": ["b362f9f953fcdd9fc10003ef16fd66eeadd81db9", "0f557a7f2fea8e3a1659c06ecd5fa29b8c6223ab"], "source_tree": "89bf1fabb638dc94eb539816ac9687b0ba3a2031", "task_memory_mib": 512} |
| docker_server | 29.1.3 |
| clickhouse-s3 | {"clickhouse": "26.8.51.4", "clickhouse_client": "Python stdlib http.client (HTTP, JSONCompactEachRow)", "clickhouse_image": "clickhouse/clickhouse-server@sha256:a809e1bbf326ccc5fed77bf5ff3de1dbef3e7c2af9f9fbb3fbdca0a38455adc9"} |
| duckdb-local | {"duckdb": "2.0.1"} |
| polars-local | {"polars": "2.2.0"} |
| duckdb-s3 | {"duckdb": "2.0.1", "duckdb_httpfs_sha256": "b66f800b84197768a9cc4d65c293d824c94f37f04b3d640c970d2e79aad8f7b0"} |
| clickhouse-mergetree | {"clickhouse": "26.8.51.4", "clickhouse_client": "Python stdlib http.client (HTTP, JSONCompactEachRow)", "clickhouse_image": "clickhouse/clickhouse-server@sha256:a809e1bbf326ccc5fed77bf5ff3de1dbef3e7c2af9f9fbb3fbdca0a38455adc9"} |
| spark-s3 | {"aws_sdk": "2.29.52", "driver_heap_bytes": 1073741824, "hadoop": "3.4.2", "hadoop_aws": "3.4.2", "hadoop_native": false, "java": "17.0.21.1+2-1-26.04.1-Ubuntu", "java_vendor": "Ubuntu", "master": "local[*]", "py4j": "0.10.9.9", "s3_analytics_accelerator": "1.2.1", "scheduler": "FIFO", "source_binding": "shared schema and uncached global temporary view per dataset", "spark": "4.1.3", "task_parallelism": 8} |
| spark-local | {"aws_sdk": "2.29.52", "driver_heap_bytes": 1073741824, "hadoop": "3.4.2", "hadoop_aws": "3.4.2", "hadoop_native": false, "java": "17.0.21.1+2-1-26.04.1-Ubuntu", "java_vendor": "Ubuntu", "master": "local[*]", "py4j": "0.10.9.9", "s3_analytics_accelerator": "1.2.1", "scheduler": "FIFO", "source_binding": "shared schema and uncached global temporary view per dataset", "spark": "4.1.3", "task_parallelism": 8} |
| nabedra-1gib | {"binary_sha256": "83852d89ee79fd96e183fe7e3e1c89a76edfa60df4ccd31190f16091c58437d7", "build": "external binary supplied", "features": "external binary; inspect build provenance", "orm": "0.2.2", "orm_git_sha": "cdfc6763344f5c90dc7e8b0d897cf763a25fc81c", "orm_python_tree_sha256": "83874b72d4ffef8c55baf95c6fadd4921f1f36f861a7319dde53fe29aeb60731", "partition_mib": 64, "rustc": "rustc 1.94.1 (e408947bf 2026-03-25)", "server": "nabedra-db 0.1.1 olap", "source_parents": ["b362f9f953fcdd9fc10003ef16fd66eeadd81db9", "0f557a7f2fea8e3a1659c06ecd5fa29b8c6223ab"], "source_tree": "89bf1fabb638dc94eb539816ac9687b0ba3a2031", "task_memory_mib": 1024} |

### 100,000-row summary

The stock 512 MiB task budget acknowledged 70,000 rows and returned snapshot limit exceeded on the next batch. The separately labeled 1 GiB profile ingested the complete fixture and passed all four Group A checks.

The 100,000-row dataset is the largest size supported by Nabedra. Cells show the warm median and p95 in milliseconds. The full tables include first execution, smaller datasets and the 1 million and 10 million row scale tests.

| Path | Point lookup | Filter + count | Filter + top N | Filter + projection | Grouped aggregates |
| --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | error | error | error | error | error |
| Nabedra OLAP (1 GiB task) | 284.934 / 324.350 | 292.465 / 321.140 | 473.031 / 525.540 | 290.823 / 335.642 | pending |
| PySpark local | 63.610 / 70.050 | 61.570 / 70.037 | 52.441 / 61.591 | 54.266 / 59.217 | 94.663 / 101.869 |
| PySpark S3 | 83.755 / 124.996 | 122.705 / 207.421 | 124.648 / 180.487 | 119.900 / 178.870 | 155.497 / 164.009 |
| DuckDB local | 3.355 / 5.136 | 2.546 / 3.877 | 5.794 / 7.585 | 3.359 / 10.953 | 4.973 / 7.721 |
| DuckDB S3 | 6.260 / 9.472 | 4.356 / 6.272 | 7.563 / 9.466 | 5.321 / 7.553 | 5.329 / 7.398 |
| ClickHouse MergeTree | 4.400 / 5.715 | 5.749 / 6.722 | 3.566 / 4.833 | 8.151 / 9.014 | 8.777 / 10.244 |
| ClickHouse S3 | 20.878 / 29.859 | 22.828 / 24.646 | 29.802 / 34.392 | 24.863 / 32.613 | 26.993 / 33.285 |
| Polars local | 2.058 / 3.465 | 2.189 / 2.772 | 4.857 / 6.290 | 2.445 / 3.706 | 3.581 / 4.423 |

![Warm query median and p95 latency by path and row count](results/2026-11-30-cdfc6763344f/query-ingest/latency.png)

### 10,000-row concurrency checkpoint

This checkpoint preserves all eight 10,000-row paths from the separate 60-second run. The larger
concurrency tiers continue on the same standalone build. Each cell gives correct in-window queries
per second and the error count. The report includes p50, p95 and p99 and the sampled system load.
Nabedra's 32-client setup failed before any timed queries, so the table records the setup failure.

| Path | 1 client | 8 clients | 32 clients |
| --- | --- | --- | --- |
| Nabedra OLAP | 18.08 / 0 | 53.62 / 2,139 | setup failed |
| PySpark local | 28.68 / 0 | 100.78 / 0 | 82.73 / 0 |
| PySpark S3 | 15.18 / 0 | 68.93 / 0 | 66.23 / 0 |
| DuckDB local | 415.57 / 0 | 1,643.13 / 0 | 1,362.52 / 0 |
| DuckDB S3 | 178.57 / 0 | 761.82 / 0 | 983.23 / 0 |
| ClickHouse MergeTree | 197.33 / 0 | 675.90 / 0 | 633.43 / 0 |
| ClickHouse S3 | 76.35 / 0 | 353.07 / 0 | 459.13 / 0 |
| Polars local | 320.32 / 0 | 2,298.27 / 0 | 1,718.67 / 0 |

[10k concurrency report](results/2026-11-30-cdfc6763344f/concurrency-10k/report.md)

![Correct queries per second by client count at 10,000 rows](results/2026-11-30-cdfc6763344f/concurrency-10k/throughput.png)
