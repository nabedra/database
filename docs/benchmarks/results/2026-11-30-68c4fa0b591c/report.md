# OLAP dashboard benchmark results

Started `2026-11-30T18:59:54+01:00`. Finished `2026-11-30T19:08:47+01:00`.

Nabedra source revision `68c4fa0b591c3a5d690768b29df6ebb0d6f30315`. Run status **complete with errors**.

[Machine-readable results](results.json)

## Hardware, versions and configuration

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
| nabedra | {"binary_sha256": "e7f14c95f686c0baada750d5b82db77b7396a4b19ae492d979127e85980f36e5", "build": "cargo-slot build --release --locked -j 4", "features": "default (olap,s3)", "orm": "0.2.2", "partition_mib": 64, "rustc": "rustc 1.94.1 (e408947bf 2026-03-25)", "server": "nabedra-db 0.1.1 olap", "task_memory_mib": 512} |
| docker_server | 29.1.3 |
| nabedra-1gib | {"binary_sha256": "e7f14c95f686c0baada750d5b82db77b7396a4b19ae492d979127e85980f36e5", "build": "cargo-slot build --release --locked -j 4", "features": "default (olap,s3)", "orm": "0.2.2", "partition_mib": 64, "rustc": "rustc 1.94.1 (e408947bf 2026-03-25)", "server": "nabedra-db 0.1.1 olap", "task_memory_mib": 1024} |

### Configuration

| Field | Recorded value |
| --- | --- |
| engines | ["nabedra", "nabedra-1gib"] |
| sizes | [10000, 50000, 100000] |
| seed | 20261130 |
| cpus | [0, 2, 4, 6, 8, 10, 12, 14] |
| warm_runs | 12 |
| parquet_compression | snappy |
| parquet_max_file_rows | 250000 |
| parquet_row_group_rows | 25000 |
| projection_rows | 1000 |
| load_limit_1m_at_start | 6.000 |
| concurrency_seconds | 60 |
| concurrency_repeats | 1 |
| concurrent_clients | [1, 8, 32] |
| mix | a |
| query_group | b |
| latency_only | True |
| nabedra_max_rows | 100000 |
| nabedra_max_table_bytes | 67108864 |
| nabedra_max_collect_rows | 10000 |
| nabedra_insert_batch_rows | 10000 |
| nabedra_task_memory_mib | {"nabedra": 512, "nabedra-1gib": 1024} |
| nabedra_http_timeout_seconds | 30 |
| object_store_topology | local RustFS; Nabedra uses the conditional HTTP-to-S3 bridge |
| latency_boundary | query construction to full materialization as Python tuples |
| cold_boundary | first observed execution after setup, without cache flushing |

## Data preparation and ingestion

The shared source has a separate generation and upload cost. Per-path ingest times cover the boundary named in the table.

| Rows | Parquet bytes | Files | Dataset SHA-256 | Generate (s) | Upload (s) | Count matches | Projection rows | Aggregate groups |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 237502 | 1 | 90674e7e81477651218996c13e75f277d447a4a3865107f6a80ee93d9d65712e | 0.040 | 0.016 | 2602 | 1000 | 24 |
| 50,000 | 1211952 | 1 | 04c0d50818df18059a771d0a7f497388d1d2ae52751334b17a426a06836704f9 | 0.038 | 0.032 | 13273 | 1000 | 24 |
| 100,000 | 2518234 | 1 | e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca | 0.058 | 0.148 | 26870 | 1000 | 24 |

| Rows | Path | Ingest (s) | Boundary | Source registration (s) | Run order | Load before | Load after | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | Nabedra OLAP | 2.907 | ORM create + read/decode local Parquet + acknowledged inserts | — | 1 | [5.837890625, 12.96875, 13.080078125] | [5.85107421875, 12.85302734375, 13.0419921875] | ok |
| 50,000 | Nabedra OLAP | 13.634 | ORM create + read/decode local Parquet + acknowledged inserts | — | 2 | [5.85107421875, 12.85302734375, 13.0419921875] | [6.15625, 8.8935546875, 11.2958984375] | ok |
| 100,000 | Nabedra OLAP | — | — | — | 3 | [5.97802734375, 8.7646484375, 11.22802734375] | [6.58056640625, 8.6728515625, 11.130859375] | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: worker resource limit exceeded) |
| 100,000 | Nabedra OLAP (1 GiB task) | — | — | — | 4 | [5.693359375, 8.1923828125, 10.86474609375] | [5.693359375, 8.1923828125, 10.86474609375] | error (UnknownOutcomeError: logical request outcome unavailable) |

## Measurement boundaries

Query latency covers full Python result materialization. First execution follows setup, with the engine running and system caches left intact.

Closed-loop throughput counts correct completions inside the measurement window. See the attempt, error and drain counts alongside the percentiles. Start and end load columns give the 1-, 5- and 15-minute system averages. Peak one-minute load is the largest sampled value during client setup, the window and drain. It can include benchmark CPU use and other host work.


## Shared sizes

### 10,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | — | — | — | 0 | not run |
| Nabedra OLAP | Filter + count | — | — | — | 0 | not run |
| Nabedra OLAP | Filter + top N | — | — | — | 0 | not run |
| Nabedra OLAP | Filter + projection | — | — | — | 0 | not run |
| Nabedra OLAP | Grouped aggregates | 228.075 | 296.825 | 447.030 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |

### 50,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | — | — | — | 0 | not run |
| Nabedra OLAP | Filter + count | — | — | — | 0 | not run |
| Nabedra OLAP | Filter + top N | — | — | — | 0 | not run |
| Nabedra OLAP | Filter + projection | — | — | — | 0 | not run |
| Nabedra OLAP | Grouped aggregates | 461.353 | 455.394 | 493.480 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |

### 100,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | All | — | — | — | 0 | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: worker resource limit exceeded) |
| Nabedra OLAP (1 GiB task) | All | — | — | — | 0 | error (UnknownOutcomeError: logical request outcome unavailable) |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | — | — | — | — | — | — | — | — | — | — | — | — | — | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: worker resource limit exceeded) |
| Nabedra OLAP (1 GiB task) | — | — | — | — | — | — | — | — | — | — | — | — | — | error (UnknownOutcomeError: logical request outcome unavailable) |

## Charts

![Warm query median and p95 latency by path and row count](latency.png)
