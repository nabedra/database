# OLAP dashboard benchmark results

Started `2026-12-01T00:50:42+01:00`. Finished `2026-12-01T01:06:47+01:00`.

Nabedra source revision `01ad18826a23777b3e7fbb3180b0a3f06c858c65`. Run status **complete with errors**.

[Machine-readable results](results.json)

## Errors on main

| Rows | Task budget | Clients | Started | Correct in window | Failed attempts | Late correct | Error class and count |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 512 MiB | 1 | 949 | 948 | 0 | 1 | — |
| 10,000 | 512 MiB | 8 | 6561 | 5599 | 954 | 8 | 954 OverloadedError: request replica capacity exhausted |
| 10,000 | 512 MiB | 32 | 7575 | 5655 | 1888 | 32 | 1,888 OverloadedError: request replica capacity exhausted |
| 50,000 | 512 MiB | 1 | 393 | 392 | 0 | 1 | — |
| 50,000 | 512 MiB | 8 | 1104 | 1095 | 1 | 8 | 1 OverloadedError: request replica capacity exhausted |
| 50,000 | 512 MiB | 32 | 1385 | 1133 | 220 | 32 | 217 OverloadedError: request replica capacity exhausted, 3 TransportError: Response lost during HTTP I/O |
| 100,000 | 512 MiB | — | — | — | — | — | RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded |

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
| nabedra | {"binary_sha256": "6bca0fecd0209198b93aed8e70f62bd4ebdaabe380d34bea0f893fda3641984b", "build": "cargo-slot build --release --locked -j 4", "features": "default (olap,s3)", "orm": "0.3.0", "orm_git_sha": "01ad18826a23777b3e7fbb3180b0a3f06c858c65", "orm_python_tree_sha256": "60276466728b2853378d14d7c21c8e6ef4057c444e2e50bd1c5d7c4920c625a0", "partition_mib": 64, "server": "nabedra-db 0.3.0 olap", "source_checkout_rustc": "rustc 1.94.1 (e408947bf 2026-03-25)", "source_parents": ["147ab9aeb191dfb13f3f50ae74ed29a8f3594991", "8c202938f515e18b097742ef9ddca4ed19d0b99f"], "source_tree": "30b7f0619866412d955d90d265db4a6a321d4d10", "task_memory_mib": 512} |
| docker_server | 29.1.3 |

### Configuration

| Field | Recorded value |
| --- | --- |
| engines | ["nabedra"] |
| sizes | [10000, 50000, 100000] |
| seed | 20261130 |
| cpus | [0, 2, 4, 6, 8, 10, 12, 14] |
| warm_runs | 12 |
| parquet_compression | snappy |
| parquet_max_file_rows | 250000 |
| parquet_row_group_rows | 25000 |
| projection_rows | 1000 |
| load_limit_1m_at_start | 6.000 |
| load_poll_seconds | 3 |
| load_gate_for_parquet_preparation | True |
| concurrency_seconds | 60 |
| concurrency_repeats | 1 |
| concurrent_clients | [1, 8, 32] |
| client_setup | serial before window |
| mix | a |
| query_group | all |
| latency_only | False |
| nabedra_max_rows | 100000 |
| nabedra_max_table_bytes | 67108864 |
| nabedra_max_collect_rows | 10000 |
| nabedra_insert_batch_rows | 10000 |
| nabedra_task_memory_mib | {"nabedra": 512, "nabedra-1gib": 1024} |
| nabedra_http_timeout_seconds | 30 |
| object_store_topology | local RustFS; standalone Nabedra serve with direct path-style S3 |
| http_proxy_configured | False |
| latency_boundary | query construction to full materialization as Python tuples |
| cold_boundary | first observed execution after setup, without cache flushing |

## Data preparation and ingestion

The shared source has a separate generation and upload cost. Per-path ingest times cover the boundary named in the table.

| Rows | Parquet bytes | Files | Dataset SHA-256 | Generate (s) | Upload (s) | Generation start load | Upload start load | Count matches | Projection rows | Aggregate groups |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 237502 | 1 | 90674e7e81477651218996c13e75f277d447a4a3865107f6a80ee93d9d65712e | 0.069 | 0.019 | [5.5771484375, 8.70361328125, 9.55908203125] | [5.5771484375, 8.70361328125, 9.55908203125] | 2602 | 1000 | 24 |
| 50,000 | 1211952 | 1 | 04c0d50818df18059a771d0a7f497388d1d2ae52751334b17a426a06836704f9 | 0.051 | 0.044 | [5.720703125, 7.45703125, 8.830078125] | [5.720703125, 7.45703125, 8.830078125] | 13273 | 1000 | 24 |
| 100,000 | 2518234 | 1 | e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca | 0.074 | 0.044 | [5.66650390625, 7.59130859375, 8.3818359375] | [5.66650390625, 7.59130859375, 8.3818359375] | 26870 | 1000 | 24 |

| Rows | Path | Ingest (s) | Boundary | Source registration (s) | Run order | Load before | Load after | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | Nabedra OLAP | 0.676 | ORM create + read/decode local Parquet + acknowledged inserts | — | 1 | [5.5771484375, 8.70361328125, 9.55908203125] | [9.1142578125, 8.22265625, 9.126953125] | error |
| 50,000 | Nabedra OLAP | 5.636 | ORM create + read/decode local Parquet + acknowledged inserts | — | 2 | [5.720703125, 7.45703125, 8.830078125] | [11.298828125, 8.6904296875, 8.7744140625] | error |
| 100,000 | Nabedra OLAP | — | — | — | 3 | [5.66650390625, 7.59130859375, 8.3818359375] | [5.29248046875, 7.4814453125, 8.341796875] | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded) |

## Measurement boundaries

Query latency covers full Python result materialization. First execution follows setup, with the engine running and system caches left intact.

Closed-loop throughput counts correct completions inside the measurement window. See the attempt, error and drain counts alongside the percentiles. Start and end load columns give the 1-, 5- and 15-minute system averages. Peak one-minute load is the largest sampled value during client setup, the window and drain. It can include benchmark CPU use and other host work.


## Shared sizes

### 10,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 73.004 | 63.514 | 72.416 | 12 | ok |
| Nabedra OLAP | Filter + count | 75.279 | 62.998 | 71.299 | 12 | ok |
| Nabedra OLAP | Filter + top N | 80.241 | 63.993 | 74.974 | 12 | ok |
| Nabedra OLAP | Filter + projection | 73.984 | 67.583 | 75.738 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | 63.551 | 64.840 | 71.275 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 949 | 948 | 0 | 1 | 15.800 | 61.743 | 77.068 | 95.023 | [5.21044921875, 8.57568359375, 9.5126953125] | [4.40771484375, 7.7392578125, 9.1650390625] | 5.210 | ok |
| Nabedra OLAP | 8 | 60 | 6561 | 5599 | 954 | 8 | 93.317 | 81.501 | 124.830 | 149.599 | [4.40771484375, 7.7392578125, 9.1650390625] | [7.95263671875, 8.14208984375, 9.2138671875] | 7.95 (above threshold) | error (954 OverloadedError: request replica capacity exhausted) |
| Nabedra OLAP | 32 | 60 | 7575 | 5655 | 1888 | 32 | 94.250 | 335.174 | 398.882 | 435.341 | [5.61474609375, 7.56689453125, 8.98779296875] | [9.1142578125, 8.22265625, 9.126953125] | 9.11 (above threshold) | error (1,888 OverloadedError: request replica capacity exhausted) |

**Query types with failed attempts**

| Path | Clients | Query | Correct in window | Failed attempts | Late correct |
| --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 8 | Point lookup | 1638 | 1 | 1 |
| Nabedra OLAP | 8 | Filter + top N | 1635 | 1 | 6 |
| Nabedra OLAP | 8 | Filter + projection | 686 | 952 | 0 |
| Nabedra OLAP | 32 | Filter + projection | 0 | 1888 | 0 |

### 50,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 148.225 | 144.352 | 157.079 | 12 | ok |
| Nabedra OLAP | Filter + count | 160.599 | 142.478 | 151.241 | 12 | ok |
| Nabedra OLAP | Filter + top N | 170.029 | 155.023 | 176.714 | 12 | ok |
| Nabedra OLAP | Filter + projection | 166.729 | 157.441 | 167.719 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | 156.500 | 151.667 | 169.566 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 393 | 392 | 0 | 1 | 6.533 | 151.889 | 178.785 | 188.225 | [5.47607421875, 7.76611328125, 8.73095703125] | [4.71240234375, 7.1123046875, 8.4423828125] | 5.476 | ok |
| Nabedra OLAP | 8 | 60 | 1104 | 1095 | 1 | 8 | 18.250 | 384.300 | 855.385 | 1,265.123 | [4.71240234375, 7.1123046875, 8.4423828125] | [10.82421875, 8.39453125, 8.7998046875] | 10.82 (above threshold) | error (1 OverloadedError: request replica capacity exhausted) |
| Nabedra OLAP | 32 | 60 | 1385 | 1133 | 220 | 32 | 18.883 | 1,615.466 | 2,267.060 | 2,566.313 | [5.83642578125, 7.47998046875, 8.423828125] | [11.298828125, 8.6904296875, 8.7744140625] | 11.30 (above threshold) | error (217 OverloadedError: request replica capacity exhausted, 3 TransportError: Response lost during HTTP I/O) |

**Query types with failed attempts**

| Path | Clients | Query | Correct in window | Failed attempts | Late correct |
| --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 8 | Filter + projection | 271 | 1 | 4 |
| Nabedra OLAP | 32 | Filter + top N | 330 | 3 | 18 |
| Nabedra OLAP | 32 | Filter + projection | 120 | 217 | 4 |

### 100,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | All | — | — | — | 0 | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded) |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | — | — | — | — | — | — | — | — | — | — | — | — | — | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded) |

[Raw concurrency latency samples](latencies.jsonl.gz)

## Charts

![Warm query median and p95 latency by path and row count](latency.png)

![Correct completed queries per second by client count and row count](throughput.png)
