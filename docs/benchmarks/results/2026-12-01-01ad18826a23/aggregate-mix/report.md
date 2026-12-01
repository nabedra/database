# OLAP dashboard benchmark results

Started `2026-12-01T01:15:58+01:00`. Finished `2026-12-01T01:32:05+01:00`.

Nabedra source revision `01ad18826a23777b3e7fbb3180b0a3f06c858c65`. Run status **complete with errors**.

[Machine-readable results](results.json)

## Errors on main

| Rows | Task budget | Clients | Started | Correct in window | Failed attempts | Late correct | Error class and count |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 512 MiB | 1 | 925 | 924 | 0 | 1 | — |
| 10,000 | 512 MiB | 8 | 7928 | 6057 | 1863 | 8 | 1,863 OverloadedError: request replica capacity exhausted |
| 10,000 | 512 MiB | 32 | 10201 | 6097 | 4072 | 32 | 4,072 OverloadedError: request replica capacity exhausted |
| 50,000 | 512 MiB | 1 | 418 | 417 | 0 | 1 | — |
| 50,000 | 512 MiB | 8 | 1341 | 1293 | 40 | 8 | 40 OverloadedError: request replica capacity exhausted |
| 50,000 | 512 MiB | 32 | 1228 | 860 | 336 | 32 | 336 OverloadedError: request replica capacity exhausted |
| 100,000 | 512 MiB | — | — | — | — | — | RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded |
| 100,000 | 1 GiB | 1 | 210 | 209 | 0 | 1 | — |
| 100,000 | 1 GiB | 8 | 288 | 267 | 13 | 8 | 13 OverloadedError: worker memory is temporarily unavailable |
| 100,000 | 1 GiB | 32 | 505 | 337 | 139 | 29 | 127 OverloadedError: request replica capacity exhausted, 12 OverloadedError: worker memory is temporarily unavailable |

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
| nabedra-1gib | {"binary_sha256": "6bca0fecd0209198b93aed8e70f62bd4ebdaabe380d34bea0f893fda3641984b", "build": "cargo-slot build --release --locked -j 4", "features": "default (olap,s3)", "orm": "0.3.0", "orm_git_sha": "01ad18826a23777b3e7fbb3180b0a3f06c858c65", "orm_python_tree_sha256": "60276466728b2853378d14d7c21c8e6ef4057c444e2e50bd1c5d7c4920c625a0", "partition_mib": 64, "server": "nabedra-db 0.3.0 olap", "source_checkout_rustc": "rustc 1.94.1 (e408947bf 2026-03-25)", "source_parents": ["147ab9aeb191dfb13f3f50ae74ed29a8f3594991", "8c202938f515e18b097742ef9ddca4ed19d0b99f"], "source_tree": "30b7f0619866412d955d90d265db4a6a321d4d10", "task_memory_mib": 1024} |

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
| load_poll_seconds | 3 |
| load_gate_for_parquet_preparation | True |
| concurrency_seconds | 60 |
| concurrency_repeats | 1 |
| concurrent_clients | [1, 8, 32] |
| client_setup | serial before window |
| mix | a+b |
| query_group | all |
| latency_only | False |
| nabedra_max_rows | 100000 |
| nabedra_max_table_bytes | 67108864 |
| nabedra_max_collect_rows | 10000 |
| nabedra_insert_batch_rows | 10000 |
| nabedra_task_memory_mib | {"nabedra": 512, "nabedra-1gib": 1024} |
| nabedra_http_timeout_seconds | 30 |
| nabedra_1gib_policy | only after stock ingest fails when both profiles are selected |
| object_store_topology | local RustFS; standalone Nabedra serve with direct path-style S3 |
| http_proxy_configured | False |
| latency_boundary | query construction to full materialization as Python tuples |
| cold_boundary | first observed execution after setup, without cache flushing |

## Data preparation and ingestion

The shared source has a separate generation and upload cost. Per-path ingest times cover the boundary named in the table.

| Rows | Parquet bytes | Files | Dataset SHA-256 | Generate (s) | Upload (s) | Generation start load | Upload start load | Count matches | Projection rows | Aggregate groups |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 237502 | 1 | 90674e7e81477651218996c13e75f277d447a4a3865107f6a80ee93d9d65712e | 0.045 | 0.025 | [5.71435546875, 7.666015625, 8.2080078125] | [5.71435546875, 7.666015625, 8.2080078125] | 2602 | 1000 | 24 |
| 50,000 | 1211952 | 1 | 04c0d50818df18059a771d0a7f497388d1d2ae52751334b17a426a06836704f9 | 0.032 | 0.029 | [5.6865234375, 6.9189453125, 7.763671875] | [5.6865234375, 6.9189453125, 7.763671875] | 13273 | 1000 | 24 |
| 100,000 | 2518234 | 1 | e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca | 0.063 | 0.035 | [5.85009765625, 7.96533203125, 7.92822265625] | [5.85009765625, 7.96533203125, 7.92822265625] | 26870 | 1000 | 24 |

| Rows | Path | Ingest (s) | Boundary | Source registration (s) | Run order | Load before | Load after | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | Nabedra OLAP | 0.806 | ORM create + read/decode local Parquet + acknowledged inserts | — | 1 | [5.71435546875, 7.666015625, 8.2080078125] | [9.0439453125, 7.6025390625, 8.0087890625] | error |
| 50,000 | Nabedra OLAP | 4.254 | ORM create + read/decode local Parquet + acknowledged inserts | — | 2 | [5.6865234375, 6.9189453125, 7.763671875] | [15.2529296875, 9.62060546875, 8.42333984375] | error |
| 100,000 | Nabedra OLAP | — | — | — | 3 | [5.85009765625, 7.96533203125, 7.92822265625] | [5.46142578125, 7.849609375, 7.890625] | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded) |
| 100,000 | Nabedra OLAP (1 GiB task) | 11.063 | ORM create + read/decode local Parquet + acknowledged inserts | — | 4 | [5.46142578125, 7.849609375, 7.890625] | [5.48583984375, 6.15673828125, 7.142578125] | error |

## Measurement boundaries

Query latency covers full Python result materialization. First execution follows setup, with the engine running and system caches left intact.

Closed-loop throughput counts correct completions inside the measurement window. See the attempt, error and drain counts alongside the percentiles. Start and end load columns give the 1-, 5- and 15-minute system averages. Peak one-minute load is the largest sampled value during client setup, the window and drain. It can include benchmark CPU use and other host work.


## Shared sizes

### 10,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 65.868 | 58.312 | 66.980 | 12 | ok |
| Nabedra OLAP | Filter + count | 63.609 | 61.707 | 82.438 | 12 | ok |
| Nabedra OLAP | Filter + top N | 74.738 | 64.863 | 75.456 | 12 | ok |
| Nabedra OLAP | Filter + projection | 79.175 | 63.759 | 70.935 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | 67.535 | 62.996 | 65.926 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 925 | 924 | 0 | 1 | 15.400 | 64.464 | 76.063 | 84.306 | [5.49658203125, 7.58837890625, 8.1796875] | [3.50244140625, 6.6298828125, 7.8115234375] | 5.497 | ok |
| Nabedra OLAP | 8 | 60 | 7928 | 6057 | 1863 | 8 | 100.950 | 75.087 | 109.724 | 133.370 | [3.50244140625, 6.6298828125, 7.8115234375] | [7.43798828125, 7.2470703125, 7.95458984375] | 7.56 (above threshold) | error (1,863 OverloadedError: request replica capacity exhausted) |
| Nabedra OLAP | 32 | 60 | 10201 | 6097 | 4072 | 32 | 101.617 | 304.134 | 378.930 | 423.471 | [5.60986328125, 6.841796875, 7.80517578125] | [9.0439453125, 7.6025390625, 8.0087890625] | 9.04 (above threshold) | error (4,072 OverloadedError: request replica capacity exhausted) |

**Query types with failed attempts**

| Path | Clients | Query | Correct in window | Failed attempts | Late correct |
| --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 8 | Point lookup | 1579 | 6 | 2 |
| Nabedra OLAP | 8 | Filter + count | 1580 | 3 | 4 |
| Nabedra OLAP | 8 | Filter + top N | 1576 | 7 | 2 |
| Nabedra OLAP | 8 | Filter + projection | 678 | 906 | 0 |
| Nabedra OLAP | 8 | Grouped aggregates | 644 | 941 | 0 |
| Nabedra OLAP | 32 | Filter + projection | 0 | 2033 | 0 |
| Nabedra OLAP | 32 | Grouped aggregates | 0 | 2039 | 0 |

### 50,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 114.923 | 139.689 | 147.297 | 12 | ok |
| Nabedra OLAP | Filter + count | 147.192 | 138.393 | 147.218 | 12 | ok |
| Nabedra OLAP | Filter + top N | 152.616 | 145.259 | 153.676 | 12 | ok |
| Nabedra OLAP | Filter + projection | 162.405 | 140.357 | 149.674 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | 129.128 | 144.260 | 156.020 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 418 | 417 | 0 | 1 | 6.950 | 142.348 | 170.730 | 200.040 | [5.3466796875, 6.8056640625, 7.71728515625] | [4.09521484375, 6.18505859375, 7.4453125] | 5.347 | ok |
| Nabedra OLAP | 8 | 60 | 1341 | 1293 | 40 | 8 | 21.550 | 330.083 | 727.918 | 1,050.866 | [4.09521484375, 6.18505859375, 7.4453125] | [8.56005859375, 7.10791015625, 7.68603515625] | 8.56 (above threshold) | error (40 OverloadedError: request replica capacity exhausted) |
| Nabedra OLAP | 32 | 60 | 1228 | 860 | 336 | 32 | 14.333 | 2,236.029 | 3,139.815 | 3,694.107 | [5.6083984375, 7.2109375, 7.6220703125] | [15.2529296875, 9.62060546875, 8.42333984375] | 15.25 (above threshold) | error (336 OverloadedError: request replica capacity exhausted) |

**Query types with failed attempts**

| Path | Clients | Query | Correct in window | Failed attempts | Late correct |
| --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 8 | Filter + projection | 247 | 19 | 2 |
| Nabedra OLAP | 8 | Grouped aggregates | 244 | 21 | 2 |
| Nabedra OLAP | 32 | Filter + projection | 74 | 165 | 4 |
| Nabedra OLAP | 32 | Grouped aggregates | 71 | 171 | 3 |

### 100,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | All | — | — | — | 0 | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded) |
| Nabedra OLAP (1 GiB task) | Point lookup | 274.710 | 265.291 | 288.525 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Filter + count | 324.514 | 285.193 | 303.311 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Filter + top N | 309.741 | 305.751 | 342.291 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Filter + projection | 270.084 | 291.365 | 336.973 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Grouped aggregates | 282.559 | 289.746 | 355.723 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | — | — | — | — | — | — | — | — | — | — | — | — | — | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded) |
| Nabedra OLAP (1 GiB task) | 1 | 60 | 210 | 209 | 0 | 1 | 3.483 | 283.332 | 329.305 | 356.743 | [3.90576171875, 7.24169921875, 7.6865234375] | [2.68115234375, 6.28369140625, 7.328125] | 3.906 | ok |
| Nabedra OLAP (1 GiB task) | 8 | 60 | 288 | 267 | 13 | 8 | 4.450 | 1,265.983 | 3,273.061 | 4,604.849 | [2.68115234375, 6.28369140625, 7.328125] | [4.81787109375, 6.244140625, 7.2470703125] | 4.818 | error (13 OverloadedError: worker memory is temporarily unavailable) |
| Nabedra OLAP (1 GiB task) | 32 | 60 | 505 | 337 | 139 | 29 | 5.617 | 5,124.464 | 7,423.295 | 8,663.457 | [4.81787109375, 6.244140625, 7.2470703125] | [5.48583984375, 6.15673828125, 7.142578125] | 5.529 | error (127 OverloadedError: request replica capacity exhausted, 12 OverloadedError: worker memory is temporarily unavailable) |

**Query types with failed attempts**

| Path | Clients | Query | Correct in window | Failed attempts | Late correct |
| --- | --- | --- | --- | --- | --- |
| Nabedra OLAP (1 GiB task) | 8 | Filter + top N | 50 | 6 | 2 |
| Nabedra OLAP (1 GiB task) | 8 | Filter + projection | 55 | 2 | 0 |
| Nabedra OLAP (1 GiB task) | 8 | Grouped aggregates | 50 | 5 | 3 |
| Nabedra OLAP (1 GiB task) | 32 | Filter + top N | 82 | 9 | 12 |
| Nabedra OLAP (1 GiB task) | 32 | Filter + projection | 30 | 63 | 2 |
| Nabedra OLAP (1 GiB task) | 32 | Grouped aggregates | 29 | 67 | 2 |

[Raw concurrency latency samples](latencies.jsonl.gz)

## Charts

![Warm query median and p95 latency by path and row count](latency.png)

![Correct completed queries per second by client count and row count](throughput.png)
