# OLAP dashboard benchmark results

Started `2026-12-01T01:07:25+01:00`. Finished `2026-12-01T01:15:56+01:00`.

Nabedra source revision `01ad18826a23777b3e7fbb3180b0a3f06c858c65`. Run status **complete with errors**.

[Machine-readable results](results.json)

## Errors on main

| Rows | Task budget | Clients | Started | Correct in window | Failed attempts | Late correct | Error class and count |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 100,000 | 1 GiB | 1 | 160 | 159 | 0 | 1 | — |
| 100,000 | 1 GiB | 8 | 226 | 207 | 13 | 6 | 13 OverloadedError: worker memory is temporarily unavailable |
| 100,000 | 1 GiB | 32 | 420 | 341 | 48 | 31 | 36 OverloadedError: request replica capacity exhausted, 12 OverloadedError: worker memory is temporarily unavailable |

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
| nabedra | {"binary_sha256": "6bca0fecd0209198b93aed8e70f62bd4ebdaabe380d34bea0f893fda3641984b", "build": "cargo-slot build --release --locked -j 4", "features": "default (olap,s3)", "orm": "0.3.0", "orm_git_sha": "01ad18826a23777b3e7fbb3180b0a3f06c858c65", "orm_python_tree_sha256": "60276466728b2853378d14d7c21c8e6ef4057c444e2e50bd1c5d7c4920c625a0", "server": "nabedra-db 0.3.0 olap", "source_checkout_rustc": "rustc 1.94.1 (e408947bf 2026-03-25)", "source_parents": ["147ab9aeb191dfb13f3f50ae74ed29a8f3594991", "8c202938f515e18b097742ef9ddca4ed19d0b99f"], "source_tree": "30b7f0619866412d955d90d265db4a6a321d4d10"} |
| docker_server | 29.1.3 |
| nabedra-1gib | {"binary_sha256": "6bca0fecd0209198b93aed8e70f62bd4ebdaabe380d34bea0f893fda3641984b", "build": "cargo-slot build --release --locked -j 4", "features": "default (olap,s3)", "orm": "0.3.0", "orm_git_sha": "01ad18826a23777b3e7fbb3180b0a3f06c858c65", "orm_python_tree_sha256": "60276466728b2853378d14d7c21c8e6ef4057c444e2e50bd1c5d7c4920c625a0", "partition_mib": 64, "server": "nabedra-db 0.3.0 olap", "source_checkout_rustc": "rustc 1.94.1 (e408947bf 2026-03-25)", "source_parents": ["147ab9aeb191dfb13f3f50ae74ed29a8f3594991", "8c202938f515e18b097742ef9ddca4ed19d0b99f"], "source_tree": "30b7f0619866412d955d90d265db4a6a321d4d10", "task_memory_mib": 1024} |

### Configuration

| Field | Recorded value |
| --- | --- |
| engines | ["nabedra-1gib"] |
| sizes | [100000] |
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
| nabedra_1gib_policy | only after stock ingest fails when both profiles are selected |
| object_store_topology | local RustFS; standalone Nabedra serve with direct path-style S3 |
| http_proxy_configured | False |
| latency_boundary | query construction to full materialization as Python tuples |
| cold_boundary | first observed execution after setup, without cache flushing |

## Data preparation and ingestion

The shared source has a separate generation and upload cost. Per-path ingest times cover the boundary named in the table.

| Rows | Parquet bytes | Files | Dataset SHA-256 | Generate (s) | Upload (s) | Generation start load | Upload start load | Count matches | Projection rows | Aggregate groups |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100,000 | 2518234 | 1 | e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca | 0.187 | 0.081 | [3.85498046875, 6.81396484375, 8.07861328125] | [3.85498046875, 6.81396484375, 8.07861328125] | 26870 | 1000 | 24 |

| Rows | Path | Ingest (s) | Boundary | Source registration (s) | Run order | Load before | Load after | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100,000 | Nabedra OLAP (1 GiB task) | 14.085 | ORM create + read/decode local Parquet + acknowledged inserts | — | 1 | [3.85498046875, 6.81396484375, 8.07861328125] | [6.9697265625, 7.9931640625, 8.32080078125] | error |

## Measurement boundaries

Query latency covers full Python result materialization. First execution follows setup, with the engine running and system caches left intact.

Closed-loop throughput counts correct completions inside the measurement window. See the attempt, error and drain counts alongside the percentiles. Start and end load columns give the 1-, 5- and 15-minute system averages. Peak one-minute load is the largest sampled value during client setup, the window and drain. It can include benchmark CPU use and other host work.


## Shared sizes

### 100,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP (1 GiB task) | Point lookup | 270.929 | 274.724 | 391.031 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Filter + count | 314.113 | 296.869 | 432.358 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Filter + top N | 315.640 | 348.532 | 451.490 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Filter + projection | 283.017 | 287.325 | 442.330 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Grouped aggregates | 295.993 | 285.332 | 618.675 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP (1 GiB task) | 1 | 60 | 160 | 159 | 0 | 1 | 2.650 | 306.833 | 687.767 | 849.786 | [5.85546875, 6.96044921875, 8.046875] | [10.80810546875, 8.09619140625, 8.36474609375] | 10.81 (above threshold) | ok |
| Nabedra OLAP (1 GiB task) | 8 | 60 | 226 | 207 | 13 | 6 | 3.450 | 1,378.629 | 4,697.139 | 6,092.993 | [5.99951171875, 8.0341796875, 8.33642578125] | [12.9287109375, 9.47998046875, 8.80419921875] | 12.93 (above threshold) | error (13 OverloadedError: worker memory is temporarily unavailable) |
| Nabedra OLAP (1 GiB task) | 32 | 60 | 420 | 341 | 48 | 31 | 5.683 | 5,086.546 | 6,941.030 | 7,976.905 | [5.65283203125, 8.12939453125, 8.388671875] | [6.9697265625, 7.9931640625, 8.32080078125] | 6.97 (above threshold) | error (36 OverloadedError: request replica capacity exhausted, 12 OverloadedError: worker memory is temporarily unavailable) |

**Query types with failed attempts**

| Path | Clients | Query | Correct in window | Failed attempts | Late correct |
| --- | --- | --- | --- | --- | --- |
| Nabedra OLAP (1 GiB task) | 8 | Filter + top N | 49 | 5 | 5 |
| Nabedra OLAP (1 GiB task) | 8 | Filter + projection | 46 | 8 | 1 |
| Nabedra OLAP (1 GiB task) | 32 | Filter + top N | 90 | 6 | 9 |
| Nabedra OLAP (1 GiB task) | 32 | Filter + projection | 55 | 42 | 6 |

[Raw concurrency latency samples](latencies.jsonl.gz)

## Charts

![Warm query median and p95 latency by path and row count](latency.png)

![Correct completed queries per second by client count and row count](throughput.png)
