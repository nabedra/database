# OLAP dashboard benchmark results

Started `2026-12-01T05:21:47+01:00`. Finished `2026-12-01T05:31:41+01:00`.

Nabedra source revision `2032319d5f172e32b41280b2c85e2b989b638487`. Run status **complete with errors**.

[Machine-readable results](results.json)

## Nabedra errors

| Mix | Rows | Phase | Count | Class and message |
| --- | --- | --- | --- | --- |
| A+B | 100,000 | 32 clients | 3 | LimitExceededError: worker resource limit exceeded |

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
| nabedra | {"binary_sha256": "9be628cc8d33f6db43cc8081911182fa976bc862245c126ba470bf247487c1d2", "build": "cargo-slot build --release --locked -j 4", "features": "default (olap,s3)", "orm": "0.3.0", "orm_git_sha": "2032319d5f172e32b41280b2c85e2b989b638487", "orm_python_tree_sha256": "72fad0c16ea83f69b40ed3b198e72b3608b8cd5d09542f6043a539126861d9f1", "partition_mib": 64, "server": "nabedra-db 0.3.0 olap", "source_checkout_rustc": "rustc 1.94.1 (e408947bf 2026-03-25)", "source_parents": ["96f63740eba5ea3a0ebd1ee727ad7b23fa2b5c35", "0857b9b01c8aee470036edb1d48a781214fa13ce"], "source_tree": "0a77c6c4eb685c99db8b17c99e0f2747cd4e02b5", "task_memory_mib": 512} |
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
| 10,000 | 237502 | 1 | 90674e7e81477651218996c13e75f277d447a4a3865107f6a80ee93d9d65712e | 0.047 | 0.018 | [3.8994140625, 2.86181640625, 1.8759765625] | [3.8994140625, 2.86181640625, 1.8759765625] | 2602 | 1000 | 24 |
| 50,000 | 1211952 | 1 | 04c0d50818df18059a771d0a7f497388d1d2ae52751334b17a426a06836704f9 | 0.036 | 0.036 | [1.1474609375, 2.0009765625, 1.71533203125] | [1.1474609375, 2.0009765625, 1.71533203125] | 13273 | 1000 | 24 |
| 100,000 | 2518234 | 1 | e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca | 0.061 | 0.039 | [1.564453125, 1.818359375, 1.705078125] | [1.564453125, 1.818359375, 1.705078125] | 26870 | 1000 | 24 |

| Rows | Path | Ingest (s) | Boundary | Source registration (s) | Run order | Load before | Load after | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | Nabedra OLAP | 0.663 | ORM create + read/decode local Parquet + acknowledged inserts | — | 1 | [3.8994140625, 2.86181640625, 1.8759765625] | [1.1474609375, 2.0009765625, 1.71533203125] | ok |
| 50,000 | Nabedra OLAP | 4.031 | ORM create + read/decode local Parquet + acknowledged inserts | — | 2 | [1.1474609375, 2.0009765625, 1.71533203125] | [1.564453125, 1.818359375, 1.705078125] | ok |
| 100,000 | Nabedra OLAP | 8.491 | ORM create + read/decode local Parquet + acknowledged inserts | — | 3 | [1.564453125, 1.818359375, 1.705078125] | [4.3505859375, 2.96240234375, 2.17236328125] | error |

## Measurement boundaries

Query latency covers full Python result materialization. First execution follows setup, with the engine running and system caches left intact.

Closed-loop throughput counts correct completions inside the measurement window. See the attempt, error and drain counts alongside the percentiles. Start and end load columns give the 1-, 5- and 15-minute system averages. Peak one-minute load is the largest sampled value during client setup, the window and drain. It can include benchmark CPU use and other host work.


## Shared sizes

### 10,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 61.170 | 58.379 | 68.259 | 12 | ok |
| Nabedra OLAP | Filter + count | 69.872 | 60.604 | 66.400 | 12 | ok |
| Nabedra OLAP | Filter + top N | 67.602 | 64.000 | 70.746 | 12 | ok |
| Nabedra OLAP | Filter + projection | 63.121 | 62.199 | 74.060 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | 63.209 | 61.975 | 70.369 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 977 | 976 | 0 | 1 | 16.267 | 60.594 | 73.076 | 80.494 | [3.7470703125, 2.84716796875, 1.876953125] | [2.00732421875, 2.50927734375, 1.818359375] | 3.747 | ok |
| Nabedra OLAP | 8 | 60 | 1022 | 1014 | 0 | 8 | 16.900 | 467.467 | 526.460 | 545.868 | [2.00732421875, 2.50927734375, 1.818359375] | [1.44287109375, 2.248046875, 1.77099609375] | 2.007 | ok |
| Nabedra OLAP | 32 | 60 | 1040 | 1008 | 0 | 32 | 16.800 | 1,897.698 | 2,050.757 | 2,079.854 | [1.44287109375, 2.248046875, 1.77099609375] | [1.1474609375, 2.0009765625, 1.71533203125] | 1.443 | ok |

### 50,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 104.858 | 142.762 | 181.577 | 12 | ok |
| Nabedra OLAP | Filter + count | 186.029 | 162.766 | 186.938 | 12 | ok |
| Nabedra OLAP | Filter + top N | 182.350 | 187.506 | 227.940 | 12 | ok |
| Nabedra OLAP | Filter + projection | 200.407 | 169.644 | 193.851 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | 178.959 | 173.523 | 186.503 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 358 | 357 | 0 | 1 | 5.950 | 170.567 | 196.738 | 214.616 | [1.2744140625, 1.98486328125, 1.71484375] | [1.44482421875, 1.8994140625, 1.703125] | 1.445 | ok |
| Nabedra OLAP | 8 | 60 | 369 | 361 | 0 | 8 | 6.017 | 1,325.746 | 1,422.691 | 1,473.804 | [1.44482421875, 1.8994140625, 1.703125] | [1.69140625, 1.88916015625, 1.71484375] | 1.691 | ok |
| Nabedra OLAP | 32 | 60 | 401 | 369 | 0 | 32 | 6.150 | 5,182.000 | 5,385.015 | 5,426.174 | [1.69140625, 1.88916015625, 1.71484375] | [1.564453125, 1.818359375, 1.705078125] | 1.760 | ok |

### 100,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 94.986 | 113.605 | 130.900 | 12 | ok |
| Nabedra OLAP | Filter + count | 129.919 | 122.836 | 154.095 | 12 | ok |
| Nabedra OLAP | Filter + top N | 136.854 | 126.195 | 164.001 | 12 | ok |
| Nabedra OLAP | Filter + projection | 138.650 | 131.606 | 141.799 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | 115.204 | 131.865 | 161.185 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 479 | 478 | 0 | 1 | 7.967 | 123.202 | 152.796 | 163.253 | [2.08203125, 1.91357421875, 1.7392578125] | [3.08349609375, 2.2099609375, 1.85107421875] | 3.091 | ok |
| Nabedra OLAP | 8 | 60 | 492 | 484 | 0 | 8 | 8.067 | 989.561 | 1,090.080 | 1,112.646 | [3.08349609375, 2.2099609375, 1.85107421875] | [3.83837890625, 2.55908203125, 1.9931640625] | 3.838 | ok |
| Nabedra OLAP | 32 | 60 | 517 | 482 | 3 | 32 | 8.033 | 3,986.139 | 4,190.079 | 4,295.033 | [3.83837890625, 2.55908203125, 1.9931640625] | [4.3505859375, 2.96240234375, 2.17236328125] | 4.362 | error (3 LimitExceededError: worker resource limit exceeded) |

**Query types with failed attempts**

| Path | Clients | Query | Correct in window | Failed attempts | Late correct |
| --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 32 | Point lookup | 96 | 1 | 8 |
| Nabedra OLAP | 32 | Filter + top N | 97 | 1 | 4 |
| Nabedra OLAP | 32 | Grouped aggregates | 97 | 1 | 4 |

[Raw concurrency latency samples](latencies.jsonl.gz)

## Charts

![Warm query median and p95 latency by path and row count](latency.png)

![Correct completed queries per second by client count and row count](throughput.png)
