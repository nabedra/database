# OLAP dashboard benchmark results

Started `2026-12-01T05:11:44+01:00`. Finished `2026-12-01T05:21:45+01:00`.

Nabedra source revision `2032319d5f172e32b41280b2c85e2b989b638487`. Run status **complete with errors**.

[Machine-readable results](results.json)

## Nabedra errors

| Mix | Rows | Phase | Count | Class and message |
| --- | --- | --- | --- | --- |
| A | 100,000 | 32 clients | 3 | LimitExceededError: worker resource limit exceeded |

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
| 10,000 | 237502 | 1 | 90674e7e81477651218996c13e75f277d447a4a3865107f6a80ee93d9d65712e | 0.057 | 0.021 | [5.94580078125, 3.10986328125, 1.42138671875] | [5.94580078125, 3.10986328125, 1.42138671875] | 2602 | 1000 | 24 |
| 50,000 | 1211952 | 1 | 04c0d50818df18059a771d0a7f497388d1d2ae52751334b17a426a06836704f9 | 0.031 | 0.026 | [1.31103515625, 2.15185546875, 1.3515625] | [1.31103515625, 2.15185546875, 1.3515625] | 13273 | 1000 | 24 |
| 100,000 | 2518234 | 1 | e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca | 0.068 | 0.034 | [1.7666015625, 1.90966796875, 1.40771484375] | [1.7666015625, 1.90966796875, 1.40771484375] | 26870 | 1000 | 24 |

| Rows | Path | Ingest (s) | Boundary | Source registration (s) | Run order | Load before | Load after | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | Nabedra OLAP | 0.686 | ORM create + read/decode local Parquet + acknowledged inserts | — | 1 | [5.94580078125, 3.10986328125, 1.42138671875] | [1.31103515625, 2.15185546875, 1.3515625] | ok |
| 50,000 | Nabedra OLAP | 4.092 | ORM create + read/decode local Parquet + acknowledged inserts | — | 2 | [1.31103515625, 2.15185546875, 1.3515625] | [1.7666015625, 1.90966796875, 1.40771484375] | ok |
| 100,000 | Nabedra OLAP | 8.564 | ORM create + read/decode local Parquet + acknowledged inserts | — | 3 | [1.7666015625, 1.90966796875, 1.40771484375] | [3.8994140625, 2.86181640625, 1.8759765625] | error |

## Measurement boundaries

Query latency covers full Python result materialization. First execution follows setup, with the engine running and system caches left intact.

Closed-loop throughput counts correct completions inside the measurement window. See the attempt, error and drain counts alongside the percentiles. Start and end load columns give the 1-, 5- and 15-minute system averages. Peak one-minute load is the largest sampled value during client setup, the window and drain. It can include benchmark CPU use and other host work.


## Shared sizes

### 10,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 77.196 | 59.772 | 67.895 | 12 | ok |
| Nabedra OLAP | Filter + count | 67.856 | 63.995 | 71.347 | 12 | ok |
| Nabedra OLAP | Filter + top N | 70.711 | 69.822 | 78.947 | 12 | ok |
| Nabedra OLAP | Filter + projection | 70.429 | 63.863 | 74.046 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | 67.838 | 66.923 | 76.506 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 955 | 954 | 0 | 1 | 15.900 | 62.086 | 75.564 | 81.468 | [5.54931640625, 3.07470703125, 1.4189453125] | [2.66552734375, 2.69482421875, 1.390625] | 5.549 | ok |
| Nabedra OLAP | 8 | 60 | 1013 | 1005 | 0 | 8 | 16.750 | 471.853 | 524.271 | 537.109 | [2.66552734375, 2.69482421875, 1.390625] | [1.74072265625, 2.416015625, 1.373046875] | 2.666 | ok |
| Nabedra OLAP | 32 | 60 | 1052 | 1020 | 0 | 32 | 17.000 | 1,864.683 | 2,021.083 | 2,087.650 | [1.74072265625, 2.416015625, 1.373046875] | [1.31103515625, 2.15185546875, 1.3515625] | 1.741 | ok |

### 50,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 97.190 | 148.220 | 166.145 | 12 | ok |
| Nabedra OLAP | Filter + count | 180.105 | 160.013 | 175.400 | 12 | ok |
| Nabedra OLAP | Filter + top N | 230.058 | 173.886 | 191.714 | 12 | ok |
| Nabedra OLAP | Filter + projection | 180.023 | 170.307 | 185.538 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | 164.603 | 177.487 | 194.018 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 360 | 359 | 0 | 1 | 5.983 | 168.504 | 193.784 | 223.331 | [1.2412109375, 2.0947265625, 1.345703125] | [1.44287109375, 1.99755859375, 1.36328125] | 1.443 | ok |
| Nabedra OLAP | 8 | 60 | 375 | 367 | 0 | 8 | 6.117 | 1,307.010 | 1,412.365 | 1,441.390 | [1.44287109375, 1.99755859375, 1.36328125] | [1.5869140625, 1.93994140625, 1.3828125] | 1.638 | ok |
| Nabedra OLAP | 32 | 60 | 398 | 366 | 0 | 32 | 6.100 | 5,201.533 | 5,448.293 | 5,540.906 | [1.5869140625, 1.93994140625, 1.3828125] | [1.7666015625, 1.90966796875, 1.40771484375] | 1.767 | ok |

### 100,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 123.506 | 119.406 | 136.742 | 12 | ok |
| Nabedra OLAP | Filter + count | 143.112 | 125.149 | 141.101 | 12 | ok |
| Nabedra OLAP | Filter + top N | 147.944 | 127.483 | 148.064 | 12 | ok |
| Nabedra OLAP | Filter + projection | 153.232 | 136.837 | 160.894 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | 110.714 | 125.224 | 150.415 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 472 | 471 | 0 | 1 | 7.850 | 125.141 | 151.976 | 162.620 | [1.8583984375, 1.9169921875, 1.42041015625] | [2.43603515625, 2.08349609375, 1.509765625] | 2.792 | ok |
| Nabedra OLAP | 8 | 60 | 495 | 487 | 0 | 8 | 8.117 | 985.426 | 1,043.283 | 1,067.689 | [2.43603515625, 2.08349609375, 1.509765625] | [3.7197265625, 2.52392578125, 1.69873046875] | 3.720 | ok |
| Nabedra OLAP | 32 | 60 | 517 | 482 | 3 | 32 | 8.033 | 3,971.131 | 4,187.825 | 4,239.495 | [3.7197265625, 2.52392578125, 1.69873046875] | [3.8994140625, 2.86181640625, 1.8759765625] | 4.644 | error (3 LimitExceededError: worker resource limit exceeded) |

**Query types with failed attempts**

| Path | Clients | Query | Correct in window | Failed attempts | Late correct |
| --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 32 | Point lookup | 118 | 2 | 10 |
| Nabedra OLAP | 32 | Filter + projection | 121 | 1 | 9 |

[Raw concurrency latency samples](latencies.jsonl.gz)

## Charts

![Warm query median and p95 latency by path and row count](latency.png)

![Correct completed queries per second by client count and row count](throughput.png)
