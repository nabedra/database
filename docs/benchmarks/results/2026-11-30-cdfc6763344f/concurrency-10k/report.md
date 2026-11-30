# OLAP dashboard benchmark results

Started `2026-11-30T20:35:16+01:00`. Finished `incomplete`.

Nabedra source revision `cdfc6763344f5c90dc7e8b0d897cf763a25fc81c`. Run status **checkpoint after 10k tier**.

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
| nabedra | {"binary_sha256": "83852d89ee79fd96e183fe7e3e1c89a76edfa60df4ccd31190f16091c58437d7", "build": "cargo-slot build --release --locked -j 4", "features": "default (olap,s3)", "orm": "0.2.2", "orm_git_sha": "cdfc6763344f5c90dc7e8b0d897cf763a25fc81c", "orm_python_tree_sha256": "83874b72d4ffef8c55baf95c6fadd4921f1f36f861a7319dde53fe29aeb60731", "partition_mib": 64, "server": "nabedra-db 0.1.1 olap", "source_checkout_rustc": "rustc 1.94.1 (e408947bf 2026-03-25)", "source_parents": ["b362f9f953fcdd9fc10003ef16fd66eeadd81db9", "0f557a7f2fea8e3a1659c06ecd5fa29b8c6223ab"], "source_tree": "89bf1fabb638dc94eb539816ac9687b0ba3a2031", "task_memory_mib": 512} |
| docker_server | 29.1.3 |
| clickhouse-s3 | {"clickhouse": "26.8.51.4", "clickhouse_client": "Python stdlib http.client (HTTP, JSONCompactEachRow)", "clickhouse_image": "clickhouse/clickhouse-server@sha256:a809e1bbf326ccc5fed77bf5ff3de1dbef3e7c2af9f9fbb3fbdca0a38455adc9"} |
| duckdb-local | {"duckdb": "2.0.1"} |
| polars-local | {"polars": "2.2.0"} |
| duckdb-s3 | {"duckdb": "2.0.1", "duckdb_httpfs_sha256": "b66f800b84197768a9cc4d65c293d824c94f37f04b3d640c970d2e79aad8f7b0"} |
| clickhouse-mergetree | {"clickhouse": "26.8.51.4", "clickhouse_client": "Python stdlib http.client (HTTP, JSONCompactEachRow)", "clickhouse_image": "clickhouse/clickhouse-server@sha256:a809e1bbf326ccc5fed77bf5ff3de1dbef3e7c2af9f9fbb3fbdca0a38455adc9"} |
| spark-s3 | {"aws_sdk": "2.29.52", "driver_heap_bytes": 1073741824, "hadoop": "3.4.2", "hadoop_aws": "3.4.2", "hadoop_native": false, "java": "17.0.21.1+2-1-26.04.1-Ubuntu", "java_vendor": "Ubuntu", "master": "local[*]", "py4j": "0.10.9.9", "s3_analytics_accelerator": "1.2.1", "scheduler": "FIFO", "source_binding": "shared schema and uncached global temporary view per dataset", "spark": "4.1.3", "task_parallelism": 8} |
| spark-local | {"aws_sdk": "2.29.52", "driver_heap_bytes": 1073741824, "hadoop": "3.4.2", "hadoop_aws": "3.4.2", "hadoop_native": false, "java": "17.0.21.1+2-1-26.04.1-Ubuntu", "java_vendor": "Ubuntu", "master": "local[*]", "py4j": "0.10.9.9", "s3_analytics_accelerator": "1.2.1", "scheduler": "FIFO", "source_binding": "shared schema and uncached global temporary view per dataset", "spark": "4.1.3", "task_parallelism": 8} |

### Configuration

| Field | Recorded value |
| --- | --- |
| engines | ["nabedra", "spark-local", "spark-s3", "duckdb-local", "duckdb-s3", "clickhouse-mergetree", "clickhouse-s3", "polars-local", "nabedra-1gib"] |
| sizes | [10000, 50000, 100000, 1000000, 10000000] |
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
| 10,000 | 237502 | 1 | 90674e7e81477651218996c13e75f277d447a4a3865107f6a80ee93d9d65712e | 0.050 | 8.234 | [5.732421875, 7.60546875, 8.392578125] | [5.732421875, 7.60546875, 8.392578125] | 2602 | 1000 | 24 |

| Rows | Path | Ingest (s) | Boundary | Source registration (s) | Run order | Load before | Load after | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | Nabedra OLAP | 0.877 | ORM create + read/decode local Parquet + acknowledged inserts | — | 1 | [5.853515625, 7.408203125, 8.25927734375] | [5.8095703125, 6.9345703125, 7.94970703125] | error |
| 10,000 | PySpark local | — | — | 0.033 | 8 | [5.93798828125, 9.19091796875, 9.64013671875] | [11.54443359375, 9.634765625, 9.5458984375] | ok |
| 10,000 | PySpark S3 | — | — | 3.030 | 7 | [5.80419921875, 9.47705078125, 9.869140625] | [16.8330078125, 11.24609375, 10.27490234375] | ok |
| 10,000 | DuckDB local | — | — | — | 3 | [5.9619140625, 10.7099609375, 9.966796875] | [16.46435546875, 12.06298828125, 10.56640625] | ok |
| 10,000 | DuckDB S3 | — | — | — | 5 | [5.6767578125, 8.83251953125, 9.64990234375] | [20.3525390625, 11.87548828125, 10.4931640625] | ok |
| 10,000 | ClickHouse MergeTree | 0.038 | CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet | — | 6 | [5.91748046875, 8.70947265625, 9.48388671875] | [21.36474609375, 11.90283203125, 10.38232421875] | ok |
| 10,000 | ClickHouse S3 | — | — | — | 2 | [5.8095703125, 6.9345703125, 7.94970703125] | [31.86572265625, 15.60009765625, 10.95458984375] | ok |
| 10,000 | Polars local | — | — | — | 4 | [5.76708984375, 10.20068359375, 10.287109375] | [16.22802734375, 10.7236328125, 10.22265625] | ok |

## Measurement boundaries

Query latency covers full Python result materialization. First execution follows setup, with the engine running and system caches left intact.

Closed-loop throughput counts correct completions inside the measurement window. See the attempt, error and drain counts alongside the percentiles. Start and end load columns give the 1-, 5- and 15-minute system averages. Peak one-minute load is the largest sampled value during client setup, the window and drain. It can include benchmark CPU use and other host work.


## Shared sizes

### 10,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 59.985 | 52.893 | 67.282 | 12 | ok |
| Nabedra OLAP | Filter + count | 57.896 | 54.767 | 62.303 | 12 | ok |
| Nabedra OLAP | Filter + top N | 60.548 | 57.410 | 66.289 | 12 | ok |
| Nabedra OLAP | Filter + projection | 75.040 | 59.416 | 72.910 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | — | — | — | 0 | pending (aggregate API absent at tested SHA) |
| PySpark local | Point lookup | 41.414 | 40.254 | 52.193 | 12 | ok |
| PySpark local | Filter + count | 44.404 | 42.818 | 46.701 | 12 | ok |
| PySpark local | Filter + top N | 95.940 | 34.713 | 47.211 | 12 | ok |
| PySpark local | Filter + projection | 62.480 | 32.414 | 59.485 | 12 | ok |
| PySpark local | Grouped aggregates | 201.853 | 74.886 | 84.731 | 12 | ok |
| PySpark S3 | Point lookup | 214.055 | 162.655 | 219.906 | 12 | ok |
| PySpark S3 | Filter + count | 702.162 | 172.162 | 274.041 | 12 | ok |
| PySpark S3 | Filter + top N | 2,244.537 | 122.701 | 175.564 | 12 | ok |
| PySpark S3 | Filter + projection | 355.315 | 107.573 | 190.034 | 12 | ok |
| PySpark S3 | Grouped aggregates | 538.177 | 147.190 | 170.581 | 12 | ok |
| DuckDB local | Point lookup | 2.133 | 1.734 | 2.045 | 12 | ok |
| DuckDB local | Filter + count | 1.737 | 1.406 | 1.657 | 12 | ok |
| DuckDB local | Filter + top N | 8.381 | 3.386 | 3.876 | 12 | ok |
| DuckDB local | Filter + projection | 2.353 | 1.681 | 2.080 | 12 | ok |
| DuckDB local | Grouped aggregates | 2.471 | 2.321 | 2.824 | 12 | ok |
| DuckDB S3 | Point lookup | 3.511 | 3.793 | 6.004 | 12 | ok |
| DuckDB S3 | Filter + count | 4.213 | 4.101 | 7.740 | 12 | ok |
| DuckDB S3 | Filter + top N | 23.827 | 6.383 | 9.067 | 12 | ok |
| DuckDB S3 | Filter + projection | 6.290 | 4.307 | 6.191 | 12 | ok |
| DuckDB S3 | Grouped aggregates | 5.971 | 4.622 | 5.784 | 12 | ok |
| ClickHouse MergeTree | Point lookup | 3.948 | 4.997 | 7.850 | 12 | ok |
| ClickHouse MergeTree | Filter + count | 4.220 | 4.279 | 6.757 | 12 | ok |
| ClickHouse MergeTree | Filter + top N | 4.916 | 4.276 | 6.543 | 12 | ok |
| ClickHouse MergeTree | Filter + projection | 5.159 | 5.448 | 6.077 | 12 | ok |
| ClickHouse MergeTree | Grouped aggregates | 5.473 | 5.367 | 7.362 | 12 | ok |
| ClickHouse S3 | Point lookup | 10.825 | 10.843 | 11.678 | 12 | ok |
| ClickHouse S3 | Filter + count | 10.508 | 10.663 | 13.642 | 12 | ok |
| ClickHouse S3 | Filter + top N | 21.750 | 11.854 | 13.861 | 12 | ok |
| ClickHouse S3 | Filter + projection | 12.366 | 11.836 | 15.199 | 12 | ok |
| ClickHouse S3 | Grouped aggregates | 16.667 | 11.164 | 25.152 | 12 | ok |
| Polars local | Point lookup | 2.014 | 2.008 | 2.109 | 12 | ok |
| Polars local | Filter + count | 2.383 | 1.889 | 2.285 | 12 | ok |
| Polars local | Filter + top N | 35.357 | 4.187 | 4.488 | 12 | ok |
| Polars local | Filter + projection | 2.881 | 2.176 | 2.482 | 12 | ok |
| Polars local | Grouped aggregates | 3.681 | 3.109 | 3.831 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | 1 | 60 | 1086 | 1085 | 0 | 1 | 18.083 | 53.940 | 67.253 | 75.464 | [5.853515625, 7.408203125, 8.25927734375] | [4.1396484375, 6.6455078125, 7.94287109375] | 5.854 | ok |
| Nabedra OLAP | 8 | 60 | 5356 | 3217 | 2139 | 0 | 53.617 | 90.626 | 127.017 | 148.247 | [4.1396484375, 6.6455078125, 7.94287109375] | [8.8828125, 7.56201171875, 8.17919921875] | 8.88 (above threshold) | error (2139 failed attempts; see JSON error_counts) |
| Nabedra OLAP | 32 | 60 | — | — | — | — | — | — | — | — | — | [5.8095703125, 6.9345703125, 7.94970703125] | 5.810 | error (NotFoundError: receipt unavailable or expired) |
| PySpark local | 1 | 60 | 1722 | 1721 | 0 | 1 | 28.683 | 33.987 | 49.685 | 60.312 | [5.61328125, 8.966796875, 9.5595703125] | [4.73583984375, 8.09228515625, 9.2197265625] | 5.772 | ok |
| PySpark local | 8 | 60 | 6055 | 6047 | 0 | 8 | 100.783 | 73.819 | 135.206 | 169.509 | [4.73583984375, 8.09228515625, 9.2197265625] | [10.662109375, 9.18603515625, 9.52734375] | 10.66 (above threshold) | ok |
| PySpark local | 32 | 60 | 4996 | 4964 | 0 | 32 | 82.733 | 356.581 | 705.660 | 828.507 | [5.97216796875, 8.30908203125, 9.13134765625] | [11.54443359375, 9.634765625, 9.5458984375] | 11.94 (above threshold) | ok |
| PySpark S3 | 1 | 60 | 912 | 911 | 0 | 1 | 15.183 | 64.758 | 87.614 | 106.678 | [5.8974609375, 9.22412109375, 9.77587890625] | [2.89208984375, 7.7548828125, 9.2333984375] | 5.897 | ok |
| PySpark S3 | 8 | 60 | 4144 | 4136 | 0 | 8 | 68.933 | 111.996 | 179.166 | 216.333 | [2.89208984375, 7.7548828125, 9.2333984375] | [13.8173828125, 10.00537109375, 9.916015625] | 13.82 (above threshold) | ok |
| PySpark S3 | 32 | 60 | 4006 | 3974 | 0 | 32 | 66.233 | 451.376 | 791.650 | 945.572 | [5.9794921875, 8.39697265625, 9.34423828125] | [16.8330078125, 11.24609375, 10.27490234375] | 17.52 (above threshold) | ok |
| DuckDB local | 1 | 60 | 24935 | 24934 | 0 | 1 | 415.567 | 2.179 | 4.182 | 5.176 | [5.9619140625, 10.7099609375, 9.966796875] | [4.5849609375, 9.4296875, 9.5703125] | 5.962 | ok |
| DuckDB local | 8 | 60 | 98596 | 98588 | 0 | 8 | 1,643.133 | 4.226 | 8.605 | 21.199 | [4.5849609375, 9.4296875, 9.5703125] | [12.81201171875, 11.3388671875, 10.24755859375] | 13.42 (above threshold) | ok |
| DuckDB local | 32 | 60 | 81783 | 81751 | 0 | 32 | 1,362.517 | 20.268 | 48.531 | 73.073 | [5.9931640625, 9.64892578125, 9.73388671875] | [16.46435546875, 12.06298828125, 10.56640625] | 16.46 (above threshold) | ok |
| DuckDB S3 | 1 | 60 | 10715 | 10714 | 0 | 1 | 178.567 | 5.089 | 9.421 | 12.445 | [5.6767578125, 8.83251953125, 9.64990234375] | [6.1005859375, 8.2802734375, 9.40185546875] | 6.46 (above threshold) | ok |
| DuckDB S3 | 8 | 60 | 45717 | 45709 | 0 | 8 | 761.817 | 7.262 | 29.439 | 55.125 | [5.69189453125, 8.1591796875, 9.3564453125] | [11.18408203125, 9.49267578125, 9.751953125] | 12.21 (above threshold) | ok |
| DuckDB S3 | 32 | 60 | 59026 | 58994 | 0 | 32 | 983.233 | 28.308 | 66.423 | 99.974 | [5.83154296875, 8.3310546875, 9.34912109375] | [20.3525390625, 11.87548828125, 10.4931640625] | 21.60 (above threshold) | ok |
| ClickHouse MergeTree | 1 | 60 | 11841 | 11840 | 0 | 1 | 197.333 | 4.756 | 7.490 | 8.942 | [5.91748046875, 8.70947265625, 9.48388671875] | [5.8291015625, 8.21728515625, 9.26708984375] | 6.84 (above threshold) | ok |
| ClickHouse MergeTree | 8 | 60 | 40562 | 40554 | 0 | 8 | 675.900 | 10.732 | 21.298 | 28.894 | [5.8291015625, 8.21728515625, 9.26708984375] | [14.9541015625, 10.41015625, 9.95654296875] | 14.95 (above threshold) | ok |
| ClickHouse MergeTree | 32 | 60 | 38037 | 38006 | 0 | 31 | 633.433 | 44.919 | 101.726 | 137.382 | [5.76953125, 8.25048828125, 9.20458984375] | [21.36474609375, 11.90283203125, 10.38232421875] | 21.36 (above threshold) | ok |
| ClickHouse S3 | 1 | 60 | 4582 | 4581 | 0 | 1 | 76.350 | 12.679 | 17.179 | 19.461 | [5.8095703125, 6.9345703125, 7.94970703125] | [3.5615234375, 6.068359375, 7.5849609375] | 5.810 | ok |
| ClickHouse S3 | 8 | 60 | 21192 | 21184 | 0 | 8 | 353.067 | 21.630 | 33.066 | 40.367 | [3.5615234375, 6.068359375, 7.5849609375] | [10.86669921875, 7.65234375, 8.03271484375] | 10.87 (above threshold) | ok |
| ClickHouse S3 | 32 | 60 | 27580 | 27548 | 0 | 32 | 459.133 | 66.993 | 106.154 | 128.707 | [5.681640625, 8.73046875, 8.5869140625] | [31.86572265625, 15.60009765625, 10.95458984375] | 31.87 (above threshold) | ok |
| Polars local | 1 | 60 | 19220 | 19219 | 0 | 1 | 320.317 | 2.911 | 5.136 | 7.719 | [5.76708984375, 10.20068359375, 10.287109375] | [9.59521484375, 10.37646484375, 10.33544921875] | 9.60 (above threshold) | ok |
| Polars local | 8 | 60 | 137904 | 137896 | 0 | 8 | 2,298.267 | 3.005 | 6.239 | 10.378 | [5.9873046875, 9.12646484375, 9.90234375] | [9.66455078125, 9.59228515625, 10.01416015625] | 9.66 (above threshold) | ok |
| Polars local | 32 | 60 | 103152 | 103120 | 0 | 32 | 1,718.667 | 12.871 | 52.802 | 84.258 | [5.82861328125, 8.37939453125, 9.49462890625] | [16.22802734375, 10.7236328125, 10.22265625] | 16.23 (above threshold) | ok |

[Raw concurrency latency samples](latencies.jsonl.gz)

## Charts

![Warm query median and p95 latency by path and row count](latency.png)

![Correct completed queries per second by client count and row count](throughput.png)
