# OLAP dashboard benchmark results

Started `2026-11-30T20:19:07+01:00`. Finished `2026-11-30T20:35:12+01:00`.

Nabedra source revision `cdfc6763344f5c90dc7e8b0d897cf763a25fc81c`. Run status **complete with errors**.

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
| latency_only | True |
| nabedra_max_rows | 100000 |
| nabedra_max_table_bytes | 67108864 |
| nabedra_max_collect_rows | 10000 |
| nabedra_insert_batch_rows | 10000 |
| nabedra_task_memory_mib | {"nabedra": 512, "nabedra-1gib": 1024} |
| nabedra_http_timeout_seconds | 30 |
| object_store_topology | local RustFS; standalone Nabedra serve with direct path-style S3 |
| latency_boundary | query construction to full materialization as Python tuples |
| cold_boundary | first observed execution after setup, without cache flushing |

## Data preparation and ingestion

The shared source has a separate generation and upload cost. Per-path ingest times cover the boundary named in the table.

| Rows | Parquet bytes | Files | Dataset SHA-256 | Generate (s) | Upload (s) | Generation start load | Upload start load | Count matches | Projection rows | Aggregate groups |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 237502 | 1 | 90674e7e81477651218996c13e75f277d447a4a3865107f6a80ee93d9d65712e | 0.046 | 0.051 | [5.70947265625, 9.11669921875, 9.232421875] | [5.70947265625, 9.11669921875, 9.232421875] | 2602 | 1000 | 24 |
| 50,000 | 1211952 | 1 | 04c0d50818df18059a771d0a7f497388d1d2ae52751334b17a426a06836704f9 | 0.040 | 0.027 | [5.86474609375, 8.5703125, 9.03955078125] | [5.86474609375, 8.5703125, 9.03955078125] | 13273 | 1000 | 24 |
| 100,000 | 2518234 | 1 | e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca | 0.059 | 0.118 | [5.716796875, 8.275390625, 8.92626953125] | [5.716796875, 8.275390625, 8.92626953125] | 26870 | 1000 | 24 |
| 1,000,000 | 27777915 | 4 | 3ac26413a8cb3153074960fed302bd62444236c061cc023900fa390c2e970763 | 0.650 | 0.312 | [4.26220703125, 7.39599609375, 8.583984375] | [4.00048828125, 7.28955078125, 8.54296875] | 269109 | 1000 | 24 |
| 10,000,000 | 312311967 | 40 | ebc5affba7f08d052bac34c1973f53a2a13d509f52f649883cbb3988b626d318 | 6.381 | 3.607 | [4.4609375, 7.162109375, 8.47314453125] | [4.18359375, 7.0595703125, 8.4326171875] | 2683204 | 1000 | 24 |

| Rows | Path | Ingest (s) | Boundary | Source registration (s) | Run order | Load before | Load after | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | Nabedra OLAP | 0.811 | ORM create + read/decode local Parquet + acknowledged inserts | — | 1 | [5.70947265625, 9.11669921875, 9.232421875] | [5.4921875, 9.01513671875, 9.19873046875] | ok |
| 10,000 | PySpark local | — | — | 0.033 | 8 | [5.95703125, 8.67578125, 9.078125] | [6.201171875, 8.681640625, 9.07763671875] | ok |
| 10,000 | PySpark S3 | — | — | 3.953 | 7 | [5.4921875, 9.01513671875, 9.19873046875] | [7.0185546875, 9.12939453125, 9.23193359375] | ok |
| 10,000 | DuckDB local | — | — | — | 3 | [5.4921875, 9.01513671875, 9.19873046875] | [5.4921875, 9.01513671875, 9.19873046875] | ok |
| 10,000 | DuckDB S3 | — | — | — | 5 | [5.4921875, 9.01513671875, 9.19873046875] | [5.4921875, 9.01513671875, 9.19873046875] | ok |
| 10,000 | ClickHouse MergeTree | 0.035 | CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet | — | 6 | [5.4921875, 9.01513671875, 9.19873046875] | [5.4921875, 9.01513671875, 9.19873046875] | ok |
| 10,000 | ClickHouse S3 | — | — | — | 2 | [5.4921875, 9.01513671875, 9.19873046875] | [5.4921875, 9.01513671875, 9.19873046875] | ok |
| 10,000 | Polars local | — | — | — | 4 | [5.4921875, 9.01513671875, 9.19873046875] | [5.4921875, 9.01513671875, 9.19873046875] | ok |
| 50,000 | Nabedra OLAP | 5.025 | ORM create + read/decode local Parquet + acknowledged inserts | — | 16 | [5.9765625, 8.46044921875, 8.99609375] | [5.716796875, 8.275390625, 8.92626953125] | ok |
| 50,000 | PySpark local | — | — | 0.019 | 11 | [5.86474609375, 8.5703125, 9.03955078125] | [6.0361328125, 8.560546875, 9.03369140625] | ok |
| 50,000 | PySpark S3 | — | — | 0.065 | 12 | [5.712890625, 8.451171875, 8.99560546875] | [5.9765625, 8.46044921875, 8.99609375] | ok |
| 50,000 | DuckDB local | — | — | — | 13 | [5.9765625, 8.46044921875, 8.99609375] | [5.9765625, 8.46044921875, 8.99609375] | ok |
| 50,000 | DuckDB S3 | — | — | — | 9 | [5.86474609375, 8.5703125, 9.03955078125] | [5.86474609375, 8.5703125, 9.03955078125] | ok |
| 50,000 | ClickHouse MergeTree | 0.076 | CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet | — | 14 | [5.9765625, 8.46044921875, 8.99609375] | [5.9765625, 8.46044921875, 8.99609375] | ok |
| 50,000 | ClickHouse S3 | — | — | — | 10 | [5.86474609375, 8.5703125, 9.03955078125] | [5.86474609375, 8.5703125, 9.03955078125] | ok |
| 50,000 | Polars local | — | — | — | 15 | [5.9765625, 8.46044921875, 8.99609375] | [5.9765625, 8.46044921875, 8.99609375] | ok |
| 100,000 | Nabedra OLAP | — | — | — | 18 | [4.267578125, 7.67529296875, 8.70458984375] | [4.14599609375, 7.53759765625, 8.6484375] | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded) |
| 100,000 | Nabedra OLAP (1 GiB task) | 11.749 | ORM create + read/decode local Parquet + acknowledged inserts | — | 17 | [5.716796875, 8.275390625, 8.92626953125] | [4.267578125, 7.67529296875, 8.70458984375] | ok |
| 100,000 | PySpark local | — | — | 0.018 | 19 | [4.14599609375, 7.53759765625, 8.6484375] | [4.294921875, 7.51171875, 8.6337890625] | ok |
| 100,000 | PySpark S3 | — | — | 0.045 | 24 | [4.11083984375, 7.419921875, 8.59814453125] | [4.26220703125, 7.39599609375, 8.583984375] | ok |
| 100,000 | DuckDB local | — | — | — | 21 | [4.294921875, 7.51171875, 8.6337890625] | [4.294921875, 7.51171875, 8.6337890625] | ok |
| 100,000 | DuckDB S3 | — | — | — | 22 | [4.294921875, 7.51171875, 8.6337890625] | [4.294921875, 7.51171875, 8.6337890625] | ok |
| 100,000 | ClickHouse MergeTree | 0.077 | CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet | — | 20 | [4.294921875, 7.51171875, 8.6337890625] | [4.294921875, 7.51171875, 8.6337890625] | ok |
| 100,000 | ClickHouse S3 | — | — | — | 23 | [4.294921875, 7.51171875, 8.6337890625] | [4.11083984375, 7.419921875, 8.59814453125] | ok |
| 100,000 | Polars local | — | — | — | 25 | [4.26220703125, 7.39599609375, 8.583984375] | [4.26220703125, 7.39599609375, 8.583984375] | ok |
| 1,000,000 | Nabedra OLAP | — | — | — | 30 | — | — | not supported at this size |
| 1,000,000 | PySpark local | — | — | 0.015 | 29 | [4.00048828125, 7.28955078125, 8.54296875] | [3.83984375, 7.20166015625, 8.5078125] | ok |
| 1,000,000 | PySpark S3 | — | — | 0.055 | 31 | [3.83984375, 7.20166015625, 8.5078125] | [3.71728515625, 7.0634765625, 8.4482421875] | ok |
| 1,000,000 | DuckDB local | — | — | — | 28 | [4.00048828125, 7.28955078125, 8.54296875] | [4.00048828125, 7.28955078125, 8.54296875] | ok |
| 1,000,000 | DuckDB S3 | — | — | — | 26 | [4.00048828125, 7.28955078125, 8.54296875] | [4.00048828125, 7.28955078125, 8.54296875] | ok |
| 1,000,000 | ClickHouse MergeTree | 0.510 | CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet | — | 32 | [3.71728515625, 7.0634765625, 8.4482421875] | [3.71728515625, 7.0634765625, 8.4482421875] | ok |
| 1,000,000 | ClickHouse S3 | — | — | — | 33 | [3.71728515625, 7.0634765625, 8.4482421875] | [4.4609375, 7.162109375, 8.47314453125] | ok |
| 1,000,000 | Polars local | — | — | — | 27 | [4.00048828125, 7.28955078125, 8.54296875] | [4.00048828125, 7.28955078125, 8.54296875] | ok |
| 10,000,000 | Nabedra OLAP | — | — | — | 37 | — | — | not supported at this size |
| 10,000,000 | PySpark local | — | — | 0.022 | 38 | [5.80078125, 7.2568359375, 8.4111328125] | [6.244140625, 7.2783203125, 8.39892578125] | ok |
| 10,000,000 | PySpark S3 | — | — | 0.063 | 39 | [5.578125, 7.103515625, 8.32958984375] | [13.759765625, 9.1474609375, 8.95458984375] | ok |
| 10,000,000 | DuckDB local | — | — | — | 34 | [4.00830078125, 6.97509765625, 8.39794921875] | [4.80859375, 7.091796875, 8.42822265625] | ok |
| 10,000,000 | DuckDB S3 | — | — | — | 41 | [5.9130859375, 7.7548828125, 8.45654296875] | [6.32080078125, 7.80908203125, 8.47021484375] | ok |
| 10,000,000 | ClickHouse MergeTree | 2.101 | CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet | — | 40 | [5.96630859375, 7.84814453125, 8.4970703125] | [6.52978515625, 7.93408203125, 8.521484375] | ok |
| 10,000,000 | ClickHouse S3 | — | — | — | 35 | [4.80859375, 7.091796875, 8.42822265625] | [9.90966796875, 8.1201171875, 8.73974609375] | ok |
| 10,000,000 | Polars local | — | — | — | 36 | [5.984375, 7.3349609375, 8.4482421875] | [6.30615234375, 7.37939453125, 8.45703125] | ok |

## Measurement boundaries

Query latency covers full Python result materialization. First execution follows setup, with the engine running and system caches left intact.

Closed-loop throughput counts correct completions inside the measurement window. See the attempt, error and drain counts alongside the percentiles. Start and end load columns give the 1-, 5- and 15-minute system averages. Peak one-minute load is the largest sampled value during client setup, the window and drain. It can include benchmark CPU use and other host work.


## Shared sizes

### 10,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 68.197 | 65.074 | 71.618 | 12 | ok |
| Nabedra OLAP | Filter + count | 67.281 | 65.131 | 74.766 | 12 | ok |
| Nabedra OLAP | Filter + top N | 62.610 | 69.676 | 85.073 | 12 | ok |
| Nabedra OLAP | Filter + projection | 78.779 | 71.107 | 79.906 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | — | — | — | 0 | pending (aggregate API absent at tested SHA) |
| PySpark local | Point lookup | 52.697 | 54.614 | 59.322 | 12 | ok |
| PySpark local | Filter + count | 77.506 | 75.861 | 90.484 | 12 | ok |
| PySpark local | Filter + top N | 84.658 | 54.854 | 61.912 | 12 | ok |
| PySpark local | Filter + projection | 47.693 | 50.508 | 58.564 | 12 | ok |
| PySpark local | Grouped aggregates | 100.347 | 109.884 | 125.131 | 12 | ok |
| PySpark S3 | Point lookup | 246.878 | 134.884 | 220.109 | 12 | ok |
| PySpark S3 | Filter + count | 751.561 | 170.151 | 237.930 | 12 | ok |
| PySpark S3 | Filter + top N | 2,353.735 | 115.380 | 193.698 | 12 | ok |
| PySpark S3 | Filter + projection | 329.748 | 110.398 | 183.455 | 12 | ok |
| PySpark S3 | Grouped aggregates | 827.520 | 250.265 | 281.807 | 12 | ok |
| DuckDB local | Point lookup | 2.704 | 2.384 | 3.341 | 12 | ok |
| DuckDB local | Filter + count | 2.525 | 1.823 | 2.464 | 12 | ok |
| DuckDB local | Filter + top N | 10.288 | 4.530 | 5.535 | 12 | ok |
| DuckDB local | Filter + projection | 3.008 | 2.244 | 3.870 | 12 | ok |
| DuckDB local | Grouped aggregates | 6.560 | 3.206 | 3.961 | 12 | ok |
| DuckDB S3 | Point lookup | 5.610 | 6.048 | 8.102 | 12 | ok |
| DuckDB S3 | Filter + count | 4.736 | 4.926 | 5.147 | 12 | ok |
| DuckDB S3 | Filter + top N | 13.704 | 7.886 | 10.082 | 12 | ok |
| DuckDB S3 | Filter + projection | 4.987 | 5.439 | 7.854 | 12 | ok |
| DuckDB S3 | Grouped aggregates | 6.436 | 6.559 | 11.631 | 12 | ok |
| ClickHouse MergeTree | Point lookup | 6.013 | 4.351 | 8.327 | 12 | ok |
| ClickHouse MergeTree | Filter + count | 4.778 | 4.504 | 7.171 | 12 | ok |
| ClickHouse MergeTree | Filter + top N | 6.714 | 4.118 | 6.308 | 12 | ok |
| ClickHouse MergeTree | Filter + projection | 5.653 | 5.477 | 6.465 | 12 | ok |
| ClickHouse MergeTree | Grouped aggregates | 4.334 | 5.605 | 7.228 | 12 | ok |
| ClickHouse S3 | Point lookup | 16.699 | 15.237 | 19.127 | 12 | ok |
| ClickHouse S3 | Filter + count | 13.902 | 15.718 | 17.959 | 12 | ok |
| ClickHouse S3 | Filter + top N | 39.580 | 18.242 | 20.575 | 12 | ok |
| ClickHouse S3 | Filter + projection | 17.706 | 16.574 | 20.693 | 12 | ok |
| ClickHouse S3 | Grouped aggregates | 21.375 | 20.542 | 64.290 | 12 | ok |
| Polars local | Point lookup | 2.509 | 2.355 | 3.396 | 12 | ok |
| Polars local | Filter + count | 5.306 | 2.563 | 3.460 | 12 | ok |
| Polars local | Filter + top N | 44.409 | 5.179 | 6.689 | 12 | ok |
| Polars local | Filter + projection | 3.315 | 2.644 | 4.367 | 12 | ok |
| Polars local | Grouped aggregates | 11.357 | 4.254 | 5.039 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| PySpark local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| PySpark S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| DuckDB local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| DuckDB S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| ClickHouse MergeTree | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| ClickHouse S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| Polars local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |

### 50,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | Point lookup | 157.795 | 146.482 | 178.419 | 12 | ok |
| Nabedra OLAP | Filter + count | 210.299 | 162.688 | 183.879 | 12 | ok |
| Nabedra OLAP | Filter + top N | 279.032 | 224.655 | 263.372 | 12 | ok |
| Nabedra OLAP | Filter + projection | 181.512 | 161.177 | 196.616 | 12 | ok |
| Nabedra OLAP | Grouped aggregates | — | — | — | 0 | pending (aggregate API absent at tested SHA) |
| PySpark local | Point lookup | 80.760 | 76.201 | 96.183 | 12 | ok |
| PySpark local | Filter + count | 91.247 | 77.631 | 97.186 | 12 | ok |
| PySpark local | Filter + top N | 65.297 | 57.436 | 74.104 | 12 | ok |
| PySpark local | Filter + projection | 59.178 | 58.640 | 67.693 | 12 | ok |
| PySpark local | Grouped aggregates | 106.758 | 110.030 | 125.292 | 12 | ok |
| PySpark S3 | Point lookup | 93.986 | 83.891 | 104.191 | 12 | ok |
| PySpark S3 | Filter + count | 116.213 | 108.690 | 135.472 | 12 | ok |
| PySpark S3 | Filter + top N | 94.200 | 93.033 | 115.535 | 12 | ok |
| PySpark S3 | Filter + projection | 93.402 | 91.972 | 107.960 | 12 | ok |
| PySpark S3 | Grouped aggregates | 150.237 | 131.877 | 154.614 | 12 | ok |
| DuckDB local | Point lookup | 3.993 | 2.981 | 4.702 | 12 | ok |
| DuckDB local | Filter + count | 2.248 | 1.823 | 2.410 | 12 | ok |
| DuckDB local | Filter + top N | 7.184 | 5.132 | 6.198 | 12 | ok |
| DuckDB local | Filter + projection | 3.068 | 2.678 | 4.119 | 12 | ok |
| DuckDB local | Grouped aggregates | 3.881 | 3.251 | 4.243 | 12 | ok |
| DuckDB S3 | Point lookup | 6.515 | 6.045 | 7.653 | 12 | ok |
| DuckDB S3 | Filter + count | 4.744 | 5.878 | 6.944 | 12 | ok |
| DuckDB S3 | Filter + top N | 16.805 | 8.722 | 10.519 | 12 | ok |
| DuckDB S3 | Filter + projection | 8.642 | 6.506 | 8.570 | 12 | ok |
| DuckDB S3 | Grouped aggregates | 7.551 | 8.173 | 10.620 | 12 | ok |
| ClickHouse MergeTree | Point lookup | 4.082 | 4.311 | 4.635 | 12 | ok |
| ClickHouse MergeTree | Filter + count | 5.777 | 4.726 | 6.986 | 12 | ok |
| ClickHouse MergeTree | Filter + top N | 7.572 | 3.696 | 4.877 | 12 | ok |
| ClickHouse MergeTree | Filter + projection | 7.389 | 6.612 | 8.834 | 12 | ok |
| ClickHouse MergeTree | Grouped aggregates | 6.911 | 8.321 | 13.863 | 12 | ok |
| ClickHouse S3 | Point lookup | 16.138 | 21.491 | 28.971 | 12 | ok |
| ClickHouse S3 | Filter + count | 21.161 | 20.606 | 24.095 | 12 | ok |
| ClickHouse S3 | Filter + top N | 30.156 | 28.112 | 35.793 | 12 | ok |
| ClickHouse S3 | Filter + projection | 26.789 | 24.475 | 31.892 | 12 | ok |
| ClickHouse S3 | Grouped aggregates | 23.947 | 23.249 | 25.467 | 12 | ok |
| Polars local | Point lookup | 2.384 | 2.314 | 4.174 | 12 | ok |
| Polars local | Filter + count | 1.985 | 2.135 | 3.311 | 12 | ok |
| Polars local | Filter + top N | 7.932 | 5.288 | 6.626 | 12 | ok |
| Polars local | Filter + projection | 2.582 | 2.520 | 4.339 | 12 | ok |
| Polars local | Grouped aggregates | 6.209 | 3.595 | 4.975 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| PySpark local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| PySpark S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| DuckDB local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| DuckDB S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| ClickHouse MergeTree | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| ClickHouse S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| Polars local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |

### 100,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | All | — | — | — | 0 | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded) |
| Nabedra OLAP (1 GiB task) | Point lookup | 275.618 | 284.934 | 324.350 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Filter + count | 323.885 | 292.465 | 321.140 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Filter + top N | 466.590 | 473.031 | 525.540 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Filter + projection | 319.871 | 290.823 | 335.642 | 12 | ok |
| Nabedra OLAP (1 GiB task) | Grouped aggregates | — | — | — | 0 | pending (aggregate API absent at tested SHA) |
| PySpark local | Point lookup | 60.886 | 63.610 | 70.050 | 12 | ok |
| PySpark local | Filter + count | 61.021 | 61.570 | 70.037 | 12 | ok |
| PySpark local | Filter + top N | 63.179 | 52.441 | 61.591 | 12 | ok |
| PySpark local | Filter + projection | 48.338 | 54.266 | 59.217 | 12 | ok |
| PySpark local | Grouped aggregates | 91.518 | 94.663 | 101.869 | 12 | ok |
| PySpark S3 | Point lookup | 71.884 | 83.755 | 124.996 | 12 | ok |
| PySpark S3 | Filter + count | 135.916 | 122.705 | 207.421 | 12 | ok |
| PySpark S3 | Filter + top N | 117.048 | 124.648 | 180.487 | 12 | ok |
| PySpark S3 | Filter + projection | 86.886 | 119.900 | 178.870 | 12 | ok |
| PySpark S3 | Grouped aggregates | 165.170 | 155.497 | 164.009 | 12 | ok |
| DuckDB local | Point lookup | 3.879 | 3.355 | 5.136 | 12 | ok |
| DuckDB local | Filter + count | 3.502 | 2.546 | 3.877 | 12 | ok |
| DuckDB local | Filter + top N | 7.549 | 5.794 | 7.585 | 12 | ok |
| DuckDB local | Filter + projection | 4.801 | 3.359 | 10.953 | 12 | ok |
| DuckDB local | Grouped aggregates | 9.107 | 4.973 | 7.721 | 12 | ok |
| DuckDB S3 | Point lookup | 8.615 | 6.260 | 9.472 | 12 | ok |
| DuckDB S3 | Filter + count | 7.564 | 4.356 | 6.272 | 12 | ok |
| DuckDB S3 | Filter + top N | 19.938 | 7.563 | 9.466 | 12 | ok |
| DuckDB S3 | Filter + projection | 10.175 | 5.321 | 7.553 | 12 | ok |
| DuckDB S3 | Grouped aggregates | 5.304 | 5.329 | 7.398 | 12 | ok |
| ClickHouse MergeTree | Point lookup | 7.405 | 4.400 | 5.715 | 12 | ok |
| ClickHouse MergeTree | Filter + count | 5.708 | 5.749 | 6.722 | 12 | ok |
| ClickHouse MergeTree | Filter + top N | 4.138 | 3.566 | 4.833 | 12 | ok |
| ClickHouse MergeTree | Filter + projection | 7.934 | 8.151 | 9.014 | 12 | ok |
| ClickHouse MergeTree | Grouped aggregates | 8.193 | 8.777 | 10.244 | 12 | ok |
| ClickHouse S3 | Point lookup | 19.901 | 20.878 | 29.859 | 12 | ok |
| ClickHouse S3 | Filter + count | 22.940 | 22.828 | 24.646 | 12 | ok |
| ClickHouse S3 | Filter + top N | 30.918 | 29.802 | 34.392 | 12 | ok |
| ClickHouse S3 | Filter + projection | 28.326 | 24.863 | 32.613 | 12 | ok |
| ClickHouse S3 | Grouped aggregates | 25.052 | 26.993 | 33.285 | 12 | ok |
| Polars local | Point lookup | 2.276 | 2.058 | 3.465 | 12 | ok |
| Polars local | Filter + count | 2.129 | 2.189 | 2.772 | 12 | ok |
| Polars local | Filter + top N | 6.296 | 4.857 | 6.290 | 12 | ok |
| Polars local | Filter + projection | 2.859 | 2.445 | 3.706 | 12 | ok |
| Polars local | Grouped aggregates | 3.651 | 3.581 | 4.423 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | — | — | — | — | — | — | — | — | — | — | — | — | — | error (RuntimeError: ingest stopped after 70,000 acknowledged rows: LimitExceededError: snapshot limit exceeded) |
| Nabedra OLAP (1 GiB task) | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| PySpark local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| PySpark S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| DuckDB local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| DuckDB S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| ClickHouse MergeTree | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| ClickHouse S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| Polars local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |


## Larger sizes

Nabedra supports at most 100,000 rows and 64 MiB per table.

### 1,000,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | All | — | — | — | 0 | not supported at this size |
| PySpark local | Point lookup | 69.009 | 59.696 | 72.051 | 12 | ok |
| PySpark local | Filter + count | 68.242 | 70.909 | 76.784 | 12 | ok |
| PySpark local | Filter + top N | 111.647 | 83.846 | 98.109 | 12 | ok |
| PySpark local | Filter + projection | 87.936 | 71.894 | 94.231 | 12 | ok |
| PySpark local | Grouped aggregates | 112.858 | 127.333 | 188.717 | 12 | ok |
| PySpark S3 | Point lookup | 73.121 | 64.836 | 83.544 | 12 | ok |
| PySpark S3 | Filter + count | 136.595 | 150.074 | 211.967 | 12 | ok |
| PySpark S3 | Filter + top N | 190.827 | 165.365 | 207.870 | 12 | ok |
| PySpark S3 | Filter + projection | 161.655 | 163.326 | 192.102 | 12 | ok |
| PySpark S3 | Grouped aggregates | 195.832 | 200.731 | 230.388 | 12 | ok |
| DuckDB local | Point lookup | 4.262 | 3.819 | 5.413 | 12 | ok |
| DuckDB local | Filter + count | 3.554 | 4.552 | 5.678 | 12 | ok |
| DuckDB local | Filter + top N | 10.487 | 9.311 | 10.625 | 12 | ok |
| DuckDB local | Filter + projection | 11.671 | 8.454 | 10.211 | 12 | ok |
| DuckDB local | Grouped aggregates | 8.299 | 7.846 | 11.307 | 12 | ok |
| DuckDB S3 | Point lookup | 19.225 | 9.885 | 11.412 | 12 | ok |
| DuckDB S3 | Filter + count | 21.410 | 7.387 | 9.087 | 12 | ok |
| DuckDB S3 | Filter + top N | 39.250 | 12.090 | 16.035 | 12 | ok |
| DuckDB S3 | Filter + projection | 70.064 | 12.933 | 25.070 | 12 | ok |
| DuckDB S3 | Grouped aggregates | 21.640 | 10.856 | 28.940 | 12 | ok |
| ClickHouse MergeTree | Point lookup | 4.913 | 4.011 | 7.290 | 12 | ok |
| ClickHouse MergeTree | Filter + count | 8.222 | 7.516 | 8.969 | 12 | ok |
| ClickHouse MergeTree | Filter + top N | 3.667 | 3.955 | 5.877 | 12 | ok |
| ClickHouse MergeTree | Filter + projection | 12.692 | 11.541 | 13.435 | 12 | ok |
| ClickHouse MergeTree | Grouped aggregates | 17.569 | 17.412 | 22.695 | 12 | ok |
| ClickHouse S3 | Point lookup | 26.943 | 28.699 | 32.713 | 12 | ok |
| ClickHouse S3 | Filter + count | 55.460 | 52.812 | 57.960 | 12 | ok |
| ClickHouse S3 | Filter + top N | 62.390 | 64.134 | 84.544 | 12 | ok |
| ClickHouse S3 | Filter + projection | 46.155 | 50.250 | 63.424 | 12 | ok |
| ClickHouse S3 | Grouped aggregates | 57.048 | 60.255 | 73.740 | 12 | ok |
| Polars local | Point lookup | 4.389 | 3.161 | 4.289 | 12 | ok |
| Polars local | Filter + count | 3.870 | 4.849 | 5.991 | 12 | ok |
| Polars local | Filter + top N | 12.314 | 11.638 | 15.615 | 12 | ok |
| Polars local | Filter + projection | 7.415 | 8.092 | 10.362 | 12 | ok |
| Polars local | Grouped aggregates | 9.259 | 8.230 | 10.146 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | — | — | — | — | — | — | — | — | — | — | — | — | — | not supported at this size |
| PySpark local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| PySpark S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| DuckDB local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| DuckDB S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| ClickHouse MergeTree | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| ClickHouse S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| Polars local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |

### 10,000,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | All | — | — | — | 0 | not supported at this size |
| PySpark local | Point lookup | 59.683 | 61.732 | 72.685 | 12 | ok |
| PySpark local | Filter + count | 125.237 | 128.812 | 150.540 | 12 | ok |
| PySpark local | Filter + top N | 357.847 | 337.651 | 362.634 | 12 | ok |
| PySpark local | Filter + projection | 345.057 | 319.541 | 363.378 | 12 | ok |
| PySpark local | Grouped aggregates | 316.369 | 310.369 | 342.566 | 12 | ok |
| PySpark S3 | Point lookup | 103.447 | 156.337 | 257.741 | 12 | ok |
| PySpark S3 | Filter + count | 610.823 | 731.421 | 1,182.600 | 12 | ok |
| PySpark S3 | Filter + top N | 953.955 | 1,308.724 | 2,057.693 | 12 | ok |
| PySpark S3 | Filter + projection | 938.738 | 1,215.647 | 1,972.630 | 12 | ok |
| PySpark S3 | Grouped aggregates | 1,036.108 | 1,057.526 | 1,124.044 | 12 | ok |
| DuckDB local | Point lookup | 10.264 | 9.605 | 11.751 | 12 | ok |
| DuckDB local | Filter + count | 22.902 | 21.716 | 24.521 | 12 | ok |
| DuckDB local | Filter + top N | 49.394 | 47.964 | 55.131 | 12 | ok |
| DuckDB local | Filter + projection | 71.154 | 71.734 | 82.588 | 12 | ok |
| DuckDB local | Grouped aggregates | 56.830 | 55.883 | 62.888 | 12 | ok |
| DuckDB S3 | Point lookup | 31.714 | 18.493 | 23.202 | 12 | ok |
| DuckDB S3 | Filter + count | 188.748 | 32.980 | 48.739 | 12 | ok |
| DuckDB S3 | Filter + top N | 64.959 | 65.649 | 101.239 | 12 | ok |
| DuckDB S3 | Filter + projection | 650.499 | 80.788 | 120.532 | 12 | ok |
| DuckDB S3 | Grouped aggregates | 212.848 | 77.548 | 114.463 | 12 | ok |
| ClickHouse MergeTree | Point lookup | 7.239 | 7.012 | 9.054 | 12 | ok |
| ClickHouse MergeTree | Filter + count | 41.500 | 49.850 | 57.107 | 12 | ok |
| ClickHouse MergeTree | Filter + top N | 6.754 | 6.947 | 8.196 | 12 | ok |
| ClickHouse MergeTree | Filter + projection | 92.583 | 97.170 | 109.063 | 12 | ok |
| ClickHouse MergeTree | Grouped aggregates | 174.618 | 137.287 | 162.969 | 12 | ok |
| ClickHouse S3 | Point lookup | 258.315 | 107.840 | 119.447 | 12 | ok |
| ClickHouse S3 | Filter + count | 394.674 | 354.508 | 403.147 | 12 | ok |
| ClickHouse S3 | Filter + top N | 354.909 | 364.767 | 408.690 | 12 | ok |
| ClickHouse S3 | Filter + projection | 405.462 | 379.914 | 411.376 | 12 | ok |
| ClickHouse S3 | Grouped aggregates | 460.204 | 451.608 | 528.257 | 12 | ok |
| Polars local | Point lookup | 16.995 | 7.818 | 9.938 | 12 | ok |
| Polars local | Filter + count | 15.968 | 17.242 | 27.245 | 12 | ok |
| Polars local | Filter + top N | 66.061 | 73.249 | 98.715 | 12 | ok |
| Polars local | Filter + projection | 58.306 | 60.074 | 66.846 | 12 | ok |
| Polars local | Grouped aggregates | 59.384 | 54.268 | 77.340 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Nabedra OLAP | — | — | — | — | — | — | — | — | — | — | — | — | — | not supported at this size |
| PySpark local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| PySpark S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| DuckDB local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| DuckDB S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| ClickHouse MergeTree | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| ClickHouse S3 | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |
| Polars local | — | — | — | — | — | — | — | — | — | — | — | — | — | ok |

## Charts

![Warm query median and p95 latency by path and row count](latency.png)
