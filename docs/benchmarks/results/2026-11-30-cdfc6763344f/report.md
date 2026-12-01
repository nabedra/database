# OLAP dashboard benchmark results

Started `2026-11-30T20:35:16+01:00`. Finished `2026-12-01T00:17:36+01:00`.

Run status **complete retained subset**.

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
| engines | ["spark-local", "spark-s3", "duckdb-local", "duckdb-s3", "clickhouse-mergetree", "clickhouse-s3", "polars-local"] |
| sizes | [10000, 50000, 100000, 1000000] |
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
| object_store_topology | local RustFS; standalone Nabedra serve with direct path-style S3 |
| http_proxy_configured | False |
| latency_boundary | query construction to full materialization as Python tuples |
| cold_boundary | first observed execution after setup, without cache flushing |
| provenance | {"selection": "Four completed alternative-only tiers retained from the stopped run", "source_run_harness_sha": "1a59962695bb936eda355b088fe2c6caf503b3bf", "source_run_nabedra_sha": "cdfc6763344f5c90dc7e8b0d897cf763a25fc81c", "source_run_started_at": "2026-11-30T20:35:16+01:00"} |

## Data preparation and ingestion

The shared source has a separate generation and upload cost. Per-path ingest times cover the boundary named in the table.

| Rows | Parquet bytes | Files | Dataset SHA-256 | Generate (s) | Upload (s) | Generation start load | Upload start load | Count matches | Projection rows | Aggregate groups |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 237502 | 1 | 90674e7e81477651218996c13e75f277d447a4a3865107f6a80ee93d9d65712e | 0.050 | 8.234 | [5.732421875, 7.60546875, 8.392578125] | [5.732421875, 7.60546875, 8.392578125] | 2602 | 1000 | 24 |
| 50,000 | 1211952 | 1 | 04c0d50818df18059a771d0a7f497388d1d2ae52751334b17a426a06836704f9 | 0.040 | 0.031 | [5.5859375, 9.00634765625, 9.41015625] | [5.5859375, 9.00634765625, 9.41015625] | 13273 | 1000 | 24 |
| 100,000 | 2518234 | 1 | e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca | 0.061 | 0.037 | [5.767578125, 7.4130859375, 8.220703125] | [5.767578125, 7.4130859375, 8.220703125] | 26870 | 1000 | 24 |
| 1,000,000 | 27777915 | 4 | 3ac26413a8cb3153074960fed302bd62444236c061cc023900fa390c2e970763 | 0.620 | 0.258 | [5.6640625, 8.369140625, 9.12060546875] | [5.6640625, 8.369140625, 9.12060546875] | 269109 | 1000 | 24 |

| Rows | Path | Ingest (s) | Boundary | Source registration (s) | Run order | Load before | Load after | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | PySpark local | — | — | 0.033 | 8 | [5.93798828125, 9.19091796875, 9.64013671875] | [11.54443359375, 9.634765625, 9.5458984375] | ok |
| 10,000 | PySpark S3 | — | — | 3.030 | 7 | [5.80419921875, 9.47705078125, 9.869140625] | [16.8330078125, 11.24609375, 10.27490234375] | ok |
| 10,000 | DuckDB local | — | — | — | 3 | [5.9619140625, 10.7099609375, 9.966796875] | [16.46435546875, 12.06298828125, 10.56640625] | ok |
| 10,000 | DuckDB S3 | — | — | — | 5 | [5.6767578125, 8.83251953125, 9.64990234375] | [20.3525390625, 11.87548828125, 10.4931640625] | ok |
| 10,000 | ClickHouse MergeTree | 0.038 | CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet | — | 6 | [5.91748046875, 8.70947265625, 9.48388671875] | [21.36474609375, 11.90283203125, 10.38232421875] | ok |
| 10,000 | ClickHouse S3 | — | — | — | 2 | [5.8095703125, 6.9345703125, 7.94970703125] | [31.86572265625, 15.60009765625, 10.95458984375] | ok |
| 10,000 | Polars local | — | — | — | 4 | [5.76708984375, 10.20068359375, 10.287109375] | [16.22802734375, 10.7236328125, 10.22265625] | ok |
| 50,000 | PySpark local | — | — | 0.022 | 11 | [5.7763671875, 11.8095703125, 11.1845703125] | [11.73974609375, 10.787109375, 10.826171875] | ok |
| 50,000 | PySpark S3 | — | — | 0.054 | 12 | [5.9462890625, 9.359375, 10.33544921875] | [11.9443359375, 9.49853515625, 10.0673828125] | ok |
| 50,000 | DuckDB local | — | — | — | 13 | [5.86376953125, 8.1787109375, 9.576171875] | [14.81884765625, 9.8134765625, 9.796875] | ok |
| 50,000 | DuckDB S3 | — | — | — | 9 | [5.5859375, 9.00634765625, 9.41015625] | [28.79052734375, 15.12060546875, 11.53466796875] | ok |
| 50,000 | ClickHouse MergeTree | 0.069 | CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet | — | 14 | [5.81494140625, 8.3203125, 9.23974609375] | [8.9619140625, 7.95263671875, 8.82763671875] | ok |
| 50,000 | ClickHouse S3 | — | — | — | 10 | [5.94970703125, 11.03466796875, 10.42236328125] | [35.71240234375, 17.0078125, 12.45166015625] | ok |
| 50,000 | Polars local | — | — | — | 15 | [5.7685546875, 7.27099609375, 8.57177734375] | [13.0615234375, 9.5751953125, 9.146484375] | ok |
| 100,000 | PySpark local | — | — | 0.020 | 19 | [5.3837890625, 6.9287109375, 7.74267578125] | [14.0478515625, 9.18408203125, 8.3505859375] | ok |
| 100,000 | PySpark S3 | — | — | 0.053 | 24 | [5.9306640625, 10.9140625, 10.00634765625] | [14.29052734375, 10.92529296875, 10.05126953125] | ok |
| 100,000 | DuckDB local | — | — | — | 21 | [5.85009765625, 8.435546875, 8.29541015625] | [10.92431640625, 9.41357421875, 8.74169921875] | ok |
| 100,000 | DuckDB S3 | — | — | — | 22 | [5.70849609375, 8.25634765625, 8.3876953125] | [23.154296875, 12.60009765625, 10.02001953125] | ok |
| 100,000 | ClickHouse MergeTree | 0.103 | CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet | — | 20 | [5.69091796875, 7.72412109375, 7.9189453125] | [15.3662109375, 10.0595703125, 8.728515625] | ok |
| 100,000 | ClickHouse S3 | — | — | — | 23 | [5.6435546875, 9.5126953125, 9.16845703125] | [29.6376953125, 15.08447265625, 11.0986328125] | ok |
| 100,000 | Polars local | — | — | — | 25 | [5.69189453125, 9.04150390625, 9.45703125] | [11.98046875, 9.76513671875, 9.58837890625] | ok |
| 1,000,000 | PySpark local | — | — | 0.026 | 29 | [5.7412109375, 11.396484375, 11.07958984375] | [10.86279296875, 10.30517578125, 10.642578125] | ok |
| 1,000,000 | PySpark S3 | — | — | 0.040 | 31 | [5.619140625, 9.0263671875, 10.19677734375] | [12.0234375, 9.46435546875, 10.0078125] | ok |
| 1,000,000 | DuckDB local | — | — | — | 28 | [5.716796875, 9.8232421875, 10.279296875] | [30.3779296875, 15.9169921875, 12.3388671875] | ok |
| 1,000,000 | DuckDB S3 | — | — | — | 26 | [5.6640625, 8.369140625, 9.12060546875] | [39.19873046875, 17.9296875, 12.3564453125] | ok |
| 1,000,000 | ClickHouse MergeTree | 0.473 | CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet | — | 32 | [5.892578125, 8.17626953125, 9.5390625] | [36.15869140625, 17.18408203125, 12.46044921875] | ok |
| 1,000,000 | ClickHouse S3 | — | — | — | 33 | [5.6298828125, 11.779296875, 11.03515625] | [29.70166015625, 16.35693359375, 12.76611328125] | ok |
| 1,000,000 | Polars local | — | — | — | 27 | [5.546875, 12.06787109375, 10.87841796875] | [14.9736328125, 11.9365234375, 10.9462890625] | ok |

## Measurement boundaries

Query latency covers full Python result materialization. First execution follows setup, with the engine running and system caches left intact.

Closed-loop throughput counts correct completions inside the measurement window. See the attempt, error and drain counts alongside the percentiles. Start and end load columns give the 1-, 5- and 15-minute system averages. Peak one-minute load is the largest sampled value during client setup, the window and drain. It can include benchmark CPU use and other host work.


## Shared sizes

### 10,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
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

### 50,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| PySpark local | Point lookup | 37.009 | 36.101 | 40.588 | 12 | ok |
| PySpark local | Filter + count | 40.027 | 37.472 | 62.331 | 12 | ok |
| PySpark local | Filter + top N | 52.444 | 30.252 | 46.956 | 12 | ok |
| PySpark local | Filter + projection | 32.123 | 27.473 | 39.396 | 12 | ok |
| PySpark local | Grouped aggregates | 169.052 | 60.779 | 82.722 | 12 | ok |
| PySpark S3 | Point lookup | 61.099 | 55.271 | 58.137 | 12 | ok |
| PySpark S3 | Filter + count | 72.927 | 53.936 | 65.174 | 12 | ok |
| PySpark S3 | Filter + top N | 68.813 | 53.145 | 61.850 | 12 | ok |
| PySpark S3 | Filter + projection | 55.790 | 47.016 | 52.114 | 12 | ok |
| PySpark S3 | Grouped aggregates | 148.610 | 79.012 | 91.060 | 12 | ok |
| DuckDB local | Point lookup | 3.045 | 2.370 | 2.968 | 12 | ok |
| DuckDB local | Filter + count | 1.876 | 1.504 | 1.728 | 12 | ok |
| DuckDB local | Filter + top N | 5.783 | 3.949 | 4.627 | 12 | ok |
| DuckDB local | Filter + projection | 2.760 | 2.263 | 2.566 | 12 | ok |
| DuckDB local | Grouped aggregates | 2.967 | 2.545 | 2.852 | 12 | ok |
| DuckDB S3 | Point lookup | 5.936 | 5.293 | 6.254 | 12 | ok |
| DuckDB S3 | Filter + count | 4.986 | 4.361 | 5.427 | 12 | ok |
| DuckDB S3 | Filter + top N | 15.795 | 7.750 | 8.991 | 12 | ok |
| DuckDB S3 | Filter + projection | 7.728 | 5.308 | 8.047 | 12 | ok |
| DuckDB S3 | Grouped aggregates | 7.150 | 5.178 | 7.113 | 12 | ok |
| ClickHouse MergeTree | Point lookup | 3.130 | 3.280 | 5.342 | 12 | ok |
| ClickHouse MergeTree | Filter + count | 3.435 | 4.096 | 5.557 | 12 | ok |
| ClickHouse MergeTree | Filter + top N | 3.412 | 3.109 | 3.640 | 12 | ok |
| ClickHouse MergeTree | Filter + projection | 5.610 | 5.727 | 6.946 | 12 | ok |
| ClickHouse MergeTree | Grouped aggregates | 6.546 | 5.521 | 6.199 | 12 | ok |
| ClickHouse S3 | Point lookup | 16.115 | 18.674 | 24.920 | 12 | ok |
| ClickHouse S3 | Filter + count | 22.315 | 18.761 | 21.008 | 12 | ok |
| ClickHouse S3 | Filter + top N | 40.437 | 26.564 | 31.445 | 12 | ok |
| ClickHouse S3 | Filter + projection | 21.008 | 23.181 | 31.957 | 12 | ok |
| ClickHouse S3 | Grouped aggregates | 22.915 | 21.189 | 23.342 | 12 | ok |
| Polars local | Point lookup | 2.298 | 2.145 | 2.553 | 12 | ok |
| Polars local | Filter + count | 2.400 | 1.826 | 2.170 | 12 | ok |
| Polars local | Filter + top N | 17.326 | 4.574 | 4.857 | 12 | ok |
| Polars local | Filter + projection | 2.756 | 2.226 | 2.548 | 12 | ok |
| Polars local | Grouped aggregates | 4.090 | 3.520 | 3.816 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| PySpark local | 1 | 60 | 1516 | 1515 | 0 | 1 | 25.250 | 36.977 | 52.949 | 66.347 | [5.7763671875, 11.8095703125, 11.1845703125] | [6.189453125, 10.837890625, 10.888671875] | 6.86 (above threshold) | ok |
| PySpark local | 8 | 60 | 5131 | 5123 | 0 | 8 | 85.383 | 84.213 | 162.151 | 200.701 | [5.7734375, 10.67431640625, 10.83544921875] | [8.05126953125, 10.501953125, 10.77099609375] | 8.32 (above threshold) | ok |
| PySpark local | 32 | 60 | 5295 | 5263 | 0 | 32 | 87.717 | 341.696 | 616.374 | 717.749 | [5.7587890625, 9.7685546875, 10.5205078125] | [11.73974609375, 10.787109375, 10.826171875] | 11.82 (above threshold) | ok |
| PySpark S3 | 1 | 60 | 1132 | 1131 | 0 | 1 | 18.850 | 52.145 | 65.596 | 79.858 | [5.9462890625, 9.359375, 10.33544921875] | [4.3056640625, 8.28466796875, 9.90380859375] | 5.946 | ok |
| PySpark S3 | 8 | 60 | 4455 | 4447 | 0 | 8 | 74.117 | 104.439 | 157.792 | 183.236 | [4.3056640625, 8.28466796875, 9.90380859375] | [12.14013671875, 9.69189453125, 10.28125] | 12.14 (above threshold) | ok |
| PySpark S3 | 32 | 60 | 4970 | 4938 | 0 | 32 | 82.300 | 358.179 | 628.745 | 901.121 | [5.62109375, 8.32080078125, 9.76123046875] | [11.9443359375, 9.49853515625, 10.0673828125] | 11.94 (above threshold) | ok |
| DuckDB local | 1 | 60 | 19716 | 19715 | 0 | 1 | 328.583 | 2.589 | 5.182 | 6.825 | [5.86376953125, 8.1787109375, 9.576171875] | [5.2255859375, 7.5673828125, 9.2763671875] | 6.12 (above threshold) | ok |
| DuckDB local | 8 | 60 | 67545 | 67537 | 0 | 8 | 1,125.617 | 6.320 | 12.801 | 26.556 | [5.2255859375, 7.5673828125, 9.2763671875] | [10.17431640625, 8.48681640625, 9.4794921875] | 10.17 (above threshold) | ok |
| DuckDB local | 32 | 60 | 56331 | 56299 | 0 | 32 | 938.317 | 28.993 | 70.598 | 99.143 | [5.96142578125, 7.5830078125, 9.12451171875] | [14.81884765625, 9.8134765625, 9.796875] | 14.82 (above threshold) | ok |
| DuckDB S3 | 1 | 60 | 10283 | 10282 | 0 | 1 | 171.367 | 5.416 | 8.609 | 10.095 | [5.5859375, 9.00634765625, 9.41015625] | [4.345703125, 8.04345703125, 9.05322265625] | 5.586 | ok |
| DuckDB S3 | 8 | 60 | 42511 | 42503 | 0 | 8 | 708.383 | 9.002 | 22.305 | 62.330 | [4.345703125, 8.04345703125, 9.05322265625] | [17.64794921875, 11.50146484375, 10.203125] | 17.65 (above threshold) | ok |
| DuckDB S3 | 32 | 60 | 37718 | 37686 | 0 | 32 | 628.100 | 41.746 | 113.271 | 169.379 | [5.759765625, 9.08349609375, 9.48095703125] | [28.79052734375, 15.12060546875, 11.53466796875] | 29.82 (above threshold) | ok |
| ClickHouse MergeTree | 1 | 60 | 13484 | 13483 | 0 | 1 | 224.717 | 4.059 | 6.679 | 7.800 | [5.81494140625, 8.3203125, 9.23974609375] | [3.68896484375, 7.2080078125, 8.79541015625] | 5.815 | ok |
| ClickHouse MergeTree | 8 | 60 | 46416 | 46408 | 0 | 8 | 773.467 | 9.546 | 18.533 | 23.842 | [3.68896484375, 7.2080078125, 8.79541015625] | [9.66943359375, 8.23388671875, 9.04638671875] | 9.67 (above threshold) | ok |
| ClickHouse MergeTree | 32 | 60 | 50152 | 50120 | 0 | 32 | 835.333 | 35.182 | 72.968 | 94.546 | [5.8984375, 7.44970703125, 8.74169921875] | [8.9619140625, 7.95263671875, 8.82763671875] | 9.13 (above threshold) | ok |
| ClickHouse S3 | 1 | 60 | 2675 | 2674 | 0 | 1 | 44.567 | 21.823 | 31.313 | 35.101 | [5.94970703125, 11.03466796875, 10.42236328125] | [3.26611328125, 9.30419921875, 9.86181640625] | 5.950 | ok |
| ClickHouse S3 | 8 | 60 | 13416 | 13408 | 0 | 8 | 223.467 | 33.762 | 54.808 | 66.836 | [3.26611328125, 9.30419921875, 9.86181640625] | [12.86279296875, 10.79541015625, 10.3310546875] | 12.86 (above threshold) | ok |
| ClickHouse S3 | 32 | 60 | 15488 | 15456 | 0 | 32 | 257.600 | 119.818 | 185.974 | 222.623 | [5.6123046875, 9.1220703125, 9.787109375] | [35.71240234375, 17.0078125, 12.45166015625] | 35.71 (above threshold) | ok |
| Polars local | 1 | 60 | 19787 | 19786 | 0 | 1 | 329.767 | 2.578 | 4.986 | 5.735 | [5.7685546875, 7.27099609375, 8.57177734375] | [5.60498046875, 6.849609375, 8.3388671875] | 5.769 | ok |
| Polars local | 8 | 60 | 66296 | 66288 | 0 | 8 | 1,104.800 | 5.995 | 14.860 | 26.843 | [5.60498046875, 6.849609375, 8.3388671875] | [13.1689453125, 9.05859375, 9.02099609375] | 14.38 (above threshold) | ok |
| Polars local | 32 | 60 | 99472 | 99440 | 0 | 32 | 1,657.333 | 14.127 | 50.600 | 78.374 | [5.869140625, 7.71630859375, 8.55078125] | [13.0615234375, 9.5751953125, 9.146484375] | 13.33 (above threshold) | ok |

### 100,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| PySpark local | Point lookup | 52.424 | 41.453 | 51.404 | 12 | ok |
| PySpark local | Filter + count | 56.590 | 43.530 | 50.767 | 12 | ok |
| PySpark local | Filter + top N | 58.344 | 41.442 | 48.356 | 12 | ok |
| PySpark local | Filter + projection | 41.855 | 38.135 | 52.407 | 12 | ok |
| PySpark local | Grouped aggregates | 161.347 | 74.409 | 89.517 | 12 | ok |
| PySpark S3 | Point lookup | 71.485 | 65.586 | 70.461 | 12 | ok |
| PySpark S3 | Filter + count | 90.124 | 81.640 | 88.608 | 12 | ok |
| PySpark S3 | Filter + top N | 95.028 | 84.809 | 97.349 | 12 | ok |
| PySpark S3 | Filter + projection | 84.132 | 79.377 | 86.059 | 12 | ok |
| PySpark S3 | Grouped aggregates | 211.361 | 95.472 | 111.645 | 12 | ok |
| DuckDB local | Point lookup | 5.041 | 4.251 | 6.427 | 12 | ok |
| DuckDB local | Filter + count | 2.868 | 3.214 | 4.243 | 12 | ok |
| DuckDB local | Filter + top N | 9.350 | 7.751 | 11.055 | 12 | ok |
| DuckDB local | Filter + projection | 5.488 | 4.782 | 7.822 | 12 | ok |
| DuckDB local | Grouped aggregates | 4.891 | 5.582 | 7.950 | 12 | ok |
| DuckDB S3 | Point lookup | 7.761 | 6.945 | 8.911 | 12 | ok |
| DuckDB S3 | Filter + count | 6.449 | 4.288 | 4.938 | 12 | ok |
| DuckDB S3 | Filter + top N | 19.929 | 7.430 | 9.207 | 12 | ok |
| DuckDB S3 | Filter + projection | 9.980 | 5.537 | 6.799 | 12 | ok |
| DuckDB S3 | Grouped aggregates | 5.626 | 6.038 | 7.413 | 12 | ok |
| ClickHouse MergeTree | Point lookup | 5.681 | 5.642 | 7.662 | 12 | ok |
| ClickHouse MergeTree | Filter + count | 6.709 | 6.513 | 7.477 | 12 | ok |
| ClickHouse MergeTree | Filter + top N | 8.904 | 4.752 | 6.129 | 12 | ok |
| ClickHouse MergeTree | Filter + projection | 8.387 | 9.008 | 10.781 | 12 | ok |
| ClickHouse MergeTree | Grouped aggregates | 10.902 | 11.174 | 13.388 | 12 | ok |
| ClickHouse S3 | Point lookup | 23.860 | 20.562 | 26.946 | 12 | ok |
| ClickHouse S3 | Filter + count | 22.921 | 23.851 | 26.042 | 12 | ok |
| ClickHouse S3 | Filter + top N | 43.853 | 32.878 | 36.783 | 12 | ok |
| ClickHouse S3 | Filter + projection | 25.472 | 27.050 | 29.841 | 12 | ok |
| ClickHouse S3 | Grouped aggregates | 26.852 | 26.408 | 30.855 | 12 | ok |
| Polars local | Point lookup | 2.553 | 2.332 | 3.768 | 12 | ok |
| Polars local | Filter + count | 2.247 | 2.519 | 3.579 | 12 | ok |
| Polars local | Filter + top N | 18.426 | 5.116 | 6.015 | 12 | ok |
| Polars local | Filter + projection | 2.494 | 3.127 | 4.181 | 12 | ok |
| Polars local | Grouped aggregates | 5.650 | 3.722 | 4.488 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| PySpark local | 1 | 60 | 1393 | 1392 | 0 | 1 | 23.200 | 42.303 | 53.952 | 58.557 | [5.3837890625, 6.9287109375, 7.74267578125] | [3.49609375, 6.14013671875, 7.4208984375] | 5.594 | ok |
| PySpark local | 8 | 60 | 5220 | 5212 | 0 | 8 | 86.867 | 84.467 | 154.501 | 213.284 | [3.49609375, 6.14013671875, 7.4208984375] | [10.86962890625, 7.78564453125, 7.90869140625] | 10.87 (above threshold) | ok |
| PySpark local | 32 | 60 | 4514 | 4482 | 0 | 32 | 74.700 | 391.981 | 752.747 | 864.509 | [5.80322265625, 6.9013671875, 7.6015625] | [14.0478515625, 9.18408203125, 8.3505859375] | 14.82 (above threshold) | ok |
| PySpark S3 | 1 | 60 | 886 | 885 | 0 | 1 | 14.750 | 66.819 | 87.762 | 92.572 | [5.61572265625, 10.765625, 9.962890625] | [3.49560546875, 9.1884765625, 9.46728515625] | 5.616 | ok |
| PySpark S3 | 8 | 60 | 3961 | 3953 | 0 | 8 | 65.883 | 119.086 | 169.997 | 198.233 | [3.49560546875, 9.1884765625, 9.46728515625] | [9.61279296875, 9.98583984375, 9.72998046875] | 9.61 (above threshold) | ok |
| PySpark S3 | 32 | 60 | 4144 | 4112 | 0 | 32 | 68.533 | 426.626 | 694.161 | 770.435 | [5.939453125, 9.0615234375, 9.4296875] | [14.29052734375, 10.92529296875, 10.05126953125] | 14.29 (above threshold) | ok |
| DuckDB local | 1 | 60 | 13080 | 13080 | 0 | 0 | 218.000 | 3.994 | 7.639 | 9.165 | [5.85009765625, 8.435546875, 8.29541015625] | [7.212890625, 8.34228515625, 8.2705078125] | 7.21 (above threshold) | ok |
| DuckDB local | 8 | 60 | 47928 | 47920 | 0 | 8 | 798.667 | 8.647 | 19.824 | 31.530 | [5.69287109375, 7.830078125, 8.103515625] | [16.439453125, 10.5283203125, 9.013671875] | 16.74 (above threshold) | ok |
| DuckDB local | 32 | 60 | 45849 | 45817 | 0 | 32 | 763.617 | 29.936 | 106.538 | 140.982 | [5.88037109375, 8.365234375, 8.3798828125] | [10.92431640625, 9.41357421875, 8.74169921875] | 11.80 (above threshold) | ok |
| DuckDB S3 | 1 | 60 | 8194 | 8193 | 0 | 1 | 136.550 | 6.243 | 11.421 | 26.700 | [5.70849609375, 8.25634765625, 8.3876953125] | [11.876953125, 9.52001953125, 8.81103515625] | 12.65 (above threshold) | ok |
| DuckDB S3 | 8 | 60 | 38034 | 38026 | 0 | 8 | 633.767 | 10.700 | 22.788 | 58.130 | [5.76025390625, 8.2060546875, 8.40087890625] | [17.53271484375, 10.87548828125, 9.29345703125] | 17.58 (above threshold) | ok |
| DuckDB S3 | 32 | 60 | 39309 | 39277 | 0 | 32 | 654.617 | 36.037 | 115.961 | 163.026 | [5.7734375, 8.37158203125, 8.59326171875] | [23.154296875, 12.60009765625, 10.02001953125] | 23.15 (above threshold) | ok |
| ClickHouse MergeTree | 1 | 60 | 8927 | 8926 | 0 | 1 | 148.767 | 6.104 | 10.732 | 12.476 | [5.69091796875, 7.72412109375, 7.9189453125] | [5.9052734375, 7.42333984375, 7.8017578125] | 6.36 (above threshold) | ok |
| ClickHouse MergeTree | 8 | 60 | 32098 | 32090 | 0 | 8 | 534.833 | 13.881 | 27.164 | 34.263 | [5.9052734375, 7.42333984375, 7.8017578125] | [13.62353515625, 9.1826171875, 8.37451171875] | 13.62 (above threshold) | ok |
| ClickHouse MergeTree | 32 | 60 | 39022 | 38990 | 0 | 32 | 649.833 | 44.883 | 95.307 | 123.470 | [5.63720703125, 7.7939453125, 7.96826171875] | [15.3662109375, 10.0595703125, 8.728515625] | 15.92 (above threshold) | ok |
| ClickHouse S3 | 1 | 60 | 2230 | 2229 | 0 | 1 | 37.150 | 25.476 | 37.195 | 46.900 | [5.6435546875, 9.5126953125, 9.16845703125] | [4.107421875, 8.3330078125, 8.7802734375] | 5.644 | ok |
| ClickHouse S3 | 8 | 60 | 10865 | 10858 | 0 | 7 | 180.967 | 42.883 | 60.712 | 68.653 | [4.107421875, 8.3330078125, 8.7802734375] | [10.84033203125, 9.61083984375, 9.20068359375] | 10.84 (above threshold) | ok |
| ClickHouse S3 | 32 | 60 | 12045 | 12013 | 0 | 32 | 200.217 | 156.858 | 225.313 | 261.096 | [5.5361328125, 8.3876953125, 8.80517578125] | [29.6376953125, 15.08447265625, 11.0986328125] | 30.74 (above threshold) | ok |
| Polars local | 1 | 60 | 16594 | 16593 | 0 | 1 | 276.550 | 3.113 | 6.041 | 7.141 | [5.69189453125, 9.04150390625, 9.45703125] | [5.11669921875, 8.2236328125, 9.1455078125] | 5.692 | ok |
| Polars local | 8 | 60 | 64074 | 64066 | 0 | 8 | 1,067.767 | 6.669 | 13.371 | 19.432 | [5.11669921875, 8.2236328125, 9.1455078125] | [13.07275390625, 9.93359375, 9.67529296875] | 13.08 (above threshold) | ok |
| Polars local | 32 | 60 | 98286 | 98255 | 0 | 31 | 1,637.583 | 15.875 | 45.542 | 68.532 | [5.79345703125, 8.4384765625, 9.17529296875] | [11.98046875, 9.76513671875, 9.58837890625] | 12.94 (above threshold) | ok |


## Larger sizes

Nabedra supports at most 100,000 rows and 64 MiB per table.

### 1,000,000 rows

| Path | Query | First (ms) | Warm median (ms) | Warm p95 (ms) | Warm samples | Status |
| --- | --- | --- | --- | --- | --- | --- |
| PySpark local | Point lookup | 60.934 | 44.241 | 51.558 | 12 | ok |
| PySpark local | Filter + count | 47.487 | 43.034 | 46.684 | 12 | ok |
| PySpark local | Filter + top N | 64.090 | 55.637 | 64.002 | 12 | ok |
| PySpark local | Filter + projection | 52.711 | 51.862 | 60.354 | 12 | ok |
| PySpark local | Grouped aggregates | 361.083 | 95.693 | 137.087 | 12 | ok |
| PySpark S3 | Point lookup | 60.837 | 61.121 | 78.230 | 12 | ok |
| PySpark S3 | Filter + count | 109.135 | 108.244 | 124.202 | 12 | ok |
| PySpark S3 | Filter + top N | 174.758 | 138.550 | 164.878 | 12 | ok |
| PySpark S3 | Filter + projection | 157.615 | 146.002 | 169.088 | 12 | ok |
| PySpark S3 | Grouped aggregates | 396.701 | 155.324 | 269.311 | 12 | ok |
| DuckDB local | Point lookup | 4.347 | 3.432 | 4.456 | 12 | ok |
| DuckDB local | Filter + count | 3.867 | 3.883 | 5.006 | 12 | ok |
| DuckDB local | Filter + top N | 11.499 | 8.254 | 15.090 | 12 | ok |
| DuckDB local | Filter + projection | 48.543 | 9.638 | 11.391 | 12 | ok |
| DuckDB local | Grouped aggregates | 7.187 | 7.785 | 9.408 | 12 | ok |
| DuckDB S3 | Point lookup | 21.981 | 10.440 | 13.804 | 12 | ok |
| DuckDB S3 | Filter + count | 18.360 | 8.065 | 15.885 | 12 | ok |
| DuckDB S3 | Filter + top N | 59.323 | 13.235 | 22.926 | 12 | ok |
| DuckDB S3 | Filter + projection | 64.783 | 13.461 | 33.161 | 12 | ok |
| DuckDB S3 | Grouped aggregates | 26.272 | 12.681 | 31.709 | 12 | ok |
| ClickHouse MergeTree | Point lookup | 4.596 | 4.751 | 6.349 | 12 | ok |
| ClickHouse MergeTree | Filter + count | 9.464 | 8.453 | 10.932 | 12 | ok |
| ClickHouse MergeTree | Filter + top N | 5.338 | 4.495 | 6.685 | 12 | ok |
| ClickHouse MergeTree | Filter + projection | 14.631 | 13.952 | 15.785 | 12 | ok |
| ClickHouse MergeTree | Grouped aggregates | 21.610 | 17.390 | 21.310 | 12 | ok |
| ClickHouse S3 | Point lookup | 36.886 | 25.697 | 28.510 | 12 | ok |
| ClickHouse S3 | Filter + count | 49.423 | 48.190 | 51.137 | 12 | ok |
| ClickHouse S3 | Filter + top N | 62.448 | 59.236 | 61.069 | 12 | ok |
| ClickHouse S3 | Filter + projection | 51.159 | 48.442 | 51.874 | 12 | ok |
| ClickHouse S3 | Grouped aggregates | 53.827 | 60.971 | 63.341 | 12 | ok |
| Polars local | Point lookup | 12.634 | 3.773 | 4.871 | 12 | ok |
| Polars local | Filter + count | 3.577 | 4.819 | 6.010 | 12 | ok |
| Polars local | Filter + top N | 12.633 | 10.457 | 11.447 | 12 | ok |
| Polars local | Filter + projection | 10.614 | 7.016 | 8.538 | 12 | ok |
| Polars local | Grouped aggregates | 8.328 | 7.862 | 8.672 | 12 | ok |

| Path | Clients | Window (s) | Started | Correct in window | Errors | Drained | Correct queries/s | p50 (ms) | p95 (ms) | p99 (ms) | Window start load | Load after | Peak 1-min load | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| PySpark local | 1 | 60 | 1168 | 1167 | 0 | 1 | 19.450 | 49.753 | 70.185 | 77.567 | [5.7412109375, 11.396484375, 11.07958984375] | [5.4443359375, 10.23828125, 10.6982421875] | 5.874 | ok |
| PySpark local | 8 | 60 | 2216 | 2208 | 0 | 8 | 36.800 | 210.572 | 332.162 | 383.869 | [5.4443359375, 10.23828125, 10.6982421875] | [10.64892578125, 10.8291015625, 10.87158203125] | 10.71 (above threshold) | ok |
| PySpark local | 32 | 60 | 2223 | 2191 | 0 | 32 | 36.517 | 779.716 | 1,416.404 | 1,566.837 | [5.6923828125, 9.53173828125, 10.43212890625] | [10.86279296875, 10.30517578125, 10.642578125] | 10.86 (above threshold) | ok |
| PySpark S3 | 1 | 60 | 538 | 537 | 0 | 1 | 8.950 | 118.979 | 165.509 | 196.264 | [5.591796875, 8.85986328125, 10.1240234375] | [4.88037109375, 8.0380859375, 9.759765625] | 5.625 | ok |
| PySpark S3 | 8 | 60 | 781 | 773 | 0 | 8 | 12.883 | 561.774 | 1,035.872 | 1,159.820 | [4.88037109375, 8.0380859375, 9.759765625] | [10.6826171875, 9.07861328125, 10.00830078125] | 10.68 (above threshold) | ok |
| PySpark S3 | 32 | 60 | 727 | 695 | 0 | 32 | 11.583 | 2,372.126 | 4,539.493 | 5,173.752 | [5.8623046875, 8.0, 9.5966796875] | [12.0234375, 9.46435546875, 10.0078125] | 12.02 (above threshold) | ok |
| DuckDB local | 1 | 60 | 8300 | 8299 | 0 | 1 | 138.317 | 7.065 | 12.576 | 14.978 | [5.716796875, 9.8232421875, 10.279296875] | [13.25830078125, 11.2978515625, 10.759765625] | 13.53 (above threshold) | ok |
| DuckDB local | 8 | 60 | 14414 | 14406 | 0 | 8 | 240.100 | 29.602 | 67.393 | 84.875 | [5.99462890625, 9.62841796875, 10.21923828125] | [15.22314453125, 11.4990234375, 10.8203125] | 15.22 (above threshold) | ok |
| DuckDB local | 32 | 60 | 13363 | 13331 | 0 | 32 | 222.183 | 115.682 | 315.302 | 365.259 | [5.58984375, 9.40380859375, 10.14013671875] | [30.3779296875, 15.9169921875, 12.3388671875] | 30.38 (above threshold) | ok |
| DuckDB S3 | 1 | 60 | 5361 | 5360 | 0 | 1 | 89.333 | 10.627 | 18.449 | 46.247 | [5.6640625, 8.369140625, 9.12060546875] | [7.20849609375, 8.24609375, 9.0244140625] | 7.21 (above threshold) | ok |
| DuckDB S3 | 8 | 60 | 12517 | 12509 | 0 | 8 | 208.483 | 33.836 | 80.777 | 108.258 | [5.6787109375, 7.857421875, 8.88427734375] | [19.55810546875, 11.3466796875, 10.01416015625] | 19.56 (above threshold) | ok |
| DuckDB S3 | 32 | 60 | 12172 | 12140 | 0 | 32 | 202.333 | 126.384 | 345.947 | 408.519 | [5.67724609375, 8.90234375, 9.27294921875] | [39.19873046875, 17.9296875, 12.3564453125] | 39.20 (above threshold) | ok |
| ClickHouse MergeTree | 1 | 60 | 7259 | 7258 | 0 | 1 | 120.967 | 7.240 | 15.261 | 17.702 | [5.892578125, 8.17626953125, 9.5390625] | [4.890625, 7.47412109375, 9.2109375] | 5.893 | ok |
| ClickHouse MergeTree | 8 | 60 | 15949 | 15941 | 0 | 8 | 265.683 | 26.246 | 62.191 | 76.393 | [4.890625, 7.47412109375, 9.2109375] | [20.06005859375, 11.35205078125, 10.4365234375] | 20.06 (above threshold) | ok |
| ClickHouse MergeTree | 32 | 60 | 16530 | 16498 | 0 | 32 | 274.967 | 101.375 | 247.750 | 297.249 | [5.7197265625, 8.84912109375, 9.63232421875] | [36.15869140625, 17.18408203125, 12.46044921875] | 36.16 (above threshold) | ok |
| ClickHouse S3 | 1 | 60 | 1234 | 1233 | 0 | 1 | 20.550 | 51.285 | 67.525 | 73.374 | [5.97998046875, 11.74951171875, 11.029296875] | [5.1787109375, 10.55615234375, 10.66796875] | 6.64 (above threshold) | ok |
| ClickHouse S3 | 8 | 60 | 1845 | 1837 | 0 | 8 | 30.617 | 272.753 | 369.857 | 415.057 | [5.1787109375, 10.55615234375, 10.66796875] | [17.01171875, 13.0986328125, 11.5439453125] | 17.01 (above threshold) | ok |
| ClickHouse S3 | 32 | 60 | 1964 | 1932 | 0 | 32 | 32.200 | 1,018.418 | 1,345.762 | 1,474.969 | [5.97802734375, 10.2880859375, 10.70068359375] | [29.70166015625, 16.35693359375, 12.76611328125] | 29.70 (above threshold) | ok |
| Polars local | 1 | 60 | 8829 | 8828 | 0 | 1 | 147.133 | 6.354 | 11.393 | 12.697 | [5.546875, 12.06787109375, 10.87841796875] | [4.75927734375, 10.59423828125, 10.44189453125] | 5.562 | ok |
| Polars local | 8 | 60 | 20820 | 20812 | 0 | 8 | 346.867 | 21.796 | 40.730 | 48.892 | [4.75927734375, 10.59423828125, 10.44189453125] | [12.46875, 11.671875, 10.8203125] | 12.47 (above threshold) | ok |
| Polars local | 32 | 60 | 23440 | 23408 | 0 | 32 | 390.133 | 76.451 | 141.392 | 163.923 | [5.88134765625, 10.03759765625, 10.30615234375] | [14.9736328125, 11.9365234375, 10.9462890625] | 15.32 (above threshold) | ok |

[Raw concurrency latency samples](latencies.jsonl.gz)

## Charts

![Warm query median and p95 latency by path and row count](latency.png)

![Correct completed queries per second by client count and row count](throughput.png)
