# Three-VM OLAP benchmark

Nabedra OLAP 0.4.0 and PySpark 4.1.3 ran on the same laptop on December 3, 2026. One client submitted requests on the coordinator VM. The two worker VMs shared the host's CPU and disk. The supplier benchmark covers 100,000 rows. The larger join uses the published OpenHouse SF10 inputs and SQL.

## Performance review

Nabedra had lower median latency on point lookups. Spark loaded 99,000 rows at 33.0× Nabedra's median rate. For the 1,000-row append, Nabedra reached 818 rows/s to Spark's 559. Spark had lower latency for filtering, counting and grouped aggregation. This workload provides no basis for claiming Nabedra is faster than both Spark and BigQuery.

![Paired median read latency and write throughput on the supplier workload](supplier-performance.png)

### Reads

Values are median client latency in milliseconds. Parentheses give the range of the three within-trial medians. Each engine ran each operation five times on each of three separately loaded tables. The point lookup used a different seeded key for each repetition. The filtered query reused the same predicate. Spark read Parquet without an added point index. Nabedra used its keyed table API.

| Operation | Nabedra OLAP, ms | PySpark, ms |
| --- | ---: | ---: |
| Point lookup by supplier key | 563 (555–565) | 670 (639–735) |
| Filter one nation, order by key, return 128 rows | 1,058 (1,050–1,072) | 721 (692–736) |
| Count all suppliers | 1,049 (1,043–1,067) | 658 (647–694) |
| Count and sum balances for all 25 nations | 1,067 (1,054–1,073) | 771 (707–826) |

### Writes

Each cell gives median elapsed time and median rows/s, followed by the observed rows/s range over three trials. Nabedra sent sequential HTTPS batches of up to 5,000 rows. Spark converted the same in-memory records into a DataFrame and committed one Parquet job per phase. Both paths checked the visible count and last inserted key after timing. The grouped read also checked the counts and sums of the final dataset.

| Operation | Nabedra OLAP | PySpark |
| --- | ---: | ---: |
| Initial 99,000 suppliers | 77.49 s · 1,278 (1,262–1,297) | 2.35 s · 42,113 (33,833–46,850) |
| Append 1,000 suppliers | 1.22 s · 818 (806–821) | 1.79 s · 559 (480–575) |

These paths have different persistence costs. Nabedra acknowledged database operations through its supervisor and HTTP object store. Spark committed files to a shared 9p mount. Recovery from a storage or process failure was outside the measurement.

### Supplier–nation join

On each engine the logical query returns 25 nation names with supplier counts and total account balances. Each result matched an independent integer oracle. Figures are median client latencies over 15 executions per implementation, with the range of three table medians in parentheses.

| Execution path | Client latency |
| --- | ---: |
| PySpark native join and group by nation name | 1,158 ms (1,136–1,405) |
| Nabedra SDK-assisted join and group by nation name | 1,629 ms (1,615–1,630) |
| Nabedra native cross-table join | Unavailable in 0.4.0 |

The SDK-assisted measurement ran after the paired trials. For every request Nabedra grouped the fact table and read the 25-row dimension table. Python joined those two results by nation key and combined groups by name. Both SDK calls, the client join and normalization are timed. Dimension setup and oracle comparison are outside the timer. [Supplemental samples](nabedra-sdk-join.json)

### Published BigQuery comparison

The OpenHouse variant of TPC-H Q11 joins 8 million part-supplier rows, 100,000 suppliers and 25 nations. It groups German inventory by part and returns values above 0.0001 of the total. The independent calculation found 304,774 groups with a total of 81,029,137,652,468 cents. Zero groups cleared the publisher's threshold. All four Spark executions returned the expected empty result. [Independent calculation](prepare_supplier.py) · [Oracle output](q11-oracle.txt)

| Engine and timing boundary | Observations |
| --- | --- |
| BigQuery server execution, published May 7, 2026 | 431, 183, 413 ms. Median **413 ms**. |
| PySpark client wall time through result collection | First in this application **12.554 s**. Repeats 2.973, 2.962, 2.504 s. Repeat median **2.962 s**. |
| Nabedra OLAP 0.4.0 native Q11 | Unavailable. The public API lacks a cross-table join. |

The BigQuery harness disabled the query result cache and read the server's `finalExecutionDurationMs` field. It recorded 321,912,832 billed bytes per execution and 2.820, 3.888 and 4.896 slot-seconds. Its load-time field was initialized to zero. The Spark series includes planning and collection on the client after registering the input views. OS caches were not reset. The different compute allocations and timing boundaries preclude an end-to-end speed ratio. [Published raw timings](https://github.com/ClickHouse/tpc-h-openhouse/blob/aa6515bdf405b8e8633d685f0d0fb50e1b1f42e4/bigquery/results_sf10/results.json) · [Publisher SQL](https://github.com/ClickHouse/tpc-h-openhouse/blob/aa6515bdf405b8e8633d685f0d0fb50e1b1f42e4/bigquery/queries/query_11.sql) · [Timing harness](https://github.com/ClickHouse/tpc-h-openhouse/blob/aa6515bdf405b8e8633d685f0d0fb50e1b1f42e4/bigquery/run_bq_bench.sh) · [Spark samples](spark-q11.json)

## Environment and verification

- The AMD Ryzen 9 8945HS host ran three Ubuntu 22.04 QEMU/KVM guests under WSL. Each guest had two vCPUs and 4 GiB RAM. VM 1 ran the client, Nabedra supervisor, SQLite-backed HTTP object store and Spark master/driver. VMs 2 and 3 each ran one Nabedra worker and one Spark worker. The engines took turns issuing measured requests. Their services remained resident.
- The release executable reported `nabedra-db 0.4.0 olap` on all three guests. The published crate records revision `2744da9cb139262050948ae90ba83b3688ca4367`. The executed binary's SHA-256 was `0922b88ffcb8cb12f2876f4b005327b46731309676be937dc060d95af55b20d3`. The public 0.4.0 Python wheel's SHA-256 was `0bcef7b39cdce722f56623a61ec24744ac0dadb7fbd3a4195be931d2df4945c5`.
- The Spark driver and executors used Java 21.0.13.1 and Python 3.11.18. The four-task barrier probe returned two tasks on each worker hostname. Each executor used two cores and a 1,200 MiB heap. Nabedra reported two ready external workers with two threads each. Its configured 8 GiB worker memory limit exceeded each guest's physical RAM. During five additional untimed group queries, 54 supervisor samples captured running work on both worker IDs.
- All 147 primary observations passed. The runner alternated engine order across the three trials and used fresh table names and output paths. Counts and final-key reads warmed both tables before the timed reads. Read timing ends after materialization and normalization. Initial connection, cluster startup and table creation are outside the timed operations.
- A previous run ended with a broken output pipe after two completed pairs and 98 verified observations. The replacement run used a detached service and fresh fact tables in the same store. Earlier tables and OS caches remained present. Those earlier samples are archived separately. The three pairs measure fixed-size, single-client behavior. They do not establish p99, saturation throughput, storage recovery or production capacity. [Completed paired run](paired.json) · [Interrupted run](paired-interrupted.json)

## Inputs and reproduction

| Public input |Rows | Parquet bytes | SHA-256 |
| --- | ---: | ---: | --- |
| [Supplier](https://public-pme.s3.amazonaws.com/join_bench/tpc-h/sf10/supplier_0.parquet) | 100,000 | 7,010,225 | `b07862fb384ec1bf24b74843f68d1c9c6fd36b103535e33bcb8f26f384d7a8d0` |
| [Nation](https://public-pme.s3.amazonaws.com/join_bench/tpc-h/sf10/nation_0.parquet) | 25 | 3,507 | `0de3c2e6b6e43b5cfcc1965ffd172ee75fd32af918a259c84ad16e6fafb4dfcd` |
| [Partsupp](https://public-pme.s3.amazonaws.com/join_bench/tpc-h/sf10/partsupp_0.parquet) | 8,000,000 | 354,236,438 | `95246849c0f468ba0db33434d649bb1d08590c95720c65ca61df444c203b18d0` |

[Reproduction commands](REPRODUCE.md) · [Paired runner](benchmark_three_vm.py) · [SDK-assisted join](nabedra_sdk_join.py) · [Spark Q11 runner](spark_q11.py)
