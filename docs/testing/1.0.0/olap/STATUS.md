# OLAP records for 1.0

The engine for large questions over tables in a bucket. The references are PySpark and DuckDB.

42 records: [commits](rubrics/commits.csv), [queries](rubrics/queries.csv), [data](rubrics/data.csv), [failures](rubrics/failures.csv), [scale](rubrics/scale.csv), [cluster](rubrics/cluster.csv), [streaming](rubrics/streaming.csv), [performance](rubrics/performance.csv). One has a verdict, and it failed. The note says what is known today and which older guarantee the record covers.

| ID | Name | Kind | Status | Note |
| --- | --- | --- | --- | --- |
| OLAP-001 | A load is visible whole or not at all | invariant | PENDING | Covers OLAP-G01. |
| OLAP-002 | Many writers at once lose nothing | invariant | PENDING | Seen on 0.3 with 3 writers and 24 readers: the final data was exact. Covers OLAP-G02 and OLAP-G04. |
| OLAP-003 | A lost reply never doubles or loses a load | invariant | PENDING | Covers OLAP-G03 and OLAP-G05. |
| OLAP-004 | I read what was just written | invariant | PENDING | Not checked on this version. Covers part of OLAP-G06. |
| OLAP-005 | I can query a table as it was | use-case | PENDING | Not built. A candidate the owner may leave out. |
| OLAP-006 | The same query gives the same answer as DuckDB and PySpark | invariant | PENDING | Compared in part with DuckDB, PySpark and SQLite in benchmarks on 0.3 and 0.5. Covers OLAP-G06 and part of OLAP-G08. |
| OLAP-007 | Sums, counts and averages are exact or an error | invariant | PENDING | Built, decimals included. Sums of floats are the same bytes for any order and number of parts in 440 seeds of the engine alone. |
| OLAP-008 | I can compute, sort and filter as in PySpark | use-case | PENDING | Built. Compared with DuckDB with the plan vectors and random queries. |
| OLAP-009 | I can join any tables in any way | use-case | PENDING | Built. The joining itself runs on one worker. |
| OLAP-010 | I can rank and compare rows inside groups | use-case | PENDING | Built. Compared with DuckDB. |
| OLAP-011 | I can count distinct values and get percentiles | use-case | PENDING | Built. Compared with DuckDB. |
| OLAP-012 | It answers all 22 TPC-H questions | use-case | PENDING | Built. All 22 equal DuckDB's at scale 0.1 from both ORMs, and at scale 1 from Python. |
| OLAP-013 | It has the types analysis needs | use-case | PENDING | Built. Every type written, restarted and read back equal, and files of Spark, pandas, pyarrow and DuckDB read equal. |
| OLAP-014 | I can see why a query is slow | use-case | PENDING | Built: what will be read before, and what each step did after. |
| OLAP-015 | A query larger than memory finishes or fails alone | invariant | PENDING | Built: sorts, joins, totals and windows use temporary disk. Covers part of OLAP-G07. |
| OLAP-016 | I can write the result of a query to a table | use-case | PENDING | Built. Right in 20 rounds with random kills through both ORMs. PySpark, the traffic of the client and the negative control are still to do. |
| OLAP-017 | I can load and query files in my bucket | use-case | PENDING | Built. 37 sources of four programs equal DuckDB. The sizes of the record on three workers are still to do. |
| OLAP-018 | I can read my data without this database | use-case | PENDING | Built: Parquet files with a Delta log. DuckDB, pandas and Spark read it equal. The sizes of the record are still to do. |
| OLAP-019 | A result of any size arrives complete | use-case | PENDING | Built. Seen with 5,001,154 rows and one cut connection, from both ORMs. |
| OLAP-020 | A worker that dies doesn't fail my query | liveness | PENDING | Seen once on 0.4: a run over 1,000,000 rows in 167 shards with a worker replaced. Covers part of OLAP-G07. |
| OLAP-021 | Losing the API or the leading process is short | liveness | PENDING | Not checked on this version. Covers part of OLAP-G07. |
| OLAP-022 | Everything goes off and comes back with the data | liveness | PENDING | Seen in process runs on 0.3. Covers SCHED-G04, OLAP-STR-G05 and part of OLAP-G07. |
| OLAP-023 | A slow, busy or missing bucket is survived | liveness | PENDING | Not checked on this version. |
| OLAP-024 | A damaged or missing file is never a wrong answer | invariant | PENDING | Not checked on this version. Covers part of OLAP-G08. |
| OLAP-025 | Old files go away, and never one in use | invariant | PENDING | Open bug: old files are never deleted (`2026-11-27-review-olap-no-object-gc`). |
| OLAP-026 | A table can hold a billion rows | use-case | PENDING | Largest run so far: about 1,000,000 rows. Open bug: a point read fetches whole files (`2026-11-27-review-olap-whole-object-reads`). Covers part of OLAP-G10. |
| OLAP-027 | I can add and remove workers while it works | liveness | PENDING | Not checked on this version. Covers part of OLAP-G09. |
| OLAP-028 | It asks for machines when busy and gives them back | liveness | PENDING | Partly built, and never seen with a real provider. Covers OLAP-G09. |
| OLAP-029 | Thousands of small inserts don't make it slow | liveness | PENDING | Partly built: maintenance joins small files. |
| OLAP-030 | A stream gives every row once, in order | invariant | PENDING | Seen in process runs before 0.3. Covers OLAP-STR-G01. |
| OLAP-031 | A stream survives failures without starting over | liveness | PENDING | Seen in process runs before 0.3. Covers OLAP-STR-G02, OLAP-STR-G03, OLAP-STR-G04 and OLAP-STR-G06. |
| OLAP-032 | Each training process gets its own share, and all get everything | invariant | PENDING | Seen with 2 processes before 0.3. Shuffling and saved positions have not been seen. |
| OLAP-033 | A slow or forgotten reader harms nobody | invariant | PENDING | Seen in process runs before 0.3. |
| OLAP-034 | A dashboard question on 100,000 rows takes under 50 ms | use-case | PENDING | Last seen on 0.3.0: 120 to 137 ms, against 41 to 74 ms for PySpark, 3 to 8 ms for DuckDB and 5 to 11 ms for ClickHouse. |
| OLAP-035 | A question over 100 million rows is as quick as in PySpark, or quicker | use-case | PENDING | Seen for one join of 1,050,000 rows on 0.5: 785 ms against 1,325 ms for PySpark. Covers part of OLAP-G10. |
| OLAP-036 | 32 people can use the dashboards at once | use-case | PENDING | Last seen on 0.3.1: 90 per second at 444 ms, no wrong answer. |
| OLAP-037 | Three workers are at least twice as quick as one | use-case | PENDING | Not checked on this version. Covers part of OLAP-G10. |
| OLAP-038 | Loading is as quick as in PySpark | use-case | PENDING | PySpark was quicker at the first load in the comparison on 0.5. |
| OLAP-039 | A question costs few requests to the bucket | invariant | PENDING | No check has run. Sentence 5 can't hold today: each worker writes a heartbeat to the bucket every 5 s, and the leader renews its lease as often. |
| OLAP-040 | I add a machine with one command | use-case | FAIL | Joining, refusals, leaving, restarts, secrets and removed machines held. When 20 machines of 16 processors and 4 GiB joined 5, 1,020 of 1,032 queries failed (`control_memory_reserve_bytes`). Next: that step again after a fix. [Evidence](evidence/cluster/OLAP-040.md). |
| OLAP-041 | Being wrong about who is alive never changes an answer | invariant | PENDING | Not built. Liveness comes from heartbeats in the bucket. |
| OLAP-042 | Accepted work survives the loss of any two machines | liveness | PENDING | Not built. Accepted work is copied to every ready worker, so accepting takes longer with each machine. |
