# Performance review
Performance shall be measured by including records in `rubrics/performance.csv`. Each of these records shall include a case of interest for the end user; for example, point-read latency, point-write latency, writing 100K rows, reading 100K rows, joins, aggregations, etc. You can research online what are the usual metrics to benchmark for the product or app we're developing. Try to make the tests small and be sensitive to costs: perhaps a query that has to study 5 PB of data might be useful to benchmark, but its cost might be too big for now to budget it. Also, beware of the hardware limitations of the laptop in which you are running.

You can use cloud services when allowed. For now, you can only make use of AWS S3 buckets and any use of Github Actions (run manually).

After you finish the performance review, update the `STATUS.md` with the new status of what you got.

## Competitors with whom to compare our benchmarks
- OLTP, replicated point operations: ScyllaDB, Cassandra, MongoDB
- OLTP, relational transactions: PostgreSQL, MySQL, CockroachDB, YugabyteDB
- OLTP, embedded: SQLite
- OLAP, distributed: Spark SQL, ClickHouse, Trino
- OLAP, single node: DuckDB, ClickHouse
- Cache: Valkey, Redis, Memcached
- Events: Kafka, Redpanda, Pulsar, NATS JetStream
- Vector search: pgvector, Qdrant, Milvus, Pinecone