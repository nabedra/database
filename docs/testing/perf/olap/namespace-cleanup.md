# OLAP requests during active namespace cleanup

The [paired spec](namespace-cleanup.toml) compares pre-batch
`e8d80dd5191ca58e163c632cbed418ca0b4bdeac` and first-batch
`0e6c63ba2c86257d706589ee647ad39dc83ca846`. Both sides use the same
batch-capable loopback HTTP store, SQLite `synchronous=FULL`, and the
[ordinary namespace setup](namespace.md). The pinned revisions isolate the
batch change from later coordinator work.

| Comparison | Identical workload | Correctness oracle | Primary measures |
| --- | --- | --- | --- |
| GET | 128 indexed lookups with replacement from seed 20261202 | Every key and value, exact final row count and membership | p50 and p99 request latency |
| Insert | 128 single-row inserts with consecutive keys | Every acknowledgement, full final rows and exact membership | p50 and p99 request latency |

Each phase starts with a separate fresh cluster, 384 tables and 512 seeded
rows. One closed-loop HTTP client performs eight untimed warmup operations
and starts the measured requests 750 ms before the persisted generation
deadline. The production sweeper rotates and reclaims pages on its usual
schedule. The fixture records successful committed removals with monotonic
timestamps. The read-only SQLite checks run outside the foreground request
window. They capture the real generation's page versions and check that
the generation rotated and that page versions disappeared. A phase is
invalid without in-window committed removals from the side's expected
delete path and a matching reduction in stored page versions. Invalid
trials retain diagnostic artifacts and stop the comparison.

The run alternates order across one discarded warmup pair and six measured
pairs. The paired report uses the usual 5% threshold and 95% bootstrap
interval. The workload table adds absolute p50, p95 and p99, goodput,
successful delete attempts, minimum in-window removals across trials, CPU
and RSS on the measured runner. The artifact includes seed and startup
costs, per-request samples, operation counts, binary hashes and exact
removal timestamps. Compare ratios within this run. Runner CPU models and
cleanup exposure differ across separate Actions runs.

## Run on Actions

```sh
gh workflow run nabedra-build.yml --repo nabedra/database --ref <ref-with-this-spec> \
  -f ab_base=e8d80dd5191ca58e163c632cbed418ca0b4bdeac \
  -f sha=0e6c63ba2c86257d706589ee647ad39dc83ca846 \
  -f request_id=olap-active-cleanup -f base=false -f jobs=ab \
  -f ab_specs=olap/namespace-cleanup -f ab_drivers=harness
```

The job summary and `ab-olap-namespace-cleanup` artifact contain the
pair verdict and workload evidence.
