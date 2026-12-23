# OLAP common operations at two namespace sizes

Compare the [OLAP growth plan's](../../../../plans/olap-scale-limits.md) base
`1489baea10e618b6f4c543e07088ca0d00f643b5` and the implementation head using
the [paired namespace spec](namespace.toml) and the standard 5% regression
threshold. The larger fixture crosses a 16 KiB namespace page on head and is
within both revisions' namespace limits.

| Comparison | Identical workload at 8 and 384 tables | Correctness oracle | Primary measures |
| --- | --- | --- | --- |
| COUNT | 100 unfiltered counts over the same 512 Parquet-backed rows | Exact count and required wire type | p50 and p99 request latency |
| GET | 100 indexed lookups with replacement from seed 20261202 | Exact integer key and 96-byte value | p50 and p99 request latency |
| Insert | 100 single-row inserts with distinct consecutive keys after warmup | Acknowledgements and complete row comparison, plus exact count | p50 and p99 request latency |
| CREATE and DROP | 100 alternating pairs on one temporary name | Exact schema and fresh UUID at CREATE, DROP acknowledgement and exact final membership | Separate p50 and p99 latency for each operation |
| Recovery | Cold API restart and two worker re-enrollments on the committed store, repeated independently per trial | Post-recovery COUNT and GET before timing ends, then exact membership and all rows | End-to-end recovery time and coordinator peak RSS |

Both sides use release binaries, one closed-loop client through
`POST /v1/operations`, two external fixed workers, and one coordinator on the
same Linux runner. The two
revisions answer COUNT differently: a number on the pinned base and a decimal string on
head. They also came before the query plan that the current driver sends, so each side
runs the driver of its own revision, with `ab_drivers=side`. Each trial uses a new
loopback conditional HTTP object store, a SQLite rollback journal with
`synchronous=FULL`, and the ordinary acknowledgement path. The layout uses
16 KiB Parquet partitions, four operation and partition slots and a queue
size of 64. Each worker advertises two threads, 3 GiB of memory with a
256 MiB control reserve, and a 256 MiB per-task limit. The driver and all
children share the first four available logical CPUs and the runner's
inherited memory limit. They use the same local disk and socket path.

The runner alternates side order across one discarded warmup pair and 24
measured pairs. The earlier comparison used six measured pairs. The longer
run improves the precision of the paired intervals. Each measured phase
has eight untimed warmup operations, counting one CREATE and DROP as a pair.
Initial boot, seeding and oracle checks have their own timing boundaries.
Steady request latency covers one HTTP request through response decoding.
Goodput is the number of verified
completions divided by elapsed phase time. The driver aborts on a client
error, timeout or wrong reply and archives the partial trial and logs. A
successful trial has zero such errors.

For recovery, both workers stop before the coordinator is killed. The
replacement API opens the same store using `--cold-start`. Recovery includes
the production fencing delays, starting both workers, and verifying a COUNT
and GET. The report also shows time through the supervisor's API readiness
signal and the new coordinator's kernel `VmHWM`. The latter captures short
startup peaks between RSS samples. For other phases, the summed process RSS
peak is sampled every 25 ms and includes the client, object store and all
three server processes. Summed RSS can count shared pages multiple times.
Process CPU seconds and store request counts include background activity
during the measured phase. Store counters retain attempts and response
statuses by method, including missing-object reads and failed conditions.
Maintenance attempts include `/v1/maintenance`,
`/v1/maintenance/delete_versions`, and the batch capability probe. The
cleanup table reports successful single-delete and batch requests separately
from the number of version entries in successful batches. Committed removals
count the versions removed from the object store. A request for a stale or
absent version succeeds as a no-op and increments only the requested count.

The A/B summary shows the median paired head/base cost ratio and its 95%
bootstrap interval. The workload table reports median within-trial p50, p95
and p99, the sample counts, goodput and resource totals. Recovery has one
observation per trial per size. Its p95 and p99 summarize the observed tail
across trials. The closed-loop results describe the common request path
for one client using the loopback object store.

## Run on Actions

```sh
gh workflow run nabedra-build.yml --repo nabedra/database --ref <ref-with-this-spec> \
  -f sha=<full-head-sha> -f ab_base=1489baea10e618b6f4c543e07088ca0d00f643b5 \
  -f request_id=olap-scale-ab-<head7> -f base=false -f jobs=ab \
  -f ab_specs=olap/namespace -f ab_drivers=side
```

The job summary and `ab-olap-namespace` artifact contain the paired metrics
and absolute workload results. The artifact has `results.json` and
`workloads.md`, plus raw samples, resource counters, binary hashes and
revision metadata under `trials/`.

## Reproduce with existing release binaries

```sh
export NABEDRA_PERF_BASE_SHA=1489baea10e618b6f4c543e07088ca0d00f643b5
export NABEDRA_PERF_HEAD_SHA=<full-head-sha>
export NABEDRA_PERF_FIXTURE_SHA=$(git rev-parse HEAD)
export NABEDRA_PERF_EVIDENCE=/path/to/evidence/trials
python3.11 scripts/testing/ab.py docs/testing/perf/olap/namespace.toml \
  /path/to/base/nabedra-db /path/to/head/nabedra-db --output /path/to/evidence
python3.11 scripts/testing/olap_namespace_ab.py summary /path/to/evidence
```

For a shorter local run, pass `--rounds 6` to `ab.py`.
