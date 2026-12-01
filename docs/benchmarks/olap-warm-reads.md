# Standalone OLAP warm reads

In the historical opt-in experiment at 32 dashboard clients, enabling the partition cache on the same server binary raised correct goodput from **55.18 to 130.95 queries/s** and lowered p99 from **655.88 to 312.70 ms**. The stock release completed **7.72 queries/s** at **4,362.48 ms p99**. The stock comparison includes the newer Parquet read paths. The two combined arms isolate the effect of enabling the cache. [Automatic cache and memory budget](../../server/docs/reference.md#standalone-olap-partition-cache)

![Group A dashboard goodput and p99 for stock, cache off and cache enabled at one and 32 clients. Exact values are in the table below.](olap-warm-reads.png)

## Historical setup and timing

Standalone Nabedra and its Python ORM shared one x86-64 WSL2 host with local RustFS 1.0.7. The host had a Ryzen 9 8945HS and 23.5 GiB of visible RAM. The harness pinned eight logical CPUs (0, 2, 4, 6, 8, 10, 12, 14), used eight workers, and used ordinary resource defaults. Both tested binaries used a 3 GiB worker budget and a 1 GiB task limit. The earlier harness recorded a 512 MiB profile label for this arm while passing no resource override. Setup and trial starts used a one-minute load gate below six. All arms used the same seeded 100,000-row fixture (`20261130`), fixture SHA-256 `e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca`, and ORM source tree SHA-256 `72fad0c16ea83f69b40ed3b198e72b3608b8cd5d09542f6043a539126861d9f1`.

| Historical arm | Release binary | Historical startup behavior |
| --- | --- | --- |
| Stock | `2032319d5f172e32b41280b2c85e2b989b638487` | Stock 0.3.0 |
| Combined off | `936f1afa3919822e8f7889b27196c5dc84b9e1f1` | Default off |
| Combined enabled | `936f1afa3919822e8f7889b27196c5dc84b9e1f1` | Explicit opt-in supported by that revision |

Group A cycles through point lookup, filtered count, filtered top N, and filtered projection. One or 32 closed-loop clients submit the next query after the previous one finishes. Clients initialize before timing, and sequential queries run before the dashboard windows. Latency ends at full Python result materialization. The fixture oracle checks results outside that timer. Goodput and percentiles use correct in-window completions. In-flight queries drain after the window and are counted separately.

## Historical dashboard

Each row summarizes three 60-second windows. Goodput and latency are medians of the three per-window values. Counts are sums across windows. Every query type produced correct in-window results in every window, with zero correctness mismatches and zero errors.

| Clients | Arm | Goodput (q/s) | p50 (ms) | p95 (ms) | p99 (ms) | Correct completions | Errors | Drained |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Stock | 7.63 | 138.82 | 153.44 | 156.08 | 1373 | 0 | 3 |
| 1 | Combined off | 54.15 | 17.91 | 27.09 | 30.29 | 9763 | 0 | 3 |
| 1 | Combined enabled | 105.68 | 7.90 | 22.88 | 25.20 | 19045 | 0 | 3 |
| 32 | Stock | 7.72 | 4142.41 | 4271.24 | 4362.48 | 1392 | 0 | 96 |
| 32 | Combined off | 55.18 | 581.26 | 638.33 | 655.88 | 9390 | 0 | 96 |
| 32 | Combined enabled | 130.95 | 245.00 | 296.39 | 312.70 | 23559 | 0 | 96 |

Ratios divide combined enabled by the comparator within each round. The table shows the median and range of those three ratios.

| Clients | Comparator | Goodput ratio | p99 ratio |
| ---: | --- | ---: | ---: |
| 1 | Stock | 13.87× (13.84–13.91) | 0.16× (0.16–0.16) |
| 1 | Combined off | 1.95× (1.93–1.97) | 0.83× (0.82–0.85) |
| 32 | Stock | 16.87× (16.82–17.08) | 0.07× (0.07–0.08) |
| 32 | Combined off | 2.35× (2.28–3.00) | 0.48× (0.34–0.51) |

## Historical sequential grouped aggregate

Each round ran 12 warm executions per arm. Table values are medians of the three per-round percentiles. Grouped aggregates ran outside the Group A concurrency windows.

| Arm | Warm p50 (ms) | Warm p95 (ms) |
| --- | ---: | ---: |
| Stock | 141.05 | 151.88 |
| Combined off | 143.22 | 151.50 |
| Combined enabled | 10.70 | 11.36 |

## Historical partition residency

These separate runs used the historical combined binary and only projection and point queries on a fixed snapshot. The first measured projection fetched five partitions in both modes. Ingest verification ran before that projection. GET counts are successful Parquet requests observed at RustFS. Repeat projection and point columns show total GETs over the indicated number of queries before each window. Window GETs include drain. All four windows passed the oracle checks with zero errors and zero correctness mismatches.

| Clients | Case | First projection | 12 repeat projections | 13 points | Window GETs | Correct completions | Drained |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Combined enabled (historical) | 5 | 0 | 0 | 0 | 7623 | 1 |
| 1 | Combined off (historical) | 5 | 60 | 13 | 7391 | 2462 | 1 |
| 32 | Combined enabled (historical) | 5 | 0 | 0 | 0 | 8026 | 32 |
| 32 | Combined off (historical) | 5 | 60 | 13 | 7811 | 2571 | 32 |

The residency control tests Parquet reuse for this fixture. Metadata requests are outside its counter. Direct Parquet counts bypass the cache. These results cover one local store, one fixture that fits the cache, and warm closed-loop reads. Remote S3, multi-node deployments, eviction under larger working sets, crash behavior and peak process RSS are outside the measurement.

## Benchmark automatic startup

Use x86-64 Linux or WSL2 with Docker host networking, Python 3.14 with `venv`,
and `flock`. Use a clean checkout on a Linux filesystem and executable
`nabedra-db` binaries from the pinned S3 release build artifacts. The
historical comparator below already includes the batch-based reader and uses
its historical default when launched with ordinary `serve`. The stock release
SHA from the table above is another option.

```bash
bench_dir="$HOME/scratch/olap-warm-benchmark"
historical_sha=936f1afa3919822e8f7889b27196c5dc84b9e1f1
automatic_sha=$(git rev-parse HEAD)
bash scripts/benchmark_olap_warm_reads.sh "$bench_dir/results" \
  "$historical_sha" "$bench_dir/historical/nabedra-db" \
  "$automatic_sha" "$bench_dir/automatic/nabedra-db"
```

The [runner](../../scripts/benchmark_olap_warm_reads.sh) alternates two
dashboard arms over three rounds. Each residency cell launches ordinary
`serve`, ingests into a fresh namespace, and runs its first projection before
any other partition query. That projection must issue Parquet GETs. Repeat
projections and point reads on the automatic arm must issue zero, including
the load window and drain. The historical arm reports its observed repeated
GETs separately. Each cell writes `results.json` beneath the output directory.
Use the medians of the three per-round dashboard metrics and sum the
completion, error, and drain counts.

The [startup process check](../../scripts/testing/olap_cache_startup.py) also
accepts both binaries. It reports RSS at readiness, verifies correct queries
at the exact minimum memory budget, and checks startup failure one byte below
that floor.
