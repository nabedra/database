# Standalone OLAP warm reads

At 32 dashboard clients, enabling the partition cache on the same server binary raised correct goodput from **55.18 to 130.95 queries/s** and lowered p99 from **655.88 to 312.70 ms**. The stock release completed **7.72 queries/s** at **4,362.48 ms p99**. The stock comparison includes the newer Parquet read paths. The two combined arms isolate the effect of enabling the cache. [Server option and memory cap](../../server/docs/reference.md#standalone-olap-partition-cache)

![Group A dashboard goodput and p99 for stock, cache off and cache enabled at one and 32 clients. Exact values are in the table below.](olap-warm-reads.png)

## Setup and timing

Standalone Nabedra and its Python ORM shared one x86-64 WSL2 host with local RustFS 1.0.7. The host had a Ryzen 9 8945HS and 23.5 GiB of visible RAM. The harness pinned eight logical CPUs (0, 2, 4, 6, 8, 10, 12, 14), used eight workers, and used the standalone 8 GiB worker accounting budget and 512 MiB task limit. Setup and trial starts used a one-minute load gate below six. All arms used the same seeded 100,000-row fixture (`20261130`), fixture SHA-256 `e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca`, and ORM source tree SHA-256 `72fad0c16ea83f69b40ed3b198e72b3608b8cd5d09542f6043a539126861d9f1`.

| Arm | Release binary | Server option |
| --- | --- | --- |
| Stock | `2032319d5f172e32b41280b2c85e2b989b638487` | Stock 0.3.0 |
| Combined off | `936f1afa3919822e8f7889b27196c5dc84b9e1f1` | Default off |
| Combined enabled | `936f1afa3919822e8f7889b27196c5dc84b9e1f1` | `--olap-partition-cache` |

Group A cycles through point lookup, filtered count, filtered top N, and filtered projection. One or 32 closed-loop clients submit the next query after the previous one finishes. Clients initialize before timing, and sequential queries run before the dashboard windows. Latency ends at full Python result materialization. The fixture oracle checks results outside that timer. Goodput and percentiles use correct in-window completions. In-flight queries drain after the window and are counted separately.

## Dashboard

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

## Sequential grouped aggregate

Each round ran 12 warm executions per arm. Table values are medians of the three per-round percentiles. Grouped aggregates ran outside the Group A concurrency windows.

| Arm | Warm p50 (ms) | Warm p95 (ms) |
| --- | ---: | ---: |
| Stock | 141.05 | 151.88 |
| Combined off | 143.22 | 151.50 |
| Combined enabled | 10.70 | 11.36 |

## Verified partition residency

These separate runs use the combined binary and only projection and point queries on a fixed snapshot. The first projection fetched five partitions in both modes. GET counts are successful Parquet requests observed at RustFS. Repeat projection and point columns show total GETs over the indicated number of queries before each window. Window GETs include drain. All four windows passed the oracle checks with zero errors and zero correctness mismatches.

| Clients | Case | First projection | 12 repeat projections | 13 points | Window GETs | Correct completions | Drained |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Warm hit (enabled) | 5 | 0 | 0 | 0 | 7623 | 1 |
| 1 | Forced miss (off) | 5 | 60 | 13 | 7391 | 2462 | 1 |
| 32 | Warm hit (enabled) | 5 | 0 | 0 | 0 | 8026 | 32 |
| 32 | Forced miss (off) | 5 | 60 | 13 | 7811 | 2571 | 32 |

The residency control tests Parquet reuse for this fixture. Metadata requests are outside its counter. Direct Parquet counts bypass the cache. These results cover one local store, one fixture that fits the cache, and warm closed-loop reads. Remote S3, multi-node deployments, eviction under larger working sets, crash behavior and peak process RSS are outside the measurement.

## Reproduce

Use x86-64 Linux or WSL2 with Docker host networking, Python 3.14 with `venv`, the pinned Rust toolchain, and `flock`. The harness pulls its pinned RustFS image and installs pinned Python dependencies into its working directory. Start with a clean clone of `https://github.com/nabedra/database.git` on a Linux filesystem.

```bash
stock=2032319d5f172e32b41280b2c85e2b989b638487
combined=936f1afa3919822e8f7889b27196c5dc84b9e1f1
harness=91efef7312565a6519028038b122828ad857ff30
bench_dir=$(mktemp -d)

git worktree add --detach "$bench_dir/stock" "$stock"
git worktree add --detach "$bench_dir/combined" "$combined"
git worktree add --detach "$bench_dir/harness" "$harness"
for arm in stock combined; do
  (cd "$bench_dir/$arm" && cargo build --locked --release \
    --manifest-path server/Cargo.toml --bin nabedra-db)
done

cd "$bench_dir/harness"
BENCH_WORK_DIR="$bench_dir/work" BENCH_ORM_PATH="$bench_dir/stock/orm/python" \
  bash scripts/benchmark_olap_warm_reads.sh "$bench_dir/results" \
  "$bench_dir/stock/server/target/release/nabedra-db" "$combined" \
  "$bench_dir/combined/server/target/release/nabedra-db" --olap-partition-cache
```

The [runner](../../scripts/benchmark_olap_warm_reads.sh) rotates the dashboard arm order across three rounds and runs the four residency controls. Budget 22 minutes for timed load windows plus build, setup, ingestion, warm-up, and drain. Each cell writes its measurements to `results.json` under the selected output directory. Take medians across the three dashboard rounds for each arm and client count, and sum the completion, error, and drain counts.
