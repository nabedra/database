# Standalone OLAP warm reads

At 32 dashboard clients, ordinary `nabedra-db serve` on automatic-cache SHA `5dc58ce734bc49333cdc8841906d72af5aca746d` completed **90.43 correct queries/s at 444.54 ms p99** on the 100,000-row release fixture. Historical ordinary serve completed **41.35 queries/s at 904.79 ms p99**, and stock 0.3.0 completed **5.07 queries/s at 6,594.90 ms p99**. All three builds had zero query errors and zero correctness mismatches at both client counts across three rounds.

![Goodput and p99 latency at one and 32 clients for all three binaries under ordinary serve, with the median and range across three rounds.](olap-warm-reads.png)

## Performance review

Every arm used ordinary `nabedra-db serve` with eight workers, a 3 GiB worker budget, a 1 GiB task limit, and 64 MiB partitions. The client, server, and RustFS shared eight pinned logical CPUs (0, 2, 4, 6, 8, 10, 12, 14) on an AMD Ryzen 9 8945HS host with 23.5 GiB visible RAM, WSL2, and ext4. Each cell started a fresh server and RustFS 1.0.7 store. The harness waited for one-minute load below six before starting setup and measurement phases. [Raw results and per-request samples](results/2026-12-01-5dc58ce734bc/)

| Build | Source commit | Executable SHA-256 |
| --- | --- | --- |
| Stock 0.3.0 | `2032319d5f172e32b41280b2c85e2b989b638487` | `d3cfa6d7c6d3de821212d59b778936b266db8a9ae7c4d45bc760e56bff1cacb4` |
| Historical default | `936f1afa3919822e8f7889b27196c5dc84b9e1f1` | `85f7713b8f7cd0cb186614809fe839694ef229b56ecbeac1f3b75771f48a8a97` |
| Automatic default | `5dc58ce734bc49333cdc8841906d72af5aca746d` | `c42c4f0858798a11b5f544d3ca81c9fc5f1702bbdf370738bed54f9fd4bd0fde` |

The three executables were Linux x86-64 release builds with `olap,s3` on Rust 1.94.1. The stock executable was built from the SHA of the published 0.3.0 benchmark. The historical default already includes the batch-based reader. The automatic archive SHA-256 was `2bd0b19235f01ea44aac393a53cb301b7be17962498f2527bcded7c021b4df26`. Its build record named the tested source SHA, and the archive's embedded manifest matched the executable. [Stock build](https://github.com/nabedra/database/actions/runs/46610897014/artifacts/15468517887), [historical build](https://github.com/nabedra/database/actions/runs/46620608352/artifacts/15472588111), [automatic build](https://github.com/nabedra/database/actions/runs/46630714018/artifacts/15478634224), [published 0.3.0 benchmark](olap-comparison.md)

All arms ingested the same 100,000 rows from seed `20261130` (fixture SHA-256 `e9881f1e94f305719b8c1a22209f9451056d79a703fcd4d293053b6b806cc0ca`) with the release Python ORM (source tree SHA-256 `72fad0c16ea83f69b40ed3b198e72b3608b8cd5d09542f6043a539126861d9f1`) on Python 3.14.4. They used acknowledged inserts into the same Parquet schema and read a stable committed snapshot through the same token-authenticated loopback HTTP API. The fixture oracle checked full results from each query. The read windows had no concurrent writes, with a 30-second client timeout. [OLAP guarantees](../testing/guarantees/olap.md)

Group A cycles through point lookup, filtered count, filtered top N, and filtered projection. One or 32 closed-loop clients submit the next query after the previous one finishes. Clients initialize before the timing window, after a sequential query sweep. Latency ends at full Python result materialization. Oracle verification runs outside each query's latency timer. Each arm ran one 60-second window per client count in each of three rounds, with arm order rotated across rounds.

## Dashboard

Goodput and percentiles are medians of the three per-window values. Counts are sums across windows. Drained queries returned correct results after the deadline.

| Clients | Build | Goodput (q/s) | p50 (ms) | p95 (ms) | p99 (ms) | Correct in window | Errors | Drained |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Stock 0.3.0 | 4.97 | 211.23 | 233.58 | 240.52 | 894 | 0 | 3 |
| 1 | Historical default | 41.02 | 23.89 | 35.69 | 40.02 | 7,385 | 0 | 3 |
| 1 | Automatic default | 75.82 | 10.28 | 32.28 | 35.86 | 13,596 | 0 | 3 |
| 32 | Stock 0.3.0 | 5.07 | 6,292.93 | 6,560.31 | 6,594.90 | 910 | 0 | 96 |
| 32 | Historical default | 41.35 | 784.05 | 875.19 | 904.79 | 7,399 | 0 | 96 |
| 32 | Automatic default | 90.43 | 352.87 | 419.75 | 444.54 | 16,311 | 0 | 96 |

## Paired ratios

Each ratio divides the automatic result by the comparator in the same round. Values give the median and observed minimum–maximum across three rounds.

| Clients | Comparator | Goodput ratio | p99 ratio |
| ---: | --- | ---: | ---: |
| 1 | Stock 0.3.0 | 15.29× (15.02–15.32) | 0.147× (0.143–0.150) |
| 1 | Historical default | 1.85× (1.82–1.85) | 0.896× (0.841–0.911) |
| 32 | Stock 0.3.0 | 17.97× (17.82–17.98) | 0.068× (0.067–0.071) |
| 32 | Historical default | 2.18× (2.17–2.27) | 0.495× (0.491–0.524) |

## Sequential grouped aggregate

The sequential sweep included 12 warm grouped aggregates per arm and round. Values are medians of the three per-round percentiles.

| Build | Warm p50 (ms) | Warm p95 (ms) |
| --- | ---: | ---: |
| Stock 0.3.0 | 216.91 | 228.97 |
| Historical default | 213.42 | 238.17 |
| Automatic default | 16.57 | 17.81 |

## Partition residency

Each row uses a fresh process and namespace. The first projection comes immediately after ingest and before any partition query. Subsequent reads and the 60-second point/projection window are warm on the automatic build. The proxy counts all Parquet GET attempts, including those finishing during drain.

| Clients | Build | First projection | 12 repeat projections | 13 points | Window + drain | Correct in window | Errors | Drained |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Stock 0.3.0 | 5 | 60 | 13 | 917 | 304 | 0 | 1 |
| 1 | Historical default | 5 | 60 | 13 | 5,256 | 1,751 | 0 | 1 |
| 1 | Automatic default | 5 | 0 | 0 | 0 | 5,142 | 0 | 1 |
| 32 | Stock 0.3.0 | 5 | 60 | 13 | 1,019 | 307 | 0 | 32 |
| 32 | Historical default | 5 | 60 | 13 | 5,638 | 1,846 | 0 | 32 |
| 32 | Automatic default | 5 | 0 | 0 | 0 | 5,510 | 0 | 32 |

## Startup memory and minimum budget

The process probe samples Linux `VmRSS` immediately after `/health/ready`, before creating its two-row fixture. The explicit minimum-memory configuration uses 2,944,663,552 bytes and a 1 GiB task limit. The stock and historical binaries reported ready at that floor, then timed out on their first operation. The automatic binary completed the cold and repeated reads correctly at the floor, issuing one Parquet GET per read. All three rejected startup one byte below the floor. [Raw process output](results/2026-12-01-5dc58ce734bc/startup.txt), [startup process check](../../scripts/testing/olap_cache_startup.py)

| Build | Default ready RSS (KiB) | Minimum-budget ready RSS (KiB) | Default GETs for cold projection / point / repeat projection |
| --- | ---: | ---: | --- |
| Stock 0.3.0 | 23,864 | 23,068 | 1 / 1 / 1 |
| Historical default | 23,944 | 23,868 | 1 / 1 / 1 |
| Automatic default | 23,692 | 23,724 | 1 / 0 / 0 |

## Reproduce

Use an x86-64 Linux or WSL2 checkout of `5dc58ce734bc49333cdc8841906d72af5aca746d` with Docker host networking, Python 3.14 with `venv`, and the verified release executables. Make the comparator commits available in the checkout and set `BENCH_DIR` to an absolute, unused Linux scratch directory, `RELEASE_ORM` to the `orm/python` directory at the stock SHA, and each binary variable to an absolute path. Run serially on an idle host.

```bash
set -euo pipefail
unset http_proxy https_proxy all_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY
mkdir -p "$BENCH_DIR"
exec 9>"${BENCH_LOCK:-$BENCH_DIR/benchmark.lock}"
flock -n 9

declare -A revisions=(
  [stock]=2032319d5f172e32b41280b2c85e2b989b638487
  [historical]=936f1afa3919822e8f7889b27196c5dc84b9e1f1
  [automatic]=5dc58ce734bc49333cdc8841906d72af5aca746d
)
declare -A binaries=(
  [stock]="$STOCK_BINARY" [historical]="$HISTORICAL_BINARY" [automatic]="$AUTOMATIC_BINARY"
)
measure() {
  local output=$1 arm=$2
  shift 2
  python3.14 scripts/benchmark_olap_compare.py \
    --nabedra-sha "${revisions[$arm]}" --nabedra-binary "${binaries[$arm]}" \
    --orm-path "$RELEASE_ORM" --work-dir "$BENCH_DIR/work" \
    --output "$BENCH_DIR/results/$output/$arm" \
    --engines nabedra --sizes 100000 --seed 20261130 --cpus 8 --seconds 60 --load-limit 6 "$@"
}
for round in 1 2 3; do
  case "$round" in
    1) order=(stock historical automatic) ;;
    2) order=(historical automatic stock) ;;
    3) order=(automatic stock historical) ;;
  esac
  for arm in "${order[@]}"; do
    measure "round-$round/dashboard" "$arm" --clients 1 32
  done
done
for clients in 1 32; do
  measure "residency/$clients" stock --clients "$clients" --partition-cache-case historical-off
  measure "residency/$clients" historical --clients "$clients" --partition-cache-case historical-off
  measure "residency/$clients" automatic --clients "$clients" --partition-cache-case warm-hit
done
venv=$(find "$BENCH_DIR/work" -maxdepth 1 -type d -name 'venv-*' -print -quit)
"$venv/bin/python" -m scripts.testing.olap_cache_startup \
  --binary "$AUTOMATIC_BINARY" --historical-binary "$HISTORICAL_BINARY"
"$venv/bin/python" -m scripts.testing.olap_cache_startup --historical-binary "$STOCK_BINARY"
```

These commands belong to the revisions above. The current scripts send the query plan that came after them, so they no longer drive the stock and historical binaries, and `olap_cache_startup` has no `--historical-binary`. Run them from a checkout of that time.

The residency selector restricts the mix to projection and point reads and activates the loopback GET counter. Every measured server uses the ordinary CLI. The startup check also verifies both retired cache options are rejected by the automatic binary. [Benchmark harness](../../scripts/benchmark_olap_compare.py), [automatic cache budget](../../server/docs/reference.md#standalone-olap-partition-cache)

## Interpretation

The stock comparison includes the newer Parquet read paths. The historical comparison measures the ordinary-serve behavior before automatic startup. The ranges show observed variation across three matched rounds on one host. The OS page cache stayed intact. The fixture fits the cache, and direct Parquet counts in Group A still use storage. The benchmark covers local S3, a fixed committed snapshot, and closed-loop load. Remote S3, distributed deployments, eviction at larger working sets, crash behavior, and peak RSS are outside its scope.
