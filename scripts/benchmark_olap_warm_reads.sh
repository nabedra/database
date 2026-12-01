#!/usr/bin/env bash
# Compare stock and combined-cache OLAP release binaries on the same dashboard.
set -euo pipefail

if (( $# != 2 && $# != 5 )) || [[ $# == 5 && $5 != --olap-partition-cache ]]; then
    echo "Usage: bash $0 OUTPUT BASE_BINARY [HEAD_SHA HEAD_BINARY --olap-partition-cache]" >&2
    exit 2
fi

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
output=$1
base_binary=$2
base_sha=2032319d5f172e32b41280b2c85e2b989b638487
head_sha=${3:-}
head_binary=${4:-}
rounds=${BENCH_ROUNDS:-3}
work_dir=${BENCH_WORK_DIR:-$HOME/scratch/olap-compare}
if [[ ! $rounds =~ ^[1-9][0-9]*$ || ! -x $base_binary || ( $# == 5 && ! -x $head_binary ) ]]; then
    echo "Provide executable release binaries and a positive BENCH_ROUNDS." >&2
    exit 2
fi

git -C "$root" rev-parse --verify "$base_sha^{commit}" >/dev/null
if [[ -n $head_binary ]]; then
    head_sha=$(git -C "$root" rev-parse --verify "$head_sha^{commit}")
fi
docker info --format '{{.ServerVersion}}' >/dev/null
mkdir -p "$(dirname "$output")" "$work_dir"
exec 9>"${BENCH_LOCK:-$work_dir/benchmark.lock}"
flock -n 9 || { echo "Another benchmark holds the run lock." >&2; exit 1; }
mkdir "$output"

# The ORM chooses its HTTP transport using proxy configuration.
unset http_proxy https_proxy all_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY
failed=0
extra_args=()
if [[ -n ${BENCH_RUSTFS_PORT:-} ]]; then
    extra_args+=(--rustfs-port "$BENCH_RUSTFS_PORT")
fi
if [[ -n ${BENCH_ORM_PATH:-} ]]; then
    extra_args+=(--orm-path "$BENCH_ORM_PATH")
fi

measure() {
    local destination=$1 revision=$2 binary=$3
    shift 3
    local containers
    containers=$(docker ps --format '{{.Names}} {{.Image}}')
    if pgrep -ax 'nabedra-db|rustfs|cargo|rustc|pgbench|sysbench|fio' ||
        grep -Ei 'olap-compare|rustfs|benchmark|nabedra' <<< "$containers"; then
        echo "A competing service, build, or benchmark is running." >&2
        exit 1
    fi
    "${BENCH_PYTHON:-python3}" "$root/scripts/benchmark_olap_compare.py" \
        --nabedra-sha "$revision" --nabedra-binary "$binary" \
        --work-dir "$work_dir" --output "$output/$destination" \
        --engines nabedra --sizes 100000 --seed 20261130 \
        --cpus "${BENCH_CPUS:-8}" --seconds "${BENCH_SECONDS:-60}" \
        --load-limit "${BENCH_LOAD_LIMIT:-6}" "${extra_args[@]}" "$@" || failed=1
}

# Check residency once at each client count. Both controls use the full head
# when supplied, so their only server setting difference is the cache flag.
for clients in 1 32; do
    if [[ -n $head_binary ]]; then
        measure "residency/warm-hit-$clients/head" "$head_sha" "$head_binary" \
            --clients "$clients" --partition-cache-case warm-hit --olap-partition-cache
        measure "residency/forced-miss-$clients/head-off" "$head_sha" "$head_binary" \
            --clients "$clients" --partition-cache-case forced-miss
    else
        measure "residency/forced-miss-$clients/base" "$base_sha" "$base_binary" \
            --clients "$clients" --partition-cache-case forced-miss
    fi
done

# Rotate the dashboard arm order across rounds. Each arm uses the original
# Group A load and also records the sequential grouped-aggregate query.
sides=(base)
if [[ -n $head_binary ]]; then
    sides+=(head-off head)
fi
for (( round = 1; round <= rounds; round++ )); do
    for (( offset = 0; offset < ${#sides[@]}; offset++ )); do
        side=${sides[(round - 1 + offset) % ${#sides[@]}]}
        destination="round-$round/dashboard/$side"
        case $side in
            base) measure "$destination" "$base_sha" "$base_binary" --clients 1 32 ;;
            head-off) measure "$destination" "$head_sha" "$head_binary" --clients 1 32 ;;
            head) measure "$destination" "$head_sha" "$head_binary" --clients 1 32 --olap-partition-cache ;;
        esac
    done
done

exit "$failed"
