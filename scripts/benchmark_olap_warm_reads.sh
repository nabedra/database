#!/usr/bin/env bash
# Compare ordinary serve on a historical binary and the automatic-cache binary.
set -euo pipefail

if (( $# != 5 )); then
    echo "Usage: bash $0 OUTPUT HISTORICAL_SHA HISTORICAL_BINARY DEFAULT_SHA DEFAULT_BINARY" >&2
    exit 2
fi

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
output=$1
historical_sha=$2
historical_binary=$3
default_sha=$4
default_binary=$5
rounds=${BENCH_ROUNDS:-3}
work_dir=${BENCH_WORK_DIR:-$HOME/scratch/olap-compare}
if [[ ! $rounds =~ ^[1-9][0-9]*$ || ! -x $historical_binary || ! -x $default_binary ]]; then
    echo "Provide executable release binaries and a positive BENCH_ROUNDS." >&2
    exit 2
fi

historical_sha=$(git -C "$root" rev-parse --verify "$historical_sha^{commit}")
default_sha=$(git -C "$root" rev-parse --verify "$default_sha^{commit}")
if [[ $historical_sha == "$default_sha" || $historical_binary -ef $default_binary ]]; then
    echo "Provide distinct historical and automatic-cache binaries." >&2
    exit 2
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

# Each cell starts a new server and ingests a fresh namespace before the first
# projection. Warm observations and historical repeated GETs have separate labels.
for clients in 1 32; do
    measure "residency/warm-hit-$clients/automatic" "$default_sha" "$default_binary" \
        --clients "$clients" --partition-cache-case warm-hit
    measure "residency/historical-off-$clients/historical" "$historical_sha" "$historical_binary" \
        --clients "$clients" --partition-cache-case historical-off
done

# Alternate dashboard arm order across rounds on the same host.
sides=(historical automatic)
for (( round = 1; round <= rounds; round++ )); do
    for (( offset = 0; offset < ${#sides[@]}; offset++ )); do
        side=${sides[(round - 1 + offset) % ${#sides[@]}]}
        destination="round-$round/dashboard/$side"
        case $side in
            historical) measure "$destination" "$historical_sha" "$historical_binary" --clients 1 32 ;;
            automatic) measure "$destination" "$default_sha" "$default_binary" --clients 1 32 ;;
        esac
    done
done

exit "$failed"
