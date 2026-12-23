#!/usr/bin/env bash
# Twenty machines of 16 processors and 4 GiB join five others while queries run: the joining steps of
# the check of OLAP-040, with a program that takes this host for one of 16 processors.
#   olap_many_processors.sh [processors]
set -euo pipefail
processors=${1:-16}
root=$(git rev-parse --show-toplevel)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$root/server/target}

# What Rust asks for the number of processors. The source of the server stays as it is.
cat > "$work/processors.c" <<'C'
#define _GNU_SOURCE
#include <sched.h>
#include <string.h>
int sched_getaffinity(pid_t process, size_t size, cpu_set_t *set) {
    (void)process;
    memset(set, 0, size);
    for (int n = 0; n < PROCESSORS; n++) CPU_SET_S(n, size, set);
    return 0;
}
C
cc -O1 -DPROCESSORS="$processors" -c -o "$work/processors.o" "$work/processors.c"
cargo rustc --locked --release --manifest-path "$root/server/Cargo.toml" --bin nabedra-db -- \
  -C link-arg="$work/processors.o"
cp "$CARGO_TARGET_DIR/release/nabedra-db" "$work/nabedra-db"
out="$root/evidence/olap-many-processors"
mkdir -p "$out"
python3 -u "$root/docs/testing/1.0.0/olap/helpers/OLAP-040/check.py" --binary "$work/nabedra-db" \
  --other-version "$work/nabedra-db" --unchecking "$work/nabedra-db" --out "$out" \
  --only join,twenty --machine-cpus 0
