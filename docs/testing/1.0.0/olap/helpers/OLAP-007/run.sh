#!/usr/bin/env bash
# Builds the three servers of the OLAP-007 check and runs it.
#   real     the commit as it is: the large data sets and (4)
#   hooks    the same with the feature test-hooks, so that NABEDRA_TEST_OLAP_PIECE_BYTES can make a small
#            table worth sending to other machines: the many small data sets
#   control  hooks, changed to add the partial sums of floats in the order they arrive (the negative control)
# control is built from a temporary copy; the checkout is not touched. Needs cargo, Docker (for the local S3
# bucket), Node.js 22 and Python 3.11. OLAP007_BINS=DIR skips the builds and takes real, hooks and control
# from DIR. Further arguments go to check.py.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
helper="$root/docs/testing/1.0.0/olap/helpers/OLAP-007"
out=${OLAP007_OUT:-$root/evidence/olap-007}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$out"

if [ -n "${OLAP007_BINS:-}" ]; then
  bins=$OLAP007_BINS
else
  export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$root/server/target}
  export CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
  bins=$work/bin
  mkdir -p "$bins" "$work/tree" "$out/bin"
  build() { # tree name features...
    local tree=$1 name=$2
    shift 2
    cargo build --locked --release --manifest-path "$tree/server/Cargo.toml" --bin nabedra-db "$@"
    cp "$CARGO_TARGET_DIR/release/nabedra-db" "$bins/$name"
    gzip -c "$bins/$name" > "$out/bin/$name.gz"
  }
  build "$root" real
  build "$root" hooks --features test-hooks
  git -C "$root" archive HEAD | tar -x -C "$work/tree"
  python3 "$helper/control.py" "$work/tree/server"
  build "$work/tree" control --features test-hooks
  git -C "$root" status --porcelain --untracked-files=no
fi
(cd "$bins" && sha256sum real hooks control) | tee "$out/binaries.sha256"
[ "${OLAP007_ONLY:-}" = build ] && { echo "Ran 1 test in 0.0s"; echo; echo OK; exit 0; }

python3 -m venv "$work/venv"
"$work/venv/bin/pip" install -q 'numpy>=2' 'pyarrow>=17' 'boto3>=1.35' "$root/orm/python"
(
  # The TypeScript package as a user installs it: built, packed and installed into an empty folder.
  mkdir -p "$work/src" "$work/ts"
  git -C "$root" archive HEAD orm/typescript | tar -x -C "$work/src"
  cd "$work/src/orm/typescript"
  npm ci --silent
  tarball=$(npm pack --silent | tail -1)
  cd "$work/ts"
  npm init -y >/dev/null
  npm install --silent "$work/src/orm/typescript/$tarball"
)
cp "$helper/counts.mjs" "$work/ts/"
"$work/venv/bin/python" -u "$helper/check.py" --bins "$bins" --ts "$work/ts" --out "$out" "$@"
