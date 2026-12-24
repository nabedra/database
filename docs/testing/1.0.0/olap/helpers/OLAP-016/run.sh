#!/usr/bin/env bash
# Builds what the OLAP-016 check needs and runs it:
#   real     the commit as it is
#   control  the same changed so that it writes before it has finished its checks (the negative control),
#            built from a temporary copy; the checkout is not touched
# and the TypeScript ORM, and a venv with PySpark, DuckDB and boto3.
# Needs cargo, Node 22, Java 17 or newer and Docker. Run from anywhere in the checkout; further arguments go to
# check.py. OLAP016_BINARIES names a folder that already has "real" and "control", to try the check without a
# build.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
helper="$root/docs/testing/1.0.0/olap/helpers/OLAP-016"
target=${CARGO_TARGET_DIR:-$root/server/target}
export CARGO_TARGET_DIR=$target
out=${OLAP016_OUT:-$root/evidence/olap-016}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/tree" "$out/bin"

build() { # directory name
  cargo build --locked --release --manifest-path "$1/server/Cargo.toml" --bin nabedra-db
  cp "$target/release/nabedra-db" "$work/bin/$2"
  gzip -c "$work/bin/$2" > "$out/bin/nabedra-db-$2.gz"
}

if [ -n "${OLAP016_BINARIES:-}" ]; then
  cp "$OLAP016_BINARIES/real" "$OLAP016_BINARIES/control" "$work/bin/"
else
  build "$root" real
  git -C "$root" archive HEAD | tar -x -C "$work/tree"
  python3 "$helper/control.py" "$work/tree/server"
  build "$work/tree" control
  git -C "$root" status --porcelain --untracked-files=no
fi

typescript=${OLAP016_TYPESCRIPT:-}
if [ -z "$typescript" ]; then
  typescript="$work/typescript"
  cp -r "$root/orm/typescript" "$typescript"
  (cd "$typescript" && npm ci --no-audit --no-fund && npm run build)
fi

venv=${OLAP016_VENV:-}
if [ -z "$venv" ]; then
  venv="$work/venv"
  python3 -m venv "$venv"
  "$venv/bin/pip" install --quiet pyspark duckdb boto3
fi

"$venv/bin/python" -u "$helper/check.py" --binary "$work/bin/real" --control "$work/bin/control" \
  --typescript "$typescript/dist" --out "$out" "$@"
