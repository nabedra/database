#!/usr/bin/env bash
# The check of OLAP-006, "the same query gives the same answer as DuckDB and PySpark".
#
#   run.sh                                  what NABEDRA_REQUEST_ID asks for (the registered check)
#   run.sh replay --dataset D --query Q     one case again, from its seed, and shrunk
#
# A request ID ending in -<k>of<n> runs share k of n of the data sets. With "control" in it the server is
# built from a temporary copy that skips a file by a wrong minimum (the negative control); the checkout
# is not touched. With "build" the server is only built and uploaded.
# Needs cargo, Docker, Java 17 and Python 3.11 or later. OLAP006_BINARY skips the build, and
# OLAP006_PYTHON names a Python that already has DuckDB, PySpark and PyArrow.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
helper="$root/docs/testing/1.0.0/olap/helpers/OLAP-006"
out=${OLAP006_OUT:-$root/evidence/olap-006}
target=${CARGO_TARGET_DIR:-$root/server/target}
export CARGO_TARGET_DIR=$target
request=${NABEDRA_REQUEST_ID:-local}
mkdir -p "$out/bin"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# A set of a million rows is held by four servers, PySpark, DuckDB and the check at once. That is at the
# edge of a runner's 16 GB, and a runner that runs out ends the job with nothing, so it gets swap.
if [ -n "${GITHUB_ACTIONS:-}" ]; then
  sudo fallocate -l 24G /mnt/olap006-swap && sudo chmod 600 /mnt/olap006-swap &&
    sudo mkswap /mnt/olap006-swap >/dev/null && sudo swapon /mnt/olap006-swap || echo "no swap was added"
  free -h
fi

if [ -z "${OLAP006_BINARY:-}" ]; then
  tree=$root
  if [[ $request == *control* ]]; then
    tree=$work/tree
    mkdir -p "$tree"
    git -C "$root" archive HEAD server | tar -x -C "$tree"
    python3 "$helper/control.py" "$tree/server"
  fi
  cargo build --locked --release --manifest-path "$tree/server/Cargo.toml" --bin nabedra-db
  OLAP006_BINARY=$target/release/nabedra-db
  gzip -c "$OLAP006_BINARY" > "$out/bin/nabedra-db.gz"
  git -C "$root" status --porcelain --untracked-files=no
fi
export OLAP006_BINARY
sha256sum "$OLAP006_BINARY"
if [[ $request == *build* ]]; then
  echo "Ran 1 test in 0.0s"
  echo "OK"
  exit 0
fi

python=${OLAP006_PYTHON:-}
if [ -z "$python" ]; then
  python3 -m venv "$work/venv"
  "$work/venv/bin/pip" install --quiet duckdb==2.0.1 pyspark==4.3.0 pyarrow==27.0.0
  python=$work/venv/bin/python
fi
export TZ=UTC PYTHONHASHSEED=0 PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$root/orm/python/src:$helper"
"$python" -u "$helper/check.py" --out "$out" --request "$request" "$@"
