#!/usr/bin/env bash
# Builds the two servers of the OLAP-013 check and runs it. The record names both:
#   real       the commit as it is
#   localzone  the same changed to read a timestamp of a file that names no zone as the time of the
#              machine's zone (the negative control). It is built from a temporary copy; the checkout
#              is not touched.
# Needs cargo, Docker, Java 17 or newer, Node 22 and Python 3.11. Further arguments go to check.py.
# OLAP013_BIN and OLAP013_LOCALZONE name servers that are built already, so that nothing is built here.
# OLAP013_VENV names a Python with the packages of requirements.txt. OLAP013_ONLY names the parts to run,
# to rerun what failed: 1,2,3,4,control.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
helper="$root/docs/testing/1.0.0/olap/helpers/OLAP-013"
target=${CARGO_TARGET_DIR:-$root/server/target}
export CARGO_TARGET_DIR=$target
out=${OLAP013_OUT:-$root/evidence/olap-013}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/tree" "$out/bin"

build() { # directory name
  cargo build --locked --release --manifest-path "$1/server/Cargo.toml" --bin nabedra-db
  cp "$target/release/nabedra-db" "$work/bin/$2"
  gzip -c "$work/bin/$2" > "$out/bin/nabedra-db-$2.gz"
}

real=${OLAP013_BIN:-}
localzone=${OLAP013_LOCALZONE:-}
if [ -z "$real" ]; then
  build "$root" real
  real="$work/bin/real"
  git -C "$root" archive HEAD | tar -x -C "$work/tree"
  python3 "$helper/localzone.py" "$work/tree/server"
  build "$work/tree" localzone
  localzone="$work/bin/localzone"
  git -C "$root" status --porcelain --untracked-files=no
fi
sha256sum "$real" "$localzone"

# The machine of the check is in a zone that is far from UTC and not a whole number of hours.
if [ -n "${GITHUB_ACTIONS:-}" ]; then
  sudo timedatectl set-timezone Asia/Kathmandu
  export JAVA_HOME=${JAVA_HOME_17_X64:-$JAVA_HOME}
fi
export TZ=Asia/Kathmandu
date

python=${OLAP013_VENV:-}
if [ -z "$python" ]; then
  python3 -m venv "$work/venv"
  python="$work/venv/bin/python"
  "$python" -m pip install -q -r "$helper/requirements.txt"
fi

# The TypeScript ORM, built from a copy.
cp -r "$root/orm/typescript" "$work/typescript"
rm -rf "$work/typescript/node_modules" "$work/typescript/dist"
(cd "$work/typescript" && npm ci --silent --no-audit --no-fund && npm run --silent build)

PYTHONPATH="$root/orm/python/src" "$python" -u "$helper/check.py" --binary "$real" \
  --localzone "$localzone" --typescript "$work/typescript" --out "$out" ${OLAP013_ONLY:+--only "$OLAP013_ONLY"} "$@"
