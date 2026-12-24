#!/usr/bin/env bash
# Builds the server and both ORMs and runs check.py for OLAP-012. Needs cargo, Docker, Node 22.13, Java 17
# or 21 and Python 3.11. Run from anywhere in the checkout; further arguments go to check.py.
# OLAP012_BINARY uses a server that is already built. OLAP012_SMALL and OLAP012_BIG are the two scales.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
helper="$root/docs/testing/1.0.0/olap/helpers/OLAP-012"
out=${OLAP012_OUT:-$root/evidence/olap-012}
logs=$root/target/testing-logs/olap-012
work=$(mktemp -d)
trap 'rm -rf "$work" 2>/dev/null || sudo -n rm -rf "$work" || true' EXIT
mkdir -p "$out/bin" "$logs" "$work/bin"

if [[ -n ${GITHUB_ACTIONS:-} ]]; then
  # Scale 10 needs more disk than a runner has free.
  sudo rm -rf /usr/share/dotnet /usr/local/lib/android /opt/ghc /usr/local/.ghcup /opt/hostedtoolcache/CodeQL
fi

if [[ -n ${OLAP012_BINARY:-} ]]; then
  cp "$OLAP012_BINARY" "$work/bin/nabedra-db"
  chmod +x "$work/bin/nabedra-db"
else
  target=${CARGO_TARGET_DIR:-$root/server/target}
  cargo build --locked --release --manifest-path "$root/server/Cargo.toml" --bin nabedra-db --target-dir "$target"
  cp "$target/release/nabedra-db" "$work/bin/nabedra-db"
  gzip -c "$work/bin/nabedra-db" > "$out/bin/nabedra-db.gz"
  if [[ -n ${GITHUB_ACTIONS:-} ]]; then rm -rf "$target"; fi
fi

# The TypeScript ORM of this commit, and the questions compiled against it.
ts=$work/typescript
mkdir -p "$ts/pkg" "$ts/node_modules" "$ts/src"
cp -r "$root"/orm/typescript/{src,package.json,package-lock.json,tsconfig.json} "$ts/pkg/"
(cd "$ts/pkg" && npm ci --silent && npm run --silent build)
ln -s ../pkg "$ts/node_modules/nabedra"
cp "$helper/queries.ts" "$ts/src/"
printf '{"type":"module"}\n' > "$ts/package.json"
(cd "$ts" && ./pkg/node_modules/.bin/tsc --strict --target ES2023 --module NodeNext --lib ES2024,ESNext.Disposable \
  --types node --typeRoots pkg/node_modules/@types --outDir out --rootDir src src/queries.ts)
cp "$helper/run.mjs" "$ts/out/"

python=${OLAP012_PYTHON:-}
if [[ -z $python ]]; then
  python3 -m venv "$work/venv"
  python=$work/venv/bin/python
  "$python" -m pip install --quiet duckdb==2.0.1 pyspark==4.3.0 boto3 mypy "$root/orm/python"
  rm -rf "$root/orm/python/build" "$root"/orm/python/src/*.egg-info
fi
"$python" -m mypy --cache-dir "$work/mypy" "$helper/queries.py"
"$python" -m pip freeze > "$out/python-packages.txt"

"$python" -u "$helper/check.py" --binary "$work/bin/nabedra-db" --typescript "$ts/out" --work "$work/run" \
  --out "$out" --logs "$logs" --small "${OLAP012_SMALL:-1}" --big "${OLAP012_BIG:-10}" "$@"
