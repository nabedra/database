#!/usr/bin/env bash
# Run the check of ORM-014 against the ORMs of this checkout.
#   bash run.sh WORK [wrong|right|fixed|probes]...      then: python3 analyze.py WORK/tsapp
# WORK is a scratch folder. The Python ORM is installed in a venv there and the TypeScript one in an npm
# folder, from copies, so nothing is built in the checkout. Needs Python 3.11+, Node 22.13+ and npm.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../../../../.." && pwd)
work=$(mkdir -p "$1" && cd "$1" && pwd)
shift
kinds=("$@")
[ ${#kinds[@]} -gt 0 ] || kinds=(wrong right fixed probes)

if [ ! -x "$work/venv/bin/python" ] || [ "${REBUILD:-}" = 1 ]; then
  (
    rm -rf "$work/pysrc" "$work/venv"
    cp -r "$repo/orm/python" "$work/pysrc"
    python3 -m venv "$work/venv"
    "$work/venv/bin/pip" install -q "$work/pysrc"
  ) &
  python_build=$!
  (
    rm -rf "$work/tssrc" "$work/tsapp"
    cp -r "$repo/orm/typescript" "$work/tssrc"
    cd "$work/tssrc"
    rm -rf node_modules dist
    npm ci --no-audit --no-fund >/dev/null
    npm pack >/dev/null 2>&1
    mkdir -p "$work/tsapp"
    cd "$work/tsapp"
    echo '{"name":"tsapp","private":true,"type":"module"}' >package.json
    npm install --no-audit --no-fund "$work"/tssrc/nabedra-*.tgz >/dev/null
  )
  wait "$python_build"
fi

rm -f "$work/url"
python3 "$here/server.py" "$work/url" &
server=$!
trap 'kill $server' EXIT
until [ -s "$work/url" ]; do sleep 0.1; done
export CHECK_URL
CHECK_URL=$(cat "$work/url")

for kind in "${kinds[@]}"; do
  if [ "$kind" = probes ]; then
    cp "$here/probes.mjs" "$work/tsapp/"
    node "$work/tsapp/probes.mjs" "$work/tsapp/wrong/questions.mjs"
    continue
  fi
  out="$work/tsapp/$kind"
  rm -rf "$out"
  python3 "$here/generate.py" "$out" "$kind"
  cp "$here/run_typescript.mjs" "$work/tsapp/"
  # One server serves both, so the languages take turns: its log is per question.
  "$work/venv/bin/python" -I "$here/run_python.py" "$out"
  node "$work/tsapp/run_typescript.mjs" "$out"
  echo "$kind: $out"
done
