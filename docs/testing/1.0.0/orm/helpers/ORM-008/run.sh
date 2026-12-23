#!/usr/bin/env bash
# ORM-008. Builds both packages from this checkout, installs the newest checkers and runs every part.
#   bash run.sh WORK_DIR        (needs python3 3.11+, node 22+, npm and the network; port 18608 free)
# The last part times the checkers, so run it on a machine that is otherwise quiet.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$1"
work=$(cd "$1" && pwd)
export PYTHONDONTWRITEBYTECODE=1
cd "$here"

bash setup.sh "$work" | tee "$work/versions.txt"
python3 check.py "$work" | tee "$work/check.txt"                              # (1), (2), (3)

echo "== outside the 60: repro.py and repro.ts" | tee "$work/repro.txt"
rm -rf "$work/repro"
mkdir -p "$work/repro"
cp repro.py repro.ts shop.py shop.ts "$work/repro/"
cd "$work/repro"
echo '{ "type": "module" }' > package.json
echo '{"compilerOptions":{"strict":true,"noEmit":true,"module":"nodenext","target":"es2023","types":["node"]},"include":["*.ts"]}' > tsconfig.json
ln -s "$work/ts/node_modules" node_modules
{
  "$work/venv/bin/mypy" --strict --no-incremental --cache-dir=/dev/null repro.py || true
  "$work/node/node_modules/.bin/pyright" --pythonpath "$work/venv/bin/python" repro.py || true
  "$work/ts/node_modules/.bin/tsc" -p tsconfig.json --pretty false || true
} | tee -a "$work/repro.txt"
cd "$here"

"$work/venv/bin/python" public.py "$work" | tee "$work/public-python.txt"      # (4)
node public.mjs "$work" | tee "$work/public-typescript.txt"                    # (4)
python3 scale.py "$work" | tee "$work/scale.txt"                               # (5)
