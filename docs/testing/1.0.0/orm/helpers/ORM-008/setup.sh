#!/usr/bin/env bash
# Build both packages from this checkout and install them, with the newest checkers, into WORK_DIR.
#   bash setup.sh WORK_DIR
set -euo pipefail
repo=$(cd "$(dirname "$0")/../../../../../.." && pwd)
mkdir -p "$1"
work=$(cd "$1" && pwd)

rm -rf "$work/src" "$work/venv" "$work/ts" "$work/node"
mkdir -p "$work/src" "$work/ts" "$work/node"
git -C "$repo" archive HEAD orm/python orm/typescript | tar -x -C "$work/src"

python3 -m venv "$work/venv"
"$work/venv/bin/pip" install -q -U pip mypy
"$work/venv/bin/pip" install -q "$work/src/orm/python"

cd "$work/src/orm/typescript"
npm ci --silent
tarball=$(npm pack --silent | tail -1)
cd "$work/ts"
npm init -y >/dev/null
npm install --silent "$work/src/orm/typescript/$tarball" typescript@latest @types/node@22
cd "$work/node"
npm init -y >/dev/null
npm install --silent pyright@latest typescript6@npm:typescript@6

"$work/venv/bin/mypy" --version
"$work/node/node_modules/.bin/pyright" --version
"$work/ts/node_modules/.bin/tsc" --version
"$work/venv/bin/python" --version
node --version
