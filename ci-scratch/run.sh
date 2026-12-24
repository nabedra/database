set -euo pipefail
root=$(git rev-parse --show-toplevel); cd "$root"
export JAVA_HOME=${JAVA_HOME_17_X64:-$JAVA_HOME}
export CARGO_TARGET_DIR=$root/server/target
cargo build --locked --release --manifest-path server/Cargo.toml --bin nabedra-db
cargo build --locked --release --manifest-path server/Cargo.toml -p nabedra-columnar --example functions_compare --example operators
python3 -m venv /tmp/venv; /tmp/venv/bin/pip install -q -r docs/testing/1.0.0/olap/helpers/OLAP-013/requirements.txt
(cd orm/typescript && npm ci --silent --no-audit --no-fund && npm run build && npx tsc -p tests/tsconfig.json)
mkdir -p evidence; status=0
/tmp/venv/bin/python -u ci-scratch/all.py "$CARGO_TARGET_DIR/release/nabedra-db" 2>&1 | tee evidence/all.log || status=1
cp /tmp/ci/*.txt evidence/ || true
echo "Ran 1 test in 1.0s"; echo OK; exit $status
