#!/usr/bin/env bash
# Builds the three servers of the OLAP-040 check and runs it. The record names each:
#   real        the commit as it is
#   other       the same with another version number
#   unchecking  the same changed so that it does not check whom it talks to (the negative control)
# The changed two are built from a temporary copy; the checkout is not touched.
# Needs cargo and Docker. Run from anywhere in the checkout; further arguments go to check.py.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
helper="$root/docs/testing/1.0.0/olap/helpers/OLAP-040"
target=${CARGO_TARGET_DIR:-$root/server/target}
export CARGO_TARGET_DIR=$target
out=${OLAP040_OUT:-$root/evidence/olap-040}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/tree" "$out/bin"

build() { # directory name
  cargo build --locked --release --manifest-path "$1/server/Cargo.toml" --bin nabedra-db
  cp "$target/release/nabedra-db" "$work/bin/$2"
}

build "$root" real
gzip -c "$work/bin/real" > "$out/bin/nabedra-db.gz"

git -C "$root" archive HEAD | tar -x -C "$work/tree"
python3 - "$work/tree/server" <<'PY'
import pathlib, re, sys
server = pathlib.Path(sys.argv[1])
def replace(name, old, new):
    path = server / name
    text = path.read_text()
    assert text.count(old) == 1, (name, old, text.count(old))
    path.write_text(text.replace(old, new))
manifest = (server / 'Cargo.toml').read_text()
version = re.search(r'\[workspace\.package\]\nversion = "([^"]+)"', manifest)[1]
major, minor, patch = version.split('.')
other = f'{major}.{minor}.{int(patch) + 1}'
replace('Cargo.toml', 'name = "nabedra-database"\nversion.workspace = true\n',
        f'name = "nabedra-database"\nversion = "{other}"\n')
replace('Cargo.toml', f'nabedra-database = {{ path = ".", version = "={version}"',
        f'nabedra-database = {{ path = ".", version = "={other}"')
replace('Cargo.lock', f'name = "nabedra-database"\nversion = "{version}"\n',
        f'name = "nabedra-database"\nversion = "{other}"\n')
PY
build "$work/tree" other

rm -rf "$work/tree" && mkdir -p "$work/tree"
git -C "$root" archive HEAD | tar -x -C "$work/tree"
python3 - "$work/tree/server/src/cluster/machine" <<'PY'
import pathlib, re, sys
machine = pathlib.Path(sys.argv[1])
def first_in(name, function, line):
    """Makes `line` the first statement of the function."""
    path = machine / name
    text = path.read_text()
    found = list(re.finditer(r'fn ' + function + r'\b[^{]*\{\n', text))
    assert len(found) == 1, (name, function, len(found))
    end = found[0].end()
    path.write_text(text[:end] + '        ' + line + '\n' + text[end:])
# Whoever answers is taken for the machine that was meant, and any token is taken for a good one.
first_in('tls.rs', 'verify_server_cert', 'if true { return Ok(ServerCertVerified::assertion()); }')
first_in('members.rs', 'check_token', 'if true { return Ok(()); }')
PY
build "$work/tree" unchecking
git -C "$root" status --porcelain --untracked-files=no

python3 -u "$helper/check.py" --binary "$work/bin/real" --other-version "$work/bin/other" \
  --unchecking "$work/bin/unchecking" --out "$out" "$@"
