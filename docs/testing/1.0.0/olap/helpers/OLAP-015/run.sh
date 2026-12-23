#!/usr/bin/env bash
# The OLAP-015 check for one kind of query. The kind is in the request id of the run, as in
#   t15-sort-<sha7>-<time>, t15-group-..., t15-join-..., t15-window-...
# With "pilot" in it, a tenth of the data and 100 MiB for each task. With "-memory-" or "-disk-" in
# it, only the queries with enough temporary disk, or only those with 1 GB of it.
# The sort run also builds the negative control, a server whose sort estimates text by its average
# length, from a temporary copy; the checkout is not touched.
# Needs cargo, Docker, Python 3.11 or later and about 70 GB of free disk. Arguments go to check.py.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
helper="$root/docs/testing/1.0.0/olap/helpers/OLAP-015"
target=${CARGO_TARGET_DIR:-$root/server/target}
export CARGO_TARGET_DIR=$target
out=${OLAP015_OUT:-$root/evidence/olap-015}
request=${NABEDRA_REQUEST_ID:-local-sort}
kind=
for one in sort group join window; do
  case "-$request-" in *"-$one-"*) kind=$one ;; esac
done
[ -n "$kind" ] || { echo "the request id names no kind of query: $request"; exit 1; }
# A full run does not fit in one job of six hours, so it is two: t15-sort-memory-... and t15-sort-disk-...
part=all
case "-$request-" in *-memory-*) part=memory ;; *-disk-*) part=disk ;; esac
size=()
budget=16200
case "$request" in *pilot*) size=(--pilot --rows 4000000 --huge 500); budget=4800 ;; esac

# The runner is used once. What it brings for other languages makes room for the data.
if [ -n "${GITHUB_ACTIONS:-}" ]; then
  df -h / /mnt 2>/dev/null || true
  sudo rm -rf /usr/share/dotnet /usr/local/lib/android /opt/ghc /usr/local/.ghcup /opt/hostedtoolcache/CodeQL \
    /usr/share/swift /usr/local/share/powershell /usr/local/share/chromium /usr/local/lib/node_modules
  docker system prune -af >/dev/null
  df -h / /mnt 2>/dev/null || true
  # A second disk, when the runner has one with more room.
  if mountpoint -q /mnt && [ "$(df --output=avail /mnt | tail -1)" -gt "$(df --output=avail / | tail -1)" ]; then
    sudo mkdir -p /mnt/olap015 && sudo chown "$(id -u):$(id -g)" /mnt/olap015
    work=$(mktemp -d /mnt/olap015/work.XXXXXX)
  fi
fi
work=${work:-$(mktemp -d "${OLAP015_WORK:-$HOME}/olap015.XXXXXX")}
trap 'rm -rf "$work" 2>/dev/null || sudo -n rm -rf "$work" || true' EXIT
mkdir -p "$work/bin" "$out"
df -h "$work"
nproc; free -g

python3 -m venv "$work/venv"
"$work/venv/bin/pip" install -q duckdb==2.0.1 pyarrow==27.0.0 boto3 pytz "$root/orm/python"

# A runner can come with the toolchain half installed, which rustup cannot add to.
if [ -n "${GITHUB_ACTIONS:-}" ]; then
  toolchain() { rustup toolchain install 1.94.1 --profile minimal -c clippy -c rustfmt; }
  toolchain || { rustup toolchain uninstall 1.94.1 && toolchain; }
fi
build() { # directory name
  cargo build --locked --release --manifest-path "$1/server/Cargo.toml" --bin nabedra-db
  cp "$target/release/nabedra-db" "$work/bin/$2"
}
build "$root" nabedra-db
control=()
if [ "$kind" = sort ] && [ "$part" != disk ]; then
  mkdir -p "$work/tree"
  git -C "$root" archive HEAD | tar -x -C "$work/tree"
  python3 - "$work/tree/server/columnar/src/operators/sort.rs" <<'PY'
import pathlib, sys
path = pathlib.Path(sys.argv[1])
text = path.read_text()
def replace(old, new):
    global text
    assert text.count(old) == 1, (old, text.count(old))
    text = text.replace(old, new)
replace('let cost = 3 * bytes + 40 * batch.num_rows();',
        'let cost = 3 * estimated_bytes(&batch) + 40 * batch.num_rows();')
replace('let run = Run::memory(batches);\n            self.resident += run.size;',
        'let guess = batches.iter().map(estimated_bytes).sum::<usize>();\n'
        '            let run = Run::memory(batches);\n            self.resident += guess;')
text += '''
/// The negative control of OLAP-015: the memory of a text is taken from the average length of its column.
fn estimated_bytes(batch: &RecordBatch) -> usize {
    use arrow_array::Array;
    let average: usize = std::env::var("NABEDRA_CONTROL_TEXT_AVERAGE")
        .ok()
        .and_then(|text| text.parse().ok())
        .expect("the control needs the average length");
    batch
        .columns()
        .iter()
        .map(|column| match column.data_type() {
            DataType::Utf8 => (4 + average) * column.len(),
            _ => super::rows::bytes_of(column, 0..column.len()),
        })
        .sum()
}
'''
path.write_text(text)
PY
  build "$work/tree" nabedra-db-control
  rm -rf "$work/tree"
  control=(--control "$work/bin/nabedra-db-control")
fi
# The target folder takes many gigabytes and is not needed any more.
if [ -n "${GITHUB_ACTIONS:-}" ]; then rm -rf "$target"; fi
git -C "$root" status --porcelain --untracked-files=no
"$work/bin/nabedra-db" --version
sha256sum "$work"/bin/* | sed "s|$work/||" | tee "$out/binaries.sha256"
git -C "$root" rev-parse HEAD
docker version --format 'docker {{.Server.Version}}'
docker pull -q ubuntu:24.04
df -h "$work"

PYTHONDONTWRITEBYTECODE=1 "$work/venv/bin/python" -u "$helper/check.py" --kind "$kind" --part "$part" \
  --binary "$work/bin/nabedra-db" "${control[@]}" --work "$work" --out "$out" --budget "$budget" "${size[@]}" "$@"
