#!/usr/bin/env bash
# Queries larger than memory on a server of 4 GiB, with small ones beside them. The request id of the run
# says which part, as in  gh workflow run ... -f checks=olap-memory -f request_id=memory-nine-<sha7>-<time>
#   nine                      the load, the nine heaviest queries alone, the errors, and a client that leaves
#   sort, group, join, window the 20 queries of that kind, 4 at once
#   little                    64 MiB for each task
#   quick                     a quarter of the rows, alone, one heavy query for each kind of step
# Needs cargo, Docker, Python 3.11 or later and about 70 GB of free disk. Arguments go to olap_memory.py.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$root/server/target}
request=${NABEDRA_REQUEST_ID:-local-nine}
part=(--steps "load,alone,errors,leave")
for kind in sort group join window; do
  case "-$request-" in *"-$kind-"*) part=(--queries "$kind" --steps load,four) ;; esac
done
case "-$request-" in *-little-*) part=(--queries s01 --steps load,little --rows 8000000 --huge 500) ;; esac
case "-$request-" in *-quick-*)
  part=(--queries s11,s12,s14,g03,g05,g07,g13,g14,g16,j07,j08,j16,w05,w15,w17,w18,w19 --steps load,alone
    --rows 10000000 --huge 1250) ;;
esac
trace=()
case "-$request-" in *-trace-*) trace=(--env NABEDRA_MEMORY_TRACE=1) ;; esac

if [ -n "${GITHUB_ACTIONS:-}" ]; then
  # The runner is used once. What it brings for other languages makes room for the data.
  sudo rm -rf /usr/share/dotnet /usr/local/lib/android /opt/ghc /usr/local/.ghcup /opt/hostedtoolcache/CodeQL \
    /usr/share/swift /usr/local/share/powershell /usr/local/share/chromium /usr/local/lib/node_modules
  docker system prune -af >/dev/null
  # An install that broke off leaves files that the next one trips over.
  rustup toolchain install 1.94.1 --profile minimal || {
    rm -rf "$HOME/.rustup/toolchains/1.94.1-x86_64-unknown-linux-gnu" "$HOME/.rustup/downloads" "$HOME/.rustup/tmp"
    rustup toolchain install 1.94.1 --profile minimal
  }
fi
work=$(mktemp -d "${NABEDRA_MEMORY_WORK:-$HOME}/olap-memory.XXXXXX")
trap 'rm -rf "$work" 2>/dev/null || sudo -n rm -rf "$work" || true' EXIT
python3 -m venv "$work/venv"
"$work/venv/bin/pip" install -q duckdb==2.0.1 pyarrow==27.0.0 boto3 pytz "$root/orm/python"
cargo build --locked --release --manifest-path "$root/server/Cargo.toml" --bin nabedra-db
cp "$CARGO_TARGET_DIR/release/nabedra-db" "$work/nabedra-db"
if [ -n "${GITHUB_ACTIONS:-}" ]; then rm -rf "$CARGO_TARGET_DIR"; fi
docker pull -q ubuntu:24.04
df -h "$work"
nproc
free -g
PYTHONDONTWRITEBYTECODE=1 "$work/venv/bin/python" -u "$root/scripts/testing/olap_memory.py" \
  --binary "$work/nabedra-db" --work "$work" --out "$root/evidence/olap-memory" "${part[@]}" "${trace[@]}" "$@"
