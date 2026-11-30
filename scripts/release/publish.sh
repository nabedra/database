#!/usr/bin/env bash
# Run from a clean checkout of the release commit on origin/main.
set +x
set -euo pipefail

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

dry_run=false
if [[ ${1:-} == --dry-run ]]; then
    dry_run=true
    shift
fi
[[ $# == 1 && $1 =~ ^[0-9a-f]{40}$ ]] ||
    fail "Usage: scripts/release/publish.sh [--dry-run] <full-release-sha>"
release_sha=$1

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
[[ $(git rev-parse HEAD) == "$release_sha" ]] || fail "HEAD differs from $release_sha."
[[ -z $(git status --porcelain=v1 --untracked-files=all) ]] || fail "Worktree must be clean."
git fetch --no-tags origin refs/heads/main:refs/remotes/origin/main
git merge-base --is-ancestor "$release_sha" refs/remotes/origin/main ||
    fail "$release_sha is not on origin/main."
version=$(python3 scripts/release/version.py check)
printf 'Release %s at %s\n' "$version" "$release_sha"

python3 -c 'import build, twine' ||
    fail "Install the Python build and twine packages before running this script."
if ! "$dry_run"; then
    [[ -n ${CARGO_REGISTRY_TOKEN:-} ]] || fail "Set CARGO_REGISTRY_TOKEN."
    [[ -n ${PYPI_API_TOKEN:-} ]] || fail "Set PYPI_API_TOKEN."
fi

cargo=(cargo)
if command -v cargo-slot >/dev/null; then
    cargo=(cargo-slot)
fi
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-4}
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

# The sparse index is the source Cargo uses to resolve the published dependency.
# A missing crate (404) is distinct from a failed registry lookup.
crate_exists() {
    local crate=$1 status result
    status=$(curl --silent --show-error --retry 3 --max-time 30 --output "$scratch/index" \
        --write-out '%{http_code}' "https://index.crates.io/${crate:0:2}/${crate:2:2}/$crate") ||
        fail "Could not query the index for $crate."
    case $status in
        404) return 1 ;;
        200) ;;
        *) fail "Index query for $crate returned HTTP $status." ;;
    esac
    result=$(python3 -c '
import json
import sys
with open(sys.argv[1], encoding="utf-8") as index:
    versions = {json.loads(line)["vers"] for line in index}
print("yes" if sys.argv[2] in versions else "no")
' "$scratch/index" "$version") || fail "Invalid index entry for $crate."
    [[ $result == yes ]]
}

retry_delay() {
    python3 - "$scratch/cargo.log" <<'PY'
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from math import ceil
from pathlib import Path
import re
import sys

output = Path(sys.argv[1]).read_text(encoding="utf-8", errors="replace")
retry_at = re.search(r"try again after ([A-Za-z]{3}, \d{1,2} [A-Za-z]{3} \d{4} \d\d:\d\d:\d\d GMT)",
                     output, re.IGNORECASE)
if retry_at:
    remaining = parsedate_to_datetime(retry_at[1]) - datetime.now(timezone.utc)
    print(max(1, ceil(remaining.total_seconds()) + 1))
else:
    print(601)
PY
}

cargo_publish() {
    local status delay
    while true; do
        if (cd server && "${cargo[@]}" publish --locked "$@") > "$scratch/cargo.log" 2>&1; then
            cat "$scratch/cargo.log"
            return
        else
            status=$?
        fi
        cat "$scratch/cargo.log" >&2
        if ! grep -Eqi 'got 429|HTTP(/[0-9.]+)?[[:space:]]+429|429 Too Many Requests' "$scratch/cargo.log"; then
            return "$status"
        fi
        delay=$(retry_delay)
        printf 'Crates.io limited publishing. Retrying in %s seconds.\n' "$delay" >&2
        sleep "$delay"
    done
}

if "$dry_run"; then
    # Workspace verification supplies a temporary index for unpublished dependencies.
    cargo_publish --workspace --dry-run
fi

while read -r -u 3 crate _; do
    [[ -z "$crate" || "$crate" == \#* ]] && continue
    if crate_exists "$crate"; then
        printf 'Skipping %s %s, already on crates.io.\n' "$crate" "$version"
    elif "$dry_run"; then
        printf 'Would publish %s %s to crates.io.\n' "$crate" "$version"
    else
        printf 'Publishing %s %s to crates.io.\n' "$crate" "$version"
        cargo_publish --registry crates-io --package "$crate"
        # Cargo normally waits for indexing, but may return after timing out.
        for ((attempt = 0; attempt < 24; attempt++)); do
            if crate_exists "$crate"; then
                break
            fi
            sleep 5
        done
        ((attempt < 24)) || fail "$crate $version has not reached the index. Resume once it appears."
    fi
done 3< scripts/release/publish_order.txt

python3 -m build --outdir "$scratch/dist" orm/python
python3 -m twine check --strict "$scratch"/dist/*
if "$dry_run"; then
    printf 'Would upload the wheel and sdist to PyPI.\n'
else
    TWINE_USERNAME=__token__ TWINE_PASSWORD="$PYPI_API_TOKEN" \
        python3 -m twine upload --non-interactive --skip-existing \
        --repository-url https://upload.pypi.org/legacy/ "$scratch"/dist/*
fi
