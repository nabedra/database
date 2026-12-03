#!/usr/bin/env bash
# Run from a clean checkout of the release commit on origin/main.
set +x
set -euo pipefail
umask 077
export PYTHONDONTWRITEBYTECODE=1
unset CARGO_REGISTRY_TOKEN CARGO_REGISTRIES_CRATES_IO_TOKEN PYPI_API_TOKEN PYPIP_TOKEN
unset TWINE_USERNAME TWINE_PASSWORD

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

mode=publish
if [[ ${1:-} == --dry-run || ${1:-} == --check-packages ]]; then
    mode=${1#--}
    shift
fi
[[ $# == 1 && $1 =~ ^[0-9a-f]{40}$ ]] ||
    fail "Usage: scripts/release/publish.sh [--dry-run|--check-packages] <full-release-sha>"
release_sha=$1

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
[[ $(git rev-parse HEAD) == "$release_sha" ]] || fail "HEAD differs from $release_sha."
worktree_status=$(git status --porcelain=v1 --untracked-files=all)
[[ -z $worktree_status ]] || fail "Worktree must be clean."
if [[ $mode != check-packages ]]; then
    git fetch --no-tags origin refs/heads/main:refs/remotes/origin/main
    git merge-base --is-ancestor "$release_sha" refs/remotes/origin/main ||
        fail "$release_sha is not on origin/main."
fi
version=$(python3 scripts/release/version.py check)
printf 'Release %s at %s\n' "$version" "$release_sha"
python3 -c 'import build, twine' ||
    fail "Install the Python build and twine packages before running this script."

cargo_token=
pypi_token=
if [[ $mode == publish ]]; then
    common_dir=$(git rev-parse --path-format=absolute --git-common-dir)
    token_file=${NABEDRA_RELEASE_ENV:-"${common_dir%/.git}/.env"}
    tokens=$(python3 scripts/release/python_release.py credentials "$token_file" 3>&1 >/dev/null)
    cargo_token=${tokens%%$'\n'*}
    pypi_token=${tokens#*$'\n'}
    unset tokens
fi

cargo=(cargo)
if command -v cargo-slot >/dev/null; then
    cargo=(cargo-slot)
fi
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-4}
state_root=$(realpath -m "${NABEDRA_RELEASE_STATE:-${XDG_STATE_HOME:-$HOME/.local/state}/nabedra-release}")
dist="$state_root/$version-$release_sha"
printf 'Retained Python archives: %s\n' "$dist"
mkdir -p "$state_root"
exec 4>"$state_root/$version.lock"
flock -n 4 || fail "A release for $version at $release_sha is already in progress."
scratch=$(mktemp -d)
pending=
verified=()
finish() {
    local status=$?
    rm -rf -- "$scratch"
    if [[ -n $pending ]]; then rm -rf -- "$pending"; fi
    if ((status != 0)); then
        printf 'Crates verified on crates.io in this run: %s\n' "${verified[*]:-none}" >&2
        printf 'Resume with SHA %s and retained archives at %s.\n' "$release_sha" "$dist" >&2
    fi
}
trap finish EXIT

# The sparse index carries the SHA-256 of the uploaded .crate archive.
# A missing crate (404) is distinct from a failed registry lookup.
indexed_checksum() {
    local crate=$1 status result
    status=$(curl -q --silent --show-error --retry 3 --max-time 30 --output "$scratch/index" \
        --write-out '%{http_code}' "https://index.crates.io/${crate:0:2}/${crate:2:2}/$crate") ||
        fail "Could not query the index for $crate."
    case $status in
        404) return 0 ;;
        200) ;;
        *) fail "Index query for $crate returned HTTP $status." ;;
    esac
    result=$(python3 -c '
import json
import sys
with open(sys.argv[1], encoding="utf-8") as index:
    for line in index:
        entry = json.loads(line)
        if entry["vers"] == sys.argv[2]:
            print("yanked" if entry["yanked"] else entry["cksum"] or "invalid")
            break
' "$scratch/index" "$version") || fail "Invalid index entry for $crate."
    [[ $result != yanked ]] || fail "$crate $version is yanked on crates.io."
    [[ -z $result || $result =~ ^[0-9a-f]{64}$ ]] ||
        fail "Invalid index checksum for $crate $version."
    printf '%s' "$result"
}

redact_output() {
    local token=$1 line
    while IFS= read -r line || [[ -n $line ]]; do
        printf '%s\n' "${line//"$token"/[redacted]}"
    done
}

archive_checksum() {
    local crate=$1 archive
    (cd server && "${cargo[@]}" package --no-verify --locked --registry crates-io \
        --package "$crate" --target-dir "$scratch/crates" 4>&-) >&2 || return
    archive="$scratch/crates/package/$crate-$version.crate"
    python3 -c '
import hashlib
import sys
with open(sys.argv[1], "rb") as archive:
    print(hashlib.file_digest(archive, "sha256").hexdigest())
' "$archive"
}

verify_checksum() {
    [[ $2 == "$3" ]] || fail "$1 $version checksum mismatch (local $2, crates.io $3)."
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
date = r"[A-Za-z]{3}, \d{1,2} [A-Za-z]{3} \d{4} \d\d:\d\d:\d\d GMT"
retry_at = re.search(rf"(?:Retry-After:\s*|try again after )({date}|\d+(?=\s|$))",
                     output, re.IGNORECASE)
if retry_at is None:
    print(601)
elif retry_at[1].isdigit():
    print(max(1, int(retry_at[1])))
else:
    remaining = parsedate_to_datetime(retry_at[1]) - datetime.now(timezone.utc)
    print(max(1, ceil(remaining.total_seconds()) + 1))
PY
}

cargo_publish() {
    local status delay
    if [[ $mode != publish ]]; then
        (cd server && "${cargo[@]}" publish --locked --registry crates-io "$@" 4>&-)
        return
    fi
    while true; do
        if (cd server && CARGO_REGISTRY_TOKEN="$cargo_token" \
            "${cargo[@]}" publish --locked --registry crates-io "$@" 4>&-) \
            2>&1 | redact_output "$cargo_token" > "$scratch/cargo.log"; then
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

mkdir -p "$scratch/source"
git archive "$release_sha" orm/python scripts/acceptance_nabedra.py scripts/acceptance_nodes.py \
    scripts/local_store.py | tar -x -C "$scratch/source"

if [[ ! -d $dist ]]; then
    if [[ $mode == publish ]]; then
        python3 scripts/release/python_release.py require-fresh "$dist" "$version"
    fi
    # Retain exact archives atomically before the first upload.
    pending=$(mktemp -d "$state_root/.pending.XXXXXXXX")
    python3 -m build --outdir "$pending" "$scratch/source/orm/python"
    python3 -m twine check --strict "$pending"/*
    python3 scripts/release/python_release.py record "$pending" "$version"
    mv -T -- "$pending" "$dist"
    pending=
fi

if [[ $mode == check-packages ]]; then
    python3 scripts/release/python_release.py verify "$dist" "$version"
else
    python3 scripts/release/python_release.py compare "$dist" "$version" >/dev/null
fi

# Exercise the installed SDK against Cargo's default OLAP server and a fresh,
# loopback-only local object store using the existing product smoke.
python3 -m venv "$scratch/client"
client="$scratch/client/bin/python"
"$client" -m pip --isolated install --no-deps "$dist"/*.whl
"$client" -I -c 'from importlib.metadata import version; import sys; assert version("nabedra") == sys.argv[1]' \
    "${version/-rc./rc}"
(cd server && "${cargo[@]}" build --locked --bin nabedra-db --target-dir "$state_root/cargo" 4>&-)
python3 "$scratch/source/scripts/acceptance_nabedra.py" --binary "$state_root/cargo/debug/nabedra-db" \
    --python "$client" --output "$scratch/installed.json"

if [[ $mode != publish ]]; then
    # Workspace verification supplies a temporary index for unpublished dependencies.
    cargo_publish --workspace --dry-run --color never --target-dir "$state_root/cargo" 2>&1 |
        tee "$scratch/workspace.log"
    if [[ $mode == check-packages ]]; then
        while read -r crate _; do
            [[ -z $crate || $crate == \#* ]] && continue
            grep -Fq -- "Verifying $crate v$version " "$scratch/workspace.log" ||
                fail "Workspace package verification did not include $crate $version."
        done < scripts/release/publish_order.txt
        exit 0
    fi
fi

while read -r -u 3 crate _; do
    [[ -z "$crate" || "$crate" == \#* ]] && continue
    remote_checksum=$(indexed_checksum "$crate")
    if [[ -z $remote_checksum && $mode == dry-run ]]; then
        printf 'Would publish %s %s to crates.io.\n' "$crate" "$version"
        continue
    fi
    local_checksum=$(archive_checksum "$crate")
    if [[ -n $remote_checksum ]]; then
        verify_checksum "$crate" "$local_checksum" "$remote_checksum"
        printf 'Skipping %s %s, matching archive on crates.io.\n' "$crate" "$version"
    else
        printf 'Publishing %s %s to crates.io.\n' "$crate" "$version"
        if ! cargo_publish --package "$crate"; then
            remote_checksum=$(indexed_checksum "$crate")
            [[ -n $remote_checksum ]] || fail "Cargo did not complete upload of $crate $version."
            verify_checksum "$crate" "$local_checksum" "$remote_checksum"
        fi
        # Cargo normally waits for indexing, but may return after timing out.
        for ((attempt = 0; attempt < 24; attempt++)); do
            remote_checksum=$(indexed_checksum "$crate")
            if [[ -n $remote_checksum ]]; then
                verify_checksum "$crate" "$local_checksum" "$remote_checksum"
                break
            fi
            sleep 5
        done
        ((attempt < 24)) || fail "$crate $version has not reached the index. Resume once it appears."
    fi
    verified+=("$crate")
done 3< scripts/release/publish_order.txt

if [[ $mode == dry-run ]]; then
    printf 'Would upload missing Python archives to PyPI.\n'
    exit 0
fi

missing=$(python3 scripts/release/python_release.py compare "$dist" "$version")
while IFS= read -r archive; do
    [[ -z $archive ]] && continue
    printf 'Uploading %s to PyPI.\n' "$archive"
    if ! TWINE_USERNAME=__token__ TWINE_PASSWORD="$pypi_token" \
        python3 -m twine upload --non-interactive --disable-progress-bar \
        --repository-url https://upload.pypi.org/legacy/ "$dist/$archive" 2>&1 |
        redact_output "$pypi_token"; then
        missing=$(python3 scripts/release/python_release.py compare "$dist" "$version")
        if grep -Fxq -- "$archive" <<< "$missing"; then
            fail "PyPI does not show $archive. Missing Python archives: $missing"
        fi
    fi
done <<< "$missing"

for ((attempt = 0; attempt < 12; attempt++)); do
    missing=$(python3 scripts/release/python_release.py compare "$dist" "$version")
    if [[ -z $missing ]]; then
        printf 'Verified %s on crates.io and PyPI.\n' "$version"
        printf 'https://crates.io/crates/nabedra-database/%s\n' "$version"
        printf 'https://pypi.org/project/nabedra/%s/\n' "${version/-rc./rc}"
        exit 0
    fi
    sleep 5
done
fail "PyPI indexing is pending. Missing Python archives: $missing"
