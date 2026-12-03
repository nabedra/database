#!/usr/bin/env python3
"""Choose and prepare a development version from a freshly fetched main."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tomllib

sys.dont_write_bytecode = True

from version import RELEASE_VERSION, ROOT, VERSION_FORMAT

PYPI = "https://pypi.org/pypi/nabedra"


def release_crates():
    for line in (ROOT / "scripts/release/publish_order.txt").read_text().splitlines():
        name = line.partition("#")[0].strip()
        if name:
            yield name


def pypi_version(version):
    return version.replace("-rc.", "rc")


def registry_get(url):
    response = subprocess.check_output(
        ["curl", "-q", "--silent", "--show-error", "--retry", "3", "--max-time", "30",
         "--write-out", "\n%{http_code}", url],
        text=True,
    )
    body, _, status = response.rstrip().rpartition("\n")
    if status == "404":
        return None
    if status != "200":
        raise ValueError(f"{url} returned HTTP {status}")
    return body


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def stable_parts(version):
    if re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        return tuple(map(int, version.split(".")))
    return (0, 0, 0)


def retained_sha(version):
    default = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state")
    state = Path(os.environ.get("NABEDRA_RELEASE_STATE") or default / "nabedra-release")
    candidates = []
    for directory in state.glob(f"{version}-*"):
        sha = directory.name.removeprefix(f"{version}-")
        if not re.fullmatch(r"[0-9a-f]{40}", sha) or not (directory / "sha256.json").is_file():
            continue
        if subprocess.run(["git", "merge-base", "--is-ancestor", sha, "refs/remotes/origin/main"],
                          cwd=ROOT, stderr=subprocess.DEVNULL).returncode == 0:
            manifest = tomllib.loads(git("show", f"{sha}:server/Cargo.toml"))
            if manifest["workspace"]["package"]["version"] == version:
                candidates.append(sha)
    if len(candidates) == 1:
        return candidates[0]
    raise ValueError(f"{version} already has registry files. Resume with its original SHA and "
                     "retained archives. Could not identify a unique local release on main.")


def choose_version(requested, main_version):
    candidate = requested or main_version
    versions = set()
    matching_crates = []
    crate_names = list(release_crates())
    for name in crate_names:
        body = registry_get(f"https://index.crates.io/{name[:2]}/{name[2:4]}/{name}")
        for line in (body or "").splitlines():
            version = json.loads(line)["vers"]
            versions.add(version)
            if version == candidate:
                matching_crates.append(name)

    body = registry_get(f"{PYPI}/json")
    releases = {} if body is None else json.loads(body)["releases"]
    versions.update(releases)
    candidate_pypi = pypi_version(candidate)
    body = registry_get(f"{PYPI}/{candidate_pypi}/json")
    files = set() if body is None else {file["filename"] for file in json.loads(body)["urls"]}
    on_pypi = candidate_pypi in releases or bool(files)
    expected_files = {
        f"nabedra-{candidate_pypi}-py3-none-any.whl", f"nabedra-{candidate_pypi}.tar.gz",
    }
    complete = len(matching_crates) == len(crate_names) and files == expected_files
    occupied = matching_crates + (["PyPI nabedra"] if on_pypi else [])
    latest = max((stable_parts(version) for version in versions), default=(0, 0, 0))
    main = stable_parts(main_version.partition("-")[0])

    if occupied and (requested or (main >= latest and not complete)):
        try:
            return candidate, retained_sha(candidate)
        except ValueError as error:
            raise ValueError(f"{candidate} is already registered on {', '.join(occupied)}. {error}") from None
    if requested or (main >= latest and not occupied):
        return candidate, None

    major, minor, patch = max(main, latest)
    return f"{major}.{minor}.{patch + 1}", None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", nargs="?", help=VERSION_FORMAT)
    args = parser.parse_args()
    if args.version and not RELEASE_VERSION.fullmatch(args.version):
        parser.error(f"expected {VERSION_FORMAT}")
    try:
        if git("status", "--porcelain=v1", "--untracked-files=all"):
            raise ValueError("Worktree must be clean.")
        git("symbolic-ref", "--quiet", "HEAD")
        git("fetch", "--no-tags", "origin", "refs/heads/main:refs/remotes/origin/main")
        base = git("rev-parse", "refs/remotes/origin/main")
        if git("rev-parse", "HEAD") != base:
            raise ValueError(f"Prepare from a clean branch at origin/main ({base}).")
        manifest = tomllib.loads(git("show", f"{base}:server/Cargo.toml"))
        main_version = manifest["workspace"]["package"]["version"]
        version, resume = choose_version(args.version, main_version)
        if resume:
            print(f"Resume {version} from its original release SHA {resume}.")
            return 0
        action = ["check"] if version == main_version else ["set", version]
        subprocess.run([sys.executable, str(ROOT / "scripts/release/version.py"), *action],
                       cwd=ROOT, check=True)
        print(f"Prepared {version} from {base}. Publish from its full SHA on main.")
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
