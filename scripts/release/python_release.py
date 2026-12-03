#!/usr/bin/env python3
"""Read only the release credentials and verify the retained PyPI artifacts."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from prepare import PYPI, pypi_version, registry_get


def credentials(path):
    if os.isatty(3):
        raise ValueError("Release credentials require a private pipe.")
    token_keys = ("CARGO_REGISTRY_TOKEN", "PYPI_API_TOKEN", "PYPIP_TOKEN")
    values = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        key, equals, value = line.strip().removeprefix("export ").partition("=")
        key = key.strip()
        if not equals or key not in token_keys:
            continue
        token = r"[A-Za-z0-9._~+/-]+={0,2}"
        match = re.fullmatch(rf"""\s*(?:"({token})"|'({token})'|({token}))(?:\s+#.*)?\s*""", value)
        if not match or key in values:
            raise ValueError(f"Invalid or duplicate credential assignment for {key} in {path}.")
        values[key] = next(value for value in match.groups() if value is not None)
    if values.get("PYPI_API_TOKEN", values.get("PYPIP_TOKEN")) != values.get(
        "PYPIP_TOKEN", values.get("PYPI_API_TOKEN")
    ):
        raise ValueError("PYPI_API_TOKEN and PYPIP_TOKEN differ.")
    cargo = values.get("CARGO_REGISTRY_TOKEN")
    pypi = values.get("PYPI_API_TOKEN") or values.get("PYPIP_TOKEN")
    if not cargo or not pypi:
        raise ValueError(f"Expected CARGO_REGISTRY_TOKEN and PYPI_API_TOKEN (or PYPIP_TOKEN) in {path}.")
    # The publisher supplies descriptor 3. Running the helper directly never
    # writes secrets to stdout (including a non-interactive terminal log).
    with os.fdopen(3, 'w', encoding='utf-8') as pipe:
        print(cargo, pypi, sep='\n', file=pipe)


def artifacts(directory, version, record):
    normalized = pypi_version(version)
    names = (f"nabedra-{normalized}-py3-none-any.whl", f"nabedra-{normalized}.tar.gz")
    manifest = directory / "sha256.json"
    files = set(directory.iterdir()) - {manifest}
    expected = {directory / name for name in names}
    if files != expected:
        raise ValueError(f"Expected exactly one wheel and sdist for {version} in {directory}.")
    checksums = {}
    for path in sorted(files):
        if not path.is_file() or path.is_symlink() or path.stat().st_size == 0:
            raise ValueError(f"Invalid archive {path}.")
        with path.open("rb") as archive:
            checksums[path.name] = hashlib.file_digest(archive, "sha256").hexdigest()
    if record:
        manifest.write_text(json.dumps(checksums, indent=2) + "\n", encoding="utf-8")
    elif json.loads(manifest.read_text(encoding="utf-8")) != checksums:
        raise ValueError(f"Retained wheel or sdist changed in {directory}.")
    return checksums


def pypi_files(version):
    body = registry_get(f"{PYPI}/{pypi_version(version)}/json")
    return [] if body is None else json.loads(body)["urls"]


def require_fresh_release(directory, version):
    visible = sorted(entry["filename"] for entry in pypi_files(version))
    if visible:
        raise ValueError(f"PyPI already shows {', '.join(visible)}. "
                         f"Recover the original wheel, sdist and digest record at {directory}.")


def compare(directory, version):
    missing = artifacts(directory, version, record=False)
    visible = []
    for entry in pypi_files(version):
        name = entry["filename"]
        remote = entry["digests"]["sha256"]
        if name not in missing:
            raise ValueError(f"Unexpected PyPI file {name} (SHA-256 {remote}).")
        local = missing.pop(name)
        if local != remote or entry["yanked"]:
            raise ValueError(f"PyPI file {name} differs or is yanked (local {local}, PyPI {remote}).")
        visible.append(name)
    print("Matching files on PyPI: " + (", ".join(sorted(visible)) or "none"), file=sys.stderr)
    print("\n".join(sorted(missing)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("credentials", "record", "verify", "compare", "require-fresh"))
    parser.add_argument("path", type=Path)
    parser.add_argument("version", nargs="?")
    args = parser.parse_args()
    try:
        if args.action == "credentials":
            credentials(args.path)
        elif args.action in {"record", "verify"}:
            artifacts(args.path, args.version, record=args.action == "record")
        elif args.action == "compare":
            compare(args.path, args.version)
        else:
            require_fresh_release(args.path, args.version)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
