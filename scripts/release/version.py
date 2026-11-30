#!/usr/bin/env python3
"""Check or set the shared Nabedra release version from any directory."""

import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[2]
SERVER = ROOT / "server"
WORKSPACES = (SERVER, SERVER / "events", SERVER / "fuzz")
API_MANIFEST = ROOT / "orm/api-manifest.json"
NUMBER = r"(?:0|[1-9][0-9]*)"
# Limit shared releases to the formats supported by PyPI and both CLIs.
RELEASE_VERSION = re.compile(rf"{NUMBER}\.{NUMBER}\.{NUMBER}(?:-rc\.{NUMBER})?")
VERSION_FORMAT = "MAJOR.MINOR.PATCH or MAJOR.MINOR.PATCH-rc.N"
ORM_FIELDS = {
    "orm/python/pyproject.toml": r'(?m)^version = "([^"\n]+)"$',
    "orm/python/src/nabedra/_binary.py": r"(?m)^CLI_VERSION = '([^'\n]+)'$",
    "orm/typescript/package.json": r'(?m)^  "version": "([^"\n]+)"',
    "orm/typescript/package-lock.json": r'(?m)^ {2,6}"name": "nabedra",\n {2,6}"version": "([^"\n]+)"',
    "orm/typescript/src/cli.ts": r'(?m)^const cliVersion = "([^"\n]+)"$',
    "orm/cache-contract/vectors.json": r'(?m)^  "version": "([^"\n]+)"',
}
INSTALL_DOCS = (
    "server/README.md",
    "server/docs/overview.md",
    "server/docs/reference.md",
    "orm/python/docs/reference.md",
)
INSTALL_VERSION = r"(?m)^cargo install nabedra-database --version ([^\s]+)"
DEPENDENCY_TABLES = ("dependencies", "dev-dependencies", "build-dependencies")


def read_toml(path):
    with path.open("rb") as file:
        return tomllib.load(file)


def read_field(path, pattern, count=1):
    text = path.read_text(encoding="utf-8")
    matches = list(re.finditer(pattern, text))
    if len(matches) != count:
        raise ValueError(f"{path.relative_to(ROOT)}: expected {count} release version field(s)")
    return text, matches


def fields():
    for name, pattern in ORM_FIELDS.items():
        yield ROOT / name, pattern, 2 if name.endswith("package-lock.json") else 1
    for name in INSTALL_DOCS:
        yield ROOT / name, INSTALL_VERSION, 1


def cargo_fields():
    yield SERVER / "Cargo.toml", r'(?m)^\[workspace\.package\]\nversion = "([^"\n]+)"$', 1
    for workspace in WORKSPACES[1:]:
        yield workspace / "Cargo.toml", r'(?m)^version = "([^"\n]+)"$', 1


def cargo_versions(version):
    workspace = read_toml(SERVER / "Cargo.toml")["workspace"]
    local_dependencies = workspace["dependencies"]
    manifests = {SERVER / "Cargo.toml", *SERVER.glob("*/Cargo.toml")}
    packages = {read_toml(path)["package"]["name"] for path in manifests}
    for name, dependency in local_dependencies.items():
        if name in packages:
            yield f"server/Cargo.toml workspace dependency {name}", dependency.get("version"), f"={version}"

    for path in sorted(manifests):
        manifest = read_toml(path)
        label = str(path.relative_to(ROOT))
        package = manifest["package"]
        if path.parent in WORKSPACES[1:]:
            yield f"{label} package version", package["version"], version
        else:
            yield f"{label} package version inheritance", package.get("version"), {"workspace": True}
        for scope in (manifest, *manifest.get("target", {}).values()):
            for table in DEPENDENCY_TABLES:
                for name, dependency in scope.get(table, {}).items():
                    if name not in packages:
                        continue
                    if isinstance(dependency, dict):
                        if dependency.get("workspace"):
                            dependency = local_dependencies.get(name, {})
                        dependency = dependency.get("version")
                    yield f"{label} {table}.{name}", dependency, f"={version}"

    for workspace_path in WORKSPACES:
        lock = workspace_path / "Cargo.lock"
        for package in read_toml(lock)["package"]:
            if package["name"] in packages:
                yield f"{lock.relative_to(ROOT)} {package['name']}", package["version"], version


def check():
    version = read_toml(SERVER / "Cargo.toml")["workspace"]["package"]["version"]
    checks = list(cargo_versions(version))
    for path, pattern, count in fields():
        _, matches = read_field(path, pattern, count)
        checks.extend((str(path.relative_to(ROOT)), match[1], version) for match in matches)
    manifest_version = json.loads(API_MANIFEST.read_text(encoding="utf-8")).get("version")
    checks.append((str(API_MANIFEST.relative_to(ROOT)), manifest_version, version))
    errors = [f"{name}: {actual!r} (expected {expected!r})"
              for name, actual, expected in checks if actual != expected]
    if not RELEASE_VERSION.fullmatch(version):
        errors.insert(0, f"server/Cargo.toml: expected {VERSION_FORMAT}, got {version!r}")
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(version)
    return 0


def set_version(version):
    for path, pattern, count in (*cargo_fields(), *fields()):
        original, matches = read_field(path, pattern, count)
        text = original
        for match in reversed(matches):
            start, end = match.span(1)
            text = text[:start] + version + text[end:]
        if text != original:
            path.write_text(text, encoding="utf-8")

    pin = r'(?m)^(nabedra-[\w-]+ = \{ path = "[^"\n]+", version = "=)[^"\n]+'
    for workspace in WORKSPACES:
        path = workspace / "Cargo.toml"
        text = path.read_text(encoding="utf-8")
        updated = re.sub(pin, lambda match: match[1] + version, text)
        if text != updated:
            path.write_text(updated, encoding="utf-8")

    # Render the existing API snapshot with the new version. The API entries
    # belong to the ORM changes and can be checked with api_manifest.py check.
    sys.path.insert(0, str(ROOT / "scripts/testing"))
    from api_manifest import render

    original = API_MANIFEST.read_text(encoding="utf-8")
    snapshot = json.loads(original)
    snapshot["version"] = version
    updated = render(snapshot)
    if original != updated:
        API_MANIFEST.write_text(updated, encoding="utf-8")

    cargo = "cargo-slot" if shutil.which("cargo-slot") else "cargo"
    for workspace in WORKSPACES:
        subprocess.run([cargo, "update", "--workspace"], cwd=workspace, check=True)
    return check()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    subcommands.add_parser("check")
    setter = subcommands.add_parser("set")
    setter.add_argument("version", help=VERSION_FORMAT)
    args = parser.parse_args()
    if args.command == "set" and not RELEASE_VERSION.fullmatch(args.version):
        parser.error(f"expected {VERSION_FORMAT}, got {args.version!r}")
    try:
        return check() if args.command == "check" else set_version(args.version)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
