#!/usr/bin/env python3
"""Repeat the OLAP growth change catalog against the checked-out revision."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tomllib

from catalog import lang_of, scan_file
from repeat_gate import (
    ROOT, RUST_EXACT, RUST_TEST_NAME, language, repeat_test, resolve_rust_test, test_command,
)


CATALOG = ROOT / "docs/testing/olap-growth-repeat.json"
SERVER = ROOT / "server"
TYPESCRIPT = ROOT / "orm/typescript"
LIVE_NODE = "orm/typescript/tests/live.test.mjs"
LOCAL_STORE = "scripts/test_local_store.py"
HTTP_STORE = "server/tests/http_store.rs"
HTTP_COMPONENT = "server/src/storage/http.rs"
ELECTION = "scripts/testing/realenv/test_olap_election.py"
WIDE = {
    "alter_keeps_an_old_wide_shard_readable_and_rewritable",
    "dr10_top_n_across_shards_above_the_old_table_row_limit",
    "sharded_capacity_exceeds_the_old_table_limits",
}
LANES = ("crates", "library", "integration", "wide", "sdk", "live-sdk", "http-store", "election")


def load_tests():
    catalog = json.loads(CATALOG.read_text(encoding="utf-8"))
    if catalog["schema"] != "nabedra.olap-growth-repeat/1":
        raise ValueError(f"{CATALOG}: unrecognized catalog schema")
    tests = []
    # Keep the original coverage separate from later additions, updating IDs as tests move.
    groups = [*catalog["files"].items(), *catalog["follow_up"].items()]
    for file, names in groups:
        kind = lang_of(file)
        if kind is None or not isinstance(names, list) or not all(isinstance(name, str) for name in names):
            raise ValueError(f"{CATALOG}: invalid test group for {file}")
        tests.extend({"file": file, "id": f"{file}::{name}", "lang": kind} for name in names)
    count = catalog["count"]
    if len(tests) != count or len({test["id"] for test in tests}) != count:
        raise ValueError(f"{CATALOG}: expected {count} distinct OLAP growth tests")
    return tests


def lane_for(test):
    file = test["file"]
    if file == ELECTION:
        return "election"
    if file == LIVE_NODE:
        return "live-sdk"
    if file in {HTTP_COMPONENT, HTTP_STORE, LOCAL_STORE}:
        return "http-store"
    if file.startswith(("orm/python/tests/", "orm/typescript/tests/")):
        return "sdk"
    if file.startswith(("server/protocol/", "server/resources/")):
        return "crates"
    if file.startswith("server/src/"):
        return "library"
    if file.startswith("server/tests/"):
        return "wide" if test["id"].rsplit("::", 1)[1] in WIDE else "integration"
    raise ValueError(f"unclassified OLAP growth test {test['id']}")


def real_case(test):
    return test["file"] in {ELECTION, LIVE_NODE, LOCAL_STORE, HTTP_STORE}


def validate_sdk_selectors(tests):
    available = set()
    for file in sorted({test["file"] for test in tests}):
        path = ROOT / file
        if path.is_file():
            available.update(entry["id"] for entry in scan_file(file, path.read_text(encoding="utf-8")))
    missing = [test["id"] for test in tests if test["id"] not in available]
    if missing:
        raise SystemExit("Missing OLAP growth SDK selectors:\n  " + "\n  ".join(missing))


def compile_tests(package, selectors, features):
    command = [
        "cargo", "test", "--locked", "--package", package, "--no-run",
        "--message-format=json-render-diagnostics", *selectors,
    ]
    if features:
        command.extend(["--no-default-features", "--features", features])
    result = subprocess.run(command, cwd=SERVER, check=True, text=True, stdout=subprocess.PIPE)
    targets = {}
    for line in result.stdout.splitlines():
        item = json.loads(line)
        if item.get("reason") != "compiler-artifact" or not item["profile"]["test"] or not item.get("executable"):
            continue
        target = item["target"]
        key = (target["kind"][0], target["name"])
        if key in targets:
            raise ValueError(f"duplicate libtest executable for {package} {key}")
        targets[key] = Path(item["executable"])
    return targets


def rust_target(test):
    parts = Path(test["file"]).parts
    package = "nabedra-database" if parts[1] in {"src", "tests"} else f"nabedra-{parts[1]}"
    source = parts[1:] if package == "nabedra-database" else parts[2:]
    if source[0] == "tests":
        return package, ("test", Path(source[1]).stem)
    return package, ("lib", "nabedra_database_server" if package == "nabedra-database" else package.replace("-", "_"))


def repeat_rust(tests):
    work = {}
    for test in tests:
        package, target = rust_target(test)
        work.setdefault(package, {}).setdefault(target, []).append(test)
    server_tests = {
        spec["name"]: spec.get("required-features", [])
        for spec in tomllib.loads((SERVER / "Cargo.toml").read_text(encoding="utf-8")).get("test", [])
    }
    resolved = []
    for package, targets in work.items():
        selectors = []
        server = package == "nabedra-database"
        for kind, name in targets:
            if kind == "test":
                if server and server_tests.get(name, []) not in ([], ["olap"]):
                    raise ValueError(f"{name} cannot run as an OLAP integration target")
                selectors.extend(["--test", name])
            else:
                selectors.append("--lib")
        binaries = compile_tests(package, selectors, "olap" if server else None)
        for target, cases in targets.items():
            binary = binaries[target]
            # Cargo runs package tests with that package's root as cwd. In
            # particular the HTTP-store fixture starts an actual Python process
            # through a relative path from the server directory.
            cwd = SERVER if server else SERVER / package.removeprefix("nabedra-")
            listing = subprocess.run(
                [str(binary), "--list", "--format", "terse"],
                cwd=cwd, check=True, text=True, stdout=subprocess.PIPE,
            )
            names = RUST_TEST_NAME.findall(listing.stdout)
            for case in cases:
                file = Path(case["file"])
                selector = case["id"].removeprefix(f"{file.as_posix()}::")
                name = resolve_rust_test(file, selector, names)
                count = 5 if real_case(case) else 50
                resolved.append((case["id"], [str(binary), name, *RUST_EXACT], cwd, count))
    failed = sum(
        repeat_test(identifier, "rust", command, cwd, count, subprocess.run)
        for identifier, command, cwd, count in resolved
    )
    return failed


def strict_node_run(name, command, cwd, **options):
    result = subprocess.run(command, cwd=cwd, **options)
    # Node can report a passing file wrapper when the name pattern matched no
    # test at all. Count only the exact, unskipped leaf named in the catalog.
    passed = re.findall(rf"^ok [1-9][0-9]* - {re.escape(name)}$", result.stdout, re.MULTILINE)
    if result.returncode == 0 and len(passed) != 1:
        result.returncode = 1
        result.stdout += f"\nExpected exactly one successful test named {name!r}.\n"
    return result


def repeat_scripts(tests):
    failed = 0
    for test in tests:
        count = 5 if real_case(test) else 50
        command, cwd, _ = test_command(test)
        kind = language(test)
        if kind == "node":
            command[-1] = str(ROOT / test["file"])
            name = test["id"].removeprefix(test["file"] + "::")
            failed += repeat_test(test["id"], kind, command, TYPESCRIPT, count,
                                  lambda *args, **kw: strict_node_run(name, *args, **kw))
        else:
            failed += repeat_test(test["id"], kind, command, cwd, count, subprocess.run)
    return failed


def prepare_sdk(live):
    subprocess.run(["npm", "ci", "--no-audit", "--no-fund"], cwd=TYPESCRIPT, check=True)
    subprocess.run(["npm", "run", "build"], cwd=TYPESCRIPT, check=True)
    os.environ["PYTHONPATH"] = str(ROOT / "orm/python/src")
    if not live:
        return
    subprocess.run(
        ["cargo", "build", "--locked", "--no-default-features", "--features", "oltp",
         "--bin", "nabedra-db"],
        cwd=SERVER, check=True,
    )
    # Use Cargo's reported base target directory even under CARGO_TARGET_DIR.
    metadata = subprocess.check_output(
        ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"],
        cwd=SERVER, text=True,
    )
    binary = Path(json.loads(metadata)["target_directory"]) / "debug/nabedra-db"
    if not binary.is_file():
        raise ValueError(f"missing standalone OLTP binary {binary}")
    os.environ["NABEDRA_TEST_SERVER_BINARY"] = str(binary)
    os.environ["NABEDRA_TEST_PYTHON"] = sys.executable


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lane", choices=LANES)
    parser.add_argument("--dry-run", action="store_true", help="list every selected test and repetition count")
    args = parser.parse_args()
    tests = load_tests()
    selected = [test for test in tests if lane_for(test) == args.lane]
    if not selected:
        raise SystemExit(f"no catalog tests selected for {args.lane}")
    if args.lane in {"sdk", "live-sdk"}:
        validate_sdk_selectors(selected)
    counts = Counter(5 if real_case(test) else 50 for test in selected)
    print(f"{args.lane}: {len(selected)}/{len(tests)} catalog tests "
          f"({counts[50]} component at 50 repetitions, {counts[5]} process-backed at 5)", flush=True)
    if args.dry_run:
        for test in selected:
            print(f"{5 if real_case(test) else 50}x {test['id']}")
        return 0
    if args.lane in {"sdk", "live-sdk", "election"}:
        prepare_sdk(args.lane == "live-sdk")
    rust = [test for test in selected if language(test) == "rust"]
    scripts = [test for test in selected if language(test) != "rust"]
    failed = repeat_rust(rust) + repeat_scripts(scripts)
    print(f"{len(selected) - failed}/{len(selected)} tests passed the repetition gate.", flush=True)
    return int(bool(failed))


if __name__ == "__main__":
    sys.exit(main())
