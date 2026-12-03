#!/usr/bin/env python3
"""Repeat catalog tests or exact names from one server library test build."""

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tomllib


ROOT = Path(__file__).resolve().parents[2]
LANGUAGES = ("rust", "python", "node")
RUST_PASS = re.compile(r"^test result: ok\. 1 passed; 0 failed; 0 ignored;", re.M)
RUST_TEST_NAME = re.compile(r"^(.+): test$", re.M)
RUST_EXACT = ("--exact", "--include-ignored", "--test-threads=1")
PYTHON_PASS = re.compile(r"^Ran 1 test in .+\n\nOK\s*$", re.M)


def rust_command(file, name, root, features):
    manifest = next((parent / "Cargo.toml" for parent in file.parents
                     if (root / parent / "Cargo.toml").is_file()), None)
    if manifest is None:
        raise ValueError(f"no Cargo.toml found for {file}")
    source = file.relative_to(manifest.parent)
    command = ["cargo", "test", "--locked", "--manifest-path", str(manifest)]
    if manifest == Path("server/Cargo.toml"):
        if features is None:
            with (root / manifest).open("rb") as stream:
                tests = tomllib.load(stream).get("test", [])
            if source.parts[0] == "tests":
                target = Path(source.parts[1]).stem
                features = next(
                    (",".join(test.get("required-features", [])) for test in tests if test["name"] == target),
                    "",
                ) or ("oltp" if target.startswith(("oltp_", "kv_")) else None)
            elif name.startswith("cache::") or source.parts[1] in {"cache", "cache.rs"}:
                features = "cache"
            elif name.startswith("oltp") or source.parts[1].startswith("oltp"):
                features = "oltp"
        if features:
            command.extend(["--no-default-features", "--features", features])
    if source.parts[0] == "tests":
        command.extend(["--test", Path(source.parts[1]).stem])
    elif source.parts[0] == "examples":
        command.extend(["--example", Path(source.parts[1]).stem])
    elif source.parts[:2] == ("src", "bin"):
        command.extend(["--bin", Path(source.parts[2]).stem])
    elif source == Path("src/main.rs"):
        with (root / manifest).open("rb") as stream:
            package = tomllib.load(stream)
        target = next(
            (binary["name"] for binary in package.get("bin", []) if binary.get("path") == str(source)),
            package["package"]["name"],
        )
        command.extend(["--bin", target])
    else:
        command.append("--lib")
    return [*command, name, "--", *RUST_EXACT]


def test_command(test, root=ROOT, features=None):
    test_id, kind, file = test["id"], language(test), Path(test["file"])
    if file.is_absolute() or ".." in file.parts:
        raise ValueError(f"catalog file must be relative to the repository: {file}")
    real = test_id.startswith(("R:", "real:"))
    name = test_id.split(":", 1)[1] if real else test_id
    name = name.removeprefix(f"{file.as_posix()}::")
    if kind not in LANGUAGES or not name.strip() or name.startswith("-"):
        raise ValueError(f"invalid catalog test: {test}")
    if kind == "rust":
        return rust_command(file, name, root, features), root, real
    if kind == "python":
        name = name.replace("::", ".")
        if not name.startswith(file.stem + "."):
            name = f"{file.stem}.{name}"
        return [sys.executable, "-m", "unittest", name], root / file.parent, real
    escaped = re.sub(r"([\\^$.*+?()[\]{}|])", r"\\\1", name)
    return ["node", "--test", "--test-reporter=tap", "--test-name-pattern", f"^{escaped}$",
            "--", str(file)], root, real


def language(test):
    # Early catalog.py versions used lang and returned a bare array.
    return test.get("kind", test.get("lang"))


def resolve_rust_test(file, selector, names):
    leaf, _, ordinal = selector.partition("#")
    if selector in names:
        return selector
    # A catalog may give a path relative to the file's module, such as tests::name.
    matches = [name for name in names if name == leaf or name.endswith("::" + leaf)]
    if len(matches) > 1:
        parts = file.with_suffix("").parts
        if "src" in parts:
            module = parts[parts.index("src") + 1:]
        elif "tests" in parts:
            module = parts[parts.index("tests") + 2:]
        else:
            module = ()
        if module and module[-1] in {"lib", "main", "mod"}:
            module = module[:-1]
        prefix = "::".join(module)
        matches = [name for name in matches if not prefix or name.startswith(prefix + "::")]
    if len(matches) == 1 and not ordinal:
        return matches[0]
    available = f" (matches: {', '.join(matches)})" if matches else ""
    raise ValueError(f"{file}::{selector}: could not resolve one Rust test{available}; supply the full test name")


def assertion_ran(kind, output):
    if kind == "rust":
        return bool(RUST_PASS.search(output))
    if kind == "python":
        return bool(PYTHON_PASS.search(output))
    # Node can report the test file itself as a pass when no test name matched.
    return bool(re.search(r"^# pass [1-9]\d*$", output, re.M)
                and not re.search(r"^1\.\.0$", output, re.M))


def repeat(tests, *, root=ROOT, real_env=False, dry_run=False, features=None, count=1, run=subprocess.run):
    failed = 0
    listed = {}
    for test in tests:
        command, cwd, _ = test_command(test, root, features)
        attempts = 5 if real_env else count
        kind = language(test)
        if kind == "rust":
            name_index = command.index("--") - 1
            selector = command[name_index]
            # Resolve every selector against the listing: --exact needs the full
            # path, and a partial path would silently match zero tests.
            listing = (*command[:name_index], "--", "--list", "--format", "terse")
            if listing not in listed:
                if dry_run:
                    print(f"Resolve Rust test names with {shlex.join(listing)}")
                else:
                    process = run(listing, cwd=cwd, text=True,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                    if process.returncode:
                        raise ValueError(f"could not list Rust tests for {test['file']}:\n{process.stdout.rstrip()}")
                    listed[listing] = RUST_TEST_NAME.findall(process.stdout)
            if dry_run:
                command[name_index] = f"<resolved {selector}>"
                listed[listing] = []
            else:
                command[name_index] = resolve_rust_test(Path(test["file"]), selector, listed[listing])
        if dry_run:
            print(f"{test['id']}: {attempts} × (cd {shlex.quote(str(cwd))} && {shlex.join(command)})")
            continue
        failed += repeat_test(test["id"], kind, command, cwd, attempts, run)
    if not dry_run:
        print(f"{len(tests) - failed}/{len(tests)} tests passed the repetition gate.")
    return int(bool(failed))


def repeat_test(test_id, kind, command, cwd, count, run):
    passed = 0
    first_failure = None
    for attempt in range(1, count + 1):
        process = run(command, cwd=cwd, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if process.returncode == 0 and assertion_ran(kind, process.stdout):
            passed += 1
        elif first_failure is None:
            reason = f"exit {process.returncode}" if process.returncode else "no matching test passed"
            first_failure = f"attempt {attempt}: {reason}\n{process.stdout.rstrip()}"
    print(f"{test_id}: {passed}/{count} passed, {count - passed} failed")
    if first_failure is not None:
        print(first_failure, file=sys.stderr)
    return int(first_failure is not None)


def repeat_server_lib(names, features, expected, root=ROOT, count=1):
    if expected != len(names) or len(set(names)) != len(names):
        raise ValueError(f"expected {expected} distinct test names, got {len(set(names))}")
    if any("::" not in name or name.startswith("-") for name in names):
        raise ValueError("supply full libtest names")

    cwd = root / "server"
    build = subprocess.run(
        ["cargo", "test", "--locked", "--package", "nabedra-database", "--lib",
         "--no-default-features", "--features", features, "--no-run",
         "--message-format=json-render-diagnostics"],
        cwd=cwd, text=True, stdout=subprocess.PIPE, check=True,
    )
    executables = set()
    for line in build.stdout.splitlines():
        message = json.loads(line)
        if (message.get("reason") == "compiler-artifact" and message["profile"]["test"]
                and message["target"]["name"] == "nabedra_database_server"
                and message.get("executable")):
            executables.add(message["executable"])
    if len(executables) != 1:
        raise ValueError(f"expected one server library test executable, found {len(executables)}")
    executable = executables.pop()

    listing = subprocess.run(
        [executable, "--list", "--format", "terse"],
        cwd=cwd, text=True, stdout=subprocess.PIPE, check=True,
    )
    listed = set(RUST_TEST_NAME.findall(listing.stdout))
    missing = [name for name in names if name not in listed]
    if missing:
        raise ValueError(f"discovered {len(names) - len(missing)}/{expected} tests; missing: "
                         + ", ".join(missing))
    print(f"Discovered {expected}/{expected} exact tests:", *names, sep="\n", flush=True)

    failed = sum(
        repeat_test(name, "rust", [executable, name, *RUST_EXACT], cwd, count, subprocess.run)
        for name in names
    )
    print(f"{expected - failed}/{expected} tests passed the repetition gate.")
    return int(bool(failed))


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog="Each selected case runs once by default. Choose a count to investigate variability.",
    )
    parser.add_argument("catalog", nargs="?", default="-", help="catalog JSON file, or - for stdin")
    repetitions = parser.add_mutually_exclusive_group()
    repetitions.add_argument("--count", type=int, default=1, help="runs per selected case (default 1)")
    repetitions.add_argument("--real-env", action="store_true", help="run each test 5 times")
    parser.add_argument("--dry-run", action="store_true", help="print commands without running them")
    parser.add_argument("--features", help="override engine features for tests in server/Cargo.toml")
    parser.add_argument("--server-lib", nargs="+", metavar="TEST",
                        help="build once and repeat exact server library test names")
    parser.add_argument("--expect", type=int, help="required number of distinct --server-lib names")
    args = parser.parse_args(argv)
    if args.count < 1:
        parser.error("--count must be positive")
    if args.server_lib and (not args.features or not args.expect or args.dry_run or args.real_env
                            or args.catalog != "-"):
        parser.error("--server-lib requires --features and --expect")
    if args.expect is not None and not args.server_lib:
        parser.error("--expect requires --server-lib")
    os.environ.setdefault("CARGO_BUILD_JOBS", "2")  # as run_check.py does
    try:
        if args.server_lib:
            return repeat_server_lib(args.server_lib, args.features, args.expect, count=args.count)
        if args.catalog == "-":
            catalog = json.load(sys.stdin)
        else:
            catalog = json.loads(Path(args.catalog).read_text(encoding="utf-8"))
        tests = catalog["tests"] if isinstance(catalog, dict) else catalog
        if not isinstance(tests, list) or not tests:
            raise ValueError("catalog JSON must contain a nonempty tests array")
        return repeat(tests, real_env=args.real_env, dry_run=args.dry_run, features=args.features, count=args.count)
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError,
            subprocess.CalledProcessError) as error:
        print(f"repeat_gate: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
