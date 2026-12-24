"""Read the programs in typing/ and plan_*.py with mypy and pyright, both strict and without a plugin.

    python check_types.py

Every line marked WRONG must be reported by both, and no other line. Needs mypy and pyright on the PATH or next
to this Python. It reads the package in ../src, or the installed one with --installed.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
FILES = [HERE / "typing" / "cases.py", HERE / "typing" / "async_cases.py", HERE / "plan_queries.py", HERE / "plan_tpch.py"]


def tool(name: str) -> str:
    beside = Path(sys.executable).parent / name
    found = str(beside) if beside.exists() else shutil.which(name)
    if found is None:
        raise SystemExit(f"{name} is not installed. Run: pip install mypy pyright")
    return found


def mypy(folder: Path, source: str | None) -> dict[str, set[int]]:
    result = subprocess.run(
        [tool("mypy"), "--strict", "--python-version", "3.11", "--python-executable", sys.executable, "--no-error-summary",
         "--follow-imports", "silent", "--cache-dir", str(folder / ".mypy"), *(path.name for path in FILES)],
        cwd=folder, text=True, capture_output=True, env={**os.environ, **({"MYPYPATH": source} if source else {})})
    if result.returncode > 1 or result.stderr:
        raise SystemExit(f"mypy failed:\n{result.stdout}{result.stderr}")
    found: dict[str, set[int]] = {}
    for name, line in re.findall(r"^([\w.]+):(\d+): error:", result.stdout, re.M):
        found.setdefault(name, set()).add(int(line))
    return found


def pyright(folder: Path, source: str | None) -> dict[str, set[int]]:
    config: dict[str, object] = {"include": ["*.py"], "typeCheckingMode": "strict", "pythonVersion": "3.11",
                                 "reportUnusedExpression": False, "extraPaths": [source] if source else []}
    (folder / "pyrightconfig.json").write_text(json.dumps(config))
    result = subprocess.run([tool("pyright"), "--outputjson", "--pythonpath", sys.executable], cwd=folder, text=True,
                            capture_output=True)
    report = json.loads(result.stdout)
    if report["summary"]["filesAnalyzed"] != len(FILES):
        raise SystemExit(f"pyright read {report['summary']['filesAnalyzed']} files, not {len(FILES)}")
    found: dict[str, set[int]] = {}
    for each in report["generalDiagnostics"]:
        if each["severity"] == "error":
            for line in range(each["range"]["start"]["line"], each["range"]["end"]["line"] + 1):
                found.setdefault(Path(each["file"]).name, set()).add(line + 1)
    return found


def main() -> None:
    source = None if "--installed" in sys.argv else str(HERE.parent / "src")
    with tempfile.TemporaryDirectory(prefix="nabedra-types-") as name:
        folder = Path(name)
        for path in FILES:
            shutil.copy(path, folder)
        with ThreadPoolExecutor() as pool:
            started = {check.__name__: pool.submit(check, folder, source) for check in (mypy, pyright)}
            reports = {checker: job.result() for checker, job in started.items()}
    failed = False
    for checker, found in reports.items():
        marked = 0
        for path in FILES:
            lines = path.read_text(encoding="utf-8").splitlines()
            wrong = {at for at, line in enumerate(lines, 1) if "# WRONG" in line}
            marked += len(wrong)
            for kind, odd in (("not reported", wrong - found.get(path.name, set())),
                              ("reported", found.get(path.name, set()) - wrong)):
                for at in sorted(odd):
                    failed = True
                    print(f"{checker}: {kind}: {path.name}:{at}: {lines[at - 1].strip()[:110]}")
        print(f"{checker}: {marked} wrong lines")
    if failed:
        raise SystemExit("The checkers don't see what they should")


if __name__ == "__main__":
    main()
