"""ORM-008 (1), (2) and (3). Run after setup.sh:  python check.py WORK_DIR

WORK_DIR has venv/ with the Python package, mypy and pyright, and ts/ with the TypeScript package,
typescript and @types/node in node_modules.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import answers

HERE = Path(__file__).resolve().parent
WORK = Path(sys.argv[1]).resolve()
OUT = WORK / "programs"
VENV = WORK / "venv" / "bin"
TSC = WORK / "ts" / "node_modules" / ".bin" / "tsc"
PYRIGHT = WORK / "node" / "node_modules" / ".bin" / "pyright"
URL = f"http://127.0.0.1:{answers.PORT}"

PYTHON_NAMES = {
    "datetime": ["date", "datetime", "timedelta", "timezone"], "decimal": ["Decimal"],
    "typing": ["reveal_type"],
    "nabedra": ["Database", "Model", "col", "count", "rank", "dense_rank", "row_number", "buckets", "when",
                "greatest", "least", "concat"],
    "shop": ["Order", "Customer", "Product", "Event"],
}
TS_NAMES = {
    "nabedra": ["Database", "count", "shape", "rank", "denseRank", "rowNumber", "buckets", "when", "greatest",
                "least", "concat", "alias"],
    "../shop.js": ["orders", "customers", "products", "events"],
    "../reveal.js": ["reveal"],
}


def bundle(path: Path, mark: str) -> list[tuple[str, str, list[str]]]:
    """The programs of a bundle: (id, title, lines)."""
    found: list[tuple[str, str, list[str]]] = []
    for line in path.read_text().splitlines():
        head = re.match(rf"^{re.escape(mark)}--- (\w+) (.*)$", line)
        if head:
            found.append((head[1], head[2], []))
        elif found:
            found[-1][2].append(line)
    return found


def used(names: list[str], body: str) -> list[str]:
    return [name for name in names if re.search(rf"(?<![.\w]){name}\b", body)]


def python_header(program: str, body: str) -> list[str]:
    body = "db = Database()\n" + body
    lines = [f"from {module} import {', '.join(found)}" if (found := used(names, body)) else ""
             for module, names in PYTHON_NAMES.items()]
    return [*lines, "", f'db = Database("{URL}/py/{program}", token="t", mode="olap")', ""]


def ts_header(program: str, body: str) -> list[str]:
    body = "const db = new Database()\n" + body
    lines = [f'import {{ {", ".join(found)} }} from "{module}"' if (found := used(names, body)) else ""
             for module, names in TS_NAMES.items()]
    return [*lines, "", f'const db = new Database("{URL}/ts/{program}", {{ token: "t", mode: "olap" }})', ""]


def split(language: str) -> dict:
    """Write one file for each program, and for each wrong one the corrected twin."""
    suffix, mark, header = ("py", "#", python_header) if language == "python" else ("ts", "//", ts_header)
    root = OUT / language
    shutil.rmtree(root, ignore_errors=True)
    meta: dict = {"right": {}, "wrong": {}}
    for kind in ("right", "wrong"):
        for program, title, lines in bundle(HERE / f"{kind}.{suffix}", mark):
            wrong_lines, fixed = [], []
            for at, line in enumerate(lines):
                marked = re.match(rf"^(.*?)\s*{re.escape(mark)} (WRONG|ALSO): (.*)$", line)
                if marked:
                    lines[at] = marked[1]
                    wrong_lines.append(at)
                    fixed.append(marked[3] if marked[2] == "WRONG" or "name" in marked[3] else line)
                else:
                    fixed.append(line)
            head = header(program, "\n".join(lines))
            entry = {"title": title, "lines": [len(head) + at + 1 for at in wrong_lines],
                     "source": [lines[at].strip() for at in wrong_lines]}
            meta[kind][program] = entry
            versions = {kind: lines} if kind == "right" else {"wrong": lines, "fixed": fixed}
            if kind == "wrong":
                assert wrong_lines, program
            for folder, body in versions.items():
                (root / folder).mkdir(parents=True, exist_ok=True)
                (root / folder / f"{program}.{suffix}").write_text("\n".join(header(program, "\n".join(body)) + body) + "\n")
    assert len(meta["right"]) == 60 and len(meta["wrong"]) == 60, (len(meta["right"]), len(meta["wrong"]))
    return meta


def run(command: list, cwd: Path, **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run([str(each) for each in command], cwd=cwd, capture_output=True, text=True, **kwargs)


# Each checker answers {(program, line): [messages]} for errors and {(program, line): type} for revealed types.

def mypy(folder: Path) -> tuple[dict, dict]:
    done = run([VENV / "mypy", "--strict", "--no-incremental", "--cache-dir=/dev/null", "--no-error-summary",
                "--hide-error-context", "--no-pretty", "."], folder)
    errors, types = {}, {}
    for line in done.stdout.splitlines():
        found = re.match(r"^(\w+)\.py:(\d+): (error|note): (.*)$", line)
        if not found:
            assert not line.strip(), f"mypy said: {line}"
            continue
        key = (found[1], int(found[2]))
        if found[3] == "error":
            errors.setdefault(key, []).append(found[4])
        elif revealed := re.match(r'^Revealed type is "(.*)"$', found[4]):
            types[key] = revealed[1]
    assert done.returncode in (0, 1), done.stderr
    return errors, types


def pyright(folder: Path) -> tuple[dict, dict]:
    (folder / "pyrightconfig.json").write_text(json.dumps({"typeCheckingMode": "strict", "include": ["."]}))
    done = run([PYRIGHT, "--outputjson", "--pythonpath", VENV / "python", "-p", "pyrightconfig.json"], folder)
    errors, types = {}, {}
    report = json.loads(done.stdout)
    assert report["summary"]["filesAnalyzed"] >= 60, report["summary"]
    for each in report["generalDiagnostics"]:
        key = (Path(each["file"]).stem, each["range"]["start"]["line"] + 1)
        message = each["message"].replace("\n", " ").replace("\u00a0", " ")
        if each["severity"] == "error":
            errors.setdefault(key, []).append(f"{message} [{each.get('rule', '')}]")
        elif revealed := re.match(r'^Type of ".*" is "(.*)"$', message):
            types[key] = revealed[1]
    return errors, types


def ts_project(root: Path, folder: str) -> None:
    (root / f"tsconfig.{folder}.json").write_text(json.dumps({
        "compilerOptions": {"strict": True, "noEmit": True, "module": "nodenext", "target": "es2023",
                            "types": ["node"]},
        "include": [f"{folder}/*.ts", "shop.ts", "reveal.ts"]}))


def tsc(root: Path, folder: str) -> dict:
    ts_project(root, folder)
    done = run([TSC, "-p", f"tsconfig.{folder}.json", "--pretty", "false", "--noErrorTruncation"], root)
    errors: dict = {}
    key = None
    for line in done.stdout.splitlines():
        found = re.match(r"^(.*?)\((\d+),\d+\): error (TS\d+): (.*)$", line)
        if found:
            key = (Path(found[1]).stem, int(found[2]))
            errors.setdefault(key, []).append(f"{found[4]} [{found[3]}]")
        elif key and line.startswith(" "):
            errors[key][-1] += " " + line.strip()
        else:
            assert not line.strip(), f"tsc said: {line}"
    assert done.returncode in (0, 1, 2), done.stdout + done.stderr
    return errors


# Types as sets of members, written the same way for what a checker says and what the value is.

def members(text: str) -> set[str]:
    parts, depth, start = [], 0, 0
    for at, sign in enumerate(text):
        depth += sign in "([{<"
        depth -= sign in ")]}>"
        if sign == "|" and depth == 0:
            parts.append(text[start:at])
            start = at + 1
    return {part.strip() for part in [*parts, text[start:]]}


def python_type(text: str) -> set[str]:
    text = re.sub(r"(?:\b\w+\.)+(\w+)", r"\1", text)
    return members(text)


def ts_type(text: str) -> set[str]:
    text = text.replace("<ArrayBufferLike>", "").replace("<ArrayBuffer>", "").replace("readonly ", "")
    return members(text)


RECORDER = '''
import json, runpy, sys, typing
from datetime import date, datetime
from decimal import Decimal
found = {}

def name(value):
    if value is None:
        return "None"
    if isinstance(value, list):
        inner = sorted({name(each) for each in value})
        return "list[" + " | ".join(inner) + "]" if inner else "list[]"
    if isinstance(value, dict):
        return "dict[" + " | ".join(sorted({name(k) for k in value})) + ", " + " | ".join(sorted({name(v) for v in value.values()})) + "]"
    return type(value).__name__

def reveal(value):
    found.setdefault(sys._getframe(1).f_lineno, set()).add(name(value))
    return value

typing.reveal_type = reveal
sys.stdout = sys.stderr
runpy.run_path(sys.argv[1], run_name="__main__")
sys.__stdout__.write(json.dumps({line: sorted(types) for line, types in found.items()}))
'''


def python_values(meta: dict) -> tuple[dict, dict]:
    folder = OUT / "python" / "right"
    (OUT / "recorder.py").write_text(RECORDER)

    def one(program: str):
        done = run([VENV / "python", OUT / "recorder.py", f"{program}.py"], folder,
                   env={**os.environ, "PYTHONPATH": str(folder)}, timeout=60)
        if done.returncode:
            return program, None, done.stderr.strip().splitlines()[-1]
        return program, json.loads(done.stdout), None

    values, failed = {}, {}
    with ThreadPoolExecutor(8) as pool:
        for program, found, error in pool.map(one, meta["right"]):
            if error:
                failed[program] = error
            else:
                for line, types in found.items():
                    values[program, int(line)] = set(types)
    return values, failed


REVEAL_RUN = '''import { appendFileSync } from "node:fs"
function name(value: unknown): string {
  if (value === null) return "null"
  if (value instanceof Uint8Array) return "Uint8Array"
  if (Array.isArray(value)) {
    const inner = [...new Set(value.map(name))].sort()
    return inner.length === 0 ? "[]" : inner.length === 1 ? inner[0] + "[]" : "(" + inner.join(" | ") + ")[]"
  }
  return typeof value
}
export function reveal(label: string, value: unknown): void {
  appendFileSync(process.env["REVEAL_OUT"]!, JSON.stringify([label, name(value)]) + "\\n")
}
'''
REVEAL = re.compile(r"^(\s*)reveal\((.*)\)$")


def ts_probes(meta: dict) -> tuple[dict, dict, dict, list]:
    """What tsc finds for each reveal(), and what the value is when the program runs."""
    root = OUT / "ts"
    sites: dict = {}
    for folder in ("probe", "run"):
        (root / folder).mkdir(exist_ok=True)
    for program in meta["right"]:
        lines = (root / "right" / f"{program}.ts").read_text().splitlines()
        probe, live = [], []
        for number, line in enumerate(lines, 1):
            found = REVEAL.match(line)
            if found:
                sites[program, number] = found[2]
                probe.append(f"{found[1]}{{ const probe: never = {found[2]} }}")
                live.append(f'{found[1]}reveal("{number}", {found[2]})')
            else:
                probe.append(line)
                live.append(line)
        (root / "probe" / f"{program}.ts").write_text("\n".join(probe) + "\n")
        (root / "run" / f"{program}.ts").write_text("\n".join(live).replace('"../reveal.js"', '"../revealrun.js"') + "\n")

    static, other = {}, []
    for key, messages in tsc(root, "probe").items():
        for message in messages:
            found = re.match(r"^Type '(.*)' is not assignable to type 'never'\. \[TS2322\]", message)
            if found and key in sites:
                static[key] = found[1]
            elif key in sites:
                # A union is reported with the reason on the next lines.
                head = re.match(r"^Type '(.*?)' is not assignable to type 'never'\.", message)
                if head:
                    static[key] = head[1]
                else:
                    other.append(f"{key}: {message}")
            else:
                other.append(f"{key}: {message}")

    (root / "revealrun.ts").write_text(REVEAL_RUN)
    shutil.rmtree(root / "js", ignore_errors=True)
    (root / "tsconfig.run.json").write_text(json.dumps({
        "compilerOptions": {"strict": False, "noCheck": True, "module": "nodenext", "target": "es2023",
                            "types": ["node"], "rootDir": ".", "outDir": "js"},
        "include": ["run/*.ts", "shop.ts", "revealrun.ts"]}))
    built = run([TSC, "-p", "tsconfig.run.json", "--pretty", "false"], root)
    assert (root / "js" / "run").is_dir(), built.stdout + built.stderr

    def one(program: str):
        record = root / "js" / f"{program}.jsonl"
        record.write_text("")
        done = run(["node", root / "js" / "run" / f"{program}.js"], root,
                   env={**os.environ, "REVEAL_OUT": str(record)}, timeout=60)
        error = None
        if done.returncode:
            error = next((line for line in done.stderr.splitlines() if re.search(r"Error\b", line)), done.stderr[-300:])
        return program, [json.loads(line) for line in record.read_text().splitlines()], error

    values, failed = {}, {}
    with ThreadPoolExecutor(8) as pool:
        for program, found, error in pool.map(one, meta["right"]):
            if error:
                failed[program] = error
            for line, kind in found:
                values.setdefault((program, int(line)), set()).add(kind)
    return static, values, failed, other


def right_errors(errors: dict) -> list:
    return [f"{program}.{line}: {message}" for (program, line), found in sorted(errors.items()) for message in found]


def wrong_report(meta: dict, wrong: dict, fixed: dict) -> dict:
    missed, twins = [], []
    for program, entry in meta["wrong"].items():
        on_line = [message for line in entry["lines"] for message in wrong.get((program, line), [])]
        already = [message for line in entry["lines"] for message in fixed.get((program, line), [])]
        if not [each for each in on_line if each not in already]:
            elsewhere = [f"line {line}: {message}" for (name, line), found in wrong.items() if name == program
                         for message in found]
            missed.append({"program": program, "title": entry["title"], "source": entry["source"],
                           "said": elsewhere or ["nothing"]})
    for (program, line), found in sorted(fixed.items()):
        twins += [f"{program}.{line}: {message}" for message in found]
    return {"reported": len(meta["wrong"]) - len(missed), "of": len(meta["wrong"]), "missed": missed,
            "errors_in_corrected_twins": twins}


def at_run_time(language: str, report: dict) -> None:
    """Run each missed program: it shows that the mistake is one, and who finds it instead."""
    root = OUT / ("python/wrong" if language == "python" else "ts")
    if language == "typescript":
        (root / "tsconfig.wrongrun.json").write_text(json.dumps({
            "compilerOptions": {"noCheck": True, "module": "nodenext", "target": "es2023", "types": ["node"],
                                "rootDir": ".", "outDir": "jsw"},
            "include": ["wrong/*.ts", "shop.ts", "reveal.ts"]}))
        run([TSC, "-p", "tsconfig.wrongrun.json"], root)
    for name, found in report.items():
        if name not in ("mypy", "pyright", "tsc"):
            continue
        for each in found["wrong"]["missed"]:
            program = each["program"]
            command = [VENV / "python", f"{program}.py"] if language == "python" else ["node", f"jsw/wrong/{program}.js"]
            done = run(command, root, timeout=60)
            errors = [line for line in done.stderr.splitlines() if re.match(r"^[\w.]*(Error|Exception)\b", line)]
            each["at_run_time"] = errors[0] if done.returncode and errors else f"exit {done.returncode}, not refused"


def compare(meta: dict, static: dict, values: dict, normal) -> dict:
    different, programs = [], set()
    for key in sorted(set(static) | set(values)):
        found = normal(static[key]) if key in static else set()
        real = values.get(key, set())
        if any(each.startswith("list[") and each != "list[]" or each.endswith("[]") and each != "[]" for each in real):
            real = real - {"list[]", "[]"}
        if found != real:
            programs.add(key[0])
            different.append({"program": key[0], "line": key[1], "checker": static.get(key, "nothing"),
                              "value": " | ".join(sorted(real)) or "never run"})
    return {"results": len(set(static) | set(values)), "equal": len(set(static) | set(values)) - len(different),
            "programs_with_a_difference": sorted(programs), "different": different}


def python_part() -> dict:
    meta = split("python")
    for folder in ("right", "wrong", "fixed"):
        shutil.copy(HERE / "shop.py", OUT / "python" / folder / "shop.py")
    report: dict = {}
    checked = {}
    with ThreadPoolExecutor(6) as pool:
        for tool in (mypy, pyright):
            for folder in ("right", "wrong", "fixed"):
                checked[tool.__name__, folder] = pool.submit(tool, OUT / "python" / folder)
    values, failed = python_values(meta)
    for name in ("mypy", "pyright"):
        right, types = checked[name, "right"].result()
        report[name] = {
            "right_errors": right_errors(right),
            "right_programs_with_errors": sorted({program for program, _ in right}),
            "wrong": wrong_report(meta, checked[name, "wrong"].result()[0], checked[name, "fixed"].result()[0]),
            "types": compare(meta, types, values, python_type),
        }
    report["programs_that_failed_to_run"] = failed
    at_run_time("python", report)
    return report


def ts_part() -> dict:
    meta = split("typescript")
    root = OUT / "typescript"
    root.rename(OUT / "ts")
    root = OUT / "ts"
    shutil.copy(HERE / "shop.ts", root / "shop.ts")
    (root / "reveal.ts").write_text("export function reveal(value: unknown): void {\n  void value\n}\n")
    (root / "package.json").write_text('{ "type": "module" }\n')
    (root / "node_modules").symlink_to(WORK / "ts" / "node_modules")
    right, wrong, fixed = tsc(root, "right"), tsc(root, "wrong"), tsc(root, "fixed")
    static, values, failed, other = ts_probes(meta)
    report = {"tsc": {
        "right_errors": right_errors(right),
        "right_programs_with_errors": sorted({program for program, _ in right}),
        "wrong": wrong_report(meta, wrong, fixed),
        "types": compare(meta, static, values, ts_type),
    }, "programs_that_failed_to_run": failed, "unexpected_in_probes": other}
    at_run_time("typescript", report)
    return report


def main() -> None:
    shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir(parents=True)
    server = answers.start()
    report = {"python": python_part(), "typescript": ts_part(), "server_problems": answers.problems}
    server.shutdown()
    (WORK / "results.json").write_text(json.dumps(report, indent=1, ensure_ascii=False) + "\n")
    for language, names in (("python", ["mypy", "pyright"]), ("typescript", ["tsc"])):
        for name in names:
            found = report[language][name]
            print(f"== {name}")
            print(f"(1) right programs with errors: {len(found['right_programs_with_errors'])} of 60")
            for line in found["right_errors"]:
                print("   ", line[:400])
            print(f"(2) wrong reported on the line: {found['wrong']['reported']} of 60")
            for each in found["wrong"]["missed"]:
                print("    MISSED", each["program"], each["title"], "|", each["source"], "|", each["said"][:3], "|",
                      each["at_run_time"][:200])
            print(f"    errors in corrected twins: {len(found['wrong']['errors_in_corrected_twins'])}")
            for line in found["wrong"]["errors_in_corrected_twins"]:
                print("   ", line[:400])
            types = found["types"]
            print(f"(3) results equal: {types['equal']} of {types['results']}; programs with a difference: "
                  f"{len(types['programs_with_a_difference'])} {types['programs_with_a_difference']}")
            for each in types["different"]:
                print(f"    {each['program']}.{each['line']}: checker {each['checker'][:90]!r}, value {each['value']!r}")
        print("failed to run:", report[language]["programs_that_failed_to_run"])
    print("unexpected in probes:", report["typescript"]["unexpected_in_probes"])
    print("server problems:", report["server_problems"])


if __name__ == "__main__":
    main()
