#!/usr/bin/env python3
"""Runs every snippet of docs/guides, in the order of its page, and compares what it prints with what the page shows.

Each page has a new bucket, a new database and an empty folder, once with its Python and once with its TypeScript.
The commands run in a shell as they are written, those of "Your first query" before the ones of any other page.
Only three things stand in for others: `cargo install` puts the binary given here in place, `pip install nabedra` takes
the package of this checkout, and `git clone` copies the last commit of this checkout.

In a page, `...` in the output shown stands for any text. In what a command prints, IDs, moments, addresses and the size of
the machine may differ. These comments are for this script:

    <!-- on: NAME -->                       the next commands run on this machine, a container
    <!-- on: NAME, the lines of invite -->  run what the last command printed, on this machine

"Coming from PySpark" also has blocks marked `python pyspark`. Each name that one of them gives to a DataFrame is a query
with the same name in Python and in TypeScript, and the three must have the same rows.

Needs Docker, npm, curl, a Node.js 22.18 that runs TypeScript (the one of Debian and Ubuntu doesn't), and the ports 8000 and
9000 of this computer.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import queue
import re
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import threading
import time

ROOT = Path(__file__).resolve().parents[2]
GUIDES = ROOT / "docs" / "guides"
FIRST = "first-query.md"
STORE = "nabedra-practice"
MACHINES = "ndb-guides-"
IMAGE = "python:3.13-slim-trixie"
RUSTFS = "rustfs/rustfs:1.0.7"
LANGUAGES = ("python", "typescript")
SERVE = "nabedra database serve"
WAIT = 300


class Failed(Exception):
    pass


@dataclass
class Block:
    page: str
    line: int
    kind: str  # sh, python, typescript, pyspark, text, or invite
    code: str
    on: str | None = None
    shown: Block | None = None
    where: str = field(init=False)

    def __post_init__(self) -> None:
        self.where = f"{self.page}:{self.line}"


def blocks_of(page: str) -> list[Block]:
    """The blocks of a page. A text block is what the blocks right before it print."""
    lines = (GUIDES / page).read_text(encoding="utf-8").split("\n")
    found: list[Block] = []
    together: list[Block] = []  # The programs that the next output belongs to.
    on, at = None, 0
    while at < len(lines):
        line = lines[at]
        if comment := re.fullmatch(r"<!-- on: (\w+)(, the lines of invite)? -->", line):
            on = comment[1]
            if comment[2]:
                found.append(Block(page, at + 1, "invite", "", on))
        elif fence := re.fullmatch(r"```(.*)", line):
            kind = {"python pyspark": "pyspark"}.get(fence[1], fence[1])
            if kind not in ("sh", "text", "pyspark", *LANGUAGES):
                raise Failed(f"{page}:{at + 1}: a block of an unknown kind, {fence[1]!r}")
            end = lines.index("```", at + 1)
            block = Block(page, at + 2, kind, "\n".join(lines[at + 1:end]) + "\n", on if kind == "sh" else None)
            found.append(block)
            if kind == "text":
                if not together:
                    raise Failed(f"{block.where}: an output without a program")
                for program in together:
                    program.shown = block
                together = []
            else:
                together.append(block)
            at = end
        elif line:
            together = []
        at += 1
    return found


# What a command prints and is never the same twice: addresses, moments, IDs, the size of a machine, and the space after them.
VARY = (r"\b\d+(\.\d+){3}\b", r"\b\d{4}-\d\d-\d\dT[\d:]+Z", r"\b[0-9a-f]{8}\b", r"\d+ +\d+ GiB", r" {2,}")


def compare(block: Block, printed: str) -> None:
    printed = "\n".join(line.rstrip() for line in printed.strip("\n").split("\n"))
    shown = block.shown.code.strip("\n") if block.shown else ""
    if block.shown is None and block.kind == "sh":
        return  # What commands say of their progress isn't in the page.
    if block.kind == "sh":
        for what in VARY:
            shown, printed = re.sub(what, "*", shown), re.sub(what, "*", printed)
    pattern = ".*".join(re.escape(part) for part in shown.split("..."))
    if not re.fullmatch(pattern, printed):
        raise Failed(f"{block.where}: the page shows\n{textwrap.indent(shown, '    ')}\nand it printed\n{textwrap.indent(printed, '    ')}")


class Terminal:
    """A shell that stays open. A command that fails closes it."""

    def __init__(self, start: list[str], folder: Path | None, env: dict[str, str] | None):
        self.process = subprocess.Popen(start, cwd=folder, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT, text=True, start_new_session=True)
        self.lines: queue.Queue[str | None] = queue.Queue()
        threading.Thread(target=self.read, daemon=True).start()
        self.write("exec 2>&1\nset -e\n")

    def read(self) -> None:
        assert self.process.stdout
        for line in self.process.stdout:
            self.lines.put(line)
        self.lines.put(None)

    def write(self, text: str) -> None:
        assert self.process.stdin
        try:
            self.process.stdin.write(text)
            self.process.stdin.flush()
        except BrokenPipeError:
            pass  # A command failed. What it said comes when the lines are read.

    def run(self, block: Block, code: str) -> str:
        """What the commands print."""
        mark = "-- the end of the block --"
        self.write(f"{code}\nprintf '\\n%s\\n' '{mark}'\n")
        said = []
        end = time.monotonic() + WAIT
        while True:
            try:
                line = self.lines.get(timeout=max(end - time.monotonic(), 0.01))
            except queue.Empty:
                raise Failed(f"{block.where}: no end after {WAIT} s\n{''.join(said)}") from None
            if line is None:
                raise Failed(f"{block.where}: a command failed\n{textwrap.indent(''.join(said), '    ')}")
            if line.strip() == mark:
                return "".join(said)
            said.append(line)

    def close(self) -> None:
        if self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGTERM)
            try:
                self.process.wait(30)
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait()


# In a container every server is ours.
INTERRUPT = """
import os, pathlib, signal
for command in pathlib.Path("/proc").glob("[0-9]*/cmdline"):
    if int(command.parent.name) != os.getpid() and b"nabedra" in command.read_bytes():
        os.kill(int(command.parent.name), signal.SIGINT)
"""


def interrupt_children(terminal: Terminal) -> None:
    """What Ctrl-C does to the programs of a terminal of this computer."""
    parents = {}
    for status in Path("/proc").glob("[0-9]*/stat"):
        try:
            parents[int(status.parent.name)] = int(status.read_text().rpartition(")")[2].split()[1])
        except OSError:
            continue  # It ended meanwhile.
    found = [terminal.process.pid]
    for parent in found:
        found.extend(child for child, its in parents.items() if its == parent)
    for child in found[1:]:
        try:
            os.kill(child, signal.SIGINT)
        except ProcessLookupError:
            pass


class Machine:
    """A computer with terminals. The server runs in the first one, and after that commands go to a second one."""

    def __init__(self, open_terminal, run, interrupt):
        self.open, self.command, self.interrupt = open_terminal, run, interrupt
        self.server = self.current = self.open()
        self.serves = False
        self.last = ""

    def run(self, block: Block, code: str) -> None:
        if not code.rstrip().endswith(SERVE):
            self.last = self.current.run(block, code)
            compare(block, self.last)
            return
        self.stop(block)
        self.server.write(code.rstrip() + "\n")
        self.serves = True
        self.ready(block)
        if self.current is self.server:
            self.current = self.open()

    def stop(self, block: Block) -> None:
        """Ctrl-C in the terminal of the server, which ends well when its work is done."""
        if self.serves and self.server.process.poll() is None:
            self.interrupt(self.server)
            self.server.run(block, "true")
            self.serves = False

    def ready(self, block: Block) -> None:
        end = time.monotonic() + 90
        ask = "python3 -c 'import urllib.request; urllib.request.urlopen(\"http://127.0.0.1:8000/health/ready\", timeout=2)'"
        while self.command(ask).returncode:
            if self.server.process.poll() is not None or time.monotonic() > end:
                said = []
                while not self.server.lines.empty():
                    said.append(self.server.lines.get() or "")
                raise Failed(f"{block.where}: the server didn't start\n{textwrap.indent(''.join(said), '    ')}")
            time.sleep(0.2)

    def close(self, block: Block) -> None:
        try:
            self.stop(block)
        except Failed as error:
            print(f"  The server didn't end well: {error}", flush=True)
        finally:
            self.current.close()
            self.server.close()


# Each runs the snippets of a page as one program, and waits for a line before each one.
PYTHON = '''
import json, sys, traceback
blocks = json.load(open("blocks.json"))
space = {"__name__": "__main__"}
sys.modules["__main__"].__dict__.update(space)
space = sys.modules["__main__"].__dict__
for number, (line, code) in enumerate(blocks):
    if not sys.stdin.readline():
        break
    try:
        exec(compile("\\n" * (line - 1) + code, "page.py", "exec"), space)
    except BaseException:
        traceback.print_exc(file=sys.stdout)
        print("-- it failed --", flush=True)
        sys.exit(1)
    print("-- the end of the block --", flush=True)
'''
NODE = '''
import { createInterface as __lines } from "node:readline"
const __input = __lines({ input: process.stdin })[Symbol.asyncIterator]()
async function __next(first = false) {
  if (!first) console.log("-- the end of the block --")
  if ((await __input.next()).done) process.exit(0)
}
'''


class Program:
    """The snippets of one language of a page, which share their names."""

    def __init__(self, language: str, blocks: list[Block], folder: Path, env: dict[str, str], after: str = ""):
        self.language, self.env, self.folder = language, env, folder
        if language == "python":
            (folder / "blocks.json").write_text(json.dumps([[block.line, block.code] for block in blocks] + ([[1, after]] if after else [])))
            (folder / "run_page.py").write_text(PYTHON)
            command = [str(folder / ".venv" / "bin" / "python"), "-u", "run_page.py"]
        else:
            text = NODE + "await __next(true)\n" + "await __next()\n".join([block.code for block in blocks] + [after] * bool(after))
            (folder / "page.mts").write_text(text + "\nawait __next()\n")
            command = ["node", "page.mts"]
        self.process = subprocess.Popen(command, cwd=folder, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT, text=True)

    def next(self, where: str) -> str:
        assert self.process.stdin and self.process.stdout
        timer = threading.Timer(WAIT, self.process.kill)
        timer.start()
        try:
            self.process.stdin.write("\n")
            self.process.stdin.flush()
            said = []
            for line in self.process.stdout:
                if line.strip() == "-- the end of the block --":
                    return "".join(said)
                said.append(line)
        except BrokenPipeError:
            said = [self.process.stdout.read()]
        finally:
            timer.cancel()
        raise Failed(f"{where}: the {self.language} failed\n{textwrap.indent(''.join(said), '    ')}")

    def close(self) -> None:
        assert self.process.stdin
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait()


class Guides:
    def __init__(self, options: argparse.Namespace, work: Path):
        self.options, self.work = options, work
        self.ran: set[str] = set()
        self.tools = work / "tools"
        self.wheels = work / "wheels"
        self.tools.mkdir()
        binary = options.binary.resolve()
        (self.tools / "cargo").write_text(
            f'#!/bin/sh\n[ "$*" = "install nabedra-database --locked" ] || {{ echo "cargo $* has no stand-in"; exit 1; }}\n'
            f'mkdir -p "$HOME/.cargo/bin" && cp {binary} "$HOME/.cargo/bin/nabedra-db"\n')
        (self.tools / "cargo").chmod(0o755)
        done = subprocess.run([sys.executable, "-m", "pip", "wheel", "--quiet", "--no-deps", "--wheel-dir", self.wheels, ROOT / "orm" / "python"],
                              capture_output=True, text=True)
        if done.returncode:
            raise Failed(f"The Python package can't be built\n{done.stdout}{done.stderr}")

    def env(self, home: Path) -> dict[str, str]:
        config = home / "gitconfig"
        config.write_text(f'[url "{ROOT.as_uri()}"]\n    insteadOf = https://github.com/nabedra/database\n')
        kept = {name: os.environ[name] for name in ("LANG", "DOCKER_HOST", "JAVA_HOME") if name in os.environ}
        return {**kept, "HOME": str(home), "PATH": f"{home}/.cargo/bin:{self.tools}:{os.environ['PATH']}",
                "GIT_CONFIG_GLOBAL": str(config), "PIP_NO_INDEX": "1", "PIP_FIND_LINKS": str(self.wheels),
                "npm_config_cache": str(self.work / "npm"), "npm_config_update_notifier": "false"}

    def page(self, page: str, language: str, blocks: list[Block]) -> None:
        """Run a page from the start, with its snippets of one language."""
        folder = Path(tempfile.mkdtemp(prefix=f"{Path(page).stem}-{language}-", dir=self.work))
        env = self.env(folder)
        opening = [["bash", "--noprofile", "--norc"], folder, env]
        machine = Machine(lambda: Terminal(*opening), lambda command: subprocess.run(["bash", "-c", command], env=env, capture_output=True, text=True), interrupt_children)
        program = None
        try:
            if page != FIRST:
                for block in blocks_of(FIRST):
                    if block.kind == "sh":
                        machine.run(block, block.code)
            mine = [block for block in blocks if block.kind == language]
            spark = [block for block in blocks if block.kind == "pyspark"]
            names = names_of(spark)
            for block in blocks:
                if block.kind == "sh":
                    print(f"  {block.where} {language}: commands", flush=True)
                    machine.run(block, block.code)
                    self.ran.add(block.where)
                elif block.kind == language:
                    if program is None:
                        token = json.loads((folder / "nabedra-database.auth.json").read_text())["data_token"]
                        self.types(language, mine, folder, env)
                        program = Program(language, mine, folder, {**env, "NABEDRA_TOKEN": token}, dump(language, names))
                    print(f"  {block.where} {language}", flush=True)
                    compare(block, program.next(block.where))
                    self.ran.add(block.where)
            if spark and program:
                ours = json.loads(program.next(f"{page} {language}, the rows of each query"))
                theirs = self.spark(spark, names, folder, env)
                self.same(page, language, names, theirs, ours)
                self.ran.update(block.where for block in spark)
        finally:
            if program:
                program.close()
            try:
                machine.close(blocks[0])
            finally:
                subprocess.run(["docker", "rm", "-f", STORE], capture_output=True)

    def types(self, language: str, blocks: list[Block], folder: Path, env: dict[str, str]) -> None:
        """The program of a page has no complaint of a type checker in strict mode."""
        if language == "typescript":
            text = "\n".join(block.code for block in blocks)
            (folder / "types.mts").write_text(text)
            tools = ROOT / "orm" / "typescript" / "node_modules"
            commands = [["node", str(tools / "typescript" / "bin" / "tsc"), "--noEmit", "--strict", "--target", "es2023", "--module", "nodenext",
                         "--lib", "es2024,esnext.disposable", "--types", "node", "--typeRoots", str(tools / "@types"), "--moduleDetection", "force",
                         "types.mts"]]
        elif self.options.types:
            (folder / "types.py").write_text("")
            (folder / "types.py").unlink()  # That name would hide a module of Python.
            (folder / "page.py").write_text("\n".join(block.code for block in blocks))
            python = str(folder / ".venv" / "bin" / "python")
            commands = [[str(self.options.types), "-m", "mypy", "--strict", "--python-executable", python, "page.py"],
                        [str(self.options.types), "-m", "pyright", "--pythonpath", python, "page.py"]]
            (folder / "pyrightconfig.json").write_text('{"typeCheckingMode": "strict", "reportUnnecessaryTypeIgnoreComment": false}')
        else:
            return
        for command in commands:
            done = subprocess.run(command, cwd=folder, env={**env, "PYRIGHT_PYTHON_IGNORE_WARNINGS": "1"}, capture_output=True, text=True)
            if done.returncode:
                raise Failed(f"{blocks[0].page}: the types of the {language} are wrong\n{done.stdout}{done.stderr}")

    def spark(self, blocks: list[Block], names: list[str], folder: Path, env: dict[str, str]) -> dict[str, list[list[object]]]:
        if not self.options.pyspark:
            raise Failed(f"{blocks[0].page} needs --pyspark, a Python that has PySpark")
        code = "\n".join(block.code for block in blocks)
        (folder / "spark.py").write_text(f"{code}\n{ROWS}\n__say({{name: [list(row) for row in globals()[name].collect()] for name in {names!r}}})\n")
        done = subprocess.run([self.options.pyspark, "spark.py"], cwd=folder, env=env, capture_output=True, text=True)
        if done.returncode:
            raise Failed(f"{blocks[0].page}: the PySpark failed\n{done.stdout[-4000:]}{done.stderr[-4000:]}")
        return json.loads(done.stdout.strip().split("\n")[-1])

    def same(self, page: str, language: str, names: list[str], theirs: dict, ours: dict) -> None:
        for name in names:
            left, right = ([sorted(map(json.dumps, rows)) for rows in (theirs[name], ours[name])])
            if left != right:
                raise Failed(f"{page}: {name} differs\n    PySpark: {left}\n    {language}: {right}")
            if not left:
                raise Failed(f"{page}: {name} has no rows, so it compares nothing")
            print(f"  {page} {language}: {name} has the {len(left)} rows of PySpark", flush=True)

    def machines(self, page: str, blocks: list[Block]) -> None:
        """Run a page whose commands are for several machines, each one a container."""
        net = MACHINES + "net"
        names = list(dict.fromkeys(block.on for block in blocks if block.on))
        opened: dict[str, Machine] = {}

        def docker(*command: str) -> str:
            done = subprocess.run(["docker", *command], capture_output=True, text=True)
            if done.returncode:
                raise Failed(f"docker {' '.join(command)}\n{done.stdout}{done.stderr}")
            return done.stdout

        def clean() -> None:
            for name in (*names, "bucket"):
                subprocess.run(["docker", "rm", "-f", MACHINES + name], capture_output=True)
            subprocess.run(["docker", "network", "rm", net], capture_output=True)

        clean()
        bucket = re.search(r"--storage s3://([\w-]+)", "".join(block.code for block in blocks))
        assert bucket
        store = f"http://{MACHINES}bucket:9000"
        settings = {"AWS_ACCESS_KEY_ID": "practice", "AWS_SECRET_ACCESS_KEY": "only-for-practice", "AWS_REGION": "us-east-1",
                    "AWS_ENDPOINT_URL_S3": store, "NABEDRA_S3_FORCE_PATH_STYLE": "true", "HOME": "/root",
                    "PIP_NO_INDEX": "1", "PIP_FIND_LINKS": "/wheels", "PIP_ROOT_USER_ACTION": "ignore", "PYTHONUNBUFFERED": "1",
                    "PATH": "/root/.cargo/bin:/tools:/usr/local/bin:/usr/bin:/bin"}
        try:
            docker("network", "create", net)
            docker("run", "-d", "--name", MACHINES + "bucket", "--network", net, "-p", "127.0.0.1::9000",
                   "-e", "RUSTFS_ACCESS_KEY=practice", "-e", "RUSTFS_SECRET_KEY=only-for-practice", RUSTFS)
            port = docker("port", MACHINES + "bucket", "9000").split("\n")[0].rpartition(":")[2]
            subprocess.run(["curl", "--retry", "9", "--retry-all-errors", "-fsS", "-X", "PUT", "--aws-sigv4", "aws:amz:us-east-1:s3",
                            "--user", "practice:only-for-practice", f"http://127.0.0.1:{port}/{bucket[1]}"], check=True, capture_output=True)
            binary = self.options.binary.resolve()
            for name in names:
                docker("run", "-d", "--init", "--name", MACHINES + name, "--hostname", name, "--network", net, "-w", "/root",
                       "-v", f"{self.tools}:/tools:ro", "-v", f"{self.wheels}:/wheels:ro", "-v", f"{binary}:{binary}:ro",
                       *(part for item in settings.items() for part in ("-e", "=".join(item))), IMAGE, "sleep", "infinity")
                inside = ["docker", "exec", "-i", MACHINES + name]
                opened[name] = Machine(lambda inside=inside: Terminal([*inside, "bash", "--noprofile", "--norc"], None, None),
                                       lambda command, inside=inside: subprocess.run([*inside, "bash", "-c", command], capture_output=True, text=True),
                                       lambda _, inside=inside: subprocess.run([*inside, "python3", "-c", INTERRUPT], capture_output=True))
            last = ""
            for block in blocks:
                if block.kind not in ("sh", "invite"):
                    if block.kind != "text":
                        raise Failed(f"{block.where}: a page of several machines has only commands")
                    continue
                assert block.on
                code = block.code
                if block.kind == "invite":
                    code = "\n".join(line for line in last.split("\n") if re.match(r"\s*(printf|nabedra)", line)) + "\n"
                    if code.count("\n") != 2:
                        raise Failed(f"{block.where}: invite didn't print two commands\n{last}")
                print(f"  {block.where} on the {block.on}", flush=True)
                if block.kind == "invite":
                    first, second = code.strip().split("\n")
                    opened[block.on].run(Block(block.page, block.line, "sh", first), first)
                    opened[block.on].run(block, second)
                else:
                    opened[block.on].run(block, code)
                    self.ran.add(block.where)
                if "database invite" in code:
                    last = opened[block.on].last
        finally:
            try:
                for machine in opened.values():
                    machine.close(blocks[0])
            finally:
                clean()


def names_of(spark: list[Block]) -> list[str]:
    """What each PySpark block gives a name to, apart from what only prepares the others."""
    names = re.findall(r"^(\w+) = ", "".join(block.code for block in spark), re.M)
    return [name for name in dict.fromkeys(names) if name != "spark" and not name.startswith("by_")]


# One form for the values of the three: numbers without the zeros at the end, and moments in UTC.
ROWS = '''
def __say(found):
    import json
    from datetime import date, datetime, timezone
    from decimal import Decimal
    def plain(value):
        if value is None or isinstance(value, (bool, str)): return value
        if isinstance(value, float): return format(Decimal(repr(round(value, 9))).normalize() + 0, "f")
        if isinstance(value, (int, Decimal)): return format(Decimal(value).normalize() + 0, "f")
        if isinstance(value, datetime): return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        if isinstance(value, date): return value.isoformat()
        return [plain(each) for each in value]
    print(json.dumps({name: [[plain(value) for value in row] for row in rows] for name, rows in found.items()}))
'''


def dump(language: str, names: list[str]) -> str:
    if not names:
        return ""
    if language == "python":
        return f"{ROWS}\n__say({{name: [list(vars(row).values()) for row in globals()[name].collect()] for name in {names!r}}})\n"
    return ("const __plain = (value: any): any => value === null || typeof value === 'boolean' ? value\n"
            "  : typeof value === 'number' ? String(+value.toFixed(9)) : typeof value === 'bigint' ? String(value)\n"
            "  : Array.isArray(value) ? value.map(__plain)\n"
            "  : /^-?\\d+\\.\\d+$/.test(value) ? value.replace(/\\.?0+$/, '')\n"
            "  : /^\\d{4}-\\d\\d-\\d\\dT/.test(value) ? new Date(value).toISOString().slice(0, 19) : value\n"
            "const __found: Record<string, unknown> = {}\n"
            + "".join(f"__found[{name!r}] = (await {name}.collect()).map((row: object) => Object.values(row).map(__plain))\n" for name in names)
            + "console.log(JSON.stringify(__found))\n")


def slug(heading: str) -> str:
    return re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-")


def check_links(pages: list[str]) -> int:
    """Each link to a file of the repository leads to a file and a heading that exist."""
    count = 0
    for page in pages:
        text = re.sub(r"^```.*?^```", "", (GUIDES / page).read_text(encoding="utf-8"), flags=re.S | re.M)
        for target in re.findall(r"\]\(([^)]+)\)", text):
            if "://" in target:
                continue
            path, _, anchor = target.partition("#")
            file = (GUIDES / page).parent / path if path else GUIDES / page
            if not file.exists():
                raise Failed(f"{page}: the link {target} leads nowhere")
            if anchor and anchor not in map(slug, re.findall(r"^#+ (.*)", file.read_text(encoding="utf-8"), re.M)):
                raise Failed(f"{page}: {path or page} has no heading for the link {target}")
            count += 1
    return count


def free(port: int) -> bool:
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def misspell(blocks: list[Block], language: str) -> tuple[str, list[Block]]:
    """The same page with one wrong name in its last program, and that name."""
    last = [block for block in blocks if block.kind == language][-1]
    found = re.search(r"\.(\w)(\w+)\(", last.code)
    if not found:
        raise Failed(f"{last.where} has no name to misspell")
    name = f"{found[1]}x{found[2]}"
    changed = Block(last.page, last.line, last.kind, last.code.replace(found[0], f".{name}(", 1), last.on, last.shown)
    return name, [changed if block is last else block for block in blocks]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", type=Path, required=True, help="nabedra-db, built with olap and s3")
    parser.add_argument("--pyspark", type=Path, help="a Python with PySpark, for the page about it")
    parser.add_argument("--types", type=Path, help="a Python with mypy and pyright, to check the types of the Python too")
    parser.add_argument("--page", action="append", help="only this page, such as files.md")
    parser.add_argument("--language", choices=LANGUAGES, help="only this language")
    parser.add_argument("--without-control", action="store_true", help="leave out the runs with a misspelled name, which must fail")
    options = parser.parse_args()
    everything = ["README.md", FIRST, *sorted(path.name for path in GUIDES.glob("*.md") if path.name not in ("README.md", FIRST))]
    pages = options.page or everything
    languages = [options.language] if options.language else list(LANGUAGES)
    for port in (8000, 9000):
        if not free(port):
            print(f"Port {port} is in use, and the guides need it.")
            return 1
    if subprocess.run(["node", "-p", "process.features.typescript"], capture_output=True, text=True).stdout.strip() not in ("strip", "transform"):
        print("This Node.js doesn't run TypeScript. Take version 22.18 or newer from https://nodejs.org.")
        return 1
    if subprocess.run(["docker", "container", "inspect", STORE], capture_output=True).returncode == 0:
        print(f"There is a container {STORE} already. Remove it first.")
        return 1
    failures = 0
    with tempfile.TemporaryDirectory(prefix="nabedra-guides-", ignore_cleanup_errors=True) as work:
        guides = Guides(options, Path(work))
        wanted: set[str] = set()
        print(f"{check_links(everything)} links are right", flush=True)
        for page in pages:
            blocks = blocks_of(page)
            fences = len(re.findall(r"^```", (GUIDES / page).read_text(encoding="utf-8"), re.M)) // 2
            if fences != sum(block.kind != "invite" for block in blocks):
                raise Failed(f"{page}: {fences} blocks, and {len(blocks)} were understood")
            wanted.update(block.where for block in blocks if block.kind != "text" and block.kind != "invite"
                          and (block.kind not in LANGUAGES or block.kind in languages))
            if not blocks:
                continue
            print(page, flush=True)
            began = time.monotonic()
            try:
                if any(block.on for block in blocks):
                    guides.machines(page, blocks)
                else:
                    for language in languages:
                        guides.page(page, language, blocks)
            except Failed as error:
                failures += 1
                print(f"FAILED {error}", flush=True)
            print(f"  {time.monotonic() - began:.0f} s", flush=True)
        if not options.without_control:
            for language in languages:
                name, blocks = misspell(blocks_of(FIRST), language)
                print(f"{FIRST} with the misspelled {name} in {language}", flush=True)
                try:
                    options.types, types = None, options.types
                    guides.types, checks = (lambda *_: None), guides.types  # type: ignore[method-assign]
                    guides.page(FIRST, language, blocks)
                except Failed as error:
                    said = [line.strip() for line in str(error).splitlines() if name in line and "Error" in line]
                    failures += not said
                    print(f"  fails, as it must: {said[0]}" if said else f"FAILED for another reason: {error}", flush=True)
                else:
                    failures += 1
                    print("FAILED: a misspelled name wasn't noticed", flush=True)
                finally:
                    options.types, guides.types = types, checks  # type: ignore[method-assign]
    missing = sorted(wanted - guides.ran)
    print(f"{len(wanted)} blocks to run, {len(wanted & guides.ran)} ran" + (f". Not run: {', '.join(missing)}" if missing else ""))
    return 1 if failures or missing else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failed as error:
        print(f"FAILED {error}")
        sys.exit(1)
