#!/usr/bin/env python3
"""OLAP-012, "It answers all 22 TPC-H questions".

One machine at scale 1: the 22 questions of queries.py and queries.ts against the reference answers of
the TPC-H kit, as DuckDB's tpch extension ships them, and against PySpark on the same Parquet files of
the same local S3 bucket. Then three machines of 4 GB each, in containers, at scale 10.

    check.py --binary nabedra-db --typescript <folder with run.mjs> --work DIR --out DIR --logs DIR

--small and --big are the two scales, so that a pilot can run small. --only picks the parts to run.
"""
import argparse
import hashlib
import json
import os
import platform
import secrets
import shutil
import socket
import statistics
import subprocess
import sys
import time
import traceback
import urllib.request
from decimal import Decimal
from pathlib import Path

import boto3
import duckdb
from nabedra import Database

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[5]
sys.path.insert(0, str(HERE))
import queries  # noqa: E402
from client import ask, plain, save_table, source  # noqa: E402
from queries import L  # noqa: E402

STORE_IMAGE = "rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774"
BASE_IMAGE = "python:3.13-slim-trixie"
NODE_IMAGE = "node:22-slim"
RUN = secrets.token_hex(3)
P = f"t12-{RUN}-"
KEY, SECRET = "t12" + secrets.token_hex(8), secrets.token_hex(24)
TOKEN = secrets.token_hex(32)
FILES, DATABASE = "t12files", "t12database"
SMALL, BIG = f"s3://{FILES}/small", f"s3://{FILES}/big"
TABLES = ["part", "supplier", "partsupp", "customer", "orders", "lineitem", "nation", "region"]
NUMBERS = range(1, 23)
# The reference columns that hold a sum, an average or a ratio: the specification (2.1.3.5) allows each a
# little. Everything else, counts included, must be exact.
SUMS = {"sum_qty", "sum_base_price", "sum_disc_price", "sum_charge", "revenue", "value", "sum_profit",
        "totacctbal", "total_revenue", "sum(l_quantity)", "sum"}
AVERAGES = {"avg_qty", "avg_price", "avg_disc", "avg_yearly"}
RATIOS = {"mkt_share", "promo_revenue"}
# Where the column of the reference has another name than mine.
MINE = {"sum(l_quantity)": "total_quantity", "sum": "total_quantity"}
SENTENCES = {
    "1": "All 22 answers equal the reference answers (scale 1)",
    "2": "All 22 give the same rows in Python and TypeScript",
    "3": "No query needs an intermediate result kept by the app",
    "4": "All 22 at scale 1 on one machine take together at most 1.2 times PySpark's time, median of 3 runs",
    "5": "No query fails at scale 10 on 3 workers with 4 GB each",
    "control": "Leaving out one filter in one query is detected by (1)",
}


def say(*parts):
    print(time.strftime("%H:%M:%S"), *parts, flush=True)


def sh(*command, input=None, check=True, timeout=600):
    done = subprocess.run(command, input=input, capture_output=True, text=True, errors="replace", timeout=timeout)
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(command[:5])}: {done.returncode}: {done.stderr[-2000:]}{done.stdout[-500:]}")
    return done


def wait_ready(url, seconds, alive=lambda: True, log=lambda: ""):
    end = time.time() + seconds
    while time.time() < end:
        try:
            with urllib.request.urlopen(url, timeout=2):
                return
        except OSError:
            if not alive():
                break
            time.sleep(0.2)
    raise RuntimeError(f"not ready: {url}\n{log()[-3000:]}")


class Result:
    def __init__(self, out):
        self.out = out
        self.data = {"sentences": SENTENCES, "verdicts": {}, "run": {}, "findings": []}

    def save(self):
        (self.out / "results.json").write_text(json.dumps(self.data, indent=1, default=str))

    def note(self, key, value):
        self.data["run"][key] = value
        self.save()

    def verdict(self, sentence, held, why):
        self.data["verdicts"][sentence] = {"held": held, "why": why}
        say(f"VERDICT [{sentence}]", {True: "held", False: "FAILED", None: "not run"}[held], "-", why)
        self.save()

    def finding(self, text):
        self.data["findings"].append(text)
        say("FINDING", text)
        self.save()


# --- the bucket ----------------------------------------------------------------------------------

class Store:
    """rustfs in a container, on its own network. The host and the machines reach it by its address."""

    def __init__(self, folder):
        folder.mkdir(parents=True, exist_ok=True)
        self.network = P + "bucket"
        sh("docker", "network", "create", self.network)
        sh("docker", "run", "-d", "--name", P + "store", "--network", self.network, "--user", "0",
           "-v", f"{folder}:/data", "-e", "RUSTFS_ADDRESS=0.0.0.0:9000", "-e", "RUSTFS_CONSOLE_ENABLE=false",
           "-e", "RUSTFS_REGION=us-east-1", "-e", f"RUSTFS_ACCESS_KEY={KEY}", "-e", f"RUSTFS_SECRET_KEY={SECRET}",
           STORE_IMAGE)
        address = sh("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                     P + "store").stdout.strip()
        self.url = f"http://{address}:9000"
        self.s3 = boto3.client("s3", endpoint_url=self.url, aws_access_key_id=KEY, aws_secret_access_key=SECRET,
                               region_name="us-east-1")
        end = time.time() + 60
        while True:
            try:
                self.s3.create_bucket(Bucket=FILES)
                self.s3.create_bucket(Bucket=DATABASE)
                return
            except Exception:
                if time.time() > end:
                    raise
                time.sleep(0.3)

    def upload(self, folder, prefix):
        for path in sorted(folder.rglob("*.parquet")):
            self.s3.upload_file(str(path), FILES, f"{prefix}/{path.relative_to(folder).as_posix()}")


# --- data and reference answers ------------------------------------------------------------------

def generate(folder, scale, parts):
    """The tables as Parquet, one folder each, with DuckDB's copy of dbgen. Returns rows by table."""
    rows = dict.fromkeys(TABLES, 0)
    for step in range(parts):
        duck = duckdb.connect()
        duck.execute("INSTALL tpch; LOAD tpch")
        more = f", children={parts}, step={step}" if parts > 1 else ""
        duck.execute(f"CALL dbgen(sf={scale}{more})")
        for table in TABLES:
            made = duck.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            if not made:
                continue
            (folder / table).mkdir(parents=True, exist_ok=True)
            duck.execute(f"COPY {table} TO '{folder / table / f'part-{step}.parquet'}' (FORMAT parquet)")
            rows[table] += made
        duck.close()
    return rows


def kit_answers(scale):
    """The answers that DuckDB ships for scale 0.01, 0.1 and 1: the columns and rows of each question."""
    duck = duckdb.connect()
    duck.execute("INSTALL tpch; LOAD tpch")
    found = {}
    for number, text in duck.execute("SELECT query_nr, answer FROM tpch_answers() WHERE scale_factor = ?",
                                     [scale]).fetchall():
        lines = [line.split("|") for line in text.split("\n") if line != ""]
        found[number] = (lines[0], lines[1:])
    assert sorted(found) == list(NUMBERS), sorted(found)
    return found


def reference_sql(scale):
    duck = duckdb.connect()
    duck.execute("INSTALL tpch; LOAD tpch")
    sql = dict(duck.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())
    # Question 11 asks for a fraction of 0.0001 / SF. The shipped text is that of scale 1.
    fraction = f"{Decimal('0.0001') / Decimal(str(scale)):.10f}"
    assert sql[11].count("0.0001000000") == 1
    sql[11] = sql[11].replace("0.0001000000", fraction)
    return sql


def duck_answers(folder, scale, temp):
    """DuckDB's own answers over the same files, for a scale without shipped answers."""
    duck = duckdb.connect()
    duck.execute("INSTALL tpch; LOAD tpch")
    duck.execute(f"SET memory_limit = '10GB'; SET temp_directory = '{temp}'")
    for table in TABLES:
        duck.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{folder / table}/*.parquet')")
    found = {}
    for number, sql in reference_sql(scale).items():
        cursor = duck.execute(sql)
        names = [column[0] for column in cursor.description]
        found[number] = (names, [["" if v is None else str(v) for v in row] for row in cursor.fetchall()])
    duck.close()
    return found


# --- comparing -----------------------------------------------------------------------------------

def kind_of(name):
    return "sum" if name in SUMS else "average" if name in AVERAGES else "ratio" if name in RATIOS else "exact"


def number(text):
    try:
        return Decimal(text)
    except ArithmeticError:
        return None


def value_holds(name, ours, theirs):
    """Does the value pass the specification, and by how much does it differ, relative to the reference?"""
    a, b = number(ours), number(theirs)
    if a is None or b is None:
        return ours == theirs or ours.rstrip() == theirs.rstrip(), 0.0
    off = float(abs(a - b) / abs(b)) if b else float(abs(a - b))
    kind = kind_of(name)
    if kind == "exact":
        return a == b, off
    if kind == "sum":
        return abs(a - b) <= 100, off
    rounded, wanted = round(a, 2), round(b, 2)
    return abs(rounded - wanted) <= abs(wanted) * Decimal("0.01"), off


def against_reference(rows, answer):
    """rows: dicts of name to text. Returns what is wrong, and the largest relative difference."""
    names, wanted = answer
    if len(rows) != len(wanted):
        return f"{len(rows)} rows, the reference has {len(wanted)}", None
    mine = [MINE.get(name, name) for name in names]
    if rows and set(rows[0]) != set(mine):
        return f"columns {sorted(rows[0])}, the reference has {sorted(mine)}", None
    largest = {}
    for at, (row, expected) in enumerate(zip(rows, wanted)):
        for name, own, theirs in zip(names, mine, expected):
            held, off = value_holds(name, row[own], theirs)
            if not held:
                return f"row {at + 1}, {name}: {row[own]!r}, the reference has {theirs!r}", None
            if off:
                largest[name] = max(off, largest.get(name, 0.0))
    return None, largest


def between_orms(python, typescript):
    if len(python) != len(typescript):
        return f"{len(python)} rows in Python, {len(typescript)} in TypeScript"
    for at, (a, b) in enumerate(zip(python, typescript)):
        if set(a) != set(b):
            return f"columns {sorted(a)} in Python, {sorted(b)} in TypeScript"
        for name in a:
            x, y = number(a[name]), number(b[name])
            if a[name] != b[name] and (x is None or y is None or x != y):
                return f"row {at + 1}, {name}: {a[name]!r} in Python, {b[name]!r} in TypeScript"
    return None


# --- asking --------------------------------------------------------------------------------------

def ask_typescript(options, url, token, scale_name, sf, kind, name):
    out = options.work / f"ts-{name}.json"
    done = subprocess.run(["node", str(options.typescript / "run.mjs"), url, f"s3://{FILES}/{scale_name}", str(sf),
                           kind, str(out)], env={**os.environ, "NABEDRA_TOKEN": token}, capture_output=True,
                          text=True, timeout=5400)
    say(done.stdout[-3000:], done.stderr[-3000:])
    return {int(key): value for key, value in json.loads(out.read_text()).items()}


def save_tables(db, result):
    times = {}
    for model in queries.MODELS:
        times[model.__table__] = save_table(db, f"s3://{FILES}/small", model)
        say("saved", model.__table__, times[model.__table__])
        result.note("save_small", times)
    return times


class Server:
    """One nabedra-db on this machine with its defaults: 4 compute threads and 8 GiB."""

    def __init__(self, options, store):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        temp = options.work / "temp"
        temp.mkdir(exist_ok=True)
        self.log = options.logs / "server.log"
        env = {"PATH": os.environ["PATH"], "HOME": str(options.work), "AWS_ACCESS_KEY_ID": KEY,
               "AWS_SECRET_ACCESS_KEY": SECRET, "AWS_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true",
               "AWS_ENDPOINT_URL_S3": store.url, "NABEDRA_S3_FORCE_PATH_STYLE": "true",
               "NABEDRA_S3_BUCKET": DATABASE, "NABEDRA_FILES": f"s3://{FILES}", "NABEDRA_TEMP_DIR": str(temp),
               "NABEDRA_TOKEN": TOKEN}
        with open(self.log, "a") as log:
            self.process = subprocess.Popen([str(options.binary), "serve", "--cold-start", "--port", str(port)],
                                            env=env, stdout=log, stderr=log, cwd=options.work)
        self.url = f"http://127.0.0.1:{port}"
        wait_ready(self.url + "/health/ready", 120, lambda: self.process.poll() is None, self.log.read_text)
        self.db = Database(self.url, TOKEN, mode="olap", timeout=900)

    def peak(self):
        return peak_memory(self.process.pid)

    def close(self):
        self.process.kill()
        self.process.wait()


def peak_memory(pid):
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return f"{int(line.split()[1]) / 1048576:.2f} GiB"
    except OSError:
        return None


# --- PySpark -------------------------------------------------------------------------------------

class Spark:
    """PySpark with as many processors and as much memory as the server has."""

    def __init__(self, options, store, folder, processors):
        from pyspark.sql import SparkSession

        build = (SparkSession.builder.master(f"local[{processors}]").appName("t12")
                 .config("spark.driver.memory", "8g")
                 .config("spark.driver.host", "127.0.0.1")
                 .config("spark.driver.bindAddress", "127.0.0.1")
                 .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.5.0")
                 .config("spark.local.dir", str(options.work / "spark"))
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.ui.enabled", "false")
                 .config("spark.hadoop.fs.s3a.endpoint", store.url)
                 .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
                 .config("spark.hadoop.fs.s3a.path.style.access", "true")
                 .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
                 .config("spark.hadoop.fs.s3a.access.key", KEY)
                 .config("spark.hadoop.fs.s3a.secret.key", SECRET))
        self.session = build.getOrCreate()
        self.session.sparkContext.setLogLevel("ERROR")
        self.version = self.session.version
        self.sql = reference_sql(1)
        self.sessions = {}
        for name, path in (("s3", f"s3a://{FILES}/small"), ("local", str(folder))):
            session = self.session.newSession()
            for table in TABLES:
                session.read.parquet(f"{path}/{table}").createOrReplaceTempView(table)
            self.sessions[name] = session

    def ask(self, number_, where):
        began = time.perf_counter()
        try:
            rows = self.sessions[where].sql(self.sql[number_].strip().rstrip(";")).collect()
        except Exception as error:  # noqa: BLE001
            return {"seconds": time.perf_counter() - began, "error": f"{type(error).__name__}: {error}"[:1500]}
        seconds = time.perf_counter() - began
        return {"seconds": seconds, "rows": [{name: plain(value) for name, value in row.asDict().items()} for row in rows]}


def spark_holds(rows, answer):
    """PySpark names some columns otherwise, so its rows are compared by place."""
    names = answer[0]
    renamed = [dict(zip((MINE.get(name, name) for name in names), row.values())) for row in rows]
    return against_reference(renamed, answer)[0]


# --- one machine ---------------------------------------------------------------------------------

def one_machine(options, store, result):
    scale = options.small
    folder = options.work / "small"
    began = time.time()
    rows = generate(folder, scale, 1)
    result.note("data_small", {"scale": scale, "rows": rows, "seconds": round(time.time() - began),
                               "bytes": {t: sum(p.stat().st_size for p in (folder / t).glob("*")) for t in TABLES}})
    store.upload(folder, "small")
    answers = kit_answers(float(scale))
    # DuckDB ships one text of question 11, with the fraction of scale 1, so its answer at 0.1 uses that too.
    fraction_sf = 1
    server = Server(options, store)
    try:
        db = server.db
        say("server ready")
        save_tables(db, result)

        outcomes = {}
        for kind in ("files", "tables"):
            python = {n: ask(queries.QUERIES[n - 1], source(db, SMALL, kind), fraction_sf) for n in NUMBERS}
            typescript = ask_typescript(options, server.url, TOKEN, "small", fraction_sf, kind, f"small-{kind}")
            outcomes[kind] = (python, typescript)
        dump = {kind: {"python": p, "typescript": t} for kind, (p, t) in outcomes.items()}
        (options.out / "answers-small.json.txt").write_text(json.dumps(dump))

        first, second = {}, {}
        for kind, (python, typescript) in outcomes.items():
            for language, found in (("python", python), ("typescript", typescript)):
                for n in NUMBERS:
                    if "error" in found[n]:
                        wrong, largest = found[n]["error"], None
                    else:
                        wrong, largest = against_reference(found[n]["rows"], answers[n])
                    first[f"q{n:02} {language} {kind}"] = {"wrong": wrong, "largest_difference": largest}
            for n in NUMBERS:
                a, b = python[n], typescript[n]
                differs = a.get("error") or b.get("error") or between_orms(a["rows"], b["rows"])
                second[f"q{n:02} {kind}"] = differs
        result.note("against_reference", first)
        wrong = {name: each["wrong"] for name, each in first.items() if each["wrong"]}
        for name, text in wrong.items():
            result.finding(f"(1) {name}: {text}")
        result.verdict("1", not wrong, f"{len(first) - len(wrong)} of {len(first)} answers (22 questions, both ORMs, "
                                       f"Parquet files and own tables) pass at scale {scale}")
        differing = {name: text for name, text in second.items() if text}
        for name, text in differing.items():
            result.finding(f"(2) {name}: {text}")
        result.verdict("2", not differing, f"{len(second) - len(differing)} of {len(second)} pairs equal")

        # (3): a query is built without a server: nothing listens on this port, so a step that needed rows would raise.
        nobody = Database("http://127.0.0.1:1", TOKEN, mode="olap")
        built = []
        for n in NUMBERS:
            queries.QUERIES[n - 1](source(nobody, SMALL, "files"), 1)
            built.append(n)
        result.verdict("3", len(built) == 22, "all 22 are one query each, built with no server to ask, and each is "
                                               "answered by one collect(); queries.py and queries.ts")

        control(db, answers, result, outcomes["files"][0])
        server = times(options, server, store, folder, answers, result)
    finally:
        server.close()


def control(db, answers, result, python):
    """Question 6 without its filter on the quantity."""
    def q06_without_a_filter(t, sf):
        from datetime import date

        return (t(L)
                .where(L.l_shipdate >= date(1994, 1, 1), L.l_shipdate < date(1995, 1, 1),
                       L.l_discount.between(Decimal("0.05"), Decimal("0.07")))
                .select(revenue=(L.l_extendedprice * L.l_discount).sum()))

    got = ask(q06_without_a_filter, source(db, SMALL, "files"), 1)
    wrong = got.get("error") or against_reference(got["rows"], answers[6])[0]
    with_it = python[6].get("error") or against_reference(python[6]["rows"], answers[6])[0]
    result.verdict("control", "error" not in got and wrong is not None and with_it is None,
                   f"without l_quantity < 24: {wrong}; with it: {with_it or 'passes'}")


def times(options, server, store, folder, answers, result):
    processors = os.cpu_count()
    spark = Spark(options, store, folder, processors)
    servers, peaks = [server], []

    def nabedra(n, kind):
        return ask(queries.QUERIES[n - 1], source(servers[-1].db, SMALL, kind), 1)

    def restart():
        """A server with nothing in its caches."""
        peaks.append(servers[-1].peak())
        servers[-1].close()
        servers.append(Server(options, store))

    series = {
        "nabedra files": lambda n: nabedra(n, "files"),
        "pyspark s3": lambda n: spark.ask(n, "s3"),
        "nabedra tables": lambda n: nabedra(n, "tables"),
        "pyspark local": lambda n: spark.ask(n, "local"),
        "nabedra files restarted": lambda n: nabedra(n, "files"),
    }
    runs = {name: [] for name in series}
    wrong = {}
    for round_ in range(4):  # round 0 warms both up and is not counted
        for name, one in series.items():
            if name.endswith("restarted"):
                restart()
            took = {}
            for n in NUMBERS:
                got = one(n)
                took[n] = got["seconds"]
                if "error" in got:
                    wrong[f"{name} q{n:02} run {round_}"] = got["error"]
                elif round_ == 1 and name.startswith("pyspark"):
                    text = spark_holds(got["rows"], answers[n])
                    if text:
                        wrong[f"{name} q{n:02} against the reference"] = text
            runs[name].append(took)
            say(f"run {round_} {name}: {sum(took.values()):.2f} s")
    sums = {name: [round(sum(run.values()), 3) for run in each[1:]] for name, each in runs.items()}
    medians = {name: statistics.median(each) for name, each in sums.items()}
    per_query = {f"q{n:02}": {name: round(statistics.median(run[n] for run in each[1:]), 3)
                              for name, each in runs.items()} for n in NUMBERS}
    result.note("timing", {
        "processors": processors, "memory_budget": "nabedra 8 GiB (default), spark.driver.memory 8g",
        "spark": spark.version, "warm_up_sums": {name: round(sum(each[0].values()), 3) for name, each in runs.items()},
        "sums": sums, "medians": medians, "per_query_medians": per_query, "errors": wrong,
        "peak_memory": {"nabedra": max([*peaks, servers[-1].peak()], key=lambda each: float(each.split()[0])),
                        "spark_jvm": peak_memory(spark.session.sparkContext._gateway.proc.pid)},
    })
    for name, text in wrong.items():
        result.finding(f"(4) {name}: {text}")
    for name, each in per_query.items():
        say(name, each)
    ratio = medians["nabedra files"] / medians["pyspark s3"]
    failed = [name for name in wrong if name.startswith("nabedra files")]
    result.verdict("4", ratio <= 1.2 and not failed,
                   f"median of 3 sums at scale {options.small}: nabedra {medians['nabedra files']:.2f} s, "
                   f"PySpark {spark.version} {medians['pyspark s3']:.2f} s, both from the same Parquet files of the "
                   f"same bucket: {ratio:.2f} times. From own tables {medians['nabedra tables']:.2f} s; PySpark from "
                   f"the local disk {medians['pyspark local']:.2f} s; nabedra restarted before each run "
                   f"{medians['nabedra files restarted']:.2f} s")
    gateway = spark.session.sparkContext._gateway
    spark.session.stop()
    gateway.shutdown()
    gateway.proc.kill()
    gateway.proc.wait()
    return servers[-1]


# --- three machines ------------------------------------------------------------------------------

class Machine:
    def __init__(self, image, name, store):
        self.name, self.short = P + name, name
        sh("docker", "run", "-d", "--init", "--name", self.name, "--hostname", name, "--network", P + "cluster",
           "--memory", "4g", "--memory-swap", "4g",
           "-e", "AWS_ACCESS_KEY_ID=" + KEY, "-e", "AWS_SECRET_ACCESS_KEY=" + SECRET, "-e", "AWS_REGION=us-east-1",
           "-e", "AWS_EC2_METADATA_DISABLED=true", "-e", "AWS_ENDPOINT_URL=" + store.url,
           "-e", "NABEDRA_S3_FORCE_PATH_STYLE=true", "-e", f"NABEDRA_FILES=s3://{FILES}", image, "sleep", "infinity")
        sh("docker", "network", "connect", store.network, self.name)
        self.address = sh("docker", "inspect", "-f",
                          '{{(index .NetworkSettings.Networks "' + P + 'cluster").IPAddress}}', self.name).stdout.strip()

    def shell(self, command, check=True, timeout=180):
        return sh("docker", "exec", self.name, "sh", "-c", command, check=check, timeout=timeout)

    def serve(self):
        sh("docker", "exec", "-d", self.name, "sh", "-c",
           '{ nabedra database serve; echo "exit $?"; } >> /data/serve.log 2>&1')

    def ready(self):
        return self.shell("python3 -c \'import urllib.request as u; u.urlopen(\"http://127.0.0.1:8000/health/ready\", "
                          "timeout=2)\'", check=False, timeout=30).returncode == 0

    def wait(self, seconds):
        end = time.time() + seconds
        while not self.ready():
            assert time.time() < end, f"{self.short} is not ready: {self.log()[-3000:]}"
            time.sleep(0.5)

    def alive(self):
        return self.shell("cat /proc/[0-9]*/comm", check=False).stdout.count("nabedra-db") > 0

    def log(self):
        return self.shell("cat /data/serve.log", check=False).stdout

    def received(self):
        """Bytes that came from the bucket: the second network."""
        for line in self.shell("cat /proc/net/dev").stdout.splitlines():
            if "eth1:" in line:
                return int(line.split(":")[1].split()[0])

    def memory(self):
        """The most memory the container had, and how often the kernel killed something in it."""
        peak = self.shell("cat /sys/fs/cgroup/memory.peak", check=False).stdout.strip()
        events = self.shell("cat /sys/fs/cgroup/memory.events", check=False).stdout.split()
        kills = dict(zip(events[::2], events[1::2])).get("oom_kill")
        return {"peak": f"{int(peak) / 2**30:.2f} GiB" if peak else None, "oom_kills": int(kills or 0)}


def image_of(options):
    context = options.work / "image"
    shutil.rmtree(context, ignore_errors=True)
    shutil.copytree(ROOT / "orm" / "python", context / "orm",
                    ignore=shutil.ignore_patterns(".venv", "__pycache__", "*.egg-info", "build", "tests"))
    shutil.copy(options.binary, context / "nabedra-db")
    (context / "nabedra-db").chmod(0o755)
    (context / "Dockerfile").write_text(
        f"FROM {BASE_IMAGE}\nCOPY orm /tmp/orm\nRUN pip install --no-cache-dir /tmp/orm && rm -rf /tmp/orm\n"
        "COPY nabedra-db /usr/local/bin/nabedra-db\nENV PYTHONDONTWRITEBYTECODE=1\nWORKDIR /data\n")
    sh("docker", "build", "-q", "-t", P + "image", str(context), timeout=900)
    return P + "image"


def three_machines(options, store, result):
    scale = options.big
    folder = options.work / "big"
    began = time.time()
    rows = generate(folder, scale, max(1, int(float(scale))))
    result.note("data_big", {"scale": scale, "rows": rows, "seconds": round(time.time() - began),
                             "bytes": {t: sum(p.stat().st_size for p in (folder / t).glob("*")) for t in TABLES}})
    began = time.time()
    answers = duck_answers(folder, float(scale), options.work / "duck-temp")
    result.note("duckdb_big_seconds", round(time.time() - began))
    store.upload(folder, "big")
    shutil.rmtree(folder)
    say(sh("df", "-h", str(options.work)).stdout, sh("free", "-g").stdout,
        sh("ps", "-eo", "rss,comm", "--sort=-rss").stdout[:400])

    image = image_of(options)
    sh("docker", "network", "create", P + "cluster")
    machines = [Machine(image, f"m{n}", store) for n in (1, 2, 3)]
    try:
        first = machines[0]
        first.shell(f"nabedra database init --storage s3://{DATABASE}/cluster")
        first.serve()
        first.wait(120)
        for machine in machines[1:]:
            lines = first.shell("nabedra database invite").stdout.splitlines()
            sh("docker", "exec", "-i", machine.name, "sh", input=lines[0] + "\n")
            machine.serve()
        end = time.time() + 120
        while True:
            listed = json.loads(first.shell("nabedra database machines --json").stdout)["machines"]
            states = [each["state"] for each in listed]
            if states == ["works"] * 3:
                break
            assert time.time() < end, f"three machines never worked: {states}"
            time.sleep(1)
        result.note("machines", listed)
        token = json.loads(first.shell("cat /data/nabedra-database.auth.json").stdout)["data_token"]
        # The client has its own container and memory, in the network of the first machine.
        sh("docker", "run", "-d", "--init", "--name", P + "client", "--network", "container:" + first.name,
           "-v", f"{HERE}:/helper:ro", "-e", "NABEDRA_TOKEN=" + token, image, "sleep", "infinity")

        def client(*arguments, seconds=3600):
            done = sh("docker", "exec", P + "client", "python3", "/helper/client.py", *arguments, check=False,
                      timeout=seconds)
            lines = [json.loads(line) for line in done.stdout.splitlines() if line.startswith("{")]
            if done.returncode or not lines:
                lines.append({"seconds": 0, "error": f"the client ended with {done.returncode}: {done.stderr[-1000:]}"})
            return lines

        def healthy():
            """After a failure: brings back a server that ended, and says which had."""
            ended = [m.short for m in machines if not m.alive()]
            for machine in machines:
                if machine.short in ended:
                    machine.serve()
            if ended:
                first.wait(180)
                time.sleep(10)
            return ended

        saved = {}
        before = [m.received() for m in machines]
        for each in client("save", BIG, seconds=7200):
            saved[each.pop("table", "client")] = each
        result.note("save_big", saved)
        result.note("save_big_bytes_from_the_bucket", [m.received() - b for m, b in zip(machines, before)])
        for table, each in saved.items():
            say("saved", table, each)
            if "error" in each:
                result.finding(f"(5) saving {table} at scale {scale} on 3 machines: {each['error']}")
        ended = healthy()
        if ended:
            result.finding(f"(5) the server of {ended} had ended after loading")

        # A save that answered "outcome unknown" may still commit. Before asking, look until each table is whole.
        loaded, began = {}, time.time()
        for table in TABLES:
            each = client("await", BIG, table, str(rows[table]))[-1]
            loaded[table] = {**each, "seconds_since_the_last_save_answered": round(time.time() - began, 1)}
            say("table", table, loaded[table])
            result.note("loaded_big", loaded)

        answered, python_rows = {}, {}
        for n in NUMBERS:
            before = [m.received() for m in machines]
            got = client("ask", BIG, str(scale), "tables", str(n))[-1]
            each = {"seconds": round(got["seconds"], 2),
                    "bytes_from_the_bucket": [m.received() - b for m, b in zip(machines, before)]}
            if "error" in got:
                each["error"] = got["error"]
                each["ended"] = healthy()
                again = client("ask", BIG, str(scale), "files", str(n))[-1]
                each["from_files"] = again.get("error") or against_reference(again["rows"], answers[n])[0] or "right"
                healthy()
            else:
                python_rows[n] = got["rows"]
                each["rows"] = len(got["rows"])
                each["against_duckdb"], each["largest_difference"] = against_reference(got["rows"], answers[n])
            answered[f"q{n:02}"] = each
            say(f"q{n:02} at scale {scale}: {json.dumps(each)[:900]}")
            result.note("big", answered)

        # The same 22 from TypeScript, on the same tables.
        out = options.work / "ts-big"
        out.mkdir(exist_ok=True)
        done = sh("docker", "run", "--rm", "--init", "--name", P + "typescript", "--network",
                  "container:" + first.name, "-v", f"{options.typescript.parent}:/ts:ro", "-v", f"{out}:/out",
                  "-e", "NABEDRA_TOKEN=" + token, NODE_IMAGE, "node", "/ts/out/run.mjs", "http://127.0.0.1:8000",
                  BIG, str(scale), "tables", "/out/found.json", check=False, timeout=5400)
        say(done.stdout[-3000:], done.stderr[-3000:])
        found = json.loads((out / "found.json").read_text()) if (out / "found.json").exists() else {}
        for n in NUMBERS:
            got = found.get(str(n), {"seconds": 0, "error": f"no answer: {done.stderr[-500:]}"})
            each = {"seconds": round(got["seconds"], 2)}
            if "error" in got:
                each["error"] = got["error"]
            else:
                each["rows"] = len(got["rows"])
                each["against_duckdb"], each["largest_difference"] = against_reference(got["rows"], answers[n])
                each["against_python"] = between_orms(python_rows[n], got["rows"]) if n in python_rows else "no rows"
            answered[f"q{n:02} typescript"] = each
            result.note("big", answered)
        result.note("ended_at_the_end", healthy())
        result.note("machines_memory", {m.short: m.memory() for m in machines})
        failed = {name: each["error"] for name, each in answered.items() if "error" in each}
        wrong = {name: each["against_duckdb"] for name, each in answered.items() if each.get("against_duckdb")}
        for name, each in answered.items():
            if each.get("against_python"):
                result.finding(f"(5, beyond the sentence) {name} at scale {scale}: {each['against_python']}")
        for name, text in failed.items():
            result.finding(f"(5) {name} at scale {scale}: {text}")
        for name, text in wrong.items():
            result.finding(f"(5, beyond the sentence) {name} at scale {scale} differs from DuckDB: {text}")
        total = sum(each["seconds"] for each in answered.values())
        result.verdict("5", not failed, f"{44 - len(failed)} of 44 answers (22 questions, both ORMs) came at scale "
                                        f"{scale} on 3 machines of 4 GiB, {total:.0f} s in all; {len(wrong)} differ "
                                        f"from DuckDB")
    finally:
        for machine in machines:
            (options.logs / f"{machine.short}-serve.log").write_text(machine.log()[-2_000_000:])


def clean():
    names = sh("docker", "ps", "-a", "--filter", f"name=^{P}", "--format", "{{.Names}}", check=False).stdout.split()
    # The client goes first: it lives in the network of a machine.
    for name in sorted(names, key=lambda each: not each.endswith(("client", "typescript"))):
        sh("docker", "rm", "-f", "-v", name, check=False)
    for network in (P + "cluster", P + "bucket"):
        sh("docker", "network", "rm", network, check=False)
    sh("docker", "rmi", P + "image", check=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--typescript", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--logs", type=Path, required=True)
    parser.add_argument("--small", default="1", help="the scale on one machine: 0.01, 0.1 or 1")
    parser.add_argument("--big", default="10", help="the scale on three machines")
    parser.add_argument("--only", default="one,three")
    options = parser.parse_args()
    for folder in (options.work, options.out, options.logs):
        folder.mkdir(parents=True, exist_ok=True)
    options.binary = options.binary.resolve()
    result = Result(options.out)
    result.note("where", {
        "commit": sh("git", "-C", str(ROOT), "rev-parse", "HEAD").stdout.strip(),
        "binary_sha256": hashlib.sha256(options.binary.read_bytes()).hexdigest(),
        "version": sh(str(options.binary), "--version").stdout.strip(),
        "processors": os.cpu_count(), "system": platform.platform(),
        "memory": sh("free", "-h").stdout, "disk": sh("df", "-h", str(options.work)).stdout,
        "duckdb": duckdb.__version__, "node": sh("node", "--version").stdout.strip(),
        "java": sh("java", "-version").stderr.strip(), "python": platform.python_version(),
        "github_run": os.environ.get("GITHUB_RUN_ID"),
    })
    broken = []
    try:
        store = Store(options.work / "store")
        for name, part in (("one", one_machine), ("three", three_machines)):
            if name not in options.only.split(","):
                continue
            try:
                part(options, store, result)
            except Exception:  # noqa: BLE001 - the other part still runs
                broken.append(name)
                result.data["run"][f"{name}_broke"] = traceback.format_exc()[-4000:]
                result.save()
                say(traceback.format_exc())
    finally:
        clean()
    verdicts = result.data["verdicts"]
    for sentence in SENTENCES:
        if sentence not in verdicts:
            result.verdict(sentence, None, "the check did not get there")
    print(json.dumps(result.data["verdicts"], indent=1))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as out:
            out.write("## OLAP-012\n\n| Sentence | Held | Observed |\n| --- | --- | --- |\n")
            for sentence, each in verdicts.items():
                out.write(f"| {sentence} | {each['held']} | {each['why']} |\n")
    sys.exit(0 if not broken and all(each["held"] for each in verdicts.values()) else 1)


if __name__ == "__main__":
    main()
