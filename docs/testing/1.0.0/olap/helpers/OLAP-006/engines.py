"""The four that answer: one server, a cluster of 3 workers, DuckDB and PySpark, over one bucket."""
from __future__ import annotations

import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
import warnings
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.fs
import pyarrow.parquet

from nabedra import (Database, NabedraError, UnknownOutcomeError, buckets, col, concat, count, dense_rank, greatest, least, rank,
                     row_number, when)

import data

ROOT = Path(__file__).resolve().parents[6]
sys.path.insert(0, str(ROOT / "scripts"))
from acceptance_nodes import announcement, receive, send  # noqa: E402

RUSTFS = "rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774"
KEY, SECRET = "t06-access-key", "t06-secret-key-t06-secret-key"
TOKEN = "d" * 43
SIZES = ("64 KB", "256 KB", "2 MB", "128 MB")
CLUSTER_SIZES = ("64 KB", "1 MB", "128 MB")


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def ready(url, child, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if child.poll() is not None:
            raise RuntimeError(f"the server stopped with {child.returncode}")
        try:
            with urllib.request.urlopen(url + "/health/ready", timeout=2):
                return
        except OSError:
            time.sleep(0.005)
    raise RuntimeError("the server never got ready")


# DuckDB says that reading its rows as Arrow copies them, on every query.
warnings.filterwarnings("ignore", message="Arrow output on a DB-API result")


class Store:
    """A local S3 whose files are in memory."""

    def __init__(self):
        self.name = f"t06-store-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        subprocess.run(["docker", "run", "-d", "--name", self.name, "-p", "127.0.0.1::9000", "--user", "0",
                        "--tmpfs", "/data:size=6g", "-e", "RUSTFS_ADDRESS=0.0.0.0:9000",
                        "-e", "RUSTFS_CONSOLE_ENABLE=false", "-e", "RUSTFS_REGION=us-east-1",
                        "-e", f"RUSTFS_ACCESS_KEY={KEY}", "-e", f"RUSTFS_SECRET_KEY={SECRET}", RUSTFS],
                       check=True, capture_output=True)
        try:
            self.begin()
        except BaseException:
            self.close()
            raise

    def begin(self):
        said = subprocess.run(["docker", "port", self.name, "9000/tcp"], check=True, capture_output=True, text=True)
        self.address = said.stdout.split()[0]
        self.fs = pyarrow.fs.S3FileSystem(access_key=KEY, secret_key=SECRET, endpoint_override=self.address,
                                          scheme="http", region="us-east-1", allow_bucket_creation=True)
        for attempt in range(200):
            try:
                self.fs.create_dir("t06db")
                self.fs.create_dir("files")
                return
            except OSError:
                if attempt == 199:
                    raise
                time.sleep(0.1)

    def env(self, prefix):
        keep = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "NABEDRA_"))}
        return {**keep, "AWS_ACCESS_KEY_ID": KEY, "AWS_SECRET_ACCESS_KEY": SECRET, "AWS_REGION": "us-east-1",
                "AWS_EC2_METADATA_DISABLED": "true", "AWS_ENDPOINT_URL_S3": f"http://{self.address}",
                "NABEDRA_S3_FORCE_PATH_STYLE": "true", "NABEDRA_S3_BUCKET": "t06db", "NABEDRA_S3_PREFIX": prefix,
                "NABEDRA_FILES": "s3://files/", "NABEDRA_TOKEN": TOKEN, "RUST_LOG": "warn"}

    def read_json(self, key):
        try:
            with self.fs.open_input_stream(f"t06db/{key}") as source:
                return json.loads(source.read())
        except (OSError, ValueError):
            # Also an object that changed while it was read.
            return None

    def close(self):
        subprocess.run(["docker", "rm", "-f", self.name], check=False, capture_output=True)


class Alone:
    """One server, restarted for every query with cold caches."""

    def __init__(self, binary, store, root, partition_size="2 MB"):
        self.binary, self.root, self.partition_size = str(binary), Path(root), partition_size
        self.root.mkdir(parents=True, exist_ok=True)
        self.env = {**store.env("alone/"), "NABEDRA_TEMP_DIR": str(self.root / "temp")}
        self.log = (self.root / "alone.log").open("ab")
        self.child = self.db = None
        self.starts = 0
        self.start()

    def start(self):
        number = port()
        self.url = f"http://127.0.0.1:{number}"
        self.child = subprocess.Popen([self.binary, "serve", "--cold-start", "--port", str(number),
                                       "--partition-size", self.partition_size],
                                      env=self.env, stdout=self.log, stderr=self.log, cwd=self.root)
        ready(self.url, self.child)
        self.db = Database(self.url, TOKEN, mode="olap", timeout=900)
        self.starts += 1

    def stop(self):
        if self.child is None:
            return
        self.db.close()
        self.child.send_signal(signal.SIGTERM)
        try:
            self.child.wait(20)
        except subprocess.TimeoutExpired:
            self.child.kill()
            self.child.wait()
        self.child = None

    def restart(self):
        self.stop()
        self.start()

    def pids(self):
        return [self.child.pid]


class Cluster:
    """The supervised API and 3 workers that each are a process."""

    COUNT = 3

    def __init__(self, binary, store, root, partition_size="1 MB"):
        self.binary, self.store, self.root = str(binary), store, Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.env = {**store.env(""), "NABEDRA_TEMP_DIR": str(self.root / "temp")}
        del self.env["NABEDRA_S3_PREFIX"]
        self.log = (self.root / "cluster.log").open("ab")
        self.identity = str(uuid.uuid4())
        self.namespace = f"cluster-{self.identity}/"
        self.url = f"http://127.0.0.1:{port()}"
        self.children, self.workers, self.partition_size = [], [], partition_size
        self.start()
        self.db = Database(self.url, TOKEN, mode="olap", timeout=900)

    def write(self, name, value):
        path = self.root / name
        path.write_text(json.dumps(value))
        path.chmod(0o600)
        return path

    def start(self):
        template = {"operation_slots": 4, "partition_slots": 4, "queue_size": 64, "partition_size": self.partition_size}
        storage = {"driver": "s3", "options": {"bucket": "t06db", "region": "us-east-1", "namespace": self.namespace}}
        self.write("auth", {"data_token": TOKEN, "admin_token": "a" * 43, "enrollment_token": "e" * 43})
        config = self.write("api.json", {
            "version": 1, "cluster_id": self.identity, "bind": self.url.removeprefix("http://"),
            "advertise_url": self.url, "api_urls": [self.url], "storage": storage, "auth_file": "auth", "tls": None,
            "worker": {**template, "listen": "127.0.0.1:0"}})
        channel, child_channel = socket.socketpair()
        self.channel = channel
        channel.settimeout(60)
        with child_channel:
            api = subprocess.Popen([self.binary, "api", "--config", str(config)],
                                   env={**self.env, "NABEDRA_SUPERVISOR_FD": str(child_channel.fileno())},
                                   pass_fds=(child_channel.fileno(),), stdout=subprocess.PIPE, stderr=self.log,
                                   cwd=self.root)
        self.children.append(api)
        send(channel, {"version": 1, "type": "init", "name": "Customer",
                       "initial_policy": {"mode": "fixed", "desired": self.COUNT, "min_nodes": self.COUNT,
                                          "max_nodes": self.COUNT}, "provisioning": "external", "bridge": None})
        assert receive(channel)["type"] == "prepared"
        send(channel, {"version": 1, "type": "activate"})
        while receive(channel)["type"] != "ready":
            pass
        nodes = []
        for index in range(self.COUNT):
            url = f"http://127.0.0.1:{port()}"
            node = str(uuid.uuid4())
            path = self.write(f"worker-{index}.json", {
                **template, "listen": url.removeprefix("http://"), "version": 1, "cluster_id": self.identity,
                "node_id": node, "request_id": None, "api_urls": [self.url], "advertise_url": url,
                "storage": storage, "enrollment_token": "e" * 43, "tls": None})
            with (self.root / f"worker-{index}.log").open("ab") as log:
                child = subprocess.Popen([self.binary, "worker", "--bootstrap", str(path)], env=self.env,
                                         stdout=subprocess.PIPE, stderr=log, cwd=self.root)
            self.children.append(child)
            self.workers.append(child)
            announcement(child)
            nodes.append(node)
        deadline = time.monotonic() + 90
        while True:
            control = self.store.read_json(self.namespace + "cluster/control.json") or {}
            states = {n["node_id"]: n["state"] for n in control.get("nodes", [])}
            if all(states.get(node) == "ready" for node in nodes):
                break
            if time.monotonic() > deadline:
                raise RuntimeError(f"the workers never got ready: {states}")
            time.sleep(0.1)

    def alive(self):
        return all(child.poll() is None for child in self.children)

    def pids(self):
        return [child.pid for child in self.workers]

    def stop(self):
        for child in reversed(self.children):
            if child.poll() is None:
                child.send_signal(signal.SIGTERM)
        for child in self.children:
            try:
                child.wait(20)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        self.channel.close()


def cpu_ticks(pid):
    """Processor time that a process has used, to show that every worker does work."""
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(fields[11]) + int(fields[12])


def said(error):
    return f"{type(error).__name__}: {str(error)[:600]}"


class Rows:
    """An answer: its columns and rows, or the error that came instead."""

    def __init__(self, names=(), rows=(), error=None):
        self.names, self.rows, self.error = list(names), list(rows), error

    @staticmethod
    def of(table):
        columns = [column.to_pylist() for column in table.columns]
        return Rows(table.column_names, zip(*columns) if columns else [])


def program(db, names, query):
    """Runs the ORM text of a query as a user's program would."""
    space = {"db": db, "col": col, "when": when, "concat": concat, "greatest": greatest, "least": least,
             "count": count, "rank": rank, "dense_rank": dense_rank, "row_number": row_number, "buckets": buckets,
             "date": date, "datetime": datetime, "timezone": timezone, "timedelta": timedelta, "Decimal": Decimal,
             "Rec": data.Rec, **names}
    return eval(query, space)  # noqa: S307 - text that this check wrote


def ask(db, names, query):
    try:
        result = program(db, names, query.orm)
        if query.terminal == "count":
            return Rows(["count"], [(result,)])
        if query.terminal == "rows":
            columns = query.state.names()
            return Rows(columns, [tuple(plain(getattr(row, name)) for name in columns) for row in result])
        return Rows.of(result)
    except Exception as error:  # noqa: BLE001 - an error is an answer to compare
        return Rows(error=said(error))


def plain(value):
    if isinstance(value, data.Rec):
        return {"p": value.p, "q": value.q}
    if isinstance(value, list):
        return [plain(v) for v in value]
    return value


ROWS_BY_ROW = 10_000      # the most that one insert_many takes


class Dataset:
    """One set of data: its rows in memory, and as Parquet files here and in the bucket."""

    def __init__(self, number, store, root, rows=None, tag=None):
        self.number, self.tag = number, tag or str(number)
        self.size = data.size_of(number)
        rng = random.Random(f"{data.SEED}-load-{number}")
        if rows is None:
            facts = data.facts(number)
            dim, look = data.dims(number)
        else:
            facts, dim, look = rows
        given = (("fact", facts, data.FACT), ("dim", dim, data.DIM), ("look", look, data.LOOK))
        self.tables = {name: rows if isinstance(rows, pa.Table) else data.table(rows, spec)
                       for name, rows, spec in given}
        self.local = Path(root) / f"data-{self.tag}"
        self.paths = {}
        for name, table in self.tables.items():
            directory = self.local / name
            directory.mkdir(parents=True, exist_ok=True)
            pieces = 1
            if name == "fact" and table.num_rows > 10:
                pieces = rng.choice([1, 3, 5, 8] if table.num_rows < 100_000 else [4, 8, 16])
            step = max(1, -(-table.num_rows // pieces))
            for at in range(pieces):
                part = directory / f"part-{at:03}.parquet"
                pyarrow.parquet.write_table(table.slice(at * step, step), part,
                                            row_group_size=rng.choice([100, 1000, 100_000]) if table.num_rows < 100_000
                                            else rng.choice([10_000, 1_000_000]), coerce_timestamps="us")
                with store.fs.open_output_stream(f"files/{self.tag}/{name}/{part.name}") as sink:
                    sink.write(part.read_bytes())
            self.paths[name] = f"s3://files/{self.tag}/{name}/*.parquet"
        # Only what is written a row at a time is kept: a million rows as Python objects are over a gigabyte.
        self.rows = {name: None if self.tables[name].num_rows > ROWS_BY_ROW
                     else rows.to_pydict() if isinstance(rows, pa.Table) else rows
                     for name, rows, _ in given}
        self.slow_loads = 0

    def load(self, db):
        """Makes the tables of this set in one database.

        One call for each table: a table with a record column takes no second write once a value of it is
        empty, which is a finding of its own. load() makes several files of a table, by the partition size.
        """
        fact, dim, look = data.models(self.tag)
        for model, name in ((fact, "fact"), (dim, "dim"), (look, "look")):
            table = db.create_table(model)
            columns = self.rows[name]
            total = self.tables[name].num_rows
            if total and self.number % 4 == 1 and total <= ROWS_BY_ROW:
                names = list(columns)
                table.insert_many([model(**{n: _given(n, columns[n][i]) for n in names}) for i in range(total)])
            elif total:
                said_last = ""
                try:
                    table.load(self.paths[name])
                except UnknownOutcomeError:
                    # A cluster answers within 25 seconds and says that it can't tell yet for a longer write.
                    # A count can fail too while the one worker is busy with it.
                    deadline = time.monotonic() + 1800
                    while True:
                        try:
                            if table.count() == total:
                                break
                        except NabedraError as error:
                            said_last = said(error)
                        assert time.monotonic() < deadline, f"{name} was never loaded: {said_last}"
                        time.sleep(20)
                    self.slow_loads += 1
        return {"Fact": fact, "Dim": dim, "Look": look, "FILES": self.paths}

    def drop_local(self):
        shutil.rmtree(self.local, ignore_errors=True)


def _given(name, value):
    if name == "rec" and value is not None:
        return data.Rec(**value)
    return value


class Duck:
    def __init__(self, dataset):
        import duckdb
        self.con = duckdb.connect()
        self.con.execute("SET TimeZone='UTC'")
        self.con.execute("SET threads=2")
        # It would take most of the machine, which it shares with four servers and PySpark.
        self.con.execute("SET memory_limit='3GB'")
        self.con.execute(f"SET temp_directory='{dataset.local / 'spill'}'")
        for name, table in dataset.tables.items():
            # DuckDB's TIMESTAMP has no zone, so it gets the UTC times.
            naive = pa.schema([pa.field(f.name, pa.timestamp("us") if pa.types.is_timestamp(f.type) else f.type)
                               for f in table.schema])
            self.con.register("loading", table.cast(naive))
            self.con.execute(f"CREATE TABLE {name} AS SELECT * FROM loading")
            self.con.unregister("loading")

    def beside(self):
        """The same tables for another thread."""
        other = object.__new__(Duck)
        other.con = self.con.cursor()
        other.con.execute("SET TimeZone='UTC'")
        return other

    def run(self, sql, terminal="arrow"):
        try:
            if terminal == "count":
                return Rows(["count"], self.con.execute(f"SELECT count(*) FROM ({sql}) t").fetchall())
            cursor = self.con.execute(sql)
            names = [d[0] for d in cursor.description]
            return Rows.of(cursor.to_arrow_table().rename_columns(names))
        except Exception as error:  # noqa: BLE001
            return Rows(error=said(error))

    def close(self):
        self.con.close()


SPARK_DIED = ("ConnectionRefusedError", "Py4JNetworkError", "Answer from Java side is empty", "OutOfMemoryError",
              "SparkContext was shut down", "ConnectionResetError")


SPARK_SECONDS = 120    # for one query. PySpark does some windows over a whole group once for every row


class Spark:
    deaths = 0

    def __init__(self, root):
        self.root = root
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        import logging
        from pyspark.sql import SparkSession
        # It logs a whole stack for each query that is meant to fail.
        logging.getLogger("SQLQueryContextLogger").disabled = True
        builder = (SparkSession.builder.master("local[2]").appName("t06")
                   .config("spark.driver.memory", "5g")
                   .config("spark.ui.enabled", "false")
                   .config("spark.ui.showConsoleProgress", "false")
                   .config("spark.sql.session.timeZone", "UTC")
                   .config("spark.sql.shuffle.partitions", "4")
                   .config("spark.default.parallelism", "4")
                   .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
                   .config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
                   .config("spark.local.dir", str(Path(root) / "spark"))
                   .config("spark.sql.warehouse.dir", str(Path(root) / "warehouse")))
        self.spark = builder.getOrCreate()
        self.spark.sparkContext.setLogLevel("OFF")

    def register(self, dataset):
        self.dataset = dataset
        self.spark.catalog.clearCache()
        for name, table in dataset.tables.items():
            frame = self.spark.read.parquet(str(dataset.local / name))
            frame = frame.coalesce(2).cache()
            frame.count()
            frame.createOrReplaceTempView(name)

    def run(self, sql, terminal="arrow"):
        context = self.spark.sparkContext
        gave_up = threading.Event()

        def give_up():
            gave_up.set()
            context.cancelJobGroup("t06")

        context.setJobGroup("t06", "t06", interruptOnCancel=True)
        timer = threading.Timer(SPARK_SECONDS, give_up)
        timer.start()
        try:
            if terminal == "count":
                return Rows(["count"], [(self.spark.sql(sql).count(),)])
            return Rows.of(self.spark.sql(sql).toArrow())
        except Exception as error:  # noqa: BLE001
            text = said(error).split("\n== ")[0]
            if gave_up.is_set():
                # What was cancelled can go on in the background, so the next query gets a new process.
                self.restart()
                return Rows(error=f"SparkGaveUp: no answer in {SPARK_SECONDS} s")
            if any(sign in f"{type(error).__name__}: {error}" for sign in SPARK_DIED):
                self.restart()
                return Rows(error=f"SparkDied: {text}")
            return Rows(error=text)
        finally:
            timer.cancel()

    def restart(self):
        """A new Java process, after the one that there was stopped answering."""
        from pyspark import SparkContext
        from pyspark.sql import SparkSession
        try:
            self.spark.stop()
        except Exception:  # noqa: BLE001 - it is gone
            pass
        gateway = SparkContext._gateway
        if gateway is not None:
            try:
                gateway.shutdown()
                gateway.proc.kill()
                gateway.proc.wait(30)
            except Exception:  # noqa: BLE001
                pass
        SparkContext._gateway = SparkContext._jvm = SparkContext._active_spark_context = None
        SparkSession._instantiatedSession = SparkSession._activeSession = None
        self.__init__(self.root)
        self.deaths += 1
        self.register(self.dataset)

    def close(self):
        self.spark.stop()
