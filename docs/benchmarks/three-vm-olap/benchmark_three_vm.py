#!/usr/bin/env python3
"""One-client OLAP benchmark against a supervised Nabedra and standalone Spark fleet."""

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import platform
import random
from statistics import median
import time
from urllib.request import urlopen
import uuid


SCHEMA = {"id": int, "nation": int, "cents": int}
SQL_SCHEMA = "id BIGINT, nation BIGINT, cents BIGINT"
DIM_SCHEMA = "nation BIGINT, name STRING"
SEED = 20261203
FILTER_LIMIT = 128


def now():
    return datetime.now(timezone.utc).isoformat()


def read_jsonl(path):
    with path.open(encoding="utf-8") as source:
        return [json.loads(line) for line in source if line.strip()]


def fixture(size, append_size, supplier_path=None, nation_path=None):
    total = size + append_size
    if supplier_path is None:
        rng = random.Random(SEED)
        rows = [dict(id=key, nation=rng.randrange(25), cents=rng.randrange(-100_000, 1_000_001))
                for key in range(total)]
        dimension = [(key, f"Nation {key}") for key in range(25)]
    else:
        rows = sorted(({col: row[col] for col in SCHEMA} for row in read_jsonl(supplier_path)),
                      key=lambda row: row["id"])[:total]
        dimension = sorted((row["nation"], row["name"]) for row in read_jsonl(nation_path))
    if len(rows) != total or len({row["id"] for row in rows}) != total:
        raise ValueError(f"Fixture needs {total} unique supplier keys")
    if any(type(row[col]) is not int for row in rows for col in SCHEMA):
        raise ValueError("Supplier key, nation key and cents must be integers")
    nation_keys = {key for key, name in dimension if type(key) is int and type(name) is str}
    if len(nation_keys) != len(dimension) or any(row["nation"] not in nation_keys for row in rows):
        raise ValueError("Fixture needs unique integer nation keys, string names and matching suppliers")
    digest = hashlib.sha256(json.dumps([rows, dimension], separators=(",", ":")).encode()).hexdigest()
    return rows, dimension, digest


def oracle(rows, dimension, filter_nation):
    groups = defaultdict(lambda: [0, 0])
    joined = defaultdict(lambda: [0, 0])
    nation_names = dict(dimension)
    for row in rows:
        for aggregate in (groups[row["nation"]], joined[nation_names[row["nation"]]]):
            aggregate[0] += 1
            aggregate[1] += row["cents"]
    return {"grouped_aggregation": sorted((name, *values) for name, values in groups.items()),
            "keyed_join": sorted((name, *values) for name, values in joined.items()),
            "filter_projection": sorted((row["id"], row["cents"]) for row in rows
                                        if row["nation"] == filter_nation)[:FILTER_LIMIT]}


def tuples(rows, *columns):
    return sorted(tuple(row[col] for col in columns) for row in rows)


class NabedraBackend:
    def __init__(self, args):
        from nabedra import Cluster, Database, agg

        auth = json.loads(args.nabedra_auth_file.read_text())
        ca = str(args.nabedra_ca_file) if args.nabedra_ca_file else None
        self.database = Database(args.nabedra_url, token=auth["data_token"], mode="olap",
                                 timeout=args.timeout, ca_file=ca)
        self.cluster = Cluster(args.nabedra_url, admin_token=auth["admin_token"],
                               timeout=args.timeout, ca_file=ca)
        self.agg, self.batch_size = agg, args.batch_size

    def topology(self):
        status = self.cluster.status()
        ready = [node for node in status["nodes"] if node["state"] == "ready"]
        if len(ready) != 2 or not status["controller"]["active"]:
            raise RuntimeError("Nabedra needs an active supervisor and exactly two ready workers")
        return {"sdk_version": version("nabedra"), "status": status}

    def close(self):
        self.database.close()

    def start_trial(self, name):
        self.table = self.database.create_table(name, SCHEMA, key="id")

    def write(self, rows):
        confirmed = 0
        for start in range(0, len(rows), self.batch_size):
            batch = rows[start:start + self.batch_size]
            count = self.table.insert_many(batch)
            if count != len(batch):
                raise ValueError(f"Nabedra acknowledged {count} of {len(batch)} rows")
            confirmed += count
        return confirmed

    def count(self):
        return self.table.query().count()

    def point(self, key):
        return self.table.get(key)

    def filter_projection(self, nation):
        rows = (self.table.where(nation=nation).select("id", "cents")
                .order_by("id").limit(FILTER_LIMIT).collect())
        return tuples(rows, "id", "cents")

    def grouped_aggregation(self):
        rows = (self.table.group_by("nation")
                .aggregate(n=self.agg.count(), total=self.agg.sum("cents")).collect())
        return tuples(rows, "nation", "n", "total")


class SparkBackend:
    def __init__(self, args, dimension, run_name):
        from pyspark.sql import SparkSession

        builder = (SparkSession.builder.appName(f"Nabedra benchmark {run_name}")
                   .master(args.spark_master).config("spark.dynamicAllocation.enabled", "false")
                   .config("spark.cores.max", 4).config("spark.executor.cores", 2)
                   .config("spark.scheduler.mode", "FIFO").config("spark.sql.shuffle.partitions", 2)
                   .config("spark.sql.adaptive.enabled", "false").config("spark.ui.showConsoleProgress", "false"))
        for key, value in args.spark_conf:
            builder.config(key, value)
        if args.spark_jars:
            builder.config("spark.jars", args.spark_jars)
        self.spark = builder.getOrCreate()
        self.sc = self.spark.sparkContext
        self.sc.setLogLevel("WARN")
        self.master_ui, self.timeout = args.spark_master_ui, args.timeout
        self.root = f"{args.spark_output_root.rstrip('/')}/{run_name}"
        self.dimension_uri = f"{self.root}/dimension"
        self.dimension = dimension

    def topology(self):
        with urlopen(f"{self.master_ui.rstrip('/')}/json/", timeout=self.timeout) as response:
            master = json.load(response)
        workers = [worker for worker in master["workers"] if worker["state"] == "ALIVE"]
        if not self.sc.master.startswith("spark://") or len({w["host"] for w in workers}) != 2:
            raise RuntimeError("Spark needs a standalone master and two distinct live worker hosts")
        if len(workers) != 2:
            raise RuntimeError("Spark needs exactly two live workers")
        # Four simultaneous tasks occupy both cores on each of the two workers.
        import socket

        def hostname(partition):
            next(partition)
            yield socket.gethostname()

        hosts = self.sc.parallelize([1, 2, 3, 4], 4).barrier().mapPartitions(hostname).collect()
        if len(set(hosts)) != 2:
            raise RuntimeError(f"Spark probe expected two executor hosts, observed {hosts}")
        jvm = self.sc._jvm
        return {"spark_version": self.spark.version, "master": self.sc.master, "workers": workers,
                "executor_hostnames": sorted(hosts), "application_id": self.sc.applicationId,
                "java": jvm.java.lang.System.getProperty("java.runtime.version"),
                "hadoop": jvm.org.apache.hadoop.util.VersionInfo.getVersion()}

    def prepare(self):
        self.spark.createDataFrame(self.dimension, DIM_SCHEMA).write.mode("error").parquet(self.dimension_uri)

    def close(self):
        self.spark.stop()

    def start_trial(self, name):
        self.fact_uri = f"{self.root}/{name}"

    def write(self, rows):
        data = [tuple(row[col] for col in SCHEMA) for row in rows]
        self.spark.createDataFrame(data, SQL_SCHEMA).write.mode("append").parquet(self.fact_uri)
        return len(data)

    def fact(self):
        return self.spark.read.schema(SQL_SCHEMA).parquet(self.fact_uri)

    def count(self):
        return self.fact().count()

    def point(self, key):
        rows = self.fact().where(f"id = {key}").collect()
        if len(rows) != 1:
            raise ValueError(f"Spark expected one row for key {key}, found {len(rows)}")
        return rows[0].asDict()

    def filter_projection(self, nation):
        rows = (self.fact().where(f"nation = {nation}").select("id", "cents")
                .orderBy("id").limit(FILTER_LIMIT).collect())
        return tuples(rows, "id", "cents")

    def grouped_aggregation(self):
        from pyspark.sql import functions as fn

        rows = self.fact().groupBy("nation").agg(fn.count("*").alias("n"),
                                                  fn.sum("cents").alias("total")).collect()
        return tuples(rows, "nation", "n", "total")

    def keyed_join(self):
        from pyspark.sql import functions as fn

        dimension = self.spark.read.schema(DIM_SCHEMA).parquet(self.dimension_uri)
        rows = (self.fact().join(dimension, on="nation").groupBy("name")
                .agg(fn.count("*").alias("n"), fn.sum("cents").alias("total")).collect())
        return tuples(rows, "name", "n", "total")


def timed(results, trial, engine, operation, check, execute, expected, *, units=None, repetition=None):
    record = {"trial": trial, "engine": engine, "operation": operation,
              "repetition": repetition, "started_at": now()}
    results["samples"].append(record)
    started = time.perf_counter_ns()
    try:
        actual = execute()
        record["wall_ns"] = time.perf_counter_ns() - started
        check(actual, expected)
    except Exception as error:
        record.setdefault("wall_ns", time.perf_counter_ns() - started)
        record.update(status="failed", error_type=type(error).__name__)
        raise
    record.update(status="verified", units=units or 1,
                  units_per_second=(units or 1) * 1_000_000_000 / record["wall_ns"])


def equal(actual, expected):
    if actual != expected:
        raise ValueError(f"Oracle expected {repr(expected)[:250]}, received {repr(actual)[:250]}")


def run_trial(args, results, trial, engine, backend, name, rows, expected, filter_nation):
    def measure(operation, execute, value, units=None, repetition=None):
        timed(results, trial, engine, operation, equal, execute, value, units=units, repetition=repetition)

    backend.start_trial(name)
    initial, append = rows[:args.rows], rows[args.rows:]
    measure("initial_write", lambda: backend.write(initial), len(initial), len(initial))
    equal(backend.count(), len(initial))
    equal(backend.point(initial[-1]["id"]), initial[-1])
    measure("append_write", lambda: backend.write(append), len(append), len(append))
    equal(backend.count(), len(rows))
    equal(backend.point(append[-1]["id"]), append[-1])

    reads = ["point_read", "filter_projection", "grouped_aggregation", "count"]
    expected["count"] = len(rows)
    if engine == "spark":
        reads.append("keyed_join")
    rng = random.Random(SEED + trial)
    for repetition in range(args.read_repeats):
        row = rows[rng.randrange(len(rows))]
        order = reads[:4]
        rng.shuffle(order)
        order.extend(reads[4:])
        for operation in order:
            if operation == "point_read":
                measure(operation, lambda: backend.point(row["id"]), row, repetition=repetition)
            elif operation == "filter_projection":
                measure(operation, lambda: backend.filter_projection(filter_nation),
                        expected[operation], repetition=repetition)
            else:
                measure(operation, getattr(backend, operation), expected[operation], repetition=repetition)


def settings(value):
    key, separator, content = value.partition("=")
    if not separator or not key.startswith("spark."):
        raise argparse.ArgumentTypeError("expected spark.property=value")
    return key, content


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nabedra-url", required=True)
    parser.add_argument("--nabedra-auth-file", type=Path, required=True)
    parser.add_argument("--nabedra-ca-file", type=Path)
    parser.add_argument("--spark-master", required=True)
    parser.add_argument("--spark-master-ui", required=True)
    parser.add_argument("--spark-output-root", required=True)
    parser.add_argument("--spark-jars")
    parser.add_argument("--spark-conf", type=settings, action="append", default=[])
    parser.add_argument("--supplier-jsonl", type=Path)
    parser.add_argument("--nation-jsonl", type=Path)
    parser.add_argument("--fixture-source")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--append-rows", type=int, default=1_000)
    parser.add_argument("--batch-size", type=int, default=1_000)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--read-repeats", type=int, default=5)
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    if min(args.rows, args.append_rows, args.batch_size, args.trials, args.read_repeats, args.timeout) < 1:
        parser.error("row counts, batch size, repeats, trials and timeout must be positive")
    if args.batch_size > 10_000:
        parser.error("Nabedra accepts at most 10,000 rows per batch")
    if not args.spark_master.startswith("spark://"):
        parser.error("the benchmark requires a Spark standalone master")
    if any((args.supplier_jsonl, args.nation_jsonl, args.fixture_source)) and not all(
        (args.supplier_jsonl, args.nation_jsonl, args.fixture_source)
    ):
        parser.error("external fixtures require --supplier-jsonl, --nation-jsonl and --fixture-source")
    return args


def write_results(path, results):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def summarize(samples):
    groups = defaultdict(list)
    for sample in samples:
        if sample["status"] == "verified":
            groups[(sample["engine"], sample["operation"])].append(sample)
    summary = []
    for (engine, operation), records in sorted(groups.items()):
        elapsed = sum(record["wall_ns"] for record in records)
        wall = [record["wall_ns"] / 1e6 for record in records]
        summary.append({"engine": engine, "operation": operation, "verified_samples": len(records),
                        "independent_trials": len({record["trial"] for record in records}),
                        "median_ms": median(wall), "min_ms": min(wall), "max_ms": max(wall),
                        "units_per_second": sum(record["units"] for record in records) * 1e9 / elapsed,
                        "unit": "rows" if operation.endswith("_write") else "queries"})
    return summary


def main():
    args = parse_args()
    run_name = f"bench_{uuid.uuid4().hex[:12]}"
    rows, dimension, digest = fixture(args.rows, args.append_rows, args.supplier_jsonl, args.nation_jsonl)
    filter_nation = rows[0]["nation"]
    expected = oracle(rows, dimension, filter_nation)
    results = {"run": run_name, "started_at": now(), "fixture": {
               "source": args.fixture_source or "seeded supplier/nation fixture", "seed": SEED, "sha256": digest,
               "initial_rows": args.rows, "append_rows": args.append_rows, "dimension_rows": len(dimension),
               "filter_nation": filter_nation, "filter_limit": FILTER_LIMIT},
               "client": {"host": platform.node(), "python": platform.python_version(),
                          "platform": platform.platform(), "concurrent_requests": 1},
               "settings": {"trials": args.trials, "read_repeats": args.read_repeats,
                            "nabedra_batch_rows": args.batch_size, "spark_output_root": args.spark_output_root,
                            "spark_conf_keys": [key for key, _ in args.spark_conf]},
               "timing": {"write": "Nabedra acknowledged HTTP insert_many batches or one Spark Parquet append job",
                          "read": "request start through Python result materialization and normalization",
                          "write_verification": "separate count and final-key read after each phase"},
               "unsupported": [{"engine": "nabedra", "operation": "keyed_join",
                                "reason": "Nabedra 0.4.0 exposes no native cross-table join"}],
               "topology": {}, "samples": []}
    backends = {}
    try:
        backends["nabedra"] = NabedraBackend(args)
        results["topology"]["nabedra"] = backends["nabedra"].topology()
        backends["spark"] = SparkBackend(args, dimension, run_name)
        results["topology"]["spark"] = backends["spark"].topology()
        backends["spark"].prepare()
        for trial in range(1, args.trials + 1):
            order = ("nabedra", "spark") if trial % 2 else ("spark", "nabedra")
            for engine in order:
                print(f"Trial {trial}/{args.trials} {engine}", flush=True)
                run_trial(args, results, trial, engine, backends[engine], f"{run_name}_{trial}", rows,
                          expected, filter_nation)
                write_results(args.output, results)
        results["status"] = "verified"
    except Exception as error:
        results.update(status="failed", error_type=type(error).__name__)
        raise
    finally:
        results["summary"] = summarize(results["samples"])
        results["finished_at"] = now()
        write_results(args.output, results)
        for backend in reversed(list(backends.values())):
            backend.close()


if __name__ == "__main__":
    main()
