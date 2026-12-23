#!/usr/bin/env python3.11
"""Measure fixed two-worker OLAP operations for the paired namespace benchmark."""

import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import re
import shutil
import signal
from statistics import median
import sys
import threading
import time
import uuid
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "orm/python/src"))

import local_store
from acceptance_nodes import announcement, call
from acceptance_scheduler import wait_for
from realenv.rel_e2e_olap import LocalCluster, STORE_TOKEN, TOKEN


LEGACY_SHA = "1489baea10e618b6f4c543e07088ca0d00f643b5"
SEED = 20261202
SCHEMA = {"id": "int64", "value": "utf8"}
TABLE = {"schema": SCHEMA, "key": "id", "format": "parquet"}
PARTITION_SIZE = "16 KiB"
WORKER_RESOURCES = {
    "max_threads": 2, "memory_limit_bytes": 3 << 30,
    "task_memory_limit_bytes": 256 << 20, "control_memory_reserve_bytes": 256 << 20,
}
COUNTERS_PATH = "/benchmark/counters"
MAINTENANCE_METHODS = {
    local_store.MAINTENANCE_PATH: "maintenance",
    local_store.DELETE_BATCH_PATH: "maintenance_batch",
    local_store.DELETE_BATCH_CAPABILITY_PATH: "maintenance_capability",
}
SAMPLE_SECONDS = .025
NAMESPACES = {"small": 8, "large": 384}
SEED_ROWS = 512
WARMUP = 8
OPS = {"count": 100, "get": 100, "insert": 100, "ddl": 100}


class CountingHandler(local_store.Handler):
    version_deletes = None

    def object_method(self):
        if self.path.startswith("/v1/objects/"):
            return self.command.lower()
        return MAINTENANCE_METHODS.get(self.path)

    def parse_request(self):
        parsed = super().parse_request()
        if parsed and (method := self.object_method()):
            with self.server.counter_lock:
                self.server.counters[f"attempt:{method}"] += 1
        return parsed

    def do_GET(self):
        if self.path == COUNTERS_PATH:
            with self.server.counter_lock:
                body = json.dumps(self.server.counters).encode()
            return super().reply(200, body)
        super().do_GET()

    def observe_version_deletes(self, requested, removed):
        self.version_deletes = requested, removed

    def reply(self, status, body=b"", etag=None, content_type=None, capability=None):
        if hasattr(self, "path") and (method := self.object_method()):
            with self.server.counter_lock:
                self.server.counters[f"response:{method}:{status}"] += 1
                if status == 204 and self.version_deletes is not None:
                    requested, removed = self.version_deletes
                    self.version_deletes = None
                    self.server.counters[f"versions_requested:{method}"] += requested
                    self.server.counters[f"versions_removed:{method}"] += removed
        super().reply(status, body, etag, content_type, capability)


def serve_store(path, handler=CountingHandler):
    local_store.initialize(path)
    with local_store.StoreServer(("127.0.0.1", 0), path, STORE_TOKEN, namespace="customer/") as store:
        store.RequestHandlerClass = handler
        store.counters = Counter()
        store.counter_lock = threading.Lock()

        def stop(*_):
            store.stopping.set()

        signal.signal(signal.SIGTERM, stop)
        host, port = store.server_address
        print(json.dumps({"host": host, "port": port}), flush=True)
        while not store.stopping.is_set():
            store.handle_request()


class Cluster(LocalCluster):
    store_script = __file__

    def __init__(self, binary, root):
        super().__init__(binary, root, count=2, partition_size=PARTITION_SIZE)
        self.template["resources"] = WORKER_RESOURCES

    def start_store(self):
        self.env["TOKIO_WORKER_THREADS"] = "2"
        self.store = self.spawn(sys.executable, self.store_script, "store", str(self.root / "objects.sqlite"))
        address = announcement(self.store)
        self.counter_url = f"http://{address['host']}:{address['port']}{COUNTERS_PATH}"
        return address

    def counters(self):
        if not hasattr(self, "counter_url"):
            return Counter()
        with urlopen(self.counter_url, timeout=5) as response:
            return Counter(json.load(response))

    def wait_ready(self):
        def ready():
            try:
                return call(self.url, "table.list", {}, TOKEN)[0] == 200
            except OSError:
                return False

        wait_for(ready, "workers did not accept table.list", 45)

    def processes(self):
        return {
            "driver": os.getpid(),
            "coordinator": self.api.pid if hasattr(self, "api") else None,
            "store": self.store.pid if self.store else None,
            **{f"worker{index}": process.pid for index, process in self.workers.copy().items()},
        }


class Wire:
    def __init__(self, cluster, count_wire):
        self.cluster = cluster
        self.count_wire = count_wire
        self.ids = random.Random(SEED)

    def __call__(self, operation, payload):
        request_id = str(uuid.UUID(int=self.ids.getrandbits(128), version=4))
        started = time.perf_counter_ns()
        status, response = call(self.cluster.url, operation, payload, TOKEN, request_id)
        elapsed_ms = (time.perf_counter_ns() - started) / 1e6
        assert status == 200 and response["request_id"] == request_id, (operation, status, response)
        return elapsed_ms, response["data"]

    def create(self, name):
        elapsed, descriptor = self("table.create", {"name": name, **TABLE})
        assert descriptor["name"] == name
        assert all(descriptor[field] == expected for field, expected in TABLE.items()), descriptor
        table_id = descriptor["id"]
        assert str(uuid.UUID(table_id)) == table_id
        return elapsed, table_id

    def count(self, table, expected):
        elapsed, count = self("query.count", {"plan": plan(table)})
        value = expected if self.count_wire == "number" else str(expected)
        assert type(count) is type(value) and count == value, (count, value)
        return elapsed

    def get(self, table, row):
        elapsed, actual = self("table.get", {"table_id": table, "key": row["id"]})
        assert actual == row, (actual, row)
        return elapsed

    def membership(self, expected):
        _, descriptors = self("table.list", {})
        assert len(descriptors) == len(expected)
        assert {item["name"]: item["id"] for item in descriptors} == expected

    def rows(self, table, count):
        self.count(table, count)
        _, actual = self("query.collect", {"plan": plan(table)})
        names = [name for name, _type in actual["columns"]]
        found = [dict(zip(names, row)) for row in zip(*actual["values"])]
        assert actual["next"] is None
        assert sorted(found, key=lambda row: row["id"]) == [sample_row(i) for i in range(count)]


def plan(table):
    return {"version": 2, "from": {"table": table}, "steps": []}


def sample_row(key):
    # 96 printable bytes; varied by key and reproducible across revisions.
    return {"id": key, "value": (hashlib.sha256(str(key).encode()).hexdigest() * 2)[:96]}


def process_sample(pid):
    try:
        status = Path(f"/proc/{pid}/status").read_text()
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except (FileNotFoundError, ProcessLookupError):
        return None
    fields = dict(line.split(":", 1) for line in status.splitlines())
    if "VmRSS" not in fields:
        return None
    cpu = (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")
    return {"pid": pid, "rss_kib": int(fields["VmRSS"].split()[0]),
            "hwm_kib": int(fields["VmHWM"].split()[0]), "cpu_seconds": cpu}


class Resources:
    def __init__(self, cluster):
        self.cluster = cluster
        self.stop = threading.Event()
        self.peak_rss_kib = Counter()
        self.cluster_peak_rss_kib = 0
        self.samples = 0

    def sample(self):
        snapshot = {}
        for role, pid in self.cluster.processes().items():
            sample = process_sample(pid) if pid else None
            if sample:
                snapshot[role] = sample
                self.peak_rss_kib[role] = max(self.peak_rss_kib[role], sample["rss_kib"])
        self.samples += 1
        self.cluster_peak_rss_kib = max(self.cluster_peak_rss_kib,
                                        sum(item["rss_kib"] for item in snapshot.values()))
        return snapshot

    def monitor(self):
        while not self.stop.wait(SAMPLE_SECONDS):
            self.sample()

    def __enter__(self):
        self.before = self.sample()
        self.thread = threading.Thread(target=self.monitor)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()
        self.after = self.sample()

    def result(self):
        cpu = {}
        for role, item in self.after.items():
            original = self.before.get(role, {})
            previous = original["cpu_seconds"] if original.get("pid") == item["pid"] else 0
            cpu[role] = item["cpu_seconds"] - previous
        return {"samples": self.samples, "endpoints": {"start": self.before, "end": self.after},
                "sampled_peak_rss_kib": dict(self.peak_rss_kib),
                "sampled_total_peak_rss_kib": self.cluster_peak_rss_kib, "cpu_seconds": cpu}


def quantile(values, q):
    return sorted(values)[math.ceil(len(values) * q) - 1]


def percentiles(values):
    return {"p50_ms": median(values), "p95_ms": quantile(values, .95), "p99_ms": quantile(values, .99)}


@contextmanager
def phase(cluster, stages, name):
    record = {"errors": 0, "latencies_ms": {}}
    stages[name] = record
    start_counts = cluster.counters()
    resources = Resources(cluster)
    try:
        with resources:
            started = time.perf_counter()
            try:
                yield record["latencies_ms"]
            finally:
                record["elapsed_seconds"] = time.perf_counter() - started
    except Exception:
        record["errors"] += 1
        raise
    finally:
        record["resources"] = resources.result()
        record["operations"] = sum(len(latencies) for latencies in record["latencies_ms"].values())
        if record["operations"]:
            record["goodput_ops_per_s"] = record["operations"] / record["elapsed_seconds"]
            record["percentiles"] = {op: percentiles(latencies)
                                     for op, latencies in record["latencies_ms"].items() if latencies}
    record["object_traffic"] = dict(cluster.counters() - start_counts)


def seed_namespace(wire, namespace_size):
    members = {}
    for index in range(namespace_size):
        name = f"fixture_{index:04d}_" + "x" * 50
        _, members[name] = wire.create(name)
    table = next(iter(members.values()))
    rows = [sample_row(i) for i in range(SEED_ROWS)]
    _, inserted = wire("table.insert_many", {"table_id": table, "rows": rows})
    assert type(inserted) is int and inserted == SEED_ROWS, inserted
    wire.membership(members)
    wire.rows(table, SEED_ROWS)
    return members, table, rows


def benchmark(cluster, stages, namespace_size, count_wire):
    wire = Wire(cluster, count_wire)
    with phase(cluster, stages, "cold_start"):
        cluster.start()
    with phase(cluster, stages, "seed"):
        members, table, rows = seed_namespace(wire, namespace_size)

    rng = random.Random(SEED)
    keys = [rng.randrange(SEED_ROWS) for _ in range(OPS["get"] + WARMUP)]
    for _ in range(WARMUP):
        wire.count(table, SEED_ROWS)
    with phase(cluster, stages, "count") as samples:
        samples["count"] = []
        for _ in range(OPS["count"]):
            samples["count"].append(wire.count(table, SEED_ROWS))
    for key in keys[:WARMUP]:
        wire.get(table, rows[key])
    with phase(cluster, stages, "get") as samples:
        samples["get"] = []
        for key in keys[WARMUP:]:
            samples["get"].append(wire.get(table, rows[key]))

    def insert(row):
        elapsed, result = wire("table.insert", {"table_id": table, "row": row})
        assert result is None, result
        return elapsed

    new_rows = [sample_row(SEED_ROWS + i) for i in range(OPS["insert"] + WARMUP)]
    for row in new_rows[:WARMUP]:
        insert(row)
    with phase(cluster, stages, "insert") as samples:
        samples["insert"] = []
        for row in new_rows[WARMUP:]:
            samples["insert"].append(insert(row))
    row_count = SEED_ROWS + len(new_rows)
    wire.rows(table, row_count)

    retired = set(members.values())

    def create_drop():
        created, replacement = wire.create("temporary_fixture_table")
        assert replacement not in retired, replacement
        retired.add(replacement)
        dropped, result = wire("table.drop", {"table_id": replacement})
        assert result is None, result
        return created, dropped

    for _ in range(WARMUP):
        create_drop()
    with phase(cluster, stages, "ddl") as samples:
        samples.update(create=[], drop=[])
        for _ in range(OPS["ddl"]):
            created, dropped = create_drop()
            samples["create"].append(created)
            samples["drop"].append(dropped)
    wire.membership(members)

    with phase(cluster, stages, "shutdown"):
        for index in range(cluster.count):
            cluster.stop_worker(index)
        cluster.api.kill()
        cluster.api.wait(timeout=10)
    with phase(cluster, stages, "recovery") as samples:
        started = time.perf_counter_ns()
        cluster.start_api(cold=True)
        takeover_ms = (time.perf_counter_ns() - started) / 1e6
        for index in range(cluster.count):
            cluster.start_worker(index)
        wire.count(table, row_count)
        wire.get(table, new_rows[-1])
        samples["recovery"] = [(time.perf_counter_ns() - started) / 1e6]
    recovery = stages["recovery"]
    recovery["coordinator_takeover_ms"] = takeover_ms
    recovery["coordinator_peak_rss_kib"] = recovery["resources"]["endpoints"]["end"]["coordinator"]["hwm_kib"]
    wire.membership(members)
    wire.rows(table, row_count)


def host_config():
    affinity = sorted(os.sched_getaffinity(0))[:4]
    os.sched_setaffinity(0, affinity)
    cgroup = {}
    for setting in ("cpu.max", "memory.max"):
        path = Path("/sys/fs/cgroup") / setting
        if path.is_file():
            cgroup[setting] = path.read_text().strip()
    return {"platform": platform.platform(), "cpus": affinity, "cgroup": cgroup,
            "host_memory_bytes": os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")}


def run(args):
    if sys.platform != "linux":
        raise ValueError("the two-worker benchmark requires Linux and procfs")
    if args.revision and not re.fullmatch(r"[a-f0-9]{40}", args.revision):
        raise ValueError("the benchmark revision must be a full Git SHA")
    count_wire = args.count_wire or ("number" if args.revision == LEGACY_SHA else "decimal")
    evidence = {"side": args.side, "revision": args.revision, "count_wire": count_wire,
                "harness_revision": os.environ.get("NABEDRA_PERF_FIXTURE_SHA"),
                "python": platform.python_version(),
                "started_monotonic_ns": time.monotonic_ns(),
                "binary_sha256": None, "host": host_config(),
                "seed": SEED, "seed_rows": SEED_ROWS, "warmup_operations": WARMUP,
                "workers": 2, "partition_size": PARTITION_SIZE, "worker_resources": WORKER_RESOURCES,
                "operation_counts": OPS, "rss_sample_seconds": SAMPLE_SECONDS,
                "store": "conditional HTTP, SQLite rollback journal and synchronous=FULL",
                "version_delete_counters": hasattr(local_store.Handler, "observe_version_deletes"),
                "namespaces": {}, "correct": False}
    with args.binary.open("rb") as binary:
        evidence["binary_sha256"] = hashlib.file_digest(binary, "sha256").hexdigest()
    archive = Path(args.archive) / args.work.name if args.archive else None
    if archive:
        archive.mkdir(parents=True)
    try:
        for name, namespace_size in NAMESPACES.items():
            stages = {}
            evidence["namespaces"][name] = {"tables": namespace_size, "stages": stages}
            cluster = Cluster(args.binary, args.work / name)
            try:
                print(f"{args.side} {name}: {namespace_size} tables, {count_wire} COUNT wire", flush=True)
                benchmark(cluster, stages, namespace_size, count_wire)
            except Exception:
                if archive and cluster.root.exists():
                    for log in cluster.root.glob("*.log"):
                        shutil.copyfile(log, archive / f"{name}-{log.name}")
                raise
            finally:
                cluster.close()
        evidence["correct"] = True
        for name, namespace in evidence["namespaces"].items():
            for record in namespace["stages"].values():
                for op, values in record.get("percentiles", {}).items():
                    for metric, value in values.items():
                        print(f"{name}.{op}.{metric}={value:.9f}")
    finally:
        if archive:
            (archive / "trial.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")


def trial_metrics(records, operation):
    if operation == "recovery":
        return percentiles([stage["latencies_ms"][operation][0] for stage in records])
    return {key: median(stage["percentiles"][operation][key] for stage in records)
            for key in ("p50_ms", "p95_ms", "p99_ms")}


def maintenance_stats(traffic):
    return [
        traffic.get("response:maintenance:204", 0),
        traffic.get("response:maintenance_batch:204", 0),
        traffic.get("versions_requested:maintenance_batch", 0),
        sum(traffic.get(f"versions_removed:{method}", 0)
            for method in ("maintenance", "maintenance_batch")),
        sum(traffic.get(f"versions_requested:{method}", 0) - traffic.get(f"versions_removed:{method}", 0)
            for method in ("maintenance", "maintenance_batch")),
    ]


def summary(output):
    trials = [json.loads(path.read_text(encoding="utf-8")) for path in (output / "trials").glob("*/trial.json")]
    trials.sort(key=lambda trial: trial["started_monotonic_ns"])
    print("\n### OLAP namespace workloads\n")
    passed = sum(trial["correct"] for trial in trials)
    print(f"{passed}/{len(trials)} archived trials passed the row, count, UUID and membership oracles.")
    if not (output / "results.json").is_file():
        print("The paired runner did not complete. See the trial artifacts and log.")
        return
    result = json.loads((output / "results.json").read_text(encoding="utf-8"))
    measured = trials[result["spec"]["warmup"] * 2:]
    assert len(measured) == result["spec"]["rounds"] * 2 and passed == len(trials)
    assert all(trial["host"] == measured[0]["host"] for trial in measured)
    print(f"Median of measured trials unless noted. Each side ran {result['spec']['rounds']} trials.")
    print("Recovery latency uses one observation per trial. Its tail percentiles use nearest ranks across trials.")
    print("RSS is the sampled total for driver, coordinator, workers and store. Recovery also has coordinator VmHWM.\n")
    print("| Namespace | Side | Workload | Samples | p50 / p95 / p99 ms | Goodput ops/s | "
          "Object GET / PUT / maintenance | CPU s | Peak RSS MiB | Recovery API peak MiB |")
    print("| --- | --- | --- | ---: | --- | ---: | --- | ---: | ---: | ---: |")
    maintenance_rows = []
    have_delete_counters = all(trial.get("version_delete_counters") for trial in measured)
    for name in NAMESPACES:
        for side in ("base", "head"):
            namespaces = [trial["namespaces"][name] for trial in measured if trial["side"] == side]
            tables = namespaces[0]["tables"]
            for op in ("count", "get", "insert", "create", "drop", "recovery"):
                stage = "ddl" if op in ("create", "drop") else op
                records = [namespace["stages"][stage] for namespace in namespaces]
                samples = sum(len(item["latencies_ms"][op]) for item in records)
                quantiles = " / ".join(f"{value:.2f}" for value in trial_metrics(records, op).values())
                goodput = median(item["goodput_ops_per_s"] for item in records)
                traffic = [item["object_traffic"] for item in records]
                get_requests = median(item.get("attempt:get", 0) for item in traffic)
                put_requests = median(item.get("attempt:put", 0) for item in traffic)
                maintenance_requests = median(
                    sum(item.get(f"attempt:{method}", 0) for method in MAINTENANCE_METHODS.values())
                    for item in traffic
                )
                requests = f"{get_requests:g} / {put_requests:g} / {maintenance_requests:g}"
                cpu = median(sum(item["resources"]["cpu_seconds"].values()) for item in records)
                rss = median(item["resources"]["sampled_total_peak_rss_kib"] for item in records) / 1024
                api = (f"{median(item['coordinator_peak_rss_kib'] for item in records) / 1024:.2f}"
                       if op == "recovery" else "—")
                label = f"{op} (DDL pair)" if stage == "ddl" else op
                print(f"| {tables} | {side} | {label} | {samples} | {quantiles} | "
                      f"{goodput:.2f} | {requests} | {cpu:.2f} | {rss:.2f} | {api} |")
                if have_delete_counters and op != "drop":
                    deletes = " | ".join(f"{median(values):g}" for values in zip(*map(maintenance_stats, traffic)))
                    maintenance_rows.append(f"| {tables} | {side} | {stage} | {deletes} |")
    print("\nCREATE and DROP have individual latencies and share goodput and resource totals for the alternating DDL phase.")
    if maintenance_rows:
        print("\nMaintenance attempts include both delete routes, legacy listings, and capability probes. "
              "The table below counts successful delete responses and the requested versions they covered. "
              "Stale or absent versions are counted as no-ops.\n")
        print("| Namespace | Side | Phase | Single delete OK | Batch delete OK | "
              "Versions requested in batches | Versions removed | No-op versions |")
        print("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |")
        print("\n".join(maintenance_rows))
    print("\n| Namespace | Side | Initial cold start s | Seed and validation s | Coordinator takeover s |")
    print("| --- | --- | ---: | ---: | ---: |")
    for name in NAMESPACES:
        for side in ("base", "head"):
            namespaces = [trial["namespaces"][name] for trial in measured if trial["side"] == side]
            startup = median(item["stages"]["cold_start"]["elapsed_seconds"] for item in namespaces)
            seed = median(item["stages"]["seed"]["elapsed_seconds"] for item in namespaces)
            takeover = median(item["stages"]["recovery"]["coordinator_takeover_ms"] for item in namespaces) / 1000
            print(f"| {namespaces[0]['tables']} | {side} | {startup:.2f} | {seed:.2f} | {takeover:.2f} |")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    store = commands.add_parser("store", help=argparse.SUPPRESS)
    store.add_argument("database", type=Path)
    trial = commands.add_parser("trial")
    trial.add_argument("--binary", required=True, type=Path)
    trial.add_argument("--work", required=True, type=Path)
    trial.add_argument("--side", required=True, choices=["base", "head"])
    trial.add_argument("--revision", required=True)
    trial.add_argument("--count-wire", choices=["number", "decimal"])
    trial.add_argument("--archive", default=os.environ.get("NABEDRA_PERF_EVIDENCE"))
    report = commands.add_parser("summary")
    report.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.command == "store":
        serve_store(args.database)
    elif args.command == "summary":
        summary(args.output)
    else:
        run(args)


if __name__ == "__main__":
    main()
