#!/usr/bin/env python3.11
"""Pair GET and INSERT during real namespace generation reclamation."""

import argparse
from collections import Counter
from contextlib import closing
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import sqlite3
from statistics import median
import sys
import time
from urllib.request import urlopen

import olap_namespace_ab as common


REVISIONS = {
    "base": "e8d80dd5191ca58e163c632cbed418ca0b4bdeac",
    "head": "0e6c63ba2c86257d706589ee647ad39dc83ca846",
}
EXPECTED_METHOD = {"base": "maintenance", "head": "maintenance_batch"}
TABLES = 384
OPERATIONS = 128
MIN_GENERATION_PAGES = 128
LEAD_MS = 750
REMOVALS_PATH = "/benchmark/removals"


class RemovalHandler(common.CountingHandler):
    def __init__(self, *args, removals):
        self.removals = removals
        super().__init__(*args)

    def observe_version_deletes(self, requested, removed):
        super().observe_version_deletes(requested, removed)
        if removed:
            self.removals.append((time.monotonic_ns(), self.object_method(), removed))

    def do_GET(self):
        if self.path == REMOVALS_PATH:
            return self.reply(200, json.dumps(self.removals.copy()).encode())
        super().do_GET()


class Cluster(common.Cluster):
    store_script = __file__

    def removal_events(self):
        url = self.counter_url.removesuffix(common.COUNTERS_PATH) + REMOVALS_PATH
        with urlopen(url, timeout=5) as response:
            return json.load(response)

    def page_versions(self, generation):
        prefix = f"{self.namespace}table-control/namespace-pages/{generation}/"
        database = (self.root / "objects.sqlite").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(database, uri=True, timeout=2)) as observer:
            return set(observer.execute("SELECT key, generation FROM objects WHERE key >= ? AND key < ?",
                                        (prefix, prefix[:-1] + "0")))


def foreground(wire, table, rows, workload):
    if workload == "get":
        rng = random.Random(common.SEED)
        return [partial(wire.get, table, rows[rng.randrange(len(rows))])
                for _ in range(common.WARMUP + OPERATIONS)]

    def insert(row):
        elapsed, data = wire("table.insert", {"table_id": table, "row": row})
        assert data is None, data
        return elapsed

    return [partial(insert, common.sample_row(key))
            for key in range(len(rows), len(rows) + common.WARMUP + OPERATIONS)]


def measure(cluster, stages, workload, side):
    wire = common.Wire(cluster, "decimal")
    with common.phase(cluster, stages, "cold_start"):
        cluster.start()
    initial = cluster.read_object("catalog.json")
    with common.phase(cluster, stages, "seed"):
        members, table, rows = common.seed_namespace(wire, TABLES)
    calls = foreground(wire, table, rows, workload)
    for call in calls[:common.WARMUP]:
        call()
    before = cluster.read_object("catalog.json")
    generation = before["generation"]
    deadline_ms = before["generation_deadline"]
    versions_before = cluster.page_versions(generation)
    overlap = stages["overlap"] = {
        "generation_before": generation,
        "generation_deadline_ms": deadline_ms,
        "page_versions_before": len(versions_before),
        "expected_method": EXPECTED_METHOD[side],
    }
    if generation != initial["generation"] or len(versions_before) < MIN_GENERATION_PAGES:
        raise ValueError(f"{workload}: first generation changed during seed or had too few pages: {overlap}")
    wait_ms = deadline_ms - LEAD_MS - time.time_ns() // 1_000_000
    overlap["untimed_wait_ms"] = wait_ms
    if wait_ms < 0:
        raise ValueError(f"{workload}: seed and warmup missed the measurement start: {overlap}")
    time.sleep(wait_ms / 1000)
    with common.phase(cluster, stages, workload) as samples:
        samples[workload] = []
        overlap["lead_ms"] = deadline_ms - time.time_ns() // 1_000_000
        if overlap["lead_ms"] <= 0:
            raise ValueError(f"{workload}: rollover preceded the request window: {overlap}")
        started = time.monotonic_ns()
        for call in calls[common.WARMUP:]:
            samples[workload].append(call())
        ended = time.monotonic_ns()

    events = [event for event in cluster.removal_events() if started <= event[0] <= ended]
    removed = Counter()
    for _, method, versions in events:
        removed[method] += versions
    after = cluster.read_object("catalog.json")
    missing_versions = versions_before - cluster.page_versions(generation)
    overlap.update(generation_after=after["generation"], page_versions_removed=len(missing_versions),
                   removals_during_requests=dict(removed), events=events,
                   request_window_ns=[started, ended])
    if (after["generation"] == generation or not removed[EXPECTED_METHOD[side]]
            or len(missing_versions) < removed.total()):
        raise ValueError(f"{workload}: unverified sealed-generation deletion overlap: {overlap}")

    expected_rows = len(rows) + (len(calls) if workload == "insert" else 0)
    wire.membership(members)
    wire.rows(table, expected_rows)


def run(args):
    if sys.platform != "linux" or args.revision != REVISIONS[args.side]:
        raise ValueError(f"the active-cleanup benchmark requires Linux and {args.side} {REVISIONS[args.side]}")
    evidence = {"side": args.side, "revision": args.revision, "started_monotonic_ns": time.monotonic_ns(),
                "harness_revision": os.environ.get("NABEDRA_PERF_FIXTURE_SHA"),
                "host": common.host_config(), "tables": TABLES, "rows": common.SEED_ROWS,
                "seed": common.SEED, "warmup_operations": common.WARMUP, "operations": OPERATIONS,
                "worker_resources": common.WORKER_RESOURCES, "correct": False, "workloads": {}}
    with args.binary.open("rb") as binary:
        evidence["binary_sha256"] = hashlib.file_digest(binary, "sha256").hexdigest()
    archive = Path(args.archive) / args.work.name if args.archive else None
    if archive:
        archive.mkdir(parents=True)
    try:
        for workload in ("get", "insert"):
            stages = evidence["workloads"][workload] = {}
            cluster = Cluster(args.binary, args.work / workload)
            try:
                measure(cluster, stages, workload, args.side)
            except Exception:
                if archive and cluster.root.exists():
                    for log in cluster.root.glob("*.log"):
                        shutil.copyfile(log, archive / f"{workload}-{log.name}")
                raise
            finally:
                cluster.close()
        evidence["correct"] = True
        for workload, stages in evidence["workloads"].items():
            for metric, value in stages[workload]["percentiles"][workload].items():
                print(f"{workload}.{metric}={value:.9f}")
    finally:
        if archive:
            (archive / "trial.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")


def summary(output):
    trials = [json.loads(path.read_text(encoding="utf-8")) for path in (output / "trials").glob("*/trial.json")]
    trials.sort(key=lambda trial: trial["started_monotonic_ns"])
    print("\n### OLAP namespace workloads during active cleanup\n")
    passed = sum(trial["correct"] for trial in trials)
    print(f"{passed}/{len(trials)} archived trials verified both workloads and their cleanup overlap.")
    if not (output / "results.json").is_file():
        print("The paired runner did not complete. See the partial trials and A/B log.")
        return
    result = json.loads((output / "results.json").read_text(encoding="utf-8"))
    measured = trials[result["spec"]["warmup"] * 2:]
    assert len(measured) == result["spec"]["rounds"] * 2 and passed == len(trials)
    assert all(trial["host"] == measured[0]["host"] for trial in measured)
    print(f"Runner CPU {result['cpu_model']}. Values are medians across measured trials unless noted.\n")
    print("| Side | Workload | Samples | p50 / p95 / p99 ms | Goodput ops/s | "
          "Delete OK (single / batch) | Minimum in-window removals | CPU s | Sampled peak RSS MiB |")
    print("| --- | --- | ---: | --- | ---: | --- | ---: | ---: | ---: |")
    for side in REVISIONS:
        for workload in ("get", "insert"):
            stages = [trial["workloads"][workload] for trial in measured if trial["side"] == side]
            records = [stage[workload] for stage in stages]
            removed = min(sum(stage["overlap"]["removals_during_requests"].values()) for stage in stages)
            samples = sum(item["operations"] for item in records)
            latencies = " / ".join(f"{value:.2f}" for value in common.trial_metrics(records, workload).values())
            goodput = median(item["goodput_ops_per_s"] for item in records)
            methods = ("response:maintenance:204", "response:maintenance_batch:204")
            deletes = " / ".join(f"{median(item['object_traffic'].get(method, 0) for item in records):g}"
                                 for method in methods)
            cpu = median(sum(item["resources"]["cpu_seconds"].values()) for item in records)
            rss = median(item["resources"]["sampled_total_peak_rss_kib"] for item in records) / 1024
            print(f"| {side} | {workload} | {samples} | {latencies} | {goodput:.2f} | {deletes} | "
                  f"{removed} | {cpu:.2f} | {rss:.2f} |")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    store = commands.add_parser("store", help=argparse.SUPPRESS)
    store.add_argument("database", type=Path)
    trial = commands.add_parser("trial")
    trial.add_argument("--binary", required=True, type=Path)
    trial.add_argument("--work", required=True, type=Path)
    trial.add_argument("--side", required=True, choices=REVISIONS)
    trial.add_argument("--revision", required=True)
    trial.add_argument("--archive", default=os.environ.get("NABEDRA_PERF_EVIDENCE"))
    report = commands.add_parser("summary")
    report.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.command == "store":
        common.serve_store(args.database, partial(RemovalHandler, removals=[]))
    elif args.command == "summary":
        summary(args.output)
    else:
        run(args)


if __name__ == "__main__":
    main()
