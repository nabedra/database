#!/usr/bin/env python3
"""Measure a Nabedra SDK-assisted supplier–nation join after the paired run."""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
from pathlib import Path
import time
import uuid

from benchmark_three_vm import (
    NabedraBackend, equal, fixture, oracle, summarize, timed, tuples, write_results,
)


def sdk_join(fact, dimension, agg):
    facts_by_nation = (fact.group_by("nation")
                       .aggregate(n=agg.count(), total=agg.sum("cents")).collect())
    names_by_nation = {
        row["nation"]: row["name"]
        for row in dimension.query().select("nation", "name").collect()
    }
    joined = defaultdict(lambda: [0, 0])
    for row in facts_by_nation:
        counts = joined[names_by_nation[row["nation"]]]
        counts[0] += row["n"]
        counts[1] += row["total"]
    return sorted((name, *counts) for name, counts in joined.items())


def probe_workers(backend, fact):
    def group_repeatedly():
        for _ in range(5):
            fact.group_by("nation").aggregate(n=backend.agg.count(), total=backend.agg.sum("cents")).collect()

    peaks = defaultdict(lambda: {"running_operations": 0, "running_partitions": 0})
    polls = 0
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(group_repeatedly)
        while not future.done():
            started = time.monotonic()
            for node in backend.cluster.status()["nodes"]:
                peak = peaks[node["node_id"]]
                for key in peak:
                    peak[key] = max(peak[key], node[key])
            polls += 1
            time.sleep(max(0, 0.1 - (time.monotonic() - started)))
        future.result()
    return {"polls": polls, "node_peak_activity": dict(peaks),
            "observed_active_node_ids": sorted(node_id for node_id, peak in peaks.items() if any(peak.values()))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--paired-results", type=Path, required=True)
    parser.add_argument("--supplier-jsonl", type=Path, required=True)
    parser.add_argument("--nation-jsonl", type=Path, required=True)
    parser.add_argument("--nabedra-url", required=True)
    parser.add_argument("--nabedra-auth-file", type=Path, required=True)
    parser.add_argument("--nabedra-ca-file", type=Path)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--probe-workers", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if min(args.timeout, args.repeats) < 1:
        parser.error("timeout and repeats must be positive")

    paired = json.loads(args.paired_results.read_text(encoding="utf-8"))
    if paired.get("status") != "verified" or not paired.get("finished_at"):
        parser.error("paired run must have reached verified completion")
    if args.output.resolve() == args.paired_results.resolve():
        parser.error("choose a separate output path for the supplemental results")
    row_counts = paired["fixture"]
    rows, dimension_rows, digest = fixture(
        row_counts["initial_rows"], row_counts["append_rows"], args.supplier_jsonl, args.nation_jsonl,
    )
    equal(digest, row_counts["sha256"])
    expected = oracle(rows, dimension_rows, row_counts["filter_nation"])["keyed_join"]
    trials = range(1, paired["settings"]["trials"] + 1)
    verified_appends = {
        sample["trial"] for sample in paired["samples"]
        if sample["engine"] == "nabedra" and sample["operation"] == "append_write"
        and sample["status"] == "verified"
    }
    equal(verified_appends, set(trials))

    dimension_name = f'{paired["run"]}_dimension_{uuid.uuid4().hex[:8]}'
    results = {
        "paired_run": paired["run"],
        "started_at": datetime.now().astimezone().isoformat(),
        "fixture": row_counts,
        "workload": "SDK-assisted supplier–nation join",
        "timing": "Python wall time for Nabedra fact GROUP BY and dimension scan via the SDK, "
                  "then client hash lookup, aggregation by nation name and result normalization",
        "setup_excluded": "SDK connection, table resolution, dimension creation and insertion, and oracle comparison",
        "dimension_table": dimension_name,
        "concurrent_requests": 1,
        "repetitions_per_table": args.repeats,
        "oracle_groups": len(expected),
        "samples": [],
    }
    args.batch_size = paired["settings"]["nabedra_batch_rows"]
    backend = NabedraBackend(args)
    try:
        topology = backend.topology()
        equal(topology["sdk_version"], "0.4.0")
        equal(topology["status"]["cluster_id"], paired["topology"]["nabedra"]["status"]["cluster_id"])
        results["topology"] = topology
        dimension = backend.database.create_table(dimension_name, {"nation": int, "name": str}, key="nation")
        inserted = dimension.insert_many([dict(nation=key, name=name) for key, name in dimension_rows])
        equal(inserted, len(dimension_rows))
        equal(tuples(dimension.query().select("nation", "name").collect(), "nation", "name"), dimension_rows)

        for trial in trials:
            fact = backend.database.table(f'{paired["run"]}_{trial}')
            for repetition in range(args.repeats):
                timed(
                    results, trial, "nabedra_sdk_assisted", "keyed_join", equal,
                    lambda: sdk_join(fact, dimension, backend.agg), expected, repetition=repetition,
                )
        results["status"] = "verified"
        if args.probe_workers:
            try:
                results["untimed_worker_probe"] = probe_workers(backend, fact)
            except Exception as error:
                results["untimed_worker_probe"] = {"error_type": type(error).__name__}
    except Exception as error:
        results.update(status="failed", error_type=type(error).__name__)
        raise
    finally:
        results["finished_at"] = datetime.now().astimezone().isoformat()
        results["summary"] = summarize(results["samples"])
        write_results(args.output, results)
        backend.close()


if __name__ == "__main__":
    main()
