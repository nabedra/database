#!/usr/bin/env python3.11
"""Enforce the supervised OLAP dashboard release threshold."""
import argparse
import json
from pathlib import Path
import subprocess
import sys


READS = {"count", "point", "receipt", "top"}
MIN_SUCCESS_RATE = 0.99
MAX_P95_MS = 10_000


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--seconds", type=int, default=120)
    args = parser.parse_args()
    command = [
        sys.executable, "-u", str(Path(__file__).with_name("rel_e2e_olap.py")), "dashboard",
        "--binary", str(args.binary), "--directory", str(args.directory),
        "--workers", str(args.workers), "--readers", "24", "--writers", "3",
        "--rows", str(args.rows), "--seconds", str(args.seconds),
    ]
    summary = None
    with subprocess.Popen(command, text=True, stdout=subprocess.PIPE) as workload:
        for line in workload.stdout:
            print(line, end="", flush=True)
            if line.startswith("{"):
                record = json.loads(line)
                if record.get("case") == "dashboard-summary":
                    summary = record
        if workload.wait() != 0 or summary is None:
            sys.exit("Dashboard workload failed to complete and verify its row model")

    successful = {kind: stats for kind, stats in summary["successes"].items() if kind in READS}
    failures = [error for error in summary["failures"] if error["operation"] in READS]
    successes = sum(stats["responses"] for stats in successful.values())
    failed = sum(error["count"] for error in failures)
    unknown = sum(error["count"] for error in failures if error["code"] == "outcome_unknown")
    rate = successes / (successes + failed) if successes + failed else 0.0
    p95 = {kind: stats["ms"]["p95"] for kind, stats in successful.items()}
    print(f"Dashboard reads: {successes} succeeded, {failed} failed, rate {rate:.2%}, "
          f"{unknown} unknown. Successful p95 ms by operation: {p95}", flush=True)
    if successful.keys() != READS or not summary["writes"].get("insert"):
        sys.exit("Expected successful samples for every read and at least one acknowledged insert")
    if rate < MIN_SUCCESS_RATE or unknown or max(p95.values()) >= MAX_P95_MS:
        sys.exit("Dashboard did not meet the supervised OLAP release threshold")


if __name__ == "__main__":
    main()
