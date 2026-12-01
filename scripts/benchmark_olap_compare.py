#!/usr/bin/env python3
"""Provision and run the pinned single-machine OLAP dashboard benchmark."""

import argparse
import hashlib
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import venv

from benchmark_olap_compare.workload import SEED, SIZES


ROOT = Path(__file__).resolve().parent.parent
REQUIREMENTS = ROOT / "scripts" / "benchmark_olap_compare" / "requirements.txt"
ENGINES = (
    "nabedra", "spark-local", "spark-s3", "duckdb-local", "duckdb-s3",
    "clickhouse-mergetree", "clickhouse-s3", "polars-local", "nabedra-1gib",
)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nabedra-source", default=ROOT, type=Path, help="clean checkout of the source SHA to test")
    parser.add_argument("--nabedra-binary", type=Path, help="use this previously built release binary")
    parser.add_argument("--nabedra-sha", help="source commit of the supplied release binary, resolved in --nabedra-source")
    parser.add_argument("--orm-path", type=Path,
                        help="override the ORM with a checkout's orm/python or src directory")
    parser.add_argument("--work-dir", type=Path, default=Path.home() / "scratch" / "olap-compare",
                        help="Linux-filesystem directory for the venv, dependency cache and working data")
    parser.add_argument("--output", type=Path,
                        help="new results directory (default: docs/benchmarks/results/<Madrid date>-<source SHA>)")
    parser.add_argument("--engines", nargs="+", choices=ENGINES, default=ENGINES)
    parser.add_argument("--sizes", nargs="+", choices=SIZES, type=int, default=SIZES)
    parser.add_argument("--cpus", type=int, default=8)
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--warm-runs", type=int, default=12)
    parser.add_argument("--load-limit", type=float, default=6.0,
                        help="exclusive one-minute load limit at phase start")
    parser.add_argument("--seconds", type=float, default=60, help="duration for each concurrency trial")
    parser.add_argument("--clients", type=int, nargs="+", default=(1, 8, 32))
    parser.add_argument("--concurrency-repeats", type=int, default=1)
    parser.add_argument("--partition-cache-case", choices=("warm-hit", "forced-miss"),
                        help="verify partition residency with projection and point reads on a fixed snapshot")
    parser.add_argument("--olap-partition-cache", action="store_true",
                        help="start Nabedra with the standalone OLAP partition cache enabled")
    parser.add_argument("--rustfs-port", type=int, help="fixed loopback port for a passive RustFS trace")
    parser.add_argument("--mix", choices=("a", "a+b"), default="a")
    parser.add_argument("--query-group", choices=("all", "b"), default="all",
                        help="run grouped aggregates only (supplement, implies --latency-only)")
    parser.add_argument("--latency-only", action="store_true", help="skip the concurrency trials")
    parser.add_argument("--keep-working-data", action="store_true", help="keep private fixture data and logs in scratch")
    args = parser.parse_args()
    if not (args.cpus > 0 and args.warm_runs >= 10
            and math.isfinite(args.seconds) and args.seconds > 0
            and math.isfinite(args.load_limit) and args.load_limit > 0
            and args.concurrency_repeats > 0 and all(clients > 0 for clients in args.clients)
            and 0 <= args.seed < 2**32):
        parser.error("requires positive budgets, at least 10 warm runs and a uint32 seed")
    args.engines = tuple(dict.fromkeys(args.engines))
    args.sizes = tuple(sorted(set(args.sizes)))
    args.clients = tuple(sorted(set(args.clients)))
    if args.nabedra_sha and not args.nabedra_binary:
        parser.error("--nabedra-sha requires --nabedra-binary")
    if args.partition_cache_case and (args.engines != ("nabedra",) or args.sizes != (100_000,)
                                      or len(args.clients) != 1 or args.concurrency_repeats != 1
                                      or args.mix != "a" or args.query_group != "all" or args.latency_only):
        parser.error("--partition-cache-case requires --engines nabedra --sizes 100000 and a single concurrency window")
    if args.olap_partition_cache and args.engines != ("nabedra",):
        parser.error("--olap-partition-cache requires --engines nabedra")
    if args.partition_cache_case and (args.partition_cache_case == "warm-hit") != args.olap_partition_cache:
        parser.error("warm-hit requires --olap-partition-cache and forced-miss requires the default-off server")
    if args.rustfs_port is not None and not 1024 <= args.rustfs_port <= 65535:
        parser.error("--rustfs-port must be between 1024 and 65535")
    for name in ("nabedra_source", "nabedra_binary", "orm_path", "work_dir", "output"):
        if path := getattr(args, name):
            setattr(args, name, path.resolve())
    if args.query_group == "b":
        args.latency_only = True
    return args


def venv_python(work_dir):
    version = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    digest = hashlib.sha256(REQUIREMENTS.read_bytes() + version.encode()).hexdigest()
    directory = work_dir / ("venv-" + digest[:12])
    python = directory / "bin" / "python"
    marker = directory / "requirements.sha256"
    if not marker.is_file():
        venv.EnvBuilder(with_pip=True).create(directory)
        subprocess.run([python, "-m", "pip", "install", "--disable-pip-version-check",
                        "--requirement", REQUIREMENTS], check=True)
        marker.write_text(digest + "\n")
    return python


def ensure_java(engines):
    if not any(name.startswith("spark-") for name in engines):
        return
    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        if not (Path(java_home) / "bin" / "java").is_file():
            raise RuntimeError("JAVA_HOME does not point to an OpenJDK 17 installation")
        return
    if shutil.which("java"):
        return
    if shutil.which("apt-get") and shutil.which("sudo"):
        subprocess.run(["sudo", "-n", "apt-get", "install", "-y",
                        "openjdk-17-jdk-headless=17.0.21.1+2-1~26.04.1"], check=True)
    else:
        raise RuntimeError("install OpenJDK 17 or set JAVA_HOME before running PySpark")


def main():
    args = parse_args()
    if not hasattr(os, "sched_setaffinity"):
        raise RuntimeError("the benchmark requires Linux CPU affinity")
    args.work_dir.mkdir(parents=True, exist_ok=True)
    python = venv_python(args.work_dir)
    if Path(sys.prefix).resolve() != python.parent.parent:
        os.execv(python, [str(python), str(Path(__file__).resolve()), *sys.argv[1:]])
    ensure_java(args.engines)

    from benchmark_olap_compare.runner import run
    return run(args, ROOT)


if __name__ == "__main__":
    sys.exit(main())
