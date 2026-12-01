"""Measure and checkpoint comparable query and ingestion trials."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
import gzip
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
from urllib.request import getproxies
from zoneinfo import ZoneInfo

from . import alternative_engines, spark_engine
from .report import write_report
from .services import (
    HTTP_TIMEOUT, INSERT_BATCH_ROWS, RUSTFS_IMAGE, RUSTFS_VERSION,
    NabedraEngine, check_conditions, environment, observe_parquet_gets, open_s3, start_nabedra, upload,
)
from .workload import A_QUERIES, B_QUERIES, FILE_ROWS, PROJECTION_ROWS, ROW_GROUP_ROWS, build_dataset


MADRID = ZoneInfo("Europe/Madrid")
NABEDRA_MAX_ROWS = 100_000
NABEDRA_MAX_TABLE_BYTES = 64 << 20
NABEDRA_MAX_COLLECT_ROWS = 10_000
LOAD_POLL_SECONDS = 3
RESIDENCY_QUERIES = ("filter_projection", "point_lookup")
# None launches ordinary serve with the selected binary's resource defaults.
NABEDRA_ENGINES = {"nabedra": None, "nabedra-1gib": 1024}
S3_ENGINES = {*NABEDRA_ENGINES, "spark-s3", "duckdb-s3", "clickhouse-s3", "clickhouse-mergetree"}


def now():
    return datetime.now(MADRID).isoformat(timespec="seconds")


def announce(message):
    print(f"{now()} {message}", flush=True)


def percentile(values, fraction):
    """Linear interpolation over the ordered sample."""
    index = (len(values) - 1) * fraction
    low = int(index)
    high = min(low + 1, len(values) - 1)
    return values[low] + (values[high] - values[low]) * (index - low)


def load():
    return list(os.getloadavg())


def wait_for_load(limit):
    waiting = False
    while (observed := load())[0] >= limit:
        if not waiting:
            announce(f"waiting for one-minute load < {limit:g} (currently {observed[0]:.2f})")
            waiting = True
        time.sleep(LOAD_POLL_SECONDS)
    return observed


class LoadTrace:
    def __enter__(self):
        self.started = time.monotonic()
        self.points = [[0.0, *load()]]
        self.stop = threading.Event()

        def sample():
            while not self.stop.wait(5):
                self.points.append([round(time.monotonic() - self.started, 3), *load()])

        self.thread = threading.Thread(target=sample, name="load-observer")
        self.thread.start()
        return self.points

    def __exit__(self, *_exception):
        self.stop.set()
        self.thread.join()
        self.points.append([round(time.monotonic() - self.started, 3), *load()])


def error_label(error, env=None):
    # External clients may put request details in errors. Strip credentials and
    # retain the bounded first line rather than an external stack trace.
    message = str(error).splitlines()
    message = message[0] if message else ""
    if env is not None:
        for value in (env.s3_access_key, env.s3_secret_key):
            message = message.replace(value, "<redacted>")
    return f"{type(error).__name__}: {message[:260]}".rstrip(": ")


def choose_cpus(count):
    allowed = sorted(os.sched_getaffinity(0))
    if count > len(allowed):
        raise ValueError(f"requested {count} CPUs, only {len(allowed)} are available")
    distinct, siblings = [], []
    groups = set()
    for cpu in allowed:
        path = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        group = path.read_text().strip() if path.is_file() else str(cpu)
        if group in groups:
            siblings.append(cpu)
        else:
            groups.add(group)
            distinct.append(cpu)
    return tuple(sorted((distinct + siblings)[:count]))


def command_text(command, **kwargs):
    return subprocess.check_output(command, text=True, timeout=20, **kwargs).strip()


def hardware(cpus, work_dir):
    stats = {}
    for command, label in (
        (["lscpu", "--json"], "logical/physical topology"),
        (["lsblk", "-o", "NAME,TYPE,SIZE,ROTA,MODEL", "--json"], "guest block devices"),
        (["findmnt", "-J", "-T", str(work_dir), "-o", "SOURCE,FSTYPE,TARGET"], "scratch filesystem"),
    ):
        if shutil.which(command[0]):
            stats[label] = json.loads(command_text(command))
    topology = stats.pop("logical/physical topology", {}).get("lscpu", [])
    cpu_info = {entry["field"].removesuffix(":"): entry["data"] for entry in topology}
    cpu_info = {key: cpu_info.get(key) for key in (
        "Model name", "CPU(s)", "Thread(s) per core", "Core(s) per socket", "Socket(s)",
    )}
    os_release = platform.freedesktop_os_release().get("PRETTY_NAME", "Linux")
    return {
        **cpu_info, "affinity": list(cpus), "linux": os_release, "kernel": platform.release(),
        "wsl": "microsoft" in platform.release().lower(), "architecture": platform.machine(),
        "visible_ram_bytes": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"), **stats,
    }


def nabedra_build(args):
    source = args.nabedra_source
    revision = args.nabedra_sha or "HEAD"
    sha = command_text(["git", "-C", source, "rev-parse", "--verify", f"{revision}^{{commit}}"])
    if not set(args.engines).intersection(NABEDRA_ENGINES) or min(args.sizes) > NABEDRA_MAX_ROWS:
        return sha, None, {}
    source_paths = ["orm/python"] if args.nabedra_sha else ["server", "orm/python", "rust-toolchain.toml"]
    changes = command_text(["git", "-C", source, "status", "--porcelain", "--untracked-files=no", "--",
                            *source_paths])
    if changes:
        raise RuntimeError("the Nabedra source checkout has tracked product changes")
    binary = args.nabedra_binary
    if binary is None:
        if not shutil.which("cargo-slot"):
            raise RuntimeError("cargo-slot is required to build Nabedra on the shared benchmark machine")
        # The pinned source worktree owns its target; ignore shared target overrides.
        target = source / "server" / "target"
        build_env = dict(os.environ, CARGO_TARGET_DIR=str(target))
        build = ["cargo-slot", "build", "--release", "--locked", "-j", "4",
                 "--manifest-path", str(source / "server" / "Cargo.toml")]
        announce(f"building Nabedra {sha[:12]} with default features")
        subprocess.run(build, check=True, env=build_env, cwd=source)
        binary = target / "release" / "nabedra-db"
    if not (binary.is_file() and os.access(binary, os.X_OK)):
        raise RuntimeError("Nabedra release binary is missing or not executable")
    orm_source = args.orm_path or source / "orm" / "python"
    if (orm_source / "src" / "nabedra" / "__init__.py").is_file():
        orm_source = orm_source / "src"
    if not (orm_source / "nabedra" / "__init__.py").is_file():
        raise ValueError("--orm-path must contain the nabedra package or its src directory")
    sys.path.insert(0, str(orm_source))
    import nabedra

    package_path = Path(nabedra.__file__).resolve().parent
    if package_path != (orm_source / "nabedra").resolve():
        raise RuntimeError("imported Nabedra ORM is outside the requested path")
    orm_project = orm_source.parent / "pyproject.toml"
    if orm_project.is_file():
        with orm_project.open("rb") as stream:
            orm_version = tomllib.load(stream)["project"]["version"]
    else:
        orm_version = next((dist.version for dist in importlib.metadata.distributions(path=[str(orm_source)])
                            if dist.metadata.get("Name") == "nabedra"), None)
    orm_digest = hashlib.sha256()
    for path in sorted(package_path.rglob("*.py")):
        orm_digest.update(path.relative_to(package_path).as_posix().encode() + b"\0")
        with path.open("rb") as stream:
            orm_digest.update(hashlib.file_digest(stream, "sha256").digest())
    orm_git = subprocess.run(
        ["git", "-C", orm_source, "rev-parse", "HEAD"], capture_output=True, text=True, timeout=20,
    )
    with binary.open("rb") as stream:
        binary_hash = hashlib.file_digest(stream, "sha256").hexdigest()
    return sha, binary, {
        "server": command_text([binary, "--version"]),
        "source_tree": command_text(["git", "-C", source, "rev-parse", f"{sha}^{{tree}}"]),
        "source_parents": command_text(["git", "-C", source, "log", "-1", "--format=%P", sha]).split(),
        "binary_sha256": binary_hash, "orm": orm_version,
        "orm_git_sha": orm_git.stdout.strip() if orm_git.returncode == 0 else None,
        "orm_python_tree_sha256": orm_digest.hexdigest(),
        "source_checkout_rustc": command_text(["rustc", "--version"], cwd=source) if shutil.which("rustc") else None,
        "build": "external binary supplied" if args.nabedra_binary else "cargo-slot build --release --locked -j 4",
        "features": "default (olap,s3)" if not args.nabedra_binary else "external binary; inspect build provenance",
    }


def point_keys(oracle, seed):
    count = min(1024, oracle.rows)
    keys = random.Random(seed + oracle.rows).sample(range(oracle.rows), count)
    return tuple((key, oracle.point(key)) for key in keys)


def query_trial(engine, oracle, args, queries, points, env, parquet_gets=None):
    records = {name: {"status": "not run", "warm_ms": [], "point_keys": []} for name in queries}
    if not getattr(engine, "supports_aggregates", True) and "grouped_aggregates" in records:
        records["grouped_aggregates"].update(status="pending", error="aggregate API absent at tested SHA")
    groups = ([name for name in queries if name in A_QUERIES],
              [name for name in queries if name in B_QUERIES])
    if parquet_gets is not None:
        # The first full projection populates all eligible partitions before point reads.
        groups = (list(RESIDENCY_QUERIES),)
    rng = random.Random(args.seed + oracle.rows)
    with ExitStack() as stack:
        execute = engine.client(stack)
        for group in groups:
            if not group or all(records[name]["status"] == "pending" for name in group):
                continue
            for repetition in range(args.warm_runs + 1):
                if parquet_gets is None:
                    rng.shuffle(group)
                for name in group:
                    record = records[name]
                    if record["status"] == "error":
                        continue
                    key, expected = points[repetition % len(points)]
                    if name == "point_lookup":
                        record["point_keys"].append(key)
                    try:
                        before = parquet_gets.snapshot() if parquet_gets is not None else None
                        started = time.perf_counter_ns()
                        result = execute(name, key)
                        elapsed = (time.perf_counter_ns() - started) / 1e6
                        if parquet_gets is not None:
                            record.setdefault("parquet_gets", []).append(parquet_gets.snapshot() - before)
                        oracle.verify(name, result, expected)
                        if repetition == 0:
                            record["first_ms"] = elapsed
                        else:
                            record["warm_ms"].append(elapsed)
                        record["status"] = "ok"
                    except Exception as error:
                        record.update(status="error", error=error_label(error, env))
    for record in records.values():
        if record["status"] == "ok":
            ordered = sorted(record["warm_ms"])
            record["median_ms"] = statistics.median(ordered)
            record["p95_ms"] = percentile(ordered, 0.95)
    return records


def verify_residency(queries, case):
    projection = queries["filter_projection"]["parquet_gets"]
    points = queries["point_lookup"]["parquet_gets"]
    if projection[0] == 0:
        raise ValueError("cold projection did not observe a Parquet GET")
    if case == "warm-hit":
        if any(projection[1:]) or any(points):
            raise ValueError("ordinary serve fetched Parquet for a warm projection or point read")
    elif any(count != projection[0] for count in projection) or any(count == 0 for count in points):
        raise ValueError("historical binary did not fetch Parquet for every eligible read")


def concurrency_trial(engine, oracle, mix, points, args, clients, env):
    window = []
    window_load = []
    window_epoch_ns = None

    def start_window():
        nonlocal window_epoch_ns
        window_load.extend(wait_for_load(args.load_limit))
        window_epoch_ns = time.time_ns()
        start = time.perf_counter_ns()
        window.extend((start, start + int(args.seconds * 1e9)))

    barrier = threading.Barrier(clients, action=start_window, timeout=120)
    setup_lock = threading.Lock()

    def client(rank):
        records, errors, mismatches = [], Counter(), 0
        with ExitStack() as stack:
            try:
                # Session initialization can issue metadata requests. Warm
                # each client before the window instead of timing a startup burst.
                with setup_lock:
                    execute = engine.client(stack)
            except Exception:
                barrier.abort()
                raise
            barrier.wait()
            _, deadline = window
            index = 0
            while True:
                query = mix[(rank + index) % len(mix)]
                key, expected = points[(rank * 131 + index) % len(points)]
                began = time.perf_counter_ns()
                if began >= deadline:
                    break
                try:
                    result = execute(query, key)
                    done = time.perf_counter_ns()
                except Exception as error:
                    done = time.perf_counter_ns()
                    outcome = "error"
                    errors[error_label(error, env)] += 1
                else:
                    try:
                        oracle.verify(query, result, expected)
                    except Exception as error:
                        outcome = "error"
                        mismatches += 1
                        errors[error_label(error, env)] += 1
                    else:
                        outcome = "ok" if done <= deadline else "drained"
                records.append((query, done - began, outcome))
                index += 1
        return records, errors, mismatches

    load_before = wait_for_load(args.load_limit)
    with LoadTrace() as samples, ThreadPoolExecutor(max_workers=clients) as pool:
        futures = [pool.submit(client, rank) for rank in range(clients)]
        settled = [future.exception() for future in futures]
    load_after = load()
    failures = [error for error in settled if error is not None]
    if failures:
        error = next((value for value in failures if not isinstance(value, threading.BrokenBarrierError)),
                     failures[0])
        return {"clients": clients, "duration_seconds": args.seconds, "status": "error",
                "error": error_label(error, env), "load_before": load_before, "load_after": load_after,
                "load_samples": samples}, []
    combined, errors = [], Counter()
    mismatches = 0
    for future in futures:
        records, client_errors, client_mismatches = future.result()
        combined.extend(records)
        errors.update(client_errors)
        mismatches += client_mismatches
    durations = sorted(elapsed / 1e6 for _, elapsed, outcome in combined if outcome == "ok")
    counts = Counter(outcome for _, _, outcome in combined)
    query_counts = {name: dict(Counter(outcome for query, _, outcome in combined if query == name))
                    for name in mix}
    result = {
        "clients": clients, "duration_seconds": args.seconds, "status": "ok" if not errors else "error",
        "window_start_unix_ns": window_epoch_ns,
        "window_end_unix_ns": window_epoch_ns + int(args.seconds * 1e9),
        "started": len(combined), "completed": counts["ok"], "errors": counts["error"],
        "drained": counts["drained"], "throughput_qps": len(durations) / args.seconds,
        "p50_ms": percentile(durations, 0.50) if durations else None,
        "p95_ms": percentile(durations, 0.95) if durations else None,
        "p99_ms": percentile(durations, 0.99) if durations else None,
        "samples": len(durations), "by_query": query_counts, "error_counts": dict(errors),
        "correctness_mismatches": mismatches,
        "load_before": load_before, "window_start_load": window_load,
        "load_after": load_after, "load_samples": samples,
    }
    if errors:
        result["error"] = f"{counts['error']} failed attempts; see JSON error_counts"
    return result, combined


def checkpoint(results, output):
    staging = output / "results.json.tmp"
    staging.write_text(json.dumps(results, indent=2, sort_keys=False, allow_nan=False) + "\n")
    staging.replace(output / "results.json")


def measure_dataset(args, env, s3, prepared, versions, binary, results, output, rows):
    queries = (*A_QUERIES, *B_QUERIES) if args.query_group == "all" else B_QUERIES
    mix = (*A_QUERIES, *B_QUERIES) if args.mix == "a+b" else A_QUERIES
    if args.partition_cache_case:
        queries = mix = RESIDENCY_QUERIES
    selected = [name for name in args.engines if name != "nabedra-1gib" or rows == NABEDRA_MAX_ROWS]
    conditional_supplement = "nabedra" in selected and "nabedra-1gib" in selected
    if conditional_supplement:
        selected.remove("nabedra-1gib")
    random.Random(args.seed + rows).shuffle(selected)
    if conditional_supplement:
        selected.append("nabedra-1gib")
    announce(f"preparing {rows:,} events")
    if s3 is not None or any(name not in S3_ENGINES for name in selected):
        generation_load = wait_for_load(args.load_limit)
        with LoadTrace() as generation_samples:
            dataset, oracle, dataset_info = build_dataset(env, rows, args.seed)
        dataset_info.update(generation_load_before=generation_load, generation_load_samples=generation_samples)
        results["datasets"].append(dataset_info)
        if s3 is not None:
            try:
                dataset_info["upload_load_before"] = wait_for_load(args.load_limit)
                with LoadTrace() as upload_samples:
                    dataset_info["upload_load_samples"] = upload_samples
                    dataset_info["upload_seconds"] = upload(s3, env.bucket, dataset)
            except Exception as error:
                dataset_info["upload_error"] = error_label(error, env)
        points = point_keys(oracle, args.seed)
        checkpoint(results, output)
    else:
        dataset_info = {}
    stock_ingest_failed = False
    for name in selected:
        if name == "nabedra-1gib" and conditional_supplement and not stock_ingest_failed:
            continue
        record = {"engine": name, "rows": rows, "status": "not run",
                  "order": len(results["runs"]) + 1, "ingest": None, "queries": {}, "concurrency": []}
        results["runs"].append(record)
        if name == "nabedra" and rows > NABEDRA_MAX_ROWS:
            record["status"] = "not supported at this size"
            checkpoint(results, output)
            continue
        try:
            if name in S3_ENGINES and s3 is None:
                raise RuntimeError(results["setup_errors"]["object_store"])
            if name in S3_ENGINES and "upload_error" in dataset_info and name not in NABEDRA_ENGINES:
                raise RuntimeError(dataset_info["upload_error"])
            if name in results["setup_errors"]:
                raise RuntimeError(results["setup_errors"][name])
            announce(f"{rows:,} {name} query latency and ingestion")
            record["load_before"] = wait_for_load(args.load_limit)
            with ExitStack() as cell_stack, LoadTrace() as samples:
                record["load_samples"] = samples
                parquet_gets = None
                if name in NABEDRA_ENGINES:
                    task_memory_mib = NABEDRA_ENGINES[name]
                    s3_endpoint = env.s3_endpoint
                    if args.partition_cache_case:
                        s3_endpoint, parquet_gets = cell_stack.enter_context(observe_parquet_gets(s3_endpoint))
                    url, token, probes = start_nabedra(
                        env, binary, cell_stack, rows, task_memory_mib,
                        s3_endpoint=s3_endpoint,
                    )
                    record["readiness_probes"] = probes
                    engine = NabedraEngine(url, token, dataset, {
                        **versions, "task_memory_override_mib": task_memory_mib, "partition_mib": 64,
                    })
                elif name.startswith("spark-"):
                    engine = spark_engine.open_engine(name, env, dataset, cell_stack, prepared["spark"])
                else:
                    engine = alternative_engines.open_engine(name, env, dataset, cell_stack, prepared["alternatives"])
                results["versions"][name] = engine.versions
                if hasattr(engine, "source_prepare_seconds"):
                    record["source_prepare_seconds"] = engine.source_prepare_seconds
                record["ingest_load_before"] = wait_for_load(args.load_limit)
                # The residency cell starts a new process and ingests a fresh namespace.
                # A fixture verification read would precede the intended cold projection.
                record["ingest"] = (engine.ingest(verify_count=False) if parquet_gets is not None
                                    else engine.ingest())
                record["query_load_before"] = wait_for_load(args.load_limit)
                record["queries"] = query_trial(engine, oracle, args, queries, points, env, parquet_gets)
                state = {query: detail["status"] for query, detail in record["queries"].items()}
                if parquet_gets is not None and all(status == "ok" for status in state.values()):
                    verify_residency(record["queries"], args.partition_cache_case)
                    record["partition_residency_verified"] = True
                record["status"] = "error" if "error" in state.values() else (
                    "pending" if all(value == "pending" for value in state.values()) else "ok"
                )
                checkpoint(results, output)
                if not args.latency_only:
                    missing = [query for query in mix if state.get(query) != "ok"]
                    if missing and record["status"] == "ok":
                        record["status"] = "pending"
                    for repetition in range(1, args.concurrency_repeats + 1):
                        for clients in args.clients:
                            if missing:
                                record["concurrency"].append({
                                    "clients": clients, "repetition": repetition, "status": "not run",
                                    "error": "query mix unavailable: " + ", ".join(missing),
                                })
                                continue
                            announce(f"{rows:,} {name} concurrency={clients} repeat={repetition}")
                            before = parquet_gets.snapshot() if parquet_gets is not None else None
                            trial, raw = concurrency_trial(engine, oracle, mix, points, args, clients, env)
                            if parquet_gets is not None:
                                # Includes requests from the measurement window that finish during drain.
                                observed = parquet_gets.snapshot() - before
                                trial["parquet_gets_with_drain"] = observed
                                if args.partition_cache_case == "warm-hit" and observed:
                                    trial.update(status="error", error="warm load issued Parquet GETs")
                                elif args.partition_cache_case == "historical-off" and not observed:
                                    trial.update(status="error", error="historical load issued no Parquet GETs")
                            trial["repetition"] = repetition
                            if raw:
                                # Concatenated gzip members make completed trials readable mid-run.
                                with gzip.open(output / "latencies.jsonl.gz", "at", encoding="utf-8",
                                               compresslevel=5) as stream:
                                    stream.write(json.dumps({
                                        "engine": name, "rows": rows, "clients": clients,
                                        "repetition": repetition, "columns": ["query", "latency_ns", "outcome"],
                                        "records": raw,
                                    }, separators=(",", ":")) + "\n")
                            record["concurrency"].append(trial)
                            if trial["status"] != "ok":
                                record["status"] = "error"
                            checkpoint(results, output)
        except Exception as error:
            if name == "nabedra":
                stock_ingest_failed = "ingest_load_before" in record and record["ingest"] is None
            record.update(status="error", error=error_label(error, env))
            announce(f"{rows:,} {name} {record['error']}")
        finally:
            record["load_after"] = load()
            checkpoint(results, output)


def prepare_engines(args, env, s3, binary, stack, results):
    prepared = {}
    errors = results["setup_errors"]
    if binary and s3:
        try:
            check_conditions(s3, env.bucket)
        except Exception as error:
            for name in NABEDRA_ENGINES:
                errors[name] = error_label(error, env)
            announce(f"Nabedra store preflight error: {errors['nabedra']}")
    for name, module in (("alternatives", alternative_engines), ("spark", spark_engine)):
        prepared[name] = None
        active = set(args.engines) - (S3_ENGINES if s3 is None else set())
        with ExitStack() as partial:
            try:
                prepared[name] = module.prepare(env, partial, active)
            except Exception as error:
                if name == "spark":
                    affected = [engine for engine in active if engine.startswith("spark-")]
                else:
                    affected = [engine for engine in active if engine.startswith(("duckdb-", "clickhouse-", "polars-"))]
                for engine in affected:
                    errors[engine] = error_label(error, env)
                announce(f"{name} setup error: {error_label(error, env)}")
            else:
                stack.enter_context(partial.pop_all())
    return prepared


def isolate_aws_environment():
    # The fixture and every S3 engine use local endpoints and credentials.
    for name in tuple(os.environ):
        if name.startswith("AWS_"):
            del os.environ[name]
    os.environ.update(AWS_CONFIG_FILE=os.devnull, AWS_SHARED_CREDENTIALS_FILE=os.devnull,
                      AWS_EC2_METADATA_DISABLED="true", BOTO_CONFIG=os.devnull)


def run(args, root):
    cpus = choose_cpus(args.cpus)
    sha, binary, nabedra_versions = nabedra_build(args)
    os.sched_setaffinity(0, cpus)
    isolate_aws_environment()
    os.environ.update(POLARS_MAX_THREADS=str(len(cpus)), OMP_NUM_THREADS=str(len(cpus)),
                      OPENBLAS_NUM_THREADS=str(len(cpus)), MKL_NUM_THREADS=str(len(cpus)))
    if args.keep_working_data:
        run_dir = Path(tempfile.mkdtemp(prefix="run-", dir=args.work_dir))
        announce(f"working data kept in {run_dir}")
    else:
        working = tempfile.TemporaryDirectory(prefix="run-", dir=args.work_dir)
        run_dir = Path(working.name)
    output = args.output or root / "docs" / "benchmarks" / "results" / f"{datetime.now(MADRID):%Y-%m-%d}-{sha[:12]}"
    output.mkdir(parents=True)
    env = environment(cpus, args.work_dir, run_dir, args.rustfs_port)
    versions = {item.metadata["Name"]: item.version for item in importlib.metadata.distributions()}
    results = {
        "schema_version": 1, "status": "running", "started_at": now(),
        "finished_at": None, "nabedra_sha": sha,
        "harness_sha": command_text(["git", "-C", root, "rev-parse", "HEAD"]),
        "hardware": hardware(cpus, args.work_dir),
        "versions": {
            "python": platform.python_version(), "python_packages": dict(sorted(versions.items())),
            "object_store": {"version": RUSTFS_VERSION, "image": RUSTFS_IMAGE},
            **({"nabedra": nabedra_versions} if binary else {}),
        },
        "configuration": {
            "engines": args.engines, "sizes": args.sizes, "seed": args.seed, "cpus": cpus,
            "warm_runs": args.warm_runs, "parquet_compression": "snappy",
            "parquet_max_file_rows": FILE_ROWS, "parquet_row_group_rows": ROW_GROUP_ROWS,
            "projection_rows": PROJECTION_ROWS, "load_limit_1m_at_start": args.load_limit,
            "load_poll_seconds": LOAD_POLL_SECONDS, "load_gate_for_parquet_preparation": True,
            "concurrency_seconds": args.seconds, "concurrency_repeats": args.concurrency_repeats,
            "concurrent_clients": args.clients, "client_setup": "serial before window",
            "mix": RESIDENCY_QUERIES if args.partition_cache_case else args.mix,
            "query_group": RESIDENCY_QUERIES if args.partition_cache_case else args.query_group,
            "partition_cache_case": args.partition_cache_case,
            "parquet_get_observation": "all GET attempts counted by the loopback S3 proxy"
            if args.partition_cache_case else None,
            "rustfs_endpoint": env.s3_endpoint if set(args.engines).intersection(S3_ENGINES) else None,
            "latency_only": args.latency_only, "nabedra_max_rows": NABEDRA_MAX_ROWS,
            "nabedra_max_table_bytes": NABEDRA_MAX_TABLE_BYTES, "nabedra_max_collect_rows": NABEDRA_MAX_COLLECT_ROWS,
            "nabedra_insert_batch_rows": INSERT_BATCH_ROWS, "nabedra_task_memory_override_mib": NABEDRA_ENGINES, "nabedra_http_timeout_seconds": HTTP_TIMEOUT,
            "nabedra_1gib_policy": "only after stock ingest fails when both profiles are selected",
            "object_store_topology": "local RustFS; standalone Nabedra serve with direct path-style S3",
            "http_proxy_configured": bool(getproxies().get("http")),
            "latency_boundary": "query construction to full materialization as Python tuples",
            "cold_boundary": "first projection after ingest on a fresh process and namespace"
            if args.partition_cache_case else "first observed execution after setup, without cache flushing",
        },
        "datasets": [], "runs": [], "setup_errors": {},
    }
    checkpoint(results, output)
    try:
        with ExitStack() as stack:
            s3 = None
            if set(args.engines).intersection(S3_ENGINES):
                try:
                    results["versions"]["docker_server"] = command_text(
                        ["docker", "version", "--format", "{{.Server.Version}}"]
                    )
                    s3 = open_s3(env, stack)
                except Exception as error:
                    results["setup_errors"]["object_store"] = error_label(error, env)
                    announce(f"object store setup error: {results['setup_errors']['object_store']}")
            prepared = prepare_engines(args, env, s3, binary, stack, results)
            for rows in args.sizes:
                measure_dataset(args, env, s3, prepared, nabedra_versions, binary, results, output, rows)
    except KeyboardInterrupt:
        results["status"] = "interrupted"
        raise
    except Exception as error:
        results.update(status="aborted", fatal_error=error_label(error, env))
        raise
    else:
        states = {record["status"] for record in results["runs"]}
        if "error" in states:
            results["status"] = "complete with errors"
        elif "pending" in states:
            results["status"] = "complete with pending queries"
        else:
            results["status"] = "complete"
    finally:
        results["finished_at"] = now()
        checkpoint(results, output)
        write_report(results, output)
        from plot_olap_compare import plot_results

        plot_results(results, output)
        if not args.keep_working_data:
            working.cleanup()
        announce(f"results in {output}")
    return int(any(record["status"] == "error" for record in results["runs"]))
