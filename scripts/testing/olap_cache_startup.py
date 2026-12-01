"""Verify partition GETs and resource floors through ordinary OLAP serve on local S3."""

import argparse
from contextlib import ExitStack, closing
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

from scripts.benchmark_olap_compare.services import (
    _terminate, check_conditions, environment, free_port, nabedra_s3_environment,
    observe_parquet_gets, open_s3, until_ready,
)

TOKEN = "startup-fixture-token"
# Defaults: 256 MiB control, 768 MiB queue/results, 604.25 MiB non-child
# headroom, one 1024 MiB child, and one 156 MiB coordinator execution stage.
FLOOR = (2808 << 20) + (256 << 10)


def cli_contract(binary):
    help_text = subprocess.check_output([binary, "serve", "--help"], text=True, timeout=10)
    assert "partition-cache" not in help_text
    for flag in ("--olap-partition-cache", "--no-olap-partition-cache"):
        output = subprocess.run([binary, "serve", flag], capture_output=True, text=True, timeout=10)
        assert output.returncode == 2 and "unexpected argument" in output.stderr, output.stderr


def operation(port, name, payload):
    body = json.dumps({"request_id": str(uuid4()), "operation": name, "payload": payload})
    with closing(HTTPConnection("127.0.0.1", port, timeout=10)) as connection:
        connection.request("POST", "/v1/operations", body, {
            "Content-Type": "application/json", "Authorization": f"Bearer {TOKEN}",
        })
        response = connection.getresponse()
        data = json.loads(response.read())
        assert response.status == 200, (name, response.status, data)
        return data["data"]


def start_case(binary, env, stack, label, endpoint, memory):
    port = free_port()
    arguments = [str(binary), "serve", "--port", str(port)]
    if memory is not None:
        resources = env.run_dir / f"{label}.json"
        resources.write_text(json.dumps({
            "max_threads": 4,
            "memory_limit_bytes": memory,
            "task_memory_limit_bytes": 1 << 30,
            "control_memory_reserve_bytes": 256 << 20,
        }))
        arguments.extend(("--resources-config", str(resources)))
    log = env.run_dir / f"{label}.log"
    diagnostics = stack.enter_context(log.open("wb"))
    process = subprocess.Popen(
        arguments, stdout=diagnostics, stderr=diagnostics,
        env=nabedra_s3_environment(env, f"{label}/", TOKEN, endpoint),
    )
    stack.callback(_terminate, process)
    return process, port, log


def verify_case(binary, env, label, endpoint, gets, memory, expect_hit, *, historical=False):
    with ExitStack() as stack:
        process, port, log = start_case(binary, env, stack, label, endpoint, memory)

        def ready():
            if process.poll() is not None:
                raise RuntimeError(f"{label} exited at startup: {log.read_text()}")
            with closing(HTTPConnection("127.0.0.1", port, timeout=2)) as connection:
                try:
                    connection.request("GET", "/health/ready")
                    return connection.getresponse().status == 200
                except OSError:
                    return False

        until_ready(ready, f"{label} did not become ready", seconds=30)
        rss = next(line.split()[1] for line in Path(f"/proc/{process.pid}/status").read_text().splitlines()
                   if line.startswith("VmRSS:"))
        try:
            table = operation(port, "table.create", {
                "name": "items", "key": "id", "format": "parquet",
                "schema": {"id": "int64", "text": "utf8"},
            })
        except TimeoutError:
            if not (historical and memory == FLOOR):
                raise
            print(f"{label}: ready RSS {rss} KiB, first operation timed out", flush=True)
            return
        identity = {"table_id": table["id"]}
        operation(port, "table.insert_many", {
            **identity, "rows": [{"id": 1, "text": "first"}, {"id": 2, "text": "second"}],
        })
        projection = {**identity, "query": {
            "select": ["text"], "filter": {"op": "eq", "column": "id", "value": 1},
            "group_by": None, "aggregates": None, "order_by": None, "limit": None,
        }}
        before = gets.snapshot()
        assert operation(port, "query.collect", projection) == [{"text": "first"}]
        cold = gets.snapshot() - before
        assert cold == 1, (label, "cold projection GETs", cold)
        before = gets.snapshot()
        assert operation(port, "table.get", {**identity, "key": 1}) == {"id": 1, "text": "first"}
        point = gets.snapshot() - before
        before = gets.snapshot()
        assert operation(port, "query.collect", projection) == [{"text": "first"}]
        repeat = gets.snapshot() - before
        expected = 0 if expect_hit else 1
        assert (point, repeat) == (expected, expected), (label, point, repeat)
        print(f"{label}: ready RSS {rss} KiB, cold projection {cold} GET, "
              f"point {point} GET, repeated projection {repeat} GET", flush=True)


def verify_binary(binary, env, endpoint, gets, kind):
    verify_case(binary, env, f"{kind}-default", endpoint, gets, None, expect_hit=kind == "automatic")
    verify_case(binary, env, f"{kind}-floor", endpoint, gets, FLOOR, expect_hit=False,
                historical=kind == "historical")
    with ExitStack() as stack:
        process, _, log = start_case(binary, env, stack, f"{kind}-below-floor", endpoint, FLOOR - 1)
        assert process.wait(timeout=15) == 1, log.read_text()
        print(f"{kind}: one byte below the startup floor rejected", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, help="automatic-cache binary")
    parser.add_argument("--historical-binary", type=Path, help="immutable, historical ordinary-serve binary")
    args = parser.parse_args()
    if not (args.binary or args.historical_binary):
        parser.error("supply at least one binary")
    if args.binary:
        cli_contract(args.binary.resolve())
    with TemporaryDirectory(prefix="olap-cache-startup-") as directory, ExitStack() as stack:
        work = Path(directory)
        env = environment(sorted(os.sched_getaffinity(0))[:2], work, work)
        check_conditions(open_s3(env, stack), env.bucket)
        endpoint, gets = stack.enter_context(observe_parquet_gets(env.s3_endpoint))
        if args.historical_binary:
            verify_binary(args.historical_binary.resolve(), env, endpoint, gets, "historical")
        if args.binary:
            verify_binary(args.binary.resolve(), env, endpoint, gets, "automatic")


if __name__ == "__main__":
    main()
