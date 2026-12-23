"""Verify cache startup and DROP reclamation through ordinary OLAP serve on local S3."""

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
    arguments = [str(binary), "serve", "--host", "127.0.0.1", "--port", str(port)]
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


def wait_for_serve(process, port, log):
    def ready():
        if process.poll() is not None:
            raise RuntimeError(f"{log.stem} exited at startup: {log.read_text()}")
        with closing(HTTPConnection("127.0.0.1", port, timeout=2)) as connection:
            try:
                connection.request("GET", "/health/ready")
                return connection.getresponse().status == 200
            except OSError:
                return False

    until_ready(ready, f"{log.stem} did not become ready", seconds=30)


def verify_case(binary, env, label, endpoint, gets, memory, expect_hit, *, historical=False):
    with ExitStack() as stack:
        process, port, log = start_case(binary, env, stack, label, endpoint, memory)
        wait_for_serve(process, port, log)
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
        projection = {"plan": {"version": 2, "from": {"table": table["id"]}, "steps": [
            {"do": "where", "all": [["eq", ["col", 0], ["int", "1"]]]},
            {"do": "select", "columns": [["text", ["col", 1]]]},
        ]}}
        first = {"columns": [["text", "text"]], "values": [["first"]], "next": None}
        before = gets.snapshot()
        assert operation(port, "query.collect", projection) == first
        cold = gets.snapshot() - before
        assert cold == 1, (label, "cold projection GETs", cold)
        before = gets.snapshot()
        assert operation(port, "table.get", {**identity, "key": 1}) == {"id": 1, "text": "first"}
        point = gets.snapshot() - before
        before = gets.snapshot()
        assert operation(port, "query.collect", projection) == first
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


def current_keys(s3, bucket, prefix):
    page = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    assert not page["IsTruncated"], prefix
    return {entry["Key"] for entry in page.get("Contents", [])}


def object_versions(s3, bucket, prefix):
    page = s3.list_object_versions(Bucket=bucket, Prefix=prefix)
    assert not page["IsTruncated"], prefix
    return tuple({(entry["Key"], entry["VersionId"]) for entry in page.get(kind, [])}
                 for kind in ("Versions", "DeleteMarkers"))


def seed_history(s3, bucket, prefix):
    # Keep the probe outside the catalog so live Parquet reads remain valid.
    key = prefix + "retirement-probe"
    target = {"Bucket": bucket, "Key": key}
    versions, markers = set(), set()
    for body in (b"first", b"second"):
        version = s3.put_object(**target, Body=body)["VersionId"]
        marker = s3.delete_object(**target)["VersionId"]
        versions.add((key, version))
        markers.add((key, marker))
    assert len(versions | markers) == 4, (versions, markers)
    assert all(v and v != "null" for _, v in versions | markers), (versions, markers)
    listed = object_versions(s3, bucket, key)
    assert listed == (versions, markers), (key, listed)


def verify_drop(binary, env, s3, *, versioned):
    label = "drop-versioned" if versioned else "drop-unversioned"
    bucket = env.bucket
    with ExitStack() as stack:
        process, port, log = start_case(binary, env, stack, label, env.s3_endpoint, None)
        wait_for_serve(process, port, log)

        def create(name):
            table = operation(port, "table.create", {
                "name": name, "key": "id", "format": "parquet",
                "schema": {"id": "int64", "text": "utf8"},
            })
            return table["id"]

        def populate(table_id, text):
            row = {"id": 1, "text": text}
            operation(port, "table.insert_many", {"table_id": table_id, "rows": [row]})
            return row

        def get(table_id):
            return operation(port, "table.get", {"table_id": table_id, "key": 1})

        def data_prefix(table_id):
            return f"{label}/tables/{table_id}/"

        def partitions(table_id):
            keys = {key for key in current_keys(s3, bucket, data_prefix(table_id))
                    if key.endswith(".parquet")}
            assert keys, (label, table_id, "missing Parquet data")
            return keys

        retired = create("items")
        neighbor = create("items_neighbor")
        retired_row = populate(retired, "retired")
        neighbor_row = populate(neighbor, "neighbor")
        assert get(retired) == retired_row and get(neighbor) == neighbor_row
        partitions(retired)
        neighbor_partitions = partitions(neighbor)
        prefix = data_prefix(retired)
        if versioned:
            seed_history(s3, bucket, prefix)

        operation(port, "table.drop", {"table_id": retired})
        replacement = create("items")
        assert replacement not in (retired, neighbor) and get(replacement) is None
        replacement_row = populate(replacement, "replacement")
        replacement_partitions = partitions(replacement)

        remaining = ()

        def reclaimed():
            nonlocal remaining
            remaining = (current_keys(s3, bucket, prefix), *object_versions(s3, bucket, prefix))
            return not any(remaining)

        try:
            until_ready(reclaimed, f"{label} did not reclaim {prefix}", seconds=30)
        except RuntimeError as error:
            raise RuntimeError(f"{error}\nRemaining keys, versions, markers: {remaining}\n"
                               f"Server log: {log.read_text()}") from error

        tables = {table["name"]: table["id"] for table in operation(port, "table.list", {})}
        assert tables == {"items": replacement, "items_neighbor": neighbor}, tables
        assert get(neighbor) == neighbor_row and get(replacement) == replacement_row
        assert partitions(neighbor) == neighbor_partitions
        assert partitions(replacement) == replacement_partitions
        print(f"{label}: retired prefix reclaimed, neighbor and replacement readable", flush=True)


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
        s3 = open_s3(env, stack)
        check_conditions(s3, env.bucket)
        endpoint, gets = stack.enter_context(observe_parquet_gets(env.s3_endpoint))
        if args.historical_binary:
            verify_binary(args.historical_binary.resolve(), env, endpoint, gets, "historical")
        if args.binary:
            binary = args.binary.resolve()
            verify_binary(binary, env, endpoint, gets, "automatic")
            verify_drop(binary, env, s3, versioned=False)
            s3.put_bucket_versioning(Bucket=env.bucket, VersioningConfiguration={"Status": "Enabled"})
            assert s3.get_bucket_versioning(Bucket=env.bucket)["Status"] == "Enabled"
            verify_drop(binary, env, s3, versioned=True)


if __name__ == "__main__":
    main()
