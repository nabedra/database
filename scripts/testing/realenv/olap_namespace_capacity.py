#!/usr/bin/env python3
"""Exercise the former OLAP catalog and listing limits on a real HTTP cluster."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
from http.client import RemoteDisconnected
import json
from pathlib import Path
import random
import select
import signal
import subprocess
import threading
import time
import uuid

from nabedra import Database, col
from rel_e2e_olap import LocalCluster, ROOT, TOKEN, plan, report, scheduler_state
from acceptance_nodes import call
from acceptance_scheduler import wait_for


LEGACY_CATALOG_BYTES = 1 << 20
RESPONSE_BYTES = 8 << 20
NAME_COUNTS = {"quick": 8000, "dense": 12000}
ID = [["id", "int"]]
COLUMNS = ID + [
    [f"{field}_reported_for_customer_{period}", "int"]
    for field in ("gross_sales", "net_sales", "gross_margin", "units_shipped", "units_returned", "distinct_orders")
    for period in ("current_month", "prior_month", "prior_year")
]
PAGE_SIZE = 257
WRITE_ROWS = 16
TRANSIENT = {(429, "overloaded"), (503, "storage_unavailable"), (503, "outcome_unknown")}


def encode(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode()


def successful_request(cluster, operation, payload, retries, *, request_id=None):
    """Retry explicit transient failures with the same request ID and body."""
    request_id = request_id or str(uuid.uuid4())
    deadline = time.monotonic() + 35
    failure = None
    for attempt in range(6):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            status, reply = call(cluster.url, operation, payload, TOKEN, request_id,
                                 timeout=min(remaining, 15))
        except (ConnectionResetError, RemoteDisconnected, TimeoutError) as error:
            failure = type(error).__name__
        else:
            if status == 200:
                assert reply["request_id"] == request_id, (operation, status, reply)
                return reply["data"], request_id
            failure = reply["error"]["code"]
            if (status, failure) not in TRANSIENT:
                raise AssertionError((operation, status, reply))
            assert reply["request_id"] in (None, request_id), (operation, status, reply)
        retries[failure] += 1
        time.sleep(0.05 * (attempt + 1))
    raise AssertionError((operation, request_id, "transient retry budget exhausted", failure))


def name_at(index):
    return f"eu_tenant_{index:05d}_customer_engagement_export_snapshot_v1"


def create(cluster, name, retries, columns=COLUMNS):
    payload = {"name": name, "columns": columns, "key": "id", "format": "parquet"}
    data, identity = successful_request(cluster, "table.create", payload, retries)
    assert all(data[key] == value for key, value in payload.items()), data
    table_id = uuid.UUID(data["id"])
    assert table_id.int and str(table_id) == data["id"], data
    return data, identity


def verify_catalog_limits(cluster, descriptors, legacy_bindings):
    legacy_bytes = len(encode({"names": legacy_bindings}))
    descriptor_bytes = len(encode({"request_id": str(uuid.UUID(int=0)), "data": descriptors}))
    report("namespace-capacity-boundaries", names=len(descriptors), legacy_catalog_bytes=legacy_bytes,
           legacy_limit_bytes=LEGACY_CATALOG_BYTES, descriptor_reply_bytes=descriptor_bytes,
           reply_limit_bytes=RESPONSE_BYTES)
    assert legacy_bytes > LEGACY_CATALOG_BYTES and descriptor_bytes > RESPONSE_BYTES
    request_id = str(uuid.uuid4())
    status, reply = call(cluster.url, "table.list", {}, TOKEN, request_id)
    assert reply["request_id"] == request_id
    assert (status, reply["error"]) == (413, {
        "code": "limit_exceeded", "message": "table list exceeds response limit; use table.list_page",
        "outcome": "not_applied",
    }), (status, reply)


def members(iterator):
    for entry in iterator:
        yield (entry.name, entry.table_id)


def verify_membership(actual, expected, stage, sdk):
    if actual != expected:
        first = next((index for index, pair in enumerate(zip(actual, expected))
                      if pair[0] != pair[1]), min(len(actual), len(expected)))
        raise AssertionError((stage, sdk, first, len(actual), len(expected),
                              actual[first:first + 1], expected[first:first + 1]))
    report("namespace-membership", stage=stage, sdk=sdk, names=len(actual),
           sha256=hashlib.sha256(encode(actual)).hexdigest())


@contextmanager
def typescript_membership(cluster, work, stage, expected, retired_id, live_name, live_id, *,
                          held=False, page_size=PAGE_SIZE):
    oracle = work / f"{stage}.json"
    oracle.write_bytes(encode({"expected": expected, "retiredId": retired_id,
                               "liveName": live_name, "liveId": live_id}))
    script = Path(__file__).with_suffix(".mjs")
    stderr = work / f"{stage}-typescript.log"
    with stderr.open("w+", encoding="utf-8") as diagnostics:
        child = subprocess.Popen(
            ["node", str(script), cluster.url, TOKEN, str(page_size), str(oracle), str(int(held))],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=diagnostics,
        )
        try:
            ready, _, _ = select.select([child.stdout], [], [], 40)
            assert ready and child.stdout.readline() == b"captured\n", (stage, child.poll())
            yield
            output, _ = child.communicate(input=b"continue\n" if held else None, timeout=90)
            assert child.returncode == 0, (stage, child.returncode)
            summary = json.loads(output)
            assert summary == {"names": len(expected), "sha256": hashlib.sha256(encode(expected)).hexdigest()}
            report("namespace-membership", stage=stage, sdk="typescript", **summary)
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate(timeout=10)
            diagnostics.seek(0)
            if log := diagnostics.read():
                print(log, end="", flush=True)


def require_not_found(cluster, table_id):
    status, reply = call(cluster.url, "table.describe_id", {"table_id": table_id}, TOKEN)
    assert (status, reply["error"]["code"], reply["error"]["outcome"]) == (404, "not_found", "not_applied"), (
        status, reply,
    )


def rss_peak(process):
    lines = Path(f"/proc/{process.pid}/status").read_text().splitlines()
    peak, = (line.split() for line in lines if line.startswith("VmHWM:"))
    assert peak[2] == "kB" and int(peak[1]) > 0
    return int(peak[1]) * 1024


def coordinator_peaks(cluster):
    scheduler = scheduler_state(cluster.read_object("cluster/control.json"))
    identity = scheduler.get("coordinator_node")
    assert identity in cluster.worker_ids, scheduler
    coordinator = cluster.worker_ids.index(identity)
    return {"api_peak_rss_bytes": rss_peak(cluster.api),
            "scheduler_peak_rss_bytes": rss_peak(cluster.workers[coordinator])}


def cold_restart(cluster, retries):
    before = cluster.read_object("catalog.json")
    peaks = coordinator_peaks(cluster)
    started = time.monotonic()
    report("namespace-cold-start", before_fence=before["fence"], before=peaks)
    cluster.api.terminate()
    assert cluster.api.wait(30) == 0
    incumbent = cluster.workers[0]
    incumbent.kill()
    assert incumbent.wait(10) == -signal.SIGKILL
    dead = cluster.node(0)
    assert (dead["state"], dead["registration"]) == ("ready", "verified"), dead["state"]
    recovery_updates = cluster.start_api(cold=True, startup_timeout=120)
    ready = cluster.read_object("catalog.json")
    expected_term = before["fence"]["scheduler_term"] + 1
    ready_control = scheduler_state(cluster.read_object("cluster/control.json"), term=expected_term)
    assert ready_control.get("coordinator_node") is None, ready_control
    assert ready["fence"]["scheduler_term"] == expected_term, ready_control
    assert not ready["frozen"] and ready["epoch"] == before["epoch"] + 1
    report("namespace-cold-api-ready", elapsed_seconds=time.monotonic() - started,
           recovery_updates=recovery_updates, fence=ready["fence"])
    worker_started = time.monotonic()
    try:
        cluster.start_worker(0)
    except (AssertionError, OSError, subprocess.SubprocessError):
        worker = cluster.workers.get(0)
        details = {
            "api_exit_code": cluster.api.poll(),
            "worker_exit_code": worker.poll() if worker is not None else None,
            "store_exit_code": cluster.store.poll() if cluster.store is not None else None,
        }
        try:
            catalog = cluster.read_object("catalog.json") or {}
            control = cluster.read_object("cluster/control.json") or {}
            scheduler = control.get("scheduler", {})
            node = next((node for node in control.get("nodes", [])
                         if node["node_id"] == cluster.worker_ids[0]), {})
            details.update(
                catalog_term=catalog.get("fence", {}).get("scheduler_term"),
                catalog_frozen=catalog.get("frozen"),
                scheduler_term=scheduler.get("scheduler_term"),
                has_coordinator=scheduler.get("coordinator_node") is not None,
                worker_state=node.get("state"),
                worker_registration=node.get("registration"),
            )
        except (ValueError, OSError, subprocess.SubprocessError) as error:
            details["snapshot_error"] = type(error).__name__
        report("namespace-cold-worker-failed",
               elapsed_seconds=time.monotonic() - worker_started, **details)
        raise
    report("namespace-cold-worker-ready", elapsed_seconds=time.monotonic() - worker_started)

    def accepts_membership():
        status, reply = call(cluster.url, "table.list_page", {"limit": 1, "cursor": None}, TOKEN, timeout=4)
        if status == 200:
            assert len(reply["data"]["entries"]) == 1 and reply["data"]["next"], reply
            return True
        reason = reply["error"]["code"]
        assert (status, reason) in TRANSIENT, (status, reply)
        retries[reason] += 1
        return False

    wait_for(accepts_membership, "cold coordinator did not accept table.list_page", 60)
    after = cluster.read_object("catalog.json")
    scheduler = scheduler_state(cluster.read_object("cluster/control.json"), term=expected_term)
    assert before["deployment"] == after["deployment"]
    assert before["owner_cluster"] == after["owner_cluster"] == cluster.identity
    assert before["fence"]["run_id"] != after["fence"]["run_id"]
    assert after["fence"] == ready["fence"] and after["epoch"] == ready["epoch"], (ready["fence"], after["fence"])
    assert not after["frozen"]
    assert scheduler.get("coordinator_node") == cluster.worker_ids[0], scheduler
    holder = cluster.node(0)
    assert (holder["state"], holder["registration"]) == ("ready", "verified")
    assert holder["incarnation"] != dead["incarnation"]
    report("namespace-cold-restart", elapsed_seconds=time.monotonic() - started,
           after_fence=after["fence"], recovery_updates=recovery_updates, recovered=coordinator_peaks(cluster))


def verify_rows(cluster, db, table_id, retries):
    handle = db.table_by_id(table_id)
    count = handle.count()
    assert type(count) is int and count == WRITE_ROWS, count
    assert [vars(row) for row in handle.order_by(col.id)] == [{"id": key} for key in range(WRITE_ROWS)]
    count, _ = successful_request(cluster, "query.count", plan(handle.describe()), retries)
    assert count == WRITE_ROWS, count
    aggregate, _ = successful_request(cluster, "query.collect", plan(
        handle.describe(), {"do": "select", "columns": [["total", ["count_rows"]]]},
    ), retries)
    assert aggregate == {"columns": [["total", "int"]], "values": [[WRITE_ROWS]], "next": None}, aggregate


def run(cluster, work, count):
    retries = Counter()
    started = time.monotonic()
    db = Database(cluster.url, TOKEN, mode="olap", timeout=30, read_retries=5)
    order = list(range(count))
    random.Random(90147).shuffle(order)
    descriptors = []
    legacy_bindings = {}
    membership = {}
    for step, index in enumerate(order, 1):
        name = name_at(index)
        descriptor, request_id = create(cluster, name, retries)
        table_id = descriptor["id"]
        descriptors.append(descriptor)
        legacy_bindings[name] = [table_id, request_id, True]
        membership[name] = table_id
        if step % 1000 == 0:
            report("namespace-load", names=step, elapsed_seconds=time.monotonic() - started)
    neighbor, _ = create(cluster, "unrelated_commit_ledger", retries, columns=ID)
    membership[neighbor["name"]] = neighbor["id"]
    verify_catalog_limits(cluster, descriptors, legacy_bindings)
    del descriptors, legacy_bindings
    assert len(set(membership.values())) == len(membership)
    original = sorted(membership.items())
    rollover_name = name_at(count - 1)
    retired = membership[rollover_name]
    dropped_payload = {"table_id": retired}
    drop_id = str(uuid.uuid4())
    # Freeze both SDK snapshots before removing a name in a later page.
    python = members(db.table_memberships(page_size=PAGE_SIZE))
    first = next(python)
    assert first == original[0]
    with typescript_membership(cluster, work, "pinned-before-ddl", original, retired, rollover_name, None, held=True):
        ready = threading.Barrier(2)
        drop_finished = threading.Event()
        wrote_during_ddl = threading.Event()

        def unrelated_writes():
            writer_retries = Counter()
            ready.wait(10)
            for key in range(WRITE_ROWS):
                if key == 1:
                    assert drop_finished.wait(40)
                result, _ = successful_request(cluster, "table.insert", {
                    "table_id": neighbor["id"], "row": {"id": key},
                }, writer_retries)
                assert result is None, (key, result)
                if key == 1:
                    wrote_during_ddl.set()
            return writer_retries

        with ThreadPoolExecutor(max_workers=1) as pool:
            writer = pool.submit(unrelated_writes)
            ready.wait(10)
            try:
                result, _ = successful_request(cluster, "table.drop", dropped_payload, retries, request_id=drop_id)
                assert result is None, result
            finally:
                drop_finished.set()
            assert wrote_during_ddl.wait(40), "no unrelated insert acknowledged between drop and recreate"
            recreated, _ = create(cluster, rollover_name, retries, columns=ID)
            successor = recreated["id"]
            assert successor != retired and successor not in membership.values()
            fresh, _ = create(cluster, "regional_customer_fulfillment_rollup", retries, columns=ID)
            membership[rollover_name] = successor
            membership[fresh["name"]] = fresh["id"]
            retries.update(writer.result(timeout=45))

        require_not_found(cluster, retired)
        assert db.table_by_id(successor).describe().columns == dict(ID)
        verify_rows(cluster, db, neighbor["id"], retries)
        verify_membership([first, *python], original, "pinned-before-ddl", "python")

    # A separate pinned iterator starts before the cold fence and reads its
    # later pages once the replacement processes have taken over.
    live = sorted(membership.items())
    python = members(db.table_memberships(page_size=PAGE_SIZE))
    first = next(python)
    with typescript_membership(cluster, work, "pinned-across-cold", live, retired, rollover_name, successor, held=True):
        cold_restart(cluster, retries)
        verify_membership([first, *python], live, "pinned-across-cold", "python")

    with typescript_membership(cluster, work, "after-cold", live, retired, rollover_name, successor):
        verify_membership(list(members(db.table_memberships(page_size=PAGE_SIZE))), live, "after-cold", "python")
    require_not_found(cluster, retired)
    replayed, _ = successful_request(cluster, "table.drop", dropped_payload, retries, request_id=drop_id)
    assert replayed is None
    assert db.table(rollover_name).describe().id == db.table_by_id(successor).describe().id == successor
    verify_rows(cluster, db, neighbor["id"], retries)
    report("namespace-capacity", names=len(live), unrelated_rows=WRITE_ROWS,
           retired_id=retired, successor_id=successor, retry_errors=dict(retries),
           elapsed_seconds=time.monotonic() - started, verdict="pass", **coordinator_peaks(cluster))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "server/target/release/nabedra-db")
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--profile", choices=NAME_COUNTS, default="quick")
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=False)
    cluster = LocalCluster(args.binary, args.directory / "cluster", count=1, partition_size="1 MiB")
    try:
        cluster.start()
        run(cluster, args.directory, NAME_COUNTS[args.profile])
    finally:
        cluster.close()


if __name__ == "__main__":
    main()
