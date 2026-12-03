#!/usr/bin/env python3.11
"""Replay OLAP release customer checks using the installed Python package.

Run from the repository root with the checkout ORM installed in a venv.
The default local cluster runs the documented conditional HTTP store fixture.
The sharded case runs a million rows through two or more real worker processes.
The replacement case isolates distributed COUNT across a worker process replacement.
With --s3 it uses NABEDRA_TEST_S3_BUCKET and standard AWS credentials instead.
S3 needs the AWS CLI and permission to list and delete object versions.
Use --url and NABEDRA_TOKEN to run individual cases against a standalone server.
"""
import argparse
from collections import Counter, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import http.client
import io
import json
from http.client import HTTPConnection
import math
import os
from pathlib import Path
import random
import re
import select
import signal
import socket
import socketserver
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
import uuid
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts"))

from acceptance_nodes import FrontDoor, announcement, receive, send, write
from acceptance_scheduler import wait_for
from nabedra import (
    AuthenticationError, ConflictError, Database, LimitExceededError, NabedraError,
    NotFoundError, TransportError, UnknownOutcomeError,
    ValidationError, agg, col,
)


SCHEMA = {"id": int, "segment": str, "event_ms": int, "amount": float, "active": bool}
TOKEN = "d" * 43
STORE_TOKEN = "fixture-store-token"
QUERY = {"select": None, "filter": None, "group_by": None, "aggregates": None, "order_by": None, "limit": None}


def scheduler_state(control, *, term=None):
    """Read the scheduler from a live OLAP control root."""
    assert isinstance(control, dict) and type(control.get("version")) is int and control["version"] == 1
    assert "scheduler" in control, "control root lacks scheduler"
    scheduler = control["scheduler"]
    counters = ("scheduler_term", "cooldown_until_ms", "backoff_until_ms", "failures")
    assert isinstance(scheduler, dict) and set(scheduler) - {"coordinator_node"} == {*counters, "low_since_ms"}
    assert all(type(scheduler[key]) is int and scheduler[key] >= 0 for key in counters), scheduler
    assert scheduler["scheduler_term"] > 0, scheduler
    assert term is None or scheduler["scheduler_term"] == term, scheduler
    low_since = scheduler["low_since_ms"]
    assert low_since is None or type(low_since) is int and low_since >= 0, scheduler
    coordinator = scheduler.get("coordinator_node")
    if coordinator is not None:
        assert isinstance(coordinator, str) and str(uuid.UUID(coordinator)) == coordinator, scheduler
    return scheduler


def report(case, **details):
    print(json.dumps({"case": case, **details}, ensure_ascii=False), flush=True)


def expected(error_type, call, label):
    try:
        call()
    except error_type as error:
        report(label, error=type(error).__name__, code=error.code,
               status=error.status_code, outcome=error.outcome, message=str(error))
        return
    raise AssertionError(f"{label}: expected {error_type.__name__}")


def fresh(db, name, schema=SCHEMA):
    return db.create_table(f"{name}_{uuid.uuid4().hex[:10]}", schema, key="id")


def port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class ShardProbeDoor(FrontDoor):
    # A worker's scan window, heartbeat and receipt polls share this TCP listener.
    request_queue_size = 128


class ShardReplyProbe(socketserver.BaseRequestHandler):
    """Forward real worker traffic and observe the first framed job reply."""

    def handle(self):
        target = self.server.target
        if target is None:
            return
        probe = self.server.probe
        request_line = bytearray() if probe is not None else None
        reply = None
        try:
            with socket.create_connection(target, timeout=5) as upstream:
                peers = {self.request: upstream, upstream: self.request}
                deadline = time.monotonic() + 60
                while time.monotonic() < deadline:
                    ready, _, _ = select.select(list(peers), [], [], 0.2)
                    for peer in ready:
                        chunk = peer.recv(65536)
                        if not chunk:
                            return
                        if peer is self.request and request_line is not None:
                            request_line.extend(chunk)
                            if b"\r\n" in request_line or len(request_line) > 1024:
                                if request_line.startswith(b"POST /internal/v1/jobs "):
                                    reply = bytearray()
                                request_line = None
                        if peer is upstream and reply is not None:
                            reply.extend(chunk[:96 * 1024 - len(reply)])
                            try:
                                observed = self.observe(reply, probe)
                            except (http.client.HTTPException, ValueError, KeyError):
                                observed = True
                            if observed or len(reply) == 96 * 1024:
                                reply = None
                        peers[peer].sendall(chunk)
        except OSError:
            return

    def observe(self, reply, probe):
        if b"\r\n\r\n" not in reply:
            return False
        # HTTPResponse handles chunked transfer decoding, including a frame
        # split over multiple chunks. The relay continues sending raw bytes.
        with closing(http.client.HTTPResponse(ReplyPrefix(reply))) as response:
            response.begin()
            auth = response.getheader("X-Nabedra-Auth")
            if response.status != 200 or not auth or not response.getheader("X-Nabedra-Signature"):
                return True
            sender = json.loads(bytes.fromhex(auth))["sender"]
            try:
                frame = response.read(5)
                size = int.from_bytes(frame[1:], "big")
                if len(frame) < 5:
                    return False
                if frame[0] != 1 or not 0 < size <= 64 * 1024:
                    return True
                body = response.read(size)
                if len(body) != size:
                    return False
                result = json.loads(body)
            except http.client.IncompleteRead:
                return False
        if result["operation_id"] == probe[0] and result["result"]["kind"] == "count":
            payload = result["result"]["payload"]
            with self.server.lock:
                probe[1].append((result["job_id"], sender["node_id"], sender["incarnation"], payload))
        return True


class ReplyPrefix(io.BytesIO):
    def makefile(self, mode):
        return self


class LocalCluster:
    """The supervised API and registered workers from acceptance_nodes.py."""

    def __init__(self, binary, root, count, partition_size, *, sharded=False, s3=False):
        self.binary, self.root, self.count = str(binary.resolve()), root.resolve(), count
        self.children, self.workers, self.channels = [], {}, []
        self.worker_doors = []
        self.worker_starts = Counter()
        self.sharded, self.s3 = sharded, s3
        self.store = None
        self.url = f"http://127.0.0.1:{port()}"
        self.worker_urls = [f"http://127.0.0.1:{port()}" for _ in range(count)]
        self.identity = str(uuid.uuid4())
        self.worker_ids = [str(uuid.uuid4()) for _ in range(count)]
        self.template = {"operation_slots": 4, "partition_slots": 4, "queue_size": 64,
                         "partition_size": partition_size}

    def start(self):
        self.root.mkdir(parents=True, exist_ok=False)
        self.log = (self.root / "server.log").open("wb")
        self.env = {"PATH": os.defpath, "RUST_LOG": "warn"}
        if self.s3:
            run = os.environ.get("NABEDRA_REQUEST_ID") or self.identity
            if not re.fullmatch(r"[A-Za-z0-9._-]{1,80}", run) or run in (".", ".."):
                raise ValueError("invalid NABEDRA_REQUEST_ID")
            self.env = {**os.environ, "RUST_LOG": "warn", "AWS_PAGER": ""}
            self.storage = {"driver": "s3", "options": {
                "bucket": os.environ["NABEDRA_TEST_S3_BUCKET"],
                "region": os.environ.get("NABEDRA_TEST_S3_REGION", "us-east-1"),
                "namespace": f"runs/{run}/{self.identity}/"}}
        else:
            self.env["NABEDRA_STORE_TOKEN"] = STORE_TOKEN
            address = self.start_store()
            self.storage = {"driver": "http", "options": {
                "base_url": f"http://{address['host']}:{address['port']}",
                "namespace": "customer/", "token_file": "token", "ca_file": None}}
            token = self.root / "token"
            token.write_text(STORE_TOKEN + "\n")
            token.chmod(0o600)
        self.namespace = self.storage["options"]["namespace"]
        if self.sharded:
            for index in range(self.count):
                door = self.make_worker_door()
                self.worker_doors.append(door)
                self.worker_urls[index] = door.url
        write(self.root / "auth", {"data_token": TOKEN, "admin_token": "a" * 43,
                                   "enrollment_token": "e" * 43})
        write(self.root / "api.json", {"version": 1, "cluster_id": self.identity,
              "bind": self.url.removeprefix("http://"), "advertise_url": self.url,
              "api_urls": [self.url], "storage": self.storage, "auth_file": "auth",
              "tls": None, "worker": {**self.template, "listen": "127.0.0.1:0"}})
        self.start_api()
        for index in range(self.count):
            self.start_worker(index)
        self.wait_ready()

    def make_worker_door(self):
        door = ShardProbeDoor()
        door.RequestHandlerClass = ShardReplyProbe
        door.probe = None
        return door

    def start_store(self):
        self.store = self.spawn(sys.executable, str(ROOT / "scripts/local_store.py"),
                                "--database", str(self.root / "objects.sqlite"), "--port", "0",
                                "--namespace", "customer/")
        return announcement(self.store)

    def spawn(self, *args, env=None, pass_fds=(), diagnostics=None):
        process = subprocess.Popen(args, env=env or self.env, pass_fds=pass_fds,
                                   stdout=subprocess.PIPE, stderr=diagnostics or self.log)
        self.children.append(process)
        return process

    def start_api(self, *, cold=False, startup_timeout=50):
        channel, child_channel = socket.socketpair()
        self.channels.append(channel)
        channel.settimeout(startup_timeout)
        extra = ["--cold-start"] if cold else []
        with child_channel:
            self.api = self.spawn(self.binary, "api", "--config", str(self.root / "api.json"),
                                  *extra, env={**self.env,
                                  "NABEDRA_SUPERVISOR_FD": str(child_channel.fileno())},
                                  pass_fds=(child_channel.fileno(),))
        send(channel, {"version": 1, "type": "init", "name": "Customer",
                       "initial_policy": {"mode": "fixed", "desired": self.count,
                                          "min_nodes": self.count, "max_nodes": self.count},
                       "provisioning": "external", "bridge": None})
        prepared = receive(channel)
        assert prepared["type"] == "prepared" and prepared["cluster_id"] == self.identity, prepared
        send(channel, {"version": 1, "type": "activate"})
        deadline = time.monotonic() + startup_timeout
        recovery_updates = 0
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("API did not finish startup")
            channel.settimeout(remaining)
            message = receive(channel)
            assert message["version"] == 1 and message["cluster_id"] == self.identity, message
            if message["type"] == "ready":
                return recovery_updates
            assert message["type"] == "recovering", message
            recovery_updates += 1
            report("api-recovering", cluster_id=self.identity, recovery_updates=recovery_updates,
                   remaining_seconds=round(remaining, 2))

    def start_worker(self, index):
        url = self.worker_urls[index]
        previous = self.node(index)
        path = self.root / f"worker-{index}.json"
        listen = "127.0.0.1:0" if self.sharded else url.removeprefix("http://")
        write(path, {**self.template, "listen": listen,
                     "version": 1, "cluster_id": self.identity, "node_id": self.worker_ids[index],
                     "request_id": None, "api_urls": [self.url], "advertise_url": url,
                     "storage": self.storage, "enrollment_token": "e" * 43, "tls": None})
        self.worker_starts[index] += 1
        diagnostic_path = self.root / f"worker-{index}-boot-{self.worker_starts[index]}.log"
        with diagnostic_path.open("wb") as diagnostics:
            child = self.spawn(self.binary, "worker", "--bootstrap", str(path), diagnostics=diagnostics)
        self.workers[index] = child
        bound = announcement(child)["bound_url"]
        if self.sharded:
            host, worker_port = bound.removeprefix("http://").split(":")
            self.worker_doors[index].target = (host, int(worker_port))
        else:
            assert bound == url

        def ready():
            if child.poll() is not None:
                raise AssertionError(f"worker {index} exited {child.returncode} before readiness: {diagnostic_path}")
            node = self.node(index)
            return (node and node["state"] == "ready"
                    and node["incarnation"] != (previous or {}).get("incarnation"))

        wait_for(ready, f"worker {index} did not reach ready with its new incarnation", 50)

    def node(self, index):
        control = self.read_object("cluster/control.json")
        return next((node for node in (control or {}).get("nodes", [])
                     if node["node_id"] == self.worker_ids[index]), None)

    def aws(self, *args):
        return subprocess.check_output(
            ["aws", *args, "--region", self.storage["options"]["region"]],
            env=self.env, timeout=30,
        )

    def read_object(self, relative):
        key = self.namespace + relative
        if self.s3:
            bucket = self.storage["options"]["bucket"]
            return json.loads(self.aws("s3", "cp", f"s3://{bucket}/{key}", "-", "--only-show-errors"))
        database = (self.root / "objects.sqlite").as_uri() + "?mode=ro"
        try:
            with closing(sqlite3.connect(database, uri=True, timeout=0.2)) as db:
                row = db.execute("SELECT body FROM objects WHERE key = ?", (key,)).fetchone()
        except sqlite3.OperationalError:
            return None
        return json.loads(row[0]) if row is not None else None

    def has_data_versions(self, table_id):
        prefix = f"{self.namespace}tables/{table_id}/"
        if self.s3:
            page = json.loads(self.aws(
                "s3api", "list-object-versions", "--bucket", self.storage["options"]["bucket"],
                "--prefix", prefix, "--no-paginate", "--max-keys", "1", "--output", "json",
            ))
            return bool(page.get("Versions") or page.get("DeleteMarkers"))
        request = Request(self.storage["options"]["base_url"] + "/v1/maintenance",
                          data=json.dumps({"operation": "list_versions", "prefix": prefix,
                                           "cursor": None, "limit": 1}).encode(),
                          headers={"Authorization": "Bearer " + STORE_TOKEN,
                                   "Content-Type": "application/json"})
        with urlopen(request, timeout=5) as response:
            return bool(json.load(response)["versions"])

    @contextmanager
    def observe_shards(self, operation_id):
        hits = [[] for _ in self.worker_doors]
        for door, records in zip(self.worker_doors, hits):
            door.probe = operation_id, records
        try:
            yield hits
        finally:
            for door in self.worker_doors:
                door.probe = None

    def stop_worker(self, index):
        child = self.workers[index]
        child.send_signal(signal.SIGTERM)
        try:
            exit_code = child.wait(timeout=45)
        except subprocess.TimeoutExpired:
            report("worker-shutdown-timeout", worker=index, seconds=45)
            child.kill()
            child.wait(5)
            raise
        report("worker-stopped", worker=index, exit_code=exit_code)
        assert exit_code == 0

    def restart(self, index=0):
        self.stop_worker(index)
        if self.count == 1:
            self.api.terminate()
            assert self.api.wait(30) == 0
            self.start_api(cold=True)
        else:
            wait_for(
                lambda: (node := self.node(index)) and node["state"] in ("lost", "stopped"),
                "the stopped worker did not reach a fenced state",
                50,
            )
        self.start_worker(index)
        self.wait_ready()

    def wait_ready(self):
        client = Database(self.url, TOKEN, mode="olap", timeout=4)

        def accepts_operations():
            try:
                client.tables()
                return True
            except NabedraError:
                return False

        wait_for(accepts_operations, "workers did not accept table.list", 45)

    def close(self):
        for child in reversed(self.children):
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(8)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(5)
            child.stdout.close()
        for channel in self.channels:
            channel.close()
        for door in self.worker_doors:
            door.close()
        if hasattr(self, "log"):
            self.log.close()


@contextmanager
def deployment(args):
    if args.url:
        yield args.url, os.environ["NABEDRA_TOKEN"], None
        return
    cluster = LocalCluster(args.binary, args.directory, args.workers, args.partition_size,
                           sharded=args.case in ("sharded", "replacement"), s3=args.s3)
    try:
        cluster.start()
        report("local-ready", url=cluster.url, workers=args.workers,
               partition_size=args.partition_size, directory=str(args.directory),
               storage=cluster.storage["driver"], namespace=cluster.namespace)
        yield cluster.url, TOKEN, cluster
    finally:
        cluster.close()


def document(path, revision=None):
    if revision is None:
        return (ROOT / path).read_text()
    return subprocess.check_output(["git", "show", f"{revision}:{path}"], cwd=ROOT, text=True)


def docs_static(revision):
    readme = document("README.md", revision)
    tutorial = document("server/TUTORIAL.md", revision)
    reference = document("orm/python/docs/reference.md", revision)
    cluster = document("server/docs/reference.md", revision).split("## Cluster process acceptance")[1]
    checks = {
        "cluster-engine": "--no-default-features --features olap" in cluster.split("```")[1],
        "manual-ci": "manually dispatch" in readme and "on every push" not in readme,
        "cold-restart": "--cold-start" in tutorial.split("## 7 Restart")[1].split("## 8")[0],
        "streaming-links": all("docs/streaming.md" in source for source in (tutorial, reference)),
        "request-replay": "request IDs do not\ndeduplicate writes" not in tutorial,
        "receipt-token-and-table": 'table = client.table("guide_users")' in reference
                                   and 'token="data-token"' not in reference,
    }
    for check, passed in checks.items():
        report("doc-check", check=check, passed=passed, revision=revision or "checkout")
    return 0 if all(checks.values()) else 1


def markdown_python(path):
    return re.findall(r"^```python\n(.*?)^```\s*$", document(path),
                      flags=re.MULTILINE | re.DOTALL)


def docs(url, token, restart=None):
    os.environ["NABEDRA_TOKEN"] = token
    python_readme = "orm/python/README.md"
    tutorial = "server/TUTORIAL.md"
    reference = "orm/python/docs/reference.md"

    def run_block(path, index, scope):
        source = markdown_python(path)[index].replace("http://127.0.0.1:8000", url)
        exec(compile(source, f"{path} block {index + 1}", "exec"), scope)
        report("doc-block", path=path, block=index + 1, verdict="pass")

    run_block(python_readme, 0, {})
    tutorial_scope = {}
    for i in range(5):
        run_block(tutorial, i, tutorial_scope)
    report("tutorial-initial-steps", table_id=tutorial_scope["tasks"].id)
    if restart is not None:
        restart()
    for i in range(5, 8):
        run_block(tutorial, i, tutorial_scope)
    scope = {}
    run_block(reference, 0, scope)
    assert scope["rows"] == [{"id": "alice", "age": 25}]
    assert scope["count"] == 1 and scope["updated"] and scope["deleted"]
    run_block(reference, 2, scope)
    example_errors = 0
    for name, injected in (("fresh-session", {}), ("table-defined", {"table": scope["users"]})):
        try:
            run_block(reference, 3, injected)
        except (NameError, NabedraError) as error:
            report("doc-receipt-snippet", context=name, error=type(error).__name__, message=str(error))
            example_errors += 1
    scope["users"].drop()
    assert example_errors == 0, "the documented receipt snippet failed"


def sample_row(key, version=0):
    return {"id": key, "segment": ("web", "ios", "安卓")[abs(key) % 3],
            "event_ms": 1_767_225_600_000 + key, "amount": float((key + version) % 271) / 4,
            "active": (key + version) % 5 != 0}


def edge(db, url, token):
    table = fresh(db, "events")
    assert table.get(0) is None and table.query().count() == 0
    assert table.query().collect() == [] and table.insert_many([]) == 0
    assert table.query().limit(0).collect() == [] and table.query().limit(0).count() == 0
    with table.query().stream(batch_rows=2) as batches:
        assert list(batches) == []
    key_values = [-(2**63), -2, 2**63 - 1]
    rows = [sample_row(key) | {"event_ms": key, "segment": "🧑🏿‍💻 Zürich 測試\u0000"}
            for key in key_values]
    rows[1]["segment"] += "x" * 1_000_000
    assert table.insert_many(rows) == 3
    assert table.query().collect() == rows
    for row in rows:
        assert table.get(row["id"]) == row
    for value in (math.nan, math.inf, -math.inf):
        expected(ValidationError, lambda: table.insert(sample_row(42) | {"amount": value}),
                 f"non-finite-float-{value}")
    for key in (-(2**63) - 1, 2**63):
        expected(ValidationError, lambda: table.insert(sample_row(5) | {"id": key}), f"int-overflow-{key}")
    expected(ConflictError, lambda: table.insert_many([sample_row(41), rows[0]]), "atomic-conflict")
    assert table.get(41) is None
    expected(AuthenticationError, lambda: Database(url, "wrong").tables(), "wrong-token")
    for bad in ("not-a-url", "https://host:wrong", "ftp://host", "http://user:pass@host",
                "http://host/?query=1", "http://host/#fragment"):
        expected(ValidationError, lambda: Database(bad, token), f"bad-url-{bad}")
    expected(TransportError, lambda: Database(f"http://127.0.0.1:{port()}", token, timeout=2).tables(),
             "server-down")
    table.drop()
    replacement = db.create_table(table.name, SCHEMA, key="id")
    assert replacement.id != table.id and replacement.query().count() == 0
    expected(NotFoundError, lambda: table.get(-2), "stale-get")
    expected(NotFoundError, lambda: table.insert_many([]), "stale-empty-insert")
    expected(NotFoundError, table.query().collect, "stale-collect")
    replacement.drop()
    report("edge-summary", verdict="pass")


def row_limits(db):
    table = fresh(db, "events_row_limit", {"id": int})
    for offset in range(0, 100_000, 10_000):
        assert table.insert_many({"id": key} for key in range(offset, offset + 10_000)) == 10_000
    table.insert({"id": 100_000})
    assert table.query().count() == 100_001
    assert table.get(100_000) == {"id": 100_000}
    assert len(table.query().limit(9_999).collect()) == 9_999
    assert len(table.query().limit(10_000).collect()) == 10_000
    expected(LimitExceededError, table.query().limit(10_001).collect, "collect-10001")
    expected(LimitExceededError, table.query().collect, "collect-without-limit")
    expected(LimitExceededError, lambda: table.insert_many({"id": n} for n in range(100_001, 110_002)),
             "batch-10001")
    assert table.get(100_001) is None and table.query().count() == 100_001
    assert table.delete(99_999)
    table.insert({"id": 100_001})
    with table.query().stream(batch_rows=10_000) as batches:
        stream_rows = 0
        for batch in batches:
            for row in batch:
                assert row["id"] == stream_rows + (stream_rows >= 99_999)
                stream_rows += 1
    assert stream_rows == table.query().count() == 100_001
    table.drop()
    report("row-limits-summary", verdict="pass", table_rows=100_001, stream_rows=stream_rows)


def byte_limits(db):
    table = fresh(db, "events_byte_limit", {"id": int, "payload": str})
    payload = "x" * (1 << 20)
    for offset in range(0, 64, 7):
        size = min(7, 64 - offset)
        assert table.insert_many({"id": key, "payload": payload} for key in range(offset, offset + size)) == size
    table.insert({"id": 64, "payload": "z"})
    grown = "z" * len(payload)
    assert table.update(64, {"payload": grown})
    assert table.get(64) == {"id": 64, "payload": grown} and table.query().count() == 65
    expected(LimitExceededError, table.query().limit(8).collect, "collect-over-8MiB")
    assert len(table.query().limit(7).collect()) == 7
    assert table.query().select("id").collect() == [{"id": key} for key in range(65)]
    expected(LimitExceededError, lambda: table.insert({"id": 65, "payload": "x" * (8 << 20)}),
             "insert-over-8MiB")
    assert table.get(65) is None
    decoded_bytes = stream_rows = 0
    with table.query().stream(batch_rows=1) as batches:
        for batch in batches:
            assert batch == [{"id": stream_rows, "payload": grown if stream_rows == 64 else payload}]
            decoded_bytes += len(batch[0]["payload"].encode())
            stream_rows += 1
    assert stream_rows == 65 and decoded_bytes == 65 << 20
    table.drop()
    report("byte-limits-summary", verdict="pass", decoded_bytes=decoded_bytes)


DEMO_ROWS = 1_000_000
DEMO_GROUPS = 8
DEMO_SUFFIX = "x" * 89


def demo_payload(key):
    return f"{key:07d}{DEMO_SUFFIX}"


def verify_shard_count(db, table, cluster, expected_rows, stage):
    operation_id = str(uuid.uuid4())
    with cluster.observe_shards(operation_id) as hits:
        count = db.submit("query.count", {"table_id": table.id, "query": QUERY},
                          request_id=operation_id).wait(timeout=45)
    assert count.state == "succeeded" and count.result == str(expected_rows), count
    shards = {}
    workers = []
    for index, records in enumerate(hits):
        member = cluster.node(index)
        assert member and records, f"{stage}: worker {index} did not complete a shard count"
        for job_id, node, incarnation, payload in records:
            assert (node, incarnation) == (member["node_id"], member["incarnation"])
            assert str(uuid.UUID(job_id)) == job_id
            assert 0 < payload["source_rows"] == payload["matched_rows"]
            assert shards.setdefault(job_id, payload) == payload, (stage, job_id, shards[job_id], payload)
        workers.append({"node_id": member["node_id"], "incarnation": member["incarnation"],
                        "shards": len({record[0] for record in records})})
    assert len(shards) > 1 and sum(shard["source_rows"] for shard in shards.values()) == expected_rows, (stage, shards)
    return shards, workers


def verify_demo_scan(db, table, cluster, checksum, stage):
    shards, workers = verify_shard_count(db, table, cluster, DEMO_ROWS, stage)
    grouped = table.group_by("bucket").aggregate(rows=agg.count(), total=agg.sum("id")).collect()
    per_group = DEMO_ROWS // DEMO_GROUPS
    expected_groups = [
        {"bucket": i, "rows": per_group,
         "total": per_group * (2 * i + (per_group - 1) * DEMO_GROUPS) // 2}
        for i in range(DEMO_GROUPS)
    ]
    assert sorted(grouped, key=lambda row: row["bucket"]) == expected_groups

    actual = hashlib.sha256()
    stream_rows = decoded_bytes = 0
    with table.query().select("id", "bucket", "payload").stream(batch_rows=4096) as batches:
        for batch in batches:
            assert 0 < len(batch) == min(4096, DEMO_ROWS - stream_rows)
            for row in batch:
                assert row["id"] == stream_rows and row["bucket"] == stream_rows % DEMO_GROUPS
                data = row["payload"].encode()
                actual.update(data)
                decoded_bytes += len(data)
                stream_rows += 1
    digest = actual.hexdigest()
    assert stream_rows == DEMO_ROWS
    assert decoded_bytes == DEMO_ROWS * len(demo_payload(0)) and decoded_bytes > (64 << 20)
    assert digest == checksum, (stage, digest, checksum)
    report("sharded-scan", stage=stage, rows=stream_rows, decoded_bytes=decoded_bytes,
           sha256=digest, shards=len(shards), workers=workers, groups=grouped)
    return workers


def replacement_count(db, cluster):
    table = fresh(db, "replacement_count", {"id": int, "payload": str})
    rows = [{"id": key, "payload": hashlib.shake_256(str(key).encode()).hexdigest(128)}
            for key in range(2048)]
    assert table.insert_many(rows) == len(rows)
    def row_digest(values):
        return hashlib.sha256(json.dumps(values, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    checksum = row_digest(rows)
    before, workers = verify_shard_count(db, table, cluster, len(rows), "before-replacement")
    for role in ("worker", "scheduler"):
        coordinator = cluster.read_object("cluster/control.json")["scheduler"]["coordinator_node"]
        index = next(i for i, member in enumerate(workers)
                     if (member["node_id"] == coordinator) == (role == "scheduler"))
        cluster.restart(index)
        after, replacements = verify_shard_count(db, table, cluster, len(rows), "after-" + role)
        assert before == after, (role, len(before), len(after))
        recovered = table.query().order_by("id").collect()
        assert len(recovered) == len(rows) and row_digest(recovered) == checksum, role
        for i, (old, new) in enumerate(zip(workers, replacements, strict=True)):
            assert old["node_id"] == new["node_id"]
            assert (old["incarnation"] != new["incarnation"]) == (i == index)
        workers = replacements
        report("replacement-count", role=role, rows=len(rows), shards=len(after),
               sha256=checksum, workers=workers, verdict="pass")
    table.drop()


def sharded_demo(db, cluster):
    schema = {"id": int, "bucket": int, "payload": str}
    table = fresh(db, "sharded_demo", schema)
    expected_digest = hashlib.sha256()
    started = time.monotonic()
    for start in range(0, DEMO_ROWS, 10_000):
        rows = []
        for key in range(start, start + 10_000):
            payload = demo_payload(key)
            expected_digest.update(payload.encode())
            rows.append({"id": key, "bucket": key % DEMO_GROUPS, "payload": payload})
        assert table.insert_many(rows) == len(rows), start
        if (start + len(rows)) % 100_000 == 0:
            report("sharded-load", rows=start + len(rows), seconds=round(time.monotonic() - started, 2))
    checksum = expected_digest.hexdigest()
    before = verify_demo_scan(db, table, cluster, checksum, "before-replacement")
    cluster.restart()
    after = verify_demo_scan(db, table, cluster, checksum, "after-replacement")
    assert after[0]["node_id"] == before[0]["node_id"]
    assert after[0]["incarnation"] != before[0]["incarnation"]
    assert [worker["incarnation"] for worker in after[1:]] == [
        worker["incarnation"] for worker in before[1:]
    ]

    expected(LimitExceededError, table.query().limit(10_001).collect, "sharded-collect-10001")
    expected(LimitExceededError, lambda: table.insert_many(
        {"id": i, "bucket": 0, "payload": ""} for i in range(DEMO_ROWS, DEMO_ROWS + 10_001)
    ), "sharded-batch-10001")
    expected(LimitExceededError, lambda: table.insert(
        {"id": DEMO_ROWS, "bucket": 0, "payload": "x" * (8 << 20)}
    ), "sharded-insert-over-8MiB")
    assert table.get(DEMO_ROWS) is None

    table = table.add_column("note", str)
    assert table.nullable_columns == {"note"}
    assert table.where(col("note").is_null()).count() == DEMO_ROWS
    assert table.get(0)["note"] is None and table.get(DEMO_ROWS - 1)["note"] is None
    assert table.update(0, {"note": "old identity"})
    assert table.where(col("note").is_not_null()).select("id", "note").collect() == [
        {"id": 0, "note": "old identity"}
    ]
    assert table.update(DEMO_ROWS - 1, {"note": "temporary"})
    assert table.update(DEMO_ROWS - 1, {"note": None})
    assert table.get(DEMO_ROWS - 1)["note"] is None
    table = table.drop_column("note")
    assert "note" not in table.get(0)
    table = table.add_column("note", int)
    assert table.schema["note"] is int and table.get(0)["note"] is None
    assert table.where(col("note").is_null()).count() == DEMO_ROWS
    assert table.update(DEMO_ROWS - 1, {"note": 17})
    assert table.where(col("note").is_not_null()).select("id", "note").collect() == [
        {"id": DEMO_ROWS - 1, "note": 17}
    ]
    report("sharded-schema", table_id=table.id, verdict="pass")

    survivor = {"id": 0, "bucket": 0, "payload": "replacement"}
    head_key = f"table-control/heads/{table.id}.json"
    with table.query().select("id", "payload").stream(batch_rows=1, prefetch_batches=0) as pinned:
        assert next(pinned) == [{"id": 0, "payload": demo_payload(0)}]
        assert cluster.has_data_versions(table.id), "missing live data before drop"
        pins = set(cluster.read_object(head_key)["pins"])
        assert pins, "stream open did not pin the live head"
        table.drop()
        replacement = db.create_table(table.name, schema, key="id")
        assert replacement.id != table.id
        replacement.insert(survivor)
        head = cluster.read_object(head_key)
        assert head["state"] == "retired" and pins.intersection(head["pins"])
        assert cluster.has_data_versions(table.id) and cluster.has_data_versions(replacement.id)
        assert next(pinned) == [{"id": 1, "payload": demo_payload(1)}]
    wait_for(lambda: not cluster.has_data_versions(table.id), "retired versions were not swept", 180)
    assert cluster.read_object(head_key)["state"] == "retired"
    expected(NotFoundError, lambda: table.get(0), "sharded-retired-handle")
    assert replacement.query().collect() == [survivor]
    assert cluster.has_data_versions(replacement.id)
    report("sharded-gc", retired=table.id, replacement=replacement.id, verdict="pass")
    replacement.drop()


def wire(db, url, token):
    table = fresh(db, "wire_limit", {"id": int, "payload": str})
    def pack(value):
        return json.dumps(value, separators=(",", ":")).encode()

    host = url.removeprefix("http://")
    for delta in (-1, 0, 1):
        envelope = {"request_id": str(uuid.uuid4()), "operation": "table.upsert",
                    "payload": {"table_id": table.id, "row": {"id": 1, "payload": ""}}}
        request_size = (8 << 20) - len(pack(envelope)) + delta
        envelope["payload"]["row"]["payload"] = "x" * request_size
        conn = HTTPConnection(host, timeout=30)
        try:
            headers = {"Content-Type": "application/json", "Authorization": "Bearer " + token}
            if delta > 0:
                # A length above the ceiling is rejected at ingress. Do not
                # race the early response by sending the rejected body.
                conn.putrequest("POST", "/v1/operations")
                for name, value in headers.items():
                    conn.putheader(name, value)
                conn.putheader("Content-Length", str((8 << 20) + delta))
                conn.endheaders()
            else:
                conn.request("POST", "/v1/operations", pack(envelope), headers=headers)
            response = conn.getresponse()
            body = response.read()
            try:
                summary = json.loads(body) if len(body) < 5_000 else "<large>"
            except json.JSONDecodeError:
                summary = body[:1_000].decode(errors="replace")
            report("wire-request", bytes=(8 << 20) + delta, status=response.status, body=summary)
        finally:
            conn.close()
    table.drop()

    table = fresh(db, "response_limit", {"id": int, "payload": str})
    overhead = len(pack({"request_id": str(uuid.uuid4()), "data": [{"payload": ""}, {"payload": ""}]}))
    half = 4 << 20
    table.insert({"id": 1, "payload": "x" * half})
    for delta in (-1, 0, 1):
        second = half - overhead + delta
        table.upsert({"id": 2, "payload": "x" * second})
        collect = table.query().select("payload").collect
        if delta > 0:
            expected(LimitExceededError, collect, "response-8MiB-plus-one")
        else:
            assert [len(row["payload"]) for row in collect()] == [half, second]
            report("wire-response", bytes=(8 << 20) + delta, verdict="pass")
    table.drop()

    for columns in (127, 128, 129):
        schema = {"id": int} | {f"c{i}": bool for i in range(columns - 1)}
        if columns == 129:
            expected(LimitExceededError, lambda: fresh(db, "schema_boundary", schema), "schema-129")
        else:
            table = fresh(db, "schema_boundary", schema)
            assert len(table.schema) == columns
            table.drop()
            report("schema-boundary", columns=columns, verdict="pass")


def receipt_wire(db, url, token):
    table = fresh(db, "receipt_wire_limit", {"id": int, "payload": str})
    fields = {"request_id": str(uuid.uuid4()), "data": [{"payload": ""}, {"payload": ""}]}
    overhead = len(json.dumps(fields, separators=(",", ":")).encode())
    half = 4 << 20
    table.insert({"id": 1, "payload": "x" * half})
    table.insert({"id": 2, "payload": "x" * (half - overhead)})
    rows = table.query().select("payload").collect()
    assert sum(len(row["payload"]) for row in rows) + overhead == 8 << 20
    report("receipt-wire-sync", bytes=8 << 20, verdict="pass")

    receipt = db.submit("query.collect", {"table_id": table.id,
                        "query": QUERY | {"select": ["payload"]}})
    try:
        terminal = receipt.wait(timeout=20)
    except NabedraError as error:
        report("receipt-wire-sdk", error=type(error).__name__, message=str(error),
               status=error.status_code, request_id=receipt.request_id)
    else:
        report("receipt-wire-sdk", state=terminal.state, error=terminal.error)
    path = f"/v1/requests/{receipt.run_id}/{receipt.request_id}"
    request = Request(f"{url}{path}", headers={"Authorization": "Bearer " + token})
    try:
        response = urlopen(request, timeout=10)
    except HTTPError as error:
        response = error
    with response:
        actual = len(response.read((8 << 20) + 4096))
        report("receipt-wire-http", status=response.status, bytes=actual)
    table.drop()


def stream(db):
    table = fresh(db, "stream_events")
    rows = [sample_row(i) for i in range(107)]
    assert table.insert_many(rows) == 107
    query = table.where(active=True).select("id", "segment").limit(39)
    expected_rows = [{"id": row["id"], "segment": row["segment"]}
                     for row in rows if row["active"]][:39]
    for depth in (0, 1, 2):
        with query.stream(batch_rows=8, prefetch_batches=depth) as batches:
            first = next(iter(batches))
            table.upsert(rows[5] | {"active": True})
            result = list(first)
            while True:
                batch = next(batches, None)
                if batch is None:
                    break
                result.extend(batch)
        assert result == expected_rows, (depth, result, expected_rows)
        table.upsert(rows[5])
    with query.stream(batch_rows=8, drop_last=True) as batches:
        assert list(batches) == [expected_rows[n:n + 8] for n in range(0, 32, 8)]
    with query.stream(batch_rows=8) as batches:
        assert next(iter(batches)) == expected_rows[:8]
    table.drop()
    report("stream-summary", verdict="pass", rows=39, prefetch_depths=[0, 1, 2])


def receipts(db):
    table = fresh(db, "receipt_events", {"id": int})
    request_id = str(uuid.uuid4())
    operation = "table.insert"
    payload = {"table_id": table.id, "row": {"id": 17}}
    accepted = db.submit(operation, payload, request_id=request_id)
    terminal = accepted.wait(timeout=30)
    assert terminal.state == "succeeded", terminal
    second = db.submit(operation, payload, request_id=request_id).wait(timeout=30)
    assert second.state == "succeeded", second
    assert db.receipt(accepted.run_id, accepted.request_id).state == "succeeded"
    expected(ConflictError, lambda: db.submit(operation, payload | {"row": {"id": 18}},
                                              request_id=request_id), "receipt-id-conflict")
    assert table.query().collect() == [{"id": 17}]
    count = db.submit("query.count", {"table_id": table.id, "query": QUERY}).wait(timeout=30)
    assert count.state == "succeeded" and count.result == "1", count
    table.drop()
    report("receipt-summary", verdict="pass", request_id=request_id, replay=second.state)


def cold_replay(db, cluster):
    payload = {"name": f"replay_{uuid.uuid4().hex[:10]}", "schema": {"id": "int64"},
               "key": "id", "format": "parquet"}
    created = db.submit("table.create", payload).wait()
    assert created.state == "succeeded", created
    original = created.result["id"]
    original_table = db.table(payload["name"])
    assert original_table.id == original
    neighbor = fresh(db, "independent", {"id": int})
    namespace = cluster.read_object("catalog.json")
    assert namespace is not None
    with ThreadPoolExecutor(max_workers=2) as pool:
        writes = [pool.submit(target.insert_many, [{"id": key} for key in range(32)])
                  for target in (original_table, neighbor)]
        assert [write.result() for write in writes] == [32, 32]
    neighbor_key = f"table-control/heads/{neighbor.id}.json"
    saved_head = cluster.read_object(neighbor_key)
    assert saved_head is not None
    assert original_table.query().count() == 32
    evolved = original_table.add_column("label", str)
    assert evolved.nullable_columns == {"label"} and evolved.id == original
    assert evolved.drop_column("label").schema == original_table.schema
    assert cluster.read_object(neighbor_key) == saved_head
    assert cluster.read_object("catalog.json") == namespace
    assert neighbor.query().count() == 32
    neighbor.drop()
    report("independent-table-commits", rows_per_table=32, verdict="pass")
    rejected = db.submit("table.create", payload).wait()
    assert rejected.state == "failed" and rejected.error["code"] == "conflict", rejected
    drop_payload = {"table_id": original}
    dropped = db.submit("table.drop", drop_payload).wait()
    assert dropped.state == "succeeded", dropped

    for index in range(cluster.count):
        cluster.stop_worker(index)
    cluster.api.terminate()
    assert cluster.api.wait(30) == 0
    cluster.start_api(cold=True)
    for index in range(cluster.count):
        cluster.start_worker(index)
    cluster.wait_ready()

    assert rejected.poll() == rejected
    retry = db.submit("table.create", payload, request_id=rejected.request_id).wait()
    assert retry.run_id != rejected.run_id
    assert retry.state == "failed" and retry.error == rejected.error, retry
    replacement = db.submit("table.create", payload).wait()
    assert replacement.state == "succeeded" and replacement.result["id"] != original
    for previous, operation, body in [(created, "table.create", payload),
                                      (dropped, "table.drop", drop_payload)]:
        assert previous.poll() == previous
        retry = db.submit(operation, body, request_id=previous.request_id).wait()
        assert retry.state == previous.state and retry.result == previous.result, retry
    table = db.table(payload["name"])
    assert table.id == replacement.result["id"]
    table.drop()
    report("cold-replay", verdict="pass", workers=cluster.count, retired=original)


def health(cluster):
    if cluster is None:
        raise ValueError("health case requires the local documented cluster")
    cluster.store.send_signal(signal.SIGSTOP)
    try:
        for path in ("live", "ready"):
            try:
                response = urlopen(f"{cluster.url}/health/{path}", timeout=7)
            except HTTPError as error:
                response = error
            with response:
                report("health-with-store-unavailable", path=path, status=response.status,
                       body=response.read().decode())
    finally:
        cluster.store.send_signal(signal.SIGCONT)


def process_sample(cluster):
    result = {}
    ticks = os.sysconf("SC_CLK_TCK")
    if isinstance(cluster, LocalCluster):
        targets = {"api": cluster.api, "store": cluster.store}
        targets.update({f"worker{i}": process for i, process in cluster.workers.items()})
    else:
        targets = {"standalone": cluster.process}
    for name, process in targets.items():
        try:
            stat = Path(f"/proc/{process.pid}/stat").read_text().rsplit(")", 1)[1].split()
            rss = int(stat[21]) * os.sysconf("SC_PAGE_SIZE")
            cpu = (int(stat[11]) + int(stat[12])) / ticks
            result[name] = {"pid": process.pid, "rss_mib": round(rss / (1 << 20), 2),
                            "cpu_seconds": round(cpu, 2)}
        except FileNotFoundError:
            pass
    return result


def percentiles(samples):
    ordered = sorted(samples)
    return {f"p{p}": round(ordered[math.ceil(len(ordered) * p / 100) - 1] * 1000, 2)
            for p in (50, 95, 99)}


def dashboard(db, url, token, cluster, args):
    schemas = {
        "events": SCHEMA,
        "orders": {"id": int, "segment": str, "event_ms": int, "amount": float, "active": bool,
                   "customer_id": int, "sku": str},
        "users": {"id": int, "segment": str, "event_ms": int, "amount": float, "active": bool,
                  "email": str},
    }

    def make_row(name, key, version=0):
        values = sample_row(key, version)
        if name == "orders":
            values |= {"customer_id": key % 3_000, "sku": f"SKU-{key % 130}"}
        if name == "users":
            values["email"] = f"customer{key}@example.test"
        return values

    stable = {}
    handles = {}
    for name, schema in schemas.items():
        table = fresh(db, name, schema)
        size = args.event_rows if name == "events" and args.event_rows is not None else args.rows
        rows = [make_row(name, key) for key in range(size)]
        for start in range(0, len(rows), 5_000):
            batch = rows[start:start + 5_000]
            assert table.insert_many(batch) == len(batch)
        assert table.query().count() == len(rows)
        stable[name] = rows
        handles[name] = table
    names = tuple(schemas)
    projected = ("id", "segment", "event_ms")
    dashboard_models = {}
    for name, rows in stable.items():
        for threshold in (10.0, 35.0, 60.0):
            matches = [row for row in rows if row["active"] and row["amount"] >= threshold]
            top = sorted(matches, key=lambda row: (-row["amount"], row["id"]))[:20]
            dashboard_models[name, threshold] = (
                [{field: row[field] for field in projected} for row in top], len(matches))

    metrics = defaultdict(list)
    failures = Counter()
    metrics_lock = threading.Lock()
    started = threading.Barrier(args.readers + args.writers + 1)
    stop = threading.Event()
    fault = threading.Event()
    acknowledged = [dict() for _ in range(args.writers)]
    uncertain = [dict() for _ in range(args.writers)]
    write_counts = Counter()
    recent_receipts = deque(maxlen=24)
    receipts_at_restart = []

    def open_client():
        client = Database(url, token, mode="olap", timeout=12)
        return client, {name: client.table(table.name) for name, table in handles.items()}

    clients = [open_client() for _ in range(args.readers + args.writers)]

    def fail(label, error):
        during_restart = fault.is_set()
        key = (label, type(error).__name__, getattr(error, "code", None), str(error), during_restart)
        with metrics_lock:
            failures[key] += 1
            if failures[key] == 1:
                report("dashboard-error", operation=label, error=key[1], code=key[2],
                       message=key[3], status=getattr(error, "status_code", None),
                       during_restart=during_restart,
                       request_id=getattr(error, "request_id", None))

    def reader(index):
        client, tables = clients[index]
        rng = random.Random(index)
        started.wait(60)
        stop.wait(args.reader_interval * index / args.readers)
        turn = index
        while not stop.is_set():
            name = names[turn % len(names)]
            table = tables[name]
            threshold = (10.0, 35.0, 60.0)[rng.randrange(3)]
            results, count = dashboard_models[name, threshold]
            query = table.where((col("id") >= 0) & (col("amount") >= threshold) & (col("active") == True))
            kind = ("top", "point", "count", "point", "top", "receipt")[turn % 6]
            begin = time.monotonic()
            try:
                if kind == "top":
                    actual = query.order_by("amount", desc=True).limit(20).select(*projected).collect()
                    assert actual == results, (name, threshold, actual[:3], results[:3])
                elif kind == "point":
                    key = rng.randrange(len(stable[name]))
                    assert table.get(key) == stable[name][key], (name, key)
                elif kind == "count":
                    assert query.count() == count, (name, threshold, count)
                else:
                    accepted = client.submit("query.count", {"table_id": table.id,
                                             "query": QUERY | {"limit": 1}})
                    with metrics_lock:
                        recent_receipts.append(accepted)
                    receipt = accepted.wait(timeout=16, poll_interval=0.03)
                    if fault.is_set() and receipt.state == "abandoned":
                        report("dashboard-receipt-abandoned", request_id=receipt.request_id)
                    else:
                        assert (receipt.state, receipt.result) == ("succeeded", "1"), receipt
            except (NabedraError, AssertionError) as error:
                fail(kind, error)
            else:
                with metrics_lock:
                    metrics[kind].append(time.monotonic() - begin)
            turn += 1
            stop.wait(args.reader_interval)

    def writer(index):
        _, tables = clients[args.readers + index]
        started.wait(60)
        stop.wait(args.writer_interval * index / args.writers)
        cycle = 0
        model = acknowledged[index]
        while not stop.is_set():
            name = names[(cycle + index) % len(names)]
            key = -(index * 100_000 + cycle + 1)
            table = tables[name]
            for kind, data in (("insert", make_row(name, key)), ("upsert", make_row(name, key, 1)),
                               ("delete", None) if cycle % 2 == 0 else ("get", None)):
                try:
                    if kind == "insert":
                        table.insert(data)
                    elif kind == "upsert":
                        table.upsert(data)
                    elif kind == "delete":
                        assert table.delete(key) is True, (name, key)
                    else:
                        assert table.get(key) == model[name, key], (name, key)
                except (NabedraError, AssertionError) as error:
                    fail(kind, error)
                    if kind != "get" and isinstance(error, UnknownOutcomeError):
                        uncertain[index][name, key] = data
                    break
                else:
                    if kind != "get":
                        model[name, key] = data
                    with metrics_lock:
                        write_counts[kind] += 1
            cycle += 1
            stop.wait(args.writer_interval)

    start = time.monotonic()
    last = start
    last_metrics = Counter()
    last_error_count = 0
    restart_done = False
    restart_failure = None
    report("dashboard-start", stable_rows={key: len(val) for key, val in stable.items()},
           readers=args.readers, writers=args.writers, seconds=args.seconds)
    with ThreadPoolExecutor(max_workers=args.readers + args.writers) as pool:
        futures = [pool.submit(reader, i) for i in range(args.readers)]
        futures += [pool.submit(writer, i) for i in range(args.writers)]
        try:
            started.wait(60)
            while time.monotonic() - start < args.seconds:
                if args.restart and not restart_done and time.monotonic() - start >= args.seconds / 3:
                    fault.set()
                    with metrics_lock:
                        receipts_at_restart = list(recent_receipts)
                    report("dashboard-restart", elapsed=round(time.monotonic() - start, 2),
                           sampled_receipts=len(receipts_at_restart))
                    try:
                        cluster.restart()
                    except (AssertionError, subprocess.TimeoutExpired) as error:
                        restart_failure = error
                        report("dashboard-restart-failed", elapsed=round(time.monotonic() - start, 2),
                               error=type(error).__name__, message=str(error))
                        break
                    fault.clear()
                    restart_done = True
                    report("dashboard-restart-ready", elapsed=round(time.monotonic() - start, 2))
                    states = Counter()
                    for accepted in receipts_at_restart:
                        try:
                            terminal = accepted.wait(timeout=10, poll_interval=0.05)
                        except NabedraError as error:
                            fail("restart-receipt", error)
                        else:
                            states[terminal.state] += 1
                    report("dashboard-restart-receipts", terminal_states=dict(states))
                if time.monotonic() - last >= args.sample_interval:
                    last = time.monotonic()
                    with metrics_lock:
                        windows = {}
                        for kind, durations in metrics.items():
                            data = durations[last_metrics[kind]:]
                            if data:
                                windows[kind] = {"responses": len(data), "ms": percentiles(data)}
                            last_metrics[kind] = len(durations)
                        error_count = sum(failures.values())
                    report("dashboard-sample", elapsed=round(last - start, 2), windows=windows,
                           errors=error_count - last_error_count,
                           processes=process_sample(cluster) if cluster else {})
                    last_error_count = error_count
                for future in futures:
                    if future.done():
                        future.result()
                time.sleep(0.2)
        finally:
            stop.set()
        for future in futures:
            future.result(timeout=35)

    load_elapsed = round(time.monotonic() - start, 2)
    report("dashboard-load-ended", elapsed=load_elapsed, writes=dict(write_counts),
           uncertain_writes=sum(map(len, uncertain)))
    if restart_failure is not None:
        if not isinstance(cluster, LocalCluster):
            raise restart_failure
        cluster.wait_ready()
    if receipts_at_restart:
        states = Counter()
        settle_deadline = time.monotonic() + 40
        for accepted in receipts_at_restart:
            remaining = settle_deadline - time.monotonic()
            if remaining <= 0:
                states["verification-deadline"] += 1
                continue
            try:
                terminal = accepted.wait(timeout=remaining, poll_interval=0.05)
            except NabedraError as error:
                states[type(error).__name__] += 1
                fail("post-load-receipt", error)
            else:
                states[terminal.state] += 1
        report("dashboard-quiescent-receipts", terminal_states=dict(states))

    for name, table in handles.items():
        model = {row["id"]: row for row in stable[name]}
        for partition in acknowledged:
            model.update({key: row for (owner, key), row in partition.items() if owner == name and row is not None})
        actual = table.where(col("id") < 0).collect()
        observed_rows = {row["id"]: row for row in actual}
        assert len(observed_rows) == len(actual), (name, "duplicate mutable rows")
        for partition in uncertain:
            for (owner, key), alternate in partition.items():
                if owner != name:
                    continue
                observed = observed_rows.get(key)
                assert observed in (model.get(key), alternate), (name, key, observed)
                if observed is None:
                    model.pop(key, None)
                else:
                    model[key] = observed
        actual_count = table.query().count()
        assert actual_count == len(model), (name, "count", actual_count, len(model))
        expected_rows = [model[key] for key in sorted(model) if key < 0]
        assert actual == expected_rows, (name, "mutable rows", len(actual), len(expected_rows))
        for offset in range(0, len(stable[name]), 5_000):
            actual = table.where((col("id") >= offset) & (col("id") < offset + 5_000)).collect()
            assert actual == stable[name][offset:offset + 5_000], (name, offset)
        table.drop()
    report("dashboard-summary", final_model="pass", writes=dict(write_counts),
           uncertain_writes=sum(map(len, uncertain)), load_elapsed=load_elapsed,
           elapsed=round(time.monotonic() - start, 2),
           successes={kind: {"responses": len(values), "ms": percentiles(values)}
                      for kind, values in metrics.items()},
           failures=[{"operation": kind, "type": err, "code": code, "message": message,
                      "count": count, "during_restart": during_restart}
                     for (kind, err, code, message, during_restart), count in failures.items()])
    assert not any(error == "AssertionError" for _, error, _, _, _ in failures), "live model mismatch"
    if restart_failure is not None:
        raise restart_failure


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=("docs-static", "docs", "edge", "rows", "bytes", "stream", "sharded",
                                         "replacement", "receipts", "replay", "wire", "receipt-wire", "health",
                                         "dashboard", "all-smoke"))
    parser.add_argument("--binary", type=Path, default=ROOT / "server/target/release/nabedra-db")
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--doc-revision", help="verify docs-static against a Git revision")
    parser.add_argument("--url")
    parser.add_argument("--s3", action="store_true", help="run sharded against the dedicated S3 test bucket")
    parser.add_argument("--workers", type=int,
                        help="worker count, default 2 for sharded, replacement and replay, 1 otherwise")
    parser.add_argument("--partition-size", help="default 32 KiB for replacement, 1 MiB otherwise")
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--event-rows", type=int, help="override the initial events table row count")
    parser.add_argument("--readers", type=int, default=24)
    parser.add_argument("--writers", type=int, default=3)
    parser.add_argument("--seconds", type=int, default=1200)
    parser.add_argument("--sample-interval", type=float, default=30)
    parser.add_argument("--reader-interval", type=float, default=0.5)
    parser.add_argument("--writer-interval", type=float, default=0.5)
    parser.add_argument("--restart", action="store_true")
    args = parser.parse_args()
    if args.case == "docs-static":
        sys.exit(docs_static(args.doc_revision))
    if not args.url and not args.directory:
        parser.error("--directory is required for a local cluster")
    if args.url and args.restart:
        parser.error("restart requires a managed local cluster")
    if args.partition_size is None:
        args.partition_size = "32 KiB" if args.case == "replacement" else "1 MiB"
    if args.workers is None:
        args.workers = 2 if args.case in ("sharded", "replacement", "replay") else 1
    if args.workers < 1:
        parser.error("--workers must be positive")
    if args.case in ("sharded", "replacement") and (args.url or not 2 <= args.workers <= 4):
        parser.error(f"{args.case} requires a managed process cluster with two to four workers")
    if args.case == "replay" and args.url:
        parser.error("replay requires a managed process cluster")
    if args.s3 and args.case != "sharded":
        parser.error("--s3 requires the sharded case")
    if args.s3 and not os.environ.get("NABEDRA_TEST_S3_BUCKET"):
        print("not-run: s3-unconfigured")
        return
    failures = 0
    with deployment(args) as (url, token, cluster):
        client = Database(url, token, mode="olap", timeout=30)
        cases = {"docs": lambda: docs(url, token), "edge": lambda: edge(client, url, token),
                 "rows": lambda: row_limits(client), "bytes": lambda: byte_limits(client),
                 "stream": lambda: stream(client), "receipts": lambda: receipts(client),
                 "wire": lambda: wire(client, url, token),
                 "receipt-wire": lambda: receipt_wire(client, url, token),
                 "health": lambda: health(cluster),
                 "dashboard": lambda: dashboard(client, url, token, cluster, args)}
        selected = [args.case] if args.case != "all-smoke" else list(cases)[:-1]
        cases["sharded"] = lambda: sharded_demo(client, cluster)
        cases["replacement"] = lambda: replacement_count(client, cluster)
        cases["replay"] = lambda: cold_replay(client, cluster)
        if args.case == "all-smoke" and cluster is None:
            selected.remove("health")
        for case in selected:
            try:
                cases[case]()
            except Exception as error:
                report("case-error", check=case, error=type(error).__name__, message=str(error))
                traceback.print_exc()
                failures += 1
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
