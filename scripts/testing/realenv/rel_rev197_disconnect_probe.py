"""Count worker-facing receipt polls after the dashboard HTTP socket closes."""
from collections import Counter
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import sys
import threading
import time
import uuid
from urllib.parse import urlsplit

import rel_e2e_olap as fixture


class Probe:
    def __init__(self):
        self.target = fixture.port()
        self.disconnected = threading.Event()
        self.lookup_reached = threading.Event()
        self.lookup_after_close = threading.Event()
        self.counts = Counter()
        self.run_id = None
        self.lock = threading.Lock()
        probe = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def forward(self):
                size = int(self.headers.get("content-length", "0"))
                body = self.rfile.read(size) if size else None
                command = self.headers.get("x-nabedra-queue-command")
                if command == "lookup" and probe.armed.is_set():
                    with probe.lock:
                        probe.counts[command] += 1
                        first = probe.counts[command] == 1
                    if first:
                        probe.lookup_reached.set()
                        probe.disconnected.wait(4)
                    else:
                        probe.lookup_after_close.set()
                    self.send_response(503)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if command == "submit" and probe.armed.is_set():
                    with probe.lock:
                        probe.counts[command] += 1
                conn = http.client.HTTPConnection("127.0.0.1", probe.target, timeout=5)
                try:
                    conn.request(self.command, self.path, body, dict(self.headers))
                    reply = conn.getresponse()
                    payload = reply.read()
                    if command == "submit" and probe.armed.is_set():
                        accepted = json.loads(payload)["record"]
                        assert accepted["accepted"]
                        probe.run_id = accepted["run_id"]
                    self.send_response(reply.status)
                    for key, value in reply.getheaders():
                        if key.lower() not in ("connection", "transfer-encoding", "content-length"):
                            self.send_header(key, value)
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                except (ConnectionError, BrokenPipeError):
                    self.send_error(503)
                finally:
                    conn.close()

            do_GET = forward
            do_POST = forward

        self.armed = threading.Event()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()

    @property
    def endpoint(self):
        return f"http://127.0.0.1:{self.server.server_port}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


class Cluster(fixture.LocalCluster):
    def __init__(self, binary, path, probe):
        super().__init__(binary, path, 1, "1 MiB")
        self.probe = probe
        self.worker_urls[0] = probe.endpoint

    def start_worker(self, index):
        boot = self.root / "probe-worker.json"
        bind = f"127.0.0.1:{self.probe.target}"
        fixture.write(boot, {**self.template, "listen": bind,
              "version": 1, "cluster_id": self.identity, "node_id": self.worker_ids[index],
              "request_id": None, "api_urls": [self.url], "advertise_url": self.probe.endpoint,
              "storage": self.storage, "enrollment_token": "e" * 43, "tls": None})
        worker = self.spawn(self.binary, "worker", "--bootstrap", str(boot))
        self.workers[index] = worker
        assert fixture.announcement(worker)["bound_url"] == f"http://{bind}"
        fixture.wait_for(lambda: (node := self.node(index)) and node["state"] == "ready",
                         "worker did not become ready", 20)


probe = Probe()
cluster = Cluster(Path(sys.argv[1]), Path(sys.argv[2]), probe)
try:
    cluster.start()
    request_id = str(uuid.uuid4())
    mutation = "--mutation" in sys.argv[3:]
    operation, arguments = ("table.create", {
        "name": "disconnect_probe",
        "schema": {"id": "int64"},
        "key": "id",
        "format": "parquet",
    }) if mutation else ("table.list", {})
    payload = json.dumps({"request_id": request_id, "operation": operation, "payload": arguments})
    addr = urlsplit(cluster.url)
    message = (
        f"POST /v1/operations HTTP/1.1\r\nHost: {addr.netloc}\r\n"
        f"Authorization: Bearer {fixture.TOKEN}\r\nContent-Type: application/json\r\n"
        f"Content-Length: {len(payload)}\r\n\r\n{payload}"
    )
    probe.armed.set()
    with socket.create_connection((addr.hostname, addr.port), timeout=5) as conn:
        conn.sendall(message.encode())
        assert probe.lookup_reached.wait(5), "the original read never reached observation"
        conn.shutdown(socket.SHUT_RDWR)
    # The first lookup's response and all retries happen after the original socket closes.
    time.sleep(0.4)
    probe.disconnected.set()
    retry = probe.lookup_after_close.wait(2)
    print(json.dumps({"submitted": probe.counts["submit"],
                      "lookup_retried_after_disconnect": retry,
                      "lookups_at_check": probe.counts["lookup"]}), flush=True)
    probe.armed.clear()
    client = fixture.Database(cluster.url, fixture.TOKEN, mode="olap", timeout=5)
    receipt = client.receipt(probe.run_id, request_id)
    assert receipt.state == "succeeded", receipt.state
    assert probe.counts["submit"] == 1, "the API resubmitted the original operation"
    if mutation:
        assert receipt.result["name"] == "disconnect_probe", receipt.result
        assert client.table("disconnect_probe").id == receipt.result["id"]
    print(json.dumps({"operation": operation, "original_request_settled": receipt.state}), flush=True)
    assert not retry, "the API retried observation after the dashboard client disconnected"
finally:
    probe.disconnected.set()
    cluster.close()
    probe.close()
