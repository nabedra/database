"""Exercise OLAP coordinator elections over real supervisor and worker connections."""
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import closing, contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import signal
import sqlite3
import tempfile
import threading
import time
import unittest
import uuid

from nabedra import Column, Database, Model, TransportError
from olap_namespace_capacity import members, typescript_membership, verify_membership
from rel_e2e_olap import LocalCluster, STORE_TOKEN, TOKEN, by_column, by_row, plan, report, scheduler_state
from acceptance_nodes import target
from acceptance_scheduler import JobGate, WorkerDoor, wait_for
import local_store


CONTROL = "cluster/control.json"
CATALOG = "catalog.json"
HEADS = "table-control/heads/"
PROBE_AFTER = (1 << 64) - 1
COLD_HEAD_HOLD_SECONDS = 6.5


class Alpha(Model, table="alpha", key="id"):
    id: Column[int]
    sample: Column[str]


class Beta(Model, table="beta", key="id"):
    id: Column[int]


class Gamma(Beta, table="gamma"):
    pass


class Retired(Beta, table="retired"):
    pass


def node(control, identity):
    return next(node for node in control["nodes"] if node["node_id"] == identity)


def qualification(member):
    return member["state"], member["registration"]


def kill(process):
    process.kill()
    assert process.wait(10) == -signal.SIGKILL


class StoreGate:
    """Hold every read of a table's files."""

    def __init__(self):
        self.entered, self.release = threading.Event(), threading.Event()


class HeldStoreRead(local_store.Handler):
    def do_GET(self):
        server = self.server
        with server.read_lock:
            gate = next((gate for prefix, gate in server.table_gates.items()
                         if self.path.startswith(prefix) and self.path.endswith(".parquet")), None)
        if gate is not None:
            gate.entered.set()
            if not gate.release.wait(60):
                self.reply(503)
                return
        with server.read_lock:
            held = server.held_reads.pop(self.path, None)
        if held is not None:
            entered, release = held
            entered.set()
            if not release.wait(12):
                self.reply(503)
                return
        super().do_GET()


class ElectionCluster(LocalCluster):
    def __init__(self, binary, root, count):
        super().__init__(binary, root, count, "4 KiB", sharded=True)
        self.database = self.root / "objects.sqlite"

    def make_worker_door(self):
        return WorkerDoor()

    def start_store(self):
        # Only the test-hooks build sends a table this small to other workers.
        self.env["NABEDRA_TEST_OLAP_PIECE_BYTES"] = "4096"
        local_store.initialize(self.database)
        self.store_server = local_store.StoreServer(
            ("127.0.0.1", 0), self.database, STORE_TOKEN, namespace="customer/"
        )
        self.store_server.RequestHandlerClass = HeldStoreRead
        self.store_server.held_reads = {}
        self.store_server.table_gates = {}
        self.store_server.read_lock = threading.Lock()
        self.store_thread = threading.Thread(target=self.store_server.serve_forever)
        self.store_thread.start()
        host, port = self.store_server.server_address
        return {"host": host, "port": port}

    def control(self):
        # A read that meets a write of the store says "locked", which is not "absent".
        return wait_for(lambda: self.read_object(CONTROL), "control root absent", 5)

    def namespace_root(self):
        value = self.read_object(CATALOG)
        assert value is not None, "namespace root absent"
        return value

    def close(self):
        store = getattr(self, "store_server", None)
        try:
            super().close()
        finally:
            if store:
                store.shutdown()
                self.store_thread.join(10)
                store.server_close()

    @contextmanager
    def hold_adoption_reads(self, membership):
        # Each immutable-path lookup is independent. Hold three separate
        # reads to exceed the old post-grace enrollment margin before Ready
        # while staying well within the per-request store watchdog.
        holds = [(threading.Event(), threading.Event()) for _ in membership]
        with self.store_server.read_lock:
            for (_, table), events in zip(membership, holds, strict=True):
                key = f"/v1/objects/{self.namespace}{HEADS}{table}.json"
                self.store_server.held_reads[key] = events
        try:
            yield holds
        finally:
            for _, release in holds:
                release.set()
            with self.store_server.read_lock:
                self.store_server.held_reads.clear()

    def begin_publication_log(self):
        # Record only applied root/head writes in the same SQLite transaction
        # as the fixture's HTTP PUT. Fast intermediate CASes are observable.
        with closing(sqlite3.connect(self.database, timeout=5)) as db:
            db.executescript("""
                CREATE TABLE election_publications (generation INTEGER PRIMARY KEY, key TEXT, body BLOB);
                CREATE TRIGGER capture_election AFTER UPDATE ON objects
                WHEN NEW.key IN ('customer/catalog.json', 'customer/cluster/control.json')
                    OR NEW.key LIKE 'customer/table-control/heads/%'
                BEGIN
                    INSERT INTO election_publications VALUES (NEW.generation, NEW.key, NEW.body);
                END;
            """)

    def publications(self, key):
        with closing(sqlite3.connect(self.database, timeout=5)) as db:
            return [(generation, json.loads(body)) for generation, body in db.execute(
                "SELECT generation, body FROM election_publications WHERE key=? ORDER BY generation",
                (self.namespace + key,),
            )]

    @contextmanager
    def hold_first_holder_proof(self, *, candidate=None):
        proof = HeldQueueProof(candidate)
        for door in self.worker_doors:
            door.snapshot_exchange = proof.exchange
        try:
            yield proof
        finally:
            proof.resume.set()
            for door in self.worker_doors:
                door.snapshot_exchange = None

    @contextmanager
    def pending_collect(self, db, table, run, *, gate=None):
        """Hold a read at the jobs it sends with a gate for jobs, and at the files it reads without."""
        identity, table_id = str(uuid.uuid4()), table.describe().id
        files = f"/v1/objects/{self.namespace}tables/{table_id}/"
        steps = []
        if gate is None:
            gate = StoreGate()
            with self.store_server.read_lock:
                self.store_server.table_gates[files] = gate
        else:
            # Others are asked for the first rows in an order, not for all the rows as they are.
            steps = [{"do": "sort", "by": [["asc", ["col", 0]]]}, {"do": "limit", "rows": 10_000}]
            for door in self.worker_doors:
                door.gates[identity] = gate
        try:
            accepted = db.submit("query.collect", plan(table.describe(), *steps), request_id=identity)
            assert accepted.run_id == run and accepted.request_id == identity
            assert gate.entered.wait(15), "accepted read never attempted real shard work"
            require_pending(accepted)
            yield accepted, gate
        finally:
            gate.release.set()
            with self.store_server.read_lock:
                self.store_server.table_gates.pop(files, None)
            for door in self.worker_doors:
                door.gates.pop(identity, None)

    def inject_warm_vacancy(self, original):
        # Simulate the already-durable vacant assignment boundary. Use the
        # normal store's exact CAS and retain the same run, term and members.
        path = f"/v1/objects/{self.namespace}{CONTROL}"
        base = self.storage["options"]["base_url"]
        headers = {"Authorization": f"Bearer {STORE_TOKEN}"}
        expected = scheduler_state(original)
        assert expected.get("coordinator_node") in self.worker_ids, expected
        for _ in range(10):
            with closing(http.client.HTTPConnection(*target(base), timeout=5)) as client:
                client.request("GET", path, headers=headers)
                response = client.getresponse()
                assert response.status == 200
                etag, current = response.getheader("ETag"), json.loads(response.read())
                scheduler = scheduler_state(current, term=expected["scheduler_term"])
                assert scheduler == expected, scheduler
            scheduler.pop("coordinator_node")
            current["revision"] += 1
            current["change_id"] = str(uuid.uuid4())
            with closing(http.client.HTTPConnection(*target(base), timeout=5)) as client:
                client.request("PUT", path, json.dumps(current).encode(),
                               {**headers, "If-Match": etag})
                response = client.getresponse()
                response.read()
                if response.status == 204:
                    return current
                assert response.status == 412, response.status
        raise AssertionError("could not stage the vacant control revision")


class HeldQueueProof:
    """Hold only a real worker's run-identity Snapshot response before delivery."""

    def __init__(self, candidate):
        self.candidate = candidate
        self.entered, self.resume = threading.Event(), threading.Event()
        self.responses = []
        self.lock = threading.Lock()

    def exchange(self, trace):
        if trace["snapshot_after"] == PROBE_AFTER:
            return self

    def before(self):
        return True

    def after(self, reply, body):
        header = reply.split(b"\r\n\r\n", 1)[0].split(b"\r\n")
        status = int(header[0].split()[1])
        if status != 200:
            return True
        fields = dict((line.split(b":", 1)[0].lower(), line.split(b":", 1)[1].strip())
                      for line in header[1:])
        claims = json.loads(bytes.fromhex(fields[b"x-nabedra-queue-auth"].decode()))
        signature = bytes.fromhex(fields[b"x-nabedra-queue-signature"].decode())
        with self.lock:
            self.responses.append((claims, signature, body))
            if self.candidate is not None and claims["sender_node"] != self.candidate:
                return False
            self.entered.set()
        return self.resume.wait(1.5)

    def verified_incarnations(self, cluster, run, term, eligible, *, queue_term=None):
        queue_term = term if queue_term is None else queue_term
        assert self.entered.wait(35), "the API never obtained a signed queue run proof"
        with self.lock:
            observed = self.responses.copy()
        verified = set()
        for claims, signature, body in observed:
            identity, incarnation = claims["sender_node"], claims["sender_incarnation"]
            assert eligible.get(identity) == incarnation and incarnation is not None, claims
            assert claims["response"] and claims["cluster"] == cluster.identity
            assert claims["scheduler_term"] == term and claims["command"] == "snapshot"
            assert len(signature) == 64 and claims["digest"] == hashlib.sha256(body).hexdigest()
            result = json.loads(body)
            assert result["kind"] == "snapshot" and result["done"]
            assert result["snapshot"]["run_id"] == run and result["snapshot"]["scheduler_term"] == queue_term
            assert not result["snapshot"]["records"]
            verified.add((identity, incarnation))
        return verified


class TracedJobGate(JobGate):
    def __init__(self):
        super().__init__(on_job=self.record)
        self.attempts = []

    def record(self, auth):
        attempt = {
            "sender": auth["sender"]["node_id"], "sender_incarnation": auth["sender"]["incarnation"],
            "target": auth["receiver"]["node_id"], "target_incarnation": auth["receiver"]["incarnation"],
            "job_id": auth["job_id"], "attempt_id": auth["attempt_id"], "permit_id": auth["dependency_id"],
            "request_digest": auth["request_digest"], "sent": time.monotonic(),
        }
        with self.lock:
            self.attempts.append(attempt)

    def attempt(self, sender, target):
        with self.lock:
            return next((attempt for attempt in self.attempts
                         if (attempt["sender"], attempt["target"]) == (sender, target)), None)

    def last_sent(self, target):
        with self.lock:
            return max(attempt["sent"] for attempt in self.attempts if attempt["target"] == target)


def require_pending(receipt):
    pending = receipt.poll()
    assert pending.request_id == receipt.request_id and pending.run_id == receipt.run_id
    assert pending.state in ("queued", "running", "reconciling"), pending.state


def seed(db, *, sharded=False):
    table = db.create_table(Alpha)
    db.create_table(Beta)
    db.create_table(Gamma)
    deleted = db.create_table(Retired)
    retired = deleted.describe().id
    deleted.drop()
    expected = [(entry.name, entry.table_id) for entry in db.table_memberships(page_size=1)]
    assert [name for name, _ in expected] == ["alpha", "beta", "gamma"]
    rows = [{"id": 0, "sample": "committed"}, {"id": 1, "sample": "visible"}]
    if sharded:
        # Fill several 4 KiB partitions so blocked jobs occupy both workers.
        rows = [{"id": key, "sample": hashlib.shake_256(str(key).encode()).hexdigest(256)}
                for key in range(256)]
    commit = db.submit("table.insert_many", {"table_id": table.describe().id, **by_column(rows)}).wait(timeout=30)
    assert commit.state == "succeeded" and commit.result == len(rows), commit
    return table, retired, expected, rows, commit


def check_sdk_lists(cluster, db, membership, retired, stage):
    with typescript_membership(cluster, cluster.root, stage, membership, retired, None, None, page_size=1):
        verify_membership(list(members(db.table_memberships(page_size=1))), membership, stage, "python")


def assert_adopted_once(cluster, old, ready, old_heads):
    expected = {"run_id": ready["fence"]["run_id"], "scheduler_term": old["fence"]["scheduler_term"] + 1}
    assert expected["run_id"] != old["fence"]["run_id"]
    assert ready["fence"] == expected and ready["epoch"] == old["epoch"] + 1 and not ready["frozen"]
    transitions = [(root["frozen"], root["fence"], root["epoch"])
                   for _, root in cluster.publications(CATALOG)]
    # Maintenance can rotate or republish roots under one fence. Count only
    # actual changes to the (frozen, fence, epoch) tuple.
    observed = []
    previous = (old["frozen"], old["fence"], old["epoch"])
    for current in transitions:
        if current != previous:
            observed.append(current)
            previous = current
    assert observed == [
        (True, expected, old["epoch"] + 1),
        (False, expected, old["epoch"] + 1),
    ], observed
    for key, before in old_heads.items():
        previous = (before["fence"], before["epoch"])
        assert previous == (old["fence"], old["epoch"]), key
        observed = []
        for _, head in cluster.publications(key):
            current = (head["fence"], head["epoch"])
            if current != previous:
                observed.append(current)
                previous = current
        assert observed == [(expected, old["epoch"] + 1)], (key, observed)
        head = cluster.read_object(key)
        assert (head["fence"], head["epoch"]) == previous, key


def captured_heads(cluster, membership):
    return {f"{HEADS}{identity}.json": cluster.read_object(f"{HEADS}{identity}.json")
            for _, identity in membership}


def require_cold_vacancy(cluster, before):
    ready = cluster.namespace_root()
    expected_term = before["fence"]["scheduler_term"] + 1
    control = scheduler_state(cluster.control(), term=expected_term)
    assert control.get("coordinator_node") is None, control
    assert ready["fence"]["scheduler_term"] == expected_term, ready["fence"]
    assert ready["fence"]["run_id"] != before["fence"]["run_id"] and not ready["frozen"]
    return ready


def install_first_holder(cluster, former, ready):
    fence = ready["fence"]
    term, run = fence["scheduler_term"], fence["run_id"]
    identity = former["node_id"]
    with ThreadPoolExecutor(max_workers=1) as pool:
        with cluster.hold_first_holder_proof() as proof:
            worker = pool.submit(cluster.start_worker, cluster.worker_ids.index(identity))
            attempt = wait_for(
                lambda: next((member for member in cluster.control()["nodes"]
                              if member["node_id"] == identity
                              and member["incarnation"] != former["incarnation"]
                              and member["registration"] != "unregistered"), None),
                "new incarnation did not register",
                35,
            )
            fresh = attempt["incarnation"]
            assert proof.verified_incarnations(cluster, run, term, {identity: fresh}) == {(identity, fresh)}
            assert scheduler_state(cluster.control(), term=term).get("coordinator_node") is None
            assert cluster.namespace_root()["fence"] == fence
            proof.resume.set()
            worker.result(40)

    assert scheduler_state(cluster.control(), term=term).get("coordinator_node") == identity
    publications = [(generation, control) for generation, control in cluster.publications(CONTROL)
                    if scheduler_state(control)["scheduler_term"] >= term]
    assert {scheduler_state(control)["scheduler_term"] for _, control in publications} == {term}
    first_assignment, assigned = next((generation, control) for generation, control in publications
                                      if scheduler_state(control).get("coordinator_node") is not None)
    first_verification = next(
        generation for generation, control in publications
        if (member := node(control, identity))["incarnation"] == fresh
        and qualification(member) == ("ready", "verified")
    )
    assert first_verification == first_assignment
    assert scheduler_state(assigned, term=term).get("coordinator_node") == identity
    assert node(assigned, identity)["incarnation"] == fresh
    assert cluster.namespace_root()["fence"] == fence


def cold_slow(cluster, db):
    table, retired, membership, rows, committed = seed(db)
    before = cluster.namespace_root()
    previous = scheduler_state(cluster.control(), term=before["fence"]["scheduler_term"])
    incumbent = cluster.worker_ids[0]
    assert previous.get("coordinator_node") == incumbent
    run, term = before["fence"]["run_id"], previous["scheduler_term"]
    assert before["fence"]["scheduler_term"] == term and committed.run_id == run
    with cluster.pending_collect(db, table, run) as (pending, gate):
        # Stop observation first so there is still a durable verified Ready
        # incumbent even though its process is dead before cold activation.
        cluster.api.terminate()
        assert cluster.api.wait(30) == 0
        kill(cluster.workers[0])
        former = node(cluster.control(), incumbent)
        assert qualification(former) == ("ready", "verified")
        gate.release.set()
        old_heads = captured_heads(cluster, membership)
        cluster.begin_publication_log()
        with ThreadPoolExecutor(max_workers=1) as pool:
            with cluster.hold_adoption_reads(membership) as reads:
                startup = pool.submit(cluster.start_api, cold=True, startup_timeout=75)
                for entered, release in reads:
                    assert entered.wait(25), "cold adoption did not read an expected live head"
                    frozen = cluster.namespace_root()
                    assert frozen["frozen"] and frozen["fence"]["scheduler_term"] == term + 1, frozen["fence"]
                    assert frozen["fence"]["run_id"] != run
                    done, _ = wait([startup], timeout=COLD_HEAD_HOLD_SECONDS)
                    assert not done, "supervisor became ready with adoption work still held"
                    release.set()
            startup.result(75)

        ready = require_cold_vacancy(cluster, before)
        install_first_holder(cluster, former, ready)
        assert_adopted_once(cluster, before, ready, old_heads)

        abandoned = pending.wait(timeout=25)
        assert (abandoned.state, abandoned.run_id, abandoned.result) == ("abandoned", run, None)
        assert committed.poll() == committed
        assert [vars(row) for row in table.order_by(Alpha.id)] == rows
        check_sdk_lists(cluster, db, membership, retired, "slow-cold-election")
        report("cold-election", old_term=term, ready_term=term + 1, first_holder_term=term + 1,
               adopted_heads=len(membership), held_read_seconds=len(membership) * COLD_HEAD_HOLD_SECONDS,
               abandoned=pending.request_id, retained=committed.request_id, verdict="pass")


def cold_reachable_stale_holder(cluster, db):
    table, retired, membership, rows, committed = seed(db)
    before = cluster.namespace_root()
    run, term = before["fence"]["run_id"], before["fence"]["scheduler_term"]
    incumbent = cluster.worker_ids[0]
    assert scheduler_state(cluster.control(), term=term).get("coordinator_node") == incumbent
    former = node(cluster.control(), incumbent)
    assert qualification(former) == ("ready", "verified")
    old_process = cluster.workers[0]
    old_heads = captured_heads(cluster, membership)
    with cluster.pending_collect(db, table, run) as (pending, gate):
        cluster.api.terminate()
        assert cluster.api.wait(30) == 0
        cluster.begin_publication_log()
        with cluster.hold_first_holder_proof() as proof:
            cluster.start_api(cold=True, startup_timeout=75)
            ready = require_cold_vacancy(cluster, before)
            # Authenticated reply envelope binds the new control term; its
            # payload identifies the still-live worker's old queue and term.
            assert proof.verified_incarnations(
                cluster, run, term + 1, {incumbent: former["incarnation"]}, queue_term=term,
            ) == {(incumbent, former["incarnation"])}
            assert old_process.poll() is None
            still_ready = cluster.control()
            assert scheduler_state(still_ready, term=term + 1).get("coordinator_node") is None
            assert qualification(node(still_ready, incumbent)) == ("ready", "verified")
            proof.resume.set()
            lost = wait_for(lambda: node(cluster.control(), incumbent)["state"] == "lost",
                            "reachable stale-run worker was not retired after its signed reply", 8)
            assert lost and old_process.poll() is None

        # Inspect the durable control history before replacing this exact ID.
        published = [control for _, control in cluster.publications(CONTROL)
                     if scheduler_state(control)["scheduler_term"] > term]
        assert published and all(scheduler_state(control, term=term + 1).get("coordinator_node") is None
                                 for control in published)
        assert node(cluster.control(), incumbent)["incarnation"] == former["incarnation"]
        assert cluster.namespace_root()["fence"] == ready["fence"]
        kill(old_process)
        gate.release.set()
        install_first_holder(cluster, former, ready)
        assert_adopted_once(cluster, before, ready, old_heads)
        abandoned = pending.wait(timeout=25)
        assert (abandoned.state, abandoned.run_id, abandoned.result) == ("abandoned", run, None)
        assert committed.poll() == committed
        assert [vars(row) for row in table.order_by(Alpha.id)] == rows
        check_sdk_lists(cluster, db, membership, retired, "reachable-stale-run")
        report("cold-stale-holder", old_run=run, held_term=term, proof_term=term + 1,
               retired_incarnation=former["incarnation"], verdict="pass")


def warm_takeover(cluster, db):
    table, retired, membership, rows, committed = seed(db, sharded=True)
    before = cluster.namespace_root()
    run, term = before["fence"]["run_id"], before["fence"]["scheduler_term"]
    original = cluster.control()
    incumbent = scheduler_state(original, term=term).get("coordinator_node")
    initial = {member["node_id"]: member["incarnation"] for member in original["nodes"]
               if qualification(member) == ("ready", "verified")}
    assert len(initial) == 2 and incumbent in initial
    standby, = set(initial) - {incumbent}
    standby_door = cluster.worker_doors[cluster.worker_ids.index(standby)]
    original_process = cluster.workers[cluster.worker_ids.index(incumbent)]

    with cluster.pending_collect(db, table, run, gate=TracedJobGate()) as (pending, gate):
        # The coordinator sends the shard request after the standby
        # acknowledges its authenticated dependency permit. The proxy holds
        # the dispatch before the standby receives it.
        original_attempt = wait_for(lambda: gate.attempt(incumbent, standby),
                                    "pending read did not dispatch to the standby", 15)
        assert original_attempt["sender_incarnation"] == initial[incumbent]
        assert original_attempt["target_incarnation"] == initial[standby]
        assert all(original_attempt[key] for key in ("job_id", "attempt_id", "permit_id"))
        head_key = f"{HEADS}{table.describe().id}.json"
        captured = cluster.read_object(head_key)
        pin_id, = captured["pins"]
        pin_key = f"table-control/pins/{table.describe().id}/{pin_id}.json"
        pin = cluster.read_object(pin_key)
        assert pin["pin_id"] == pin_id and pin["snapshot"] == captured["snapshot"]
        assert pin["fence"] == before["fence"]
        report("warm-election-read-gated", run_id=run, term=term, pending=pending.request_id,
               attempt=original_attempt, pin_id=pin_id, snapshot=pin["snapshot"]["index"]["root"])
        assert committed.poll() == committed
        original_door = cluster.worker_doors[cluster.worker_ids.index(incumbent)]
        with original_door.lock:
            assert any(trace["command"] == "lookup" and trace["signed"] and trace["term"] == term
                       and trace["receiver_incarnation"] == initial[incumbent]
                       for trace in original_door.queue_requests), "old incumbent did not serve a signed receipt"
        cluster.begin_publication_log()

        def repaired():
            control = cluster.control()
            scheduler = scheduler_state(control)
            if scheduler.get("coordinator_node") is None:
                return None
            assert scheduler["scheduler_term"] == term, scheduler
            return control

        # Deliver only the standby's signed proof. Killing it below must not
        # strand the original coordinator's pending read dependency.
        with cluster.hold_first_holder_proof(candidate=standby) as proof:
            vacancy = cluster.inject_warm_vacancy(original)
            assert "coordinator_node" not in scheduler_state(vacancy, term=term)
            assert (standby, initial[standby]) in proof.verified_incarnations(cluster, run, term, initial)
            assert scheduler_state(cluster.control(), term=term).get("coordinator_node") is None
            assert cluster.namespace_root()["fence"] == before["fence"]
            proof.resume.set()
            repaired_root = wait_for(repaired, "verified current-run worker did not repair vacancy", 30)
            restored = scheduler_state(repaired_root, term=term).get("coordinator_node")
            assert restored == standby, restored
            restored_member = node(repaired_root, restored)
            assert qualification(restored_member) == ("ready", "verified")
            assert (restored, restored_member["incarnation"]) in proof.verified_incarnations(
                cluster, run, term, initial
            )
        require_pending(pending)
        assert committed.poll() == committed
        assert cluster.namespace_root()["epoch"] == before["epoch"]
        assert cluster.namespace_root()["fence"] == before["fence"]
        publications = cluster.publications(CONTROL)
        vacancy_generation = next(generation for generation, control in publications
                                  if control["change_id"] == vacancy["change_id"])
        assigned = next(control for generation, control in publications
                        if generation > vacancy_generation and scheduler_state(control).get("coordinator_node") is not None)
        assert scheduler_state(assigned, term=term).get("coordinator_node") == restored
        assert all(not root["frozen"] and root["fence"] == before["fence"]
                   for _, root in cluster.publications(CATALOG))

        report("warm-election-repaired", run_id=run, term=term, incumbent=incumbent,
               holder=standby, incarnation=initial[standby], pending=pending.request_id)
        kill(cluster.workers[cluster.worker_ids.index(standby)])

        def newer():
            control = cluster.control()
            scheduler = scheduler_state(control)
            root = cluster.namespace_root()
            if scheduler.get("coordinator_node") != incumbent or root["frozen"]:
                return None
            actual = root["fence"]
            if actual["scheduler_term"] != scheduler["scheduler_term"]:
                return None
            assert actual == {"run_id": run, "scheduler_term": term + 1}, actual
            assert root["epoch"] == before["epoch"] + 1
            assert qualification(node(control, incumbent)) == ("ready", "verified")
            assert node(control, incumbent)["incarnation"] == initial[incumbent]
            assert node(control, standby)["state"] == "lost"
            assert node(control, standby)["incarnation"] == initial[standby]
            return control

        takeover = wait_for(newer, "live peer did not take over the original run", 50)
        takeover_seen = time.monotonic()
        assert original_process.poll() is None
        assert pin_id in cluster.read_object(head_key)["pins"]
        assert cluster.read_object(pin_key) == pin
        report("warm-election-takeover", run_id=run, term=term + 1, holder=incumbent,
               lost=standby, control_revision=takeover["revision"], pending=pending.request_id, pin_id=pin_id)
        gate.release.set()
        try:
            terminal = pending.wait(timeout=40)
        except TransportError:
            with standby_door.lock:
                closes = sum(path == "/internal/v1/dependencies/close" and operation == pending.request_id
                             and sender == incumbent
                             for path, operation, sender, _ in standby_door.requests)
            report("warm-election-receipt-timeout", pending=pending.request_id, closes_to_lost_worker=closes)
            raise
        assert (terminal.state, terminal.run_id) == ("succeeded", run), terminal
        assert by_row(terminal.result) == rows and terminal.result["next"] is None, terminal
        assert terminal.request_id == pending.request_id and terminal.poll() == terminal
        assert pin_id in cluster.read_object(head_key)["pins"]
        assert cluster.read_object(pin_key) == pin
        # The only worker left reads the files itself, and nothing more goes to the lost one.
        assert gate.last_sent(standby) < takeover_seen, gate.attempts
        report("warm-election-read-replayed", run_id=run, term=term + 1, pending=pending.request_id,
               state=terminal.state, rows=len(rows))
        assert committed.poll() == committed
        assert [vars(row) for row in table.order_by(Alpha.id)] == rows
        check_sdk_lists(cluster, db, membership, retired, "warm-election")
        report("warm-election", vacant_term=term, repaired_term=term, takeover_term=term + 1,
               run_id=run, vacancy_fixture=True, pending=pending.request_id,
               committed=committed.request_id, verdict="pass")


class ElectionTests(unittest.TestCase):
    def exercise(self, scenario, workers):
        binary = Path(os.environ["NABEDRA_TEST_OLAP_ELECTION_BINARY"])
        with tempfile.TemporaryDirectory(prefix="nabedra-olap-election-") as directory:
            cluster = ElectionCluster(binary, Path(directory) / "cluster", workers)
            try:
                cluster.start()
                with closing(Database(cluster.url, TOKEN, mode="olap", timeout=15, read_retries=5)) as db:
                    scenario(cluster, db)
            except BaseException:
                for path in sorted(cluster.root.glob("*.log")):
                    print(f"{path.name}:\n{path.read_text(errors='replace')[-10000:]}", flush=True)
                raise
            finally:
                cluster.close()

    def test_slow_cold_election_reuses_the_adopted_term_for_first_verified_holder(self):
        self.exercise(cold_slow, 1)

    def test_reachable_old_run_is_retired_without_becoming_coordinator(self):
        self.exercise(cold_reachable_stale_holder, 1)

    def test_same_run_vacancy_and_warm_takeover_keep_accepted_and_committed_receipts(self):
        self.exercise(warm_takeover, 2)


if __name__ == "__main__":
    unittest.main()
