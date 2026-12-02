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
import unittest
import uuid

from olap_namespace_capacity import members, typescript_membership, verify_membership
from rel_e2e_olap import Database, LocalCluster, QUERY, STORE_TOKEN, TOKEN, report
from acceptance_nodes import target
from acceptance_scheduler import JobGate, WorkerDoor, wait_for
import local_store


CONTROL = "cluster/control.json"
CATALOG = "catalog.json"
HEADS = "table-control/heads/"
PROBE_AFTER = (1 << 64) - 1
COLD_HOLD_SECONDS = 6


def node(control, identity):
    return next(node for node in control["nodes"] if node["node_id"] == identity)


def qualification(member):
    return member["state"], member["registration"]


def kill(process):
    process.kill()
    assert process.wait(10) == -signal.SIGKILL


class HeldStoreRead(local_store.Handler):
    def do_GET(self):
        server = self.server
        with server.read_lock:
            held = self.path == server.held_path
            if held:
                server.held_path = None
                server.read_entered.set()
        if held and not server.read_release.wait(12):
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
        local_store.initialize(self.database)
        self.store_server = local_store.StoreServer(
            ("127.0.0.1", 0), self.database, STORE_TOKEN, namespace="customer/"
        )
        self.store_server.RequestHandlerClass = HeldStoreRead
        self.store_server.held_path = None
        self.store_server.read_lock = threading.Lock()
        self.store_server.read_entered = threading.Event()
        self.store_server.read_release = threading.Event()
        self.store_thread = threading.Thread(target=self.store_server.serve_forever)
        self.store_thread.start()
        host, port = self.store_server.server_address
        return {"host": host, "port": port}

    def control(self):
        value = self.read_object(CONTROL)
        assert value is not None, "control root absent"
        return value

    def namespace_root(self):
        value = self.read_object(CATALOG)
        assert value is not None, "namespace root absent"
        return value

    def close(self):
        store = getattr(self, "store_server", None)
        if store:
            store.read_release.set()
        try:
            super().close()
        finally:
            if store:
                store.shutdown()
                self.store_thread.join(10)
                store.server_close()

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
    def hold_first_holder_proof(self):
        proof = HeldQueueProof()
        for door in self.worker_doors:
            door.snapshot_exchange = proof.exchange
        try:
            yield proof
        finally:
            proof.resume.set()
            for door in self.worker_doors:
                door.snapshot_exchange = None

    @contextmanager
    def pending_collect(self, db, table, run):
        identity = str(uuid.uuid4())
        gate = JobGate()
        for door in self.worker_doors:
            door.gates[identity] = gate
        try:
            accepted = db.submit("query.collect", {"table_id": table.id, "query": QUERY},
                                 request_id=identity)
            assert accepted.run_id == run and accepted.request_id == identity
            assert gate.entered.wait(15), "accepted read never attempted real shard work"
            require_pending(accepted)
            yield accepted, gate
        finally:
            gate.release.set()
            for door in self.worker_doors:
                door.gates.pop(identity, None)

    def inject_warm_vacancy(self, original):
        # Simulate the already-durable vacant assignment boundary. Use the
        # normal store's exact CAS and retain the same run, term and members.
        path = f"/v1/objects/{self.namespace}{CONTROL}"
        base = self.storage["options"]["base_url"]
        headers = {"Authorization": f"Bearer {STORE_TOKEN}"}
        expected = original["scheduler"]
        for _ in range(10):
            with closing(http.client.HTTPConnection(*target(base), timeout=5)) as client:
                client.request("GET", path, headers=headers)
                response = client.getresponse()
                assert response.status == 200
                etag, current = response.getheader("ETag"), json.loads(response.read())
                assert current["scheduler"] == expected, current["scheduler"]
            current["scheduler"]["coordinator_node"] = None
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

    def __init__(self):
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
            self.entered.set()
        return self.resume.wait(1.5)

    def verified_incarnations(self, cluster, run, term, eligible):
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
            assert result["snapshot"]["run_id"] == run and result["snapshot"]["scheduler_term"] == term
            assert not result["snapshot"]["records"]
            verified.add((identity, incarnation))
        return verified


def require_pending(receipt):
    pending = receipt.poll()
    assert pending.request_id == receipt.request_id and pending.run_id == receipt.run_id
    assert pending.state in ("queued", "running", "reconciling"), pending.state


def seed(db):
    table = db.create_table("alpha", {"id": int, "sample": str}, key="id")
    db.create_table("beta", {"id": int}, key="id")
    db.create_table("gamma", {"id": int}, key="id")
    deleted = db.create_table("retired", {"id": int}, key="id")
    deleted.drop()
    expected = [(entry.name, entry.table_id) for entry in db.table_memberships(page_size=1)]
    assert [name for name, _ in expected] == ["alpha", "beta", "gamma"]
    rows = [{"id": 0, "sample": "committed"}, {"id": 1, "sample": "visible"}]
    commit = db.submit("table.insert_many", {"table_id": table.id, "rows": rows}).wait(timeout=30)
    assert commit.state == "succeeded" and commit.result == 2, commit
    return table, deleted.id, expected, rows, commit


def check_sdk_lists(cluster, db, membership, retired, stage):
    with typescript_membership(cluster, cluster.root, stage, membership, retired, None, None, page_size=1):
        verify_membership(list(members(db.table_memberships(page_size=1))), membership, stage, "python")


def assert_adopted_once(cluster, old, ready, table_ids):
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
    for table_id in table_ids:
        head = cluster.read_object(f"{HEADS}{table_id}.json")
        assert head["fence"] == expected and head["epoch"] == old["epoch"] + 1
        assert {obj["fence"]["scheduler_term"] for _, obj in cluster.publications(f"{HEADS}{table_id}.json")} == {
            expected["scheduler_term"],
        }, table_id


def cold_slow(cluster, db):
    table, retired, membership, rows, committed = seed(db)
    before = cluster.namespace_root()
    previous = cluster.control()["scheduler"]
    incumbent = cluster.worker_ids[0]
    assert previous["coordinator_node"] == incumbent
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
        cluster.begin_publication_log()
        server = cluster.store_server
        server.held_path = f"/v1/objects/{cluster.namespace}{HEADS}{table.id}.json"
        with ThreadPoolExecutor(max_workers=1) as pool:
            startup = pool.submit(cluster.start_api, cold=True, startup_timeout=75)
            try:
                assert server.read_entered.wait(25), "cold adoption never read a known table head"
                frozen = cluster.namespace_root()
                assert frozen["frozen"] and frozen["fence"]["scheduler_term"] == term + 1, frozen["fence"]
                assert frozen["fence"]["run_id"] != run
                done, _ = wait([startup], timeout=COLD_HOLD_SECONDS)
                assert not done, "supervisor became ready before the held adoption read completed"
            finally:
                server.read_release.set()
            startup.result(75)

        ready = cluster.namespace_root()
        current = cluster.control()
        assert current["scheduler"]["coordinator_node"] is None, current["scheduler"]
        assert current["scheduler"]["scheduler_term"] == ready["fence"]["scheduler_term"] == term + 1
        assert not ready["frozen"]
        cold_run = ready["fence"]["run_id"]
        with ThreadPoolExecutor(max_workers=1) as pool:
            with cluster.hold_first_holder_proof() as proof:
                worker = pool.submit(cluster.start_worker, 0)
                attempt = wait_for(
                    lambda: next((member for member in cluster.control()["nodes"]
                                  if member["node_id"] == incumbent
                                  and member["incarnation"] != former["incarnation"]
                                  and member["registration"] != "unregistered"), None),
                    "new incarnation did not register",
                    35,
                )
                ((holder, fresh),) = proof.verified_incarnations(
                    cluster, cold_run, term + 1, {incumbent: attempt["incarnation"]}
                )
                assert cluster.control()["scheduler"]["coordinator_node"] is None
                assert cluster.namespace_root()["fence"] == ready["fence"]
                proof.resume.set()
                worker.result(40)

        installed = cluster.control()
        assert installed["scheduler"]["coordinator_node"] == holder
        cold_publications = [(generation, control) for generation, control in cluster.publications(CONTROL)
                             if control["scheduler"]["scheduler_term"] > term]
        assert {control["scheduler"]["scheduler_term"] for _, control in cold_publications} == {term + 1}
        first_assignment = next(generation for generation, control in cold_publications
                                if control["scheduler"]["coordinator_node"] is not None)
        first_verification, assigned = next(
            (generation, control) for generation, control in cold_publications
            if (member := node(control, holder))["incarnation"] == fresh
            and qualification(member) == ("ready", "verified")
        )
        assert first_verification == first_assignment
        assert assigned["scheduler"]["coordinator_node"] == holder
        assert cluster.namespace_root()["fence"] == ready["fence"]
        assert_adopted_once(cluster, before, ready, [identity for _, identity in membership])

        abandoned = pending.wait(timeout=25)
        assert (abandoned.state, abandoned.run_id, abandoned.result) == ("abandoned", run, None)
        assert committed.poll() == committed
        assert table.query().order_by("id").collect() == rows
        check_sdk_lists(cluster, db, membership, retired, "slow-cold-election")
        report("cold-election", old_term=term, ready_term=term + 1, first_holder_term=term + 1,
               adopted_heads=len(membership), held_read_seconds=COLD_HOLD_SECONDS,
               abandoned=pending.request_id, retained=committed.request_id, verdict="pass")


def warm_takeover(cluster, db):
    table, retired, membership, rows, committed = seed(db)
    before = cluster.namespace_root()
    run, term = before["fence"]["run_id"], before["fence"]["scheduler_term"]
    original = cluster.control()
    incumbent = original["scheduler"]["coordinator_node"]
    initial = {member["node_id"]: member["incarnation"] for member in original["nodes"]
               if qualification(member) == ("ready", "verified")}
    assert len(initial) == 2 and incumbent in initial

    with cluster.pending_collect(db, table, run) as (pending, gate):
        assert committed.poll() == committed
        original_door = cluster.worker_doors[cluster.worker_ids.index(incumbent)]
        with original_door.lock:
            assert any(trace["command"] == "lookup" and trace["signed"] and trace["term"] == term
                       and trace["receiver_incarnation"] == initial[incumbent]
                       for trace in original_door.queue_requests), "old incumbent did not serve a signed receipt"
        cluster.begin_publication_log()
        def repaired():
            control = cluster.control()
            scheduler = control["scheduler"]
            if scheduler["coordinator_node"] is None:
                return None
            assert scheduler["scheduler_term"] == term, scheduler
            return control

        with cluster.hold_first_holder_proof() as proof:
            vacancy = cluster.inject_warm_vacancy(original)
            assert vacancy["scheduler"]["coordinator_node"] is None
            proof.verified_incarnations(cluster, run, term, initial)
            assert cluster.control()["scheduler"]["coordinator_node"] is None
            assert cluster.namespace_root()["fence"] == before["fence"]
            proof.resume.set()
            repaired_root = wait_for(repaired, "verified current-run worker did not repair vacancy", 30)
            restored = repaired_root["scheduler"]["coordinator_node"]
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
                        if generation > vacancy_generation and control["scheduler"]["coordinator_node"] is not None)
        assert assigned["scheduler"]["coordinator_node"] == restored
        assert assigned["scheduler"]["scheduler_term"] == term
        assert all(not root["frozen"] and root["fence"] == before["fence"]
                   for _, root in cluster.publications(CATALOG))

        # Also lose an actually assigned coordinator with work still pending.
        survivor, = set(initial) - {restored}
        kill(cluster.workers[cluster.worker_ids.index(restored)])

        def newer():
            control = cluster.control()
            scheduler = control["scheduler"]
            root = cluster.namespace_root()
            if scheduler["coordinator_node"] != survivor or root["frozen"]:
                return None
            actual = root["fence"]
            if actual["scheduler_term"] != scheduler["scheduler_term"]:
                return None
            assert actual == {"run_id": run, "scheduler_term": term + 1}, actual
            assert root["epoch"] == before["epoch"] + 1
            assert qualification(node(control, survivor)) == ("ready", "verified")
            assert node(control, survivor)["incarnation"] == initial[survivor]
            return control

        wait_for(newer, "live peer did not take over the original run", 50)
        gate.release.set()
        terminal = pending.wait(timeout=40)
        assert (terminal.state, terminal.run_id, terminal.result) == ("succeeded", run, rows), terminal
        assert terminal.request_id == pending.request_id
        assert committed.poll() == committed
        assert table.query().order_by("id").collect() == rows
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

    def test_same_run_vacancy_and_warm_takeover_keep_accepted_and_committed_receipts(self):
        self.exercise(warm_takeover, 2)


if __name__ == "__main__":
    unittest.main()
