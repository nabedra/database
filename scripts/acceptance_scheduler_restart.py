"""Supervised restarts against the local CAS store: identity before any write, no
adoption of a standalone catalog, honest readiness, and --cold-start after a full stop.

Requires Python 3.11 and a supplied nabedra-db binary. No AWS/provider claim.
"""
import argparse
import concurrent.futures
import hashlib
import http.client
import http.server
import json
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

from acceptance_nodes import announcement, exact, write, send
from acceptance_scheduler import Cluster, Evidence, wait_for


def objects(cluster, prefix):
    with sqlite3.connect(cluster.database) as db:
        return {key: hashlib.sha256(body).hexdigest() for key, body in db.execute(
            'SELECT key, body FROM objects WHERE key LIKE ?', (prefix + '%',))}


def document(cluster, key):
    with sqlite3.connect(cluster.database) as db:
        row = db.execute('SELECT body FROM objects WHERE key=?', (key,)).fetchone()
    return None if row is None else json.loads(row[0])


def refused(cluster, config, cold):
    """Start one API process that must refuse before readiness. Returns its fatal code."""
    began = time.monotonic()
    message, process, channel = launch(cluster, config, cold)
    try:
        assert message['type'] == 'fatal', message
        assert process.wait(20) != 0
        return message['code'], time.monotonic() - began
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        channel.close()


class Impostor(http.server.ThreadingHTTPServer):
    """An unrelated process that reuses a worker address and answers 200 everywhere."""
    daemon_threads = True

    def __init__(self):
        class Handler(http.server.BaseHTTPRequestHandler):
            def answer(self):
                length = int(self.headers.get('content-length') or 0)
                self.rfile.read(length)
                self.send_response(200)
                self.send_header('content-length', '4')
                self.end_headers()
                self.wfile.write(b'true')
            do_GET = do_POST = answer

            def log_message(self, *args):
                pass
        super().__init__(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.serve_forever, daemon=True).start()


def launch(cluster, config, cold):
    """Start one API process; return (first message, process, channel)."""
    channel, child_channel = socket.socketpair()
    channel.settimeout(40)
    args = [str(cluster.binary), 'api', '--config', str(config)] + (['--cold-start'] if cold else [])
    process = subprocess.Popen(args, env=dict(cluster.env, NABEDRA_SUPERVISOR_FD=str(child_channel.fileno())),
                               pass_fds=(child_channel.fileno(),), stdout=cluster.diagnostics,
                               stderr=cluster.diagnostics)
    child_channel.close()
    send(channel, {'version': 1, 'type': 'init', 'name': 'Scheduler', 'initial_policy': {
         'mode': 'fixed', 'desired': 3, 'min_nodes': 3, 'max_nodes': 3},
         'provisioning': 'external', 'bridge': None})
    return frame(channel), process, channel


def frame(channel):
    return json.loads(exact(channel, struct.unpack('>I', exact(channel, 4))[0]))


def started_and_stopped(cluster, config):
    """Start an API that must reach readiness, then shut it down cleanly."""
    message, process, channel = launch(cluster, config, cold=False)
    try:
        assert message['type'] == 'prepared', message
        send(channel, {'version': 1, 'type': 'activate'})
        assert frame(channel)['type'] == 'ready'
        send(channel, {'version': 1, 'type': 'shutdown'})
        assert process.wait(40) == 0
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        channel.close()


def another_prefix(cluster, name):
    """The storage of a config for a second prefix in the same database. A store serves one prefix."""
    store = subprocess.Popen([sys.executable, str(Path(__file__).with_name('local_store.py')),
                              '--database', str(cluster.database), '--port', '0', '--namespace', name],
                             env=cluster.env, stdout=subprocess.PIPE, stderr=cluster.diagnostics)
    cluster.children.append(store)
    address = announcement(store)
    return dict(cluster.backend, options=dict(cluster.backend['options'], namespace=name,
                                              base_url=f"http://{address['host']}:{address['port']}"))


def ready(cluster, path='/health/ready'):
    connection = http.client.HTTPConnection(cluster.api_door.url.split('://')[1], timeout=10)
    try:
        connection.request('GET', path)
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def run(binary):
    evidence = Evidence(binary)
    with tempfile.TemporaryDirectory(prefix='nabedra-restart-') as directory:
        cluster = Cluster(binary, directory)
        try:
            config = json.loads((cluster.root / 'api.json').read_text())
            cluster.start_worker(10, 1)
            # The first write waits for a serving coordinator, not only a ready worker.
            wait_for(lambda: ready(cluster)[0] == 200, 'readiness did not follow the first coordinator', 60)
            # Bursts of readiness probes answer from the shared sample and never
            # starve liveness of its admission slots.
            with concurrent.futures.ThreadPoolExecutor(24) as pool:
                probes = [pool.submit(ready, cluster) for _ in range(16)]
                lives = [pool.submit(ready, cluster, '/health/live') for _ in range(8)]
                assert all(p.result()[0] == 200 for p in probes), [p.result() for p in probes]
                assert all(p.result()[0] == 200 for p in lives), [p.result() for p in lives]
            status, result = cluster.operation('table.create', {
                'name': 'items', 'schema': {'id': 'int64'}, 'key': 'id', 'format': 'parquet'})
            assert status == 200, result
            table = result['data']['id']
            status, _ = cluster.operation('table.insert', {'table_id': table, 'row': {'id': 1}})
            assert status == 200
            query = {'table_id': table, 'query': {'select': None, 'filter': None, 'group_by': None, 'aggregates': None, 'order_by': None, 'limit': None}}
            # Wrong identity with --cold-start, while the real cluster serves.
            other = dict(config, cluster_id=str(uuid.uuid4()))
            write(cluster.root / 'other.json', other)
            fence = document(cluster, 'scheduler/catalog.json')['fence']
            code, _ = refused(cluster, cluster.root / 'other.json', cold=True)
            assert code == 'incompatible_cluster', code
            assert document(cluster, 'scheduler/catalog.json')['fence'] == fence
            status, count = cluster.operation('query.count', query)
            assert status == 200 and count['data'] == '1', count
            evidence.append('S02: a wrong-identity cold start is refused as incompatible_cluster and never fences the live catalog')
            # Full stop. Nothing holds the previous run's queue any more, and an
            # unrelated server now answers 200 on every route at the old worker address.
            impostor = Impostor()
            for process, door, _ in cluster.workers.values():
                process.kill()
                process.wait(10)
                door.target = ('127.0.0.1', impostor.server_address[1])
            wait_for(lambda: ready(cluster)[0] == 503, 'readiness trusted a reused worker address', 30)
            evidence.append('S01/DR-5: readiness drops to 503 when the coordinator is gone, even if its address answers')
            cluster.stop_api()
            stopped = objects(cluster, 'scheduler/')
            code, _ = refused(cluster, cluster.root / 'other.json', cold=True)
            assert code == 'incompatible_cluster', code
            assert objects(cluster, 'scheduler/') == stopped
            evidence.append('S02: after a full stop a wrong-identity cold start leaves storage byte-for-byte unchanged')
            code, elapsed = refused(cluster, cluster.root / 'api.json', cold=False)
            assert code == 'startup_failed' and elapsed < 10, (code, elapsed)
            assert objects(cluster, 'scheduler/') == stopped
            evidence.append('S01: a restart without --cold-start after a full stop is refused before readiness, without writes')
            cluster.start_api(cold=True)
            # Readiness stays false until a worker of the new run coordinates.
            status, body = ready(cluster)
            assert (status, body) == (503, b'false'), (status, body)
            cluster.start_worker(40, 1)
            wait_for(lambda: ready(cluster)[0] == 200, 'readiness did not follow the new coordinator', 60)
            status, count = cluster.operation('query.count', query)
            assert status == 200 and count['data'] == '1', count
            evidence.append('S01/DR-5: the cold start reports ready only when its coordinator answers, then serves the row')
            # A standalone database: a catalog and no cluster control root.
            standalone = dict(config, storage=another_prefix(cluster, 'native/'))
            write(cluster.root / 'native.json', standalone)
            with sqlite3.connect(cluster.database) as db:
                body = db.execute("SELECT body FROM objects WHERE key='scheduler/catalog.json'").fetchone()[0]
                columns = [row[1] for row in db.execute('PRAGMA table_info(objects)')]
                row = db.execute('SELECT * FROM objects WHERE key=?', ('scheduler/catalog.json',)).fetchone()
                values = dict(zip(columns, row), key='native/catalog.json', body=body)
                db.execute(f"INSERT INTO objects ({','.join(columns)}) VALUES ({','.join('?' * len(columns))})",
                           [values[c] for c in columns])
            native = objects(cluster, 'native/')
            for cold in (False, True):
                code, _ = refused(cluster, cluster.root / 'native.json', cold=cold)
                assert code == 'incompatible_cluster', (cold, code)
                assert objects(cluster, 'native/') == native
            evidence.append('S03: a supervised start never adopts a standalone catalog and writes nothing under its prefix')
            # A first setup interrupted after its catalog, before its control root.
            partial = dict(config, storage=another_prefix(cluster, 'partial/'))
            write(cluster.root / 'partial.json', partial)
            write(cluster.root / 'partial-other.json', dict(partial, cluster_id=str(uuid.uuid4())))
            started_and_stopped(cluster, cluster.root / 'partial.json')
            with sqlite3.connect(cluster.database) as db:
                db.execute("DELETE FROM objects WHERE key='partial/cluster/control.json'")
            interrupted = objects(cluster, 'partial/')
            assert set(interrupted) == {'partial/cluster/bootstrap.json', 'partial/catalog.json'}, interrupted
            for name in ('partial.json', 'partial-other.json'):
                for cold in (False, True):
                    code, _ = refused(cluster, cluster.root / name, cold=cold)
                    assert code == 'incompatible_cluster', (name, cold, code)
                    assert objects(cluster, 'partial/') == interrupted
            evidence.append('S04: an interrupted first setup is refused for every identity, plain or cold, without writes')
            # Changed credentials with the same cluster UUID against a complete database.
            write(cluster.root / 'auth-changed', {'data_token': 'x' * 43, 'admin_token': 'y' * 43, 'enrollment_token': 'z' * 43})
            write(cluster.root / 'changed.json', dict(config, auth_file='auth-changed'))
            # A cluster that has cleaned up and has no work writes nothing, so every write would be of the refused one.
            wait_for(lambda: cluster.control()['controller']['lease_state'] == 'released', 'somebody still leads', 180)
            before = objects(cluster, 'scheduler/')
            code, _ = refused(cluster, cluster.root / 'changed.json', cold=True)
            assert code == 'incompatible_cluster', code
            after = objects(cluster, 'scheduler/')
            assert after == before, {k for k in {*before, *after} if before.get(k) != after.get(k)}
            status, count = cluster.operation('query.count', query)
            assert status == 200 and count['data'] == '1', count
            evidence.append('S02: the same cluster UUID with changed credentials is refused as incompatible_cluster')
            impostor.shutdown()
            print(json.dumps({'binary_sha256': evidence.binary_sha256, 'passed': evidence, 'provider_evidence': False}, indent=2))
        except BaseException:
            cluster.diagnostics.flush()
            sys.stderr.write((Path(directory) / 'diagnostics').read_text(errors='replace')[-20000:])
            raise
        finally:
            cluster.close()
    # An API stopped before its first worker (as after a lost reply to the last
    # creation write) restarts normally, and its first worker initializes the queue.
    with tempfile.TemporaryDirectory(prefix='nabedra-restart-') as directory:
        cluster = Cluster(binary, directory)
        try:
            cluster.stop_api()
            cluster.start_api(cold=False)
            cluster.start_worker(10, 1)
            wait_for(lambda: ready(cluster)[0] == 200, 'readiness did not follow the first coordinator', 60)
            # The stopped API's controller lease can expire right after readiness;
            # that handover answers a definite not_applied, which a client retries.
            def listed():
                status, result = cluster.operation('table.list', {})
                assert status == 200 or result['error']['outcome'] == 'not_applied', result
                return status == 200
            wait_for(listed, 'table.list was not served after the first worker joined', 30)
            evidence.append('S05: a plain restart before the first worker serves once that worker joins')
            print(json.dumps({'binary_sha256': evidence.binary_sha256, 'passed': evidence, 'provider_evidence': False}, indent=2))
        except BaseException:
            cluster.diagnostics.flush()
            sys.stderr.write((Path(directory) / 'diagnostics').read_text(errors='replace')[-20000:])
            raise
        finally:
            cluster.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    run(parser.parse_args().binary.resolve())
