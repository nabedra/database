"""Verify retired-table cleanup after a mid-read or drained coordinator crash."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import http.client
import os
from pathlib import Path
import random
import signal
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from acceptance_olap_streaming import CAPABILITIES, OPEN, batch_path, request
from acceptance_scheduler import wait_for
import local_store
from nabedra import Column, Database, Model
from rel_e2e_olap import LocalCluster, STORE_TOKEN, TOKEN, by_row, plan


CRASH_LIFETIME_MS = 90_000


class MidRead(Model, table='mid_read', key='id'):
    id: Column[int]
    text: Column[str]


class GatedStore(local_store.Handler):
    def do_GET(self):
        if (self.server.table_path and self.path.startswith(self.server.table_path)
                and self.path.endswith('.parquet')):
            self.server.entered.set()
            if not self.server.resume.wait(12):
                self.reply(503)
                return
        super().do_GET()


class CrashCluster(LocalCluster):
    def __init__(self, binary, root, mid_read):
        super().__init__(binary, root, 2, '4 KiB')
        self.mid_read = mid_read
        self.database = self.root / 'objects.sqlite'

    def start_store(self):
        if not self.mid_read:
            return super().start_store()
        # Only the test-hooks build accepts the shortened lifetime.
        self.env['NABEDRA_TEST_OLAP_STREAM_LIFETIME_MS'] = str(CRASH_LIFETIME_MS)
        local_store.initialize(self.database)
        self.gated_store = local_store.StoreServer(
            ('127.0.0.1', 0), self.database, STORE_TOKEN, namespace='customer/'
        )
        self.gated_store.RequestHandlerClass = GatedStore
        self.gated_store.table_path = None
        self.gated_store.entered = threading.Event()
        self.gated_store.resume = threading.Event()
        store_thread = threading.Thread(target=self.gated_store.serve_forever)
        store_thread.start()
        self.store_thread = store_thread
        host, port = self.gated_store.server_address
        return {'host': host, 'port': port}

    def close(self):
        store = getattr(self, 'gated_store', None)
        if store is not None:
            store.resume.set()
        try:
            super().close()
        finally:
            if hasattr(self, 'store_thread'):
                store.shutdown()
                self.store_thread.join()
            if store is not None:
                store.server_close()

    def objects(self, prefix):
        with closing(sqlite3.connect(self.database)) as db:
            rows = db.execute('SELECT key FROM objects WHERE key >= ? AND key < ?',
                              (prefix, prefix[:-1] + '0'))
            return {key for key, in rows}


def exercise(cluster):
    db = Database(cluster.url, TOKEN, mode='olap')
    table_handle = db.create_table(MidRead)
    table = table_handle.describe().id
    rng = random.Random(1701)
    # Two rows go in each file of 4 KiB. The first batch ends inside the first file. The second one looks
    # whether more rows come after it, and for that it needs the second file.
    rows = [MidRead(id=key, text=base64.b64encode(rng.randbytes(1200)).decode('ascii'))
            for key in range(4)]
    assert table_handle.insert_many(rows) == len(rows)
    prefix = f'customer/tables/{table}/'
    parquet_keys = {key for key in cluster.objects(prefix) if key.endswith('.parquet')}
    assert len(parquet_keys) == len(rows) // 2, parquet_keys

    def fetch(method, path, body=None):
        return request(cluster.url, method, path, TOKEN, body)

    run = fetch('GET', CAPABILITIES).json()['run_id']
    opened = fetch('POST', OPEN, {
        'request_id': str(uuid.uuid4()), 'expected_run_id': run, **plan(table_handle.describe()),
        'prefetch_batches': 0, 'batch_rows': 1, 'format': 'rows',
        'drop_last': False, 'snapshot_id': None, 'shard': 0,
    }).json(201)
    first = fetch('POST', batch_path(opened, 0))
    assert by_row(first.json()) == [vars(rows[0])]
    if cluster.mid_read:
        assert 0 < opened['expires_at'] - int(time.time() * 1000) <= CRASH_LIFETIME_MS
    table_handle.drop()
    neighbor = db.create_table(MidRead)
    assert neighbor.describe().id != table
    assert neighbor.insert_many(rows[:1]) == 1
    head = cluster.read_object(f'table-control/heads/{table}.json')
    pin, = head['pins']
    activity_key = f'table-control/stream-pin-activity/{table}/{pin}.json'
    activity = cluster.read_object(activity_key)
    assert activity and not activity['readers'], 'the first batch still has an active reader'
    former = cluster.read_object('cluster/control.json')['scheduler']
    index = cluster.worker_ids.index(former['coordinator_node'])
    process = cluster.workers[index]
    if cluster.mid_read:
        stranded_readers = lose_read(cluster, process, prefix, activity_key, fetch, opened)
    else:
        process.kill()
        assert process.wait(8) == -signal.SIGKILL

    def recovered():
        control = cluster.read_object('cluster/control.json')
        catalog = cluster.read_object('catalog.json')
        if not control or not catalog:
            return False
        leader = control['scheduler']
        fence = catalog['fence']
        return (leader['coordinator_node'] not in (None, former['coordinator_node'])
                and leader['scheduler_term'] > former['scheduler_term']
                and fence['run_id'] == run and fence['scheduler_term'] == leader['scheduler_term'])

    wait_for(recovered, 'survivor did not acquire the original run', 55)
    cluster.wait_ready()

    def replay():
        try:
            response = fetch('POST', batch_path(opened, 0))
        except (OSError, http.client.HTTPException):
            return False
        if response.status in (429, 503):
            return False
        assert (response.status, response.body) == (200, first.body), (response.status, response.body[:200])
        return True
    wait_for(replay, 'survivor did not replay the acknowledged batch', 25)
    fetch('DELETE', batch_path(opened)).empty()
    if cluster.mid_read:
        activity = cluster.read_object(activity_key)
        assert activity and activity['terminal'] and activity['readers'] == stranded_readers, activity
        assert int(time.time() * 1000) < opened['expires_at'], 'stream expired before takeover and close'

    def reclaimed():
        remaining = cluster.objects(prefix)
        if cluster.mid_read and int(time.time() * 1000) < opened['expires_at']:
            assert parquet_keys <= remaining, 'retired shards vanished before the stranded read expired'
        return not remaining

    wait_for(reclaimed, 'retired shards survived cleanup', 105)
    assert neighbor.get(0) == rows[0]
    print('passed: same-run replay, physical deletion and replacement isolation', flush=True)


def lose_read(cluster, process, prefix, activity_key, fetch, opened):
    cluster.gated_store.table_path = f'/v1/objects/{prefix}'
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(fetch, 'POST', batch_path(opened, 1))
        try:
            assert cluster.gated_store.entered.wait(8), 'worker never reached the second shard'
            activity = cluster.read_object(activity_key)
            assert activity and activity['readers'], 'read had no durable registration'
            process.kill()
            assert process.wait(8) == -signal.SIGKILL
        finally:
            cluster.gated_store.table_path = None
            cluster.gated_store.resume.set()
        try:
            failed = pending.result(30)
            assert failed.status != 200, 'the killed worker published the blocked batch'
        except (OSError, http.client.HTTPException):
            pass
        return activity['readers']


def run_scenario(binary, *, mid_read):
    with tempfile.TemporaryDirectory(prefix='olap-pin-crash-') as root:
        cluster = CrashCluster(binary, Path(root) / 'cluster', mid_read)
        try:
            cluster.start()
            exercise(cluster)
        except Exception:
            for log in sorted(cluster.root.glob('*.log')):
                print(f'{log.name}\n{log.read_text(errors="replace")[-4000:]}', file=sys.stderr)
            raise
        finally:
            cluster.close()


class PinTakeoverTests(unittest.TestCase):
    def setUp(self):
        self.binary = Path(os.environ['NABEDRA_TEST_OLAP_PIN_BINARY'])

    def test_mid_read_crash(self):
        run_scenario(self.binary, mid_read=True)

    def test_drained_takeover(self):
        run_scenario(self.binary, mid_read=False)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--mid-read', action='store_true')
    args = parser.parse_args()
    run_scenario(args.binary, mid_read=args.mid_read)
