"""Verify retired-table cleanup when a worker exits during a Parquet read."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import http.client
import json
from pathlib import Path
import signal
import sqlite3
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from acceptance_olap_streaming import StreamCluster, batch_path
from acceptance_scheduler import wait_for
import local_store


class GatedStore(local_store.Handler):
    def do_GET(self):
        if (self.server.table_path and self.path.startswith(self.server.table_path)
                and self.path.endswith('.parquet')):
            self.server.entered.set()
            if not self.server.resume.wait(12):
                self.reply(503)
                return
        super().do_GET()


class CrashCluster(StreamCluster):
    def start_store(self):
        # Only the test-hooks build accepts the shortened lifetime.
        self.env['NABEDRA_TEST_OLAP_STREAM_LIFETIME_MS'] = '90000'
        local_store.initialize(self.database)
        self.store = local_store.StoreServer(('127.0.0.1', 0), self.database,
                                            self.env['NABEDRA_STORE_TOKEN'], namespace='scheduler/')
        self.store.RequestHandlerClass = GatedStore
        self.store.table_path = None
        self.store.entered = threading.Event()
        self.store.resume = threading.Event()
        self.store_thread = threading.Thread(target=self.store.serve_forever)
        self.store_thread.start()
        host, port = self.store.server_address
        return {'host': host, 'port': port}

    def close(self):
        if hasattr(self, 'store'):
            self.store.resume.set()
        try:
            super().close()
        finally:
            if hasattr(self, 'store_thread'):
                self.store.shutdown()
                self.store_thread.join()
                self.store.server_close()

    def objects(self, prefix):
        with closing(sqlite3.connect(self.database)) as db:
            return db.execute('SELECT key FROM objects WHERE key >= ? AND key < ?',
                              (prefix, prefix[:-1] + '0')).fetchall()

    def single_object(self, key):
        with closing(sqlite3.connect(self.database)) as db:
            row = db.execute('SELECT body FROM objects WHERE key=?', (key,)).fetchone()
            return json.loads(row[0]) if row else None

    def execute(self, operation, payload):
        receipt = self.terminal(self.submit(operation, payload))
        assert receipt['state'] == 'succeeded', receipt
        return receipt['result']


def exercise(cluster):
    for worker in (10, 20):
        cluster.start_worker(worker, 1)
    schema = {'name': 'mid_read', 'key': 'id', 'schema': {'id': 'int64', 'text': 'utf8'},
              'format': 'parquet'}
    table = cluster.execute('table.create', schema)['id']
    rows = [{'id': key, 'text': str(key) * 8192} for key in range(4)]
    assert cluster.execute('table.insert_many', {'table_id': table, 'rows': rows}) == len(rows)
    prefix = f'scheduler/tables/{table}/'
    assert len([key for key, in cluster.objects(prefix) if key.endswith('.parquet')]) >= 2
    opened = cluster.open(cluster.open_body(table, depth=0, rows=1))
    first = cluster.batch(opened, 0)
    assert first.json()['rows'] == rows[:1]
    assert 0 < opened['expires_at'] - int(time.time() * 1000) <= 90000
    cluster.execute('table.drop', {'table_id': table})
    neighbor = cluster.execute('table.create', schema)['id']
    assert neighbor != table
    assert cluster.execute('table.insert_many', {'table_id': neighbor, 'rows': rows[:1]}) == 1
    head = cluster.single_object(f'scheduler/table-control/heads/{table}.json')
    pin, = head['pins']
    activity_key = f'scheduler/table-control/stream-pin-activity/{table}/{pin}.json'
    former = cluster.control()['scheduler']
    process, _, _ = cluster.workers[former['coordinator_node']]
    cluster.store.table_path = f'/v1/objects/{prefix}'
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(cluster.fetch, 'POST', batch_path(opened, 1))
        try:
            assert cluster.store.entered.wait(8), 'worker never reached the second shard'
            assert cluster.single_object(activity_key)['readers'], 'read had no durable registration'
            process.kill()
            assert process.wait(8) == -signal.SIGKILL
        finally:
            cluster.store.table_path = None
            cluster.store.resume.set()
        try:
            failed = pending.result(30)
            assert failed.status != 200, 'the killed worker published the blocked batch'
        except (OSError, http.client.HTTPException):
            pass
    cluster.takeover(former['coordinator_node'], former['scheduler_term'], opened['run_id'])
    assert cluster.batch(opened, 0).body == first.body
    cluster.fetch('DELETE', batch_path(opened)).empty()
    assert cluster.objects(prefix), 'retired shard files vanished before the stranded read expired'
    wait_for(lambda: not cluster.objects(prefix), 'retired shards survived the hard deadline', 105)
    assert cluster.execute('table.get', {'table_id': neighbor, 'key': 0}) == rows[0]
    print('passed: same-run replay, abandoned read expiry, physical deletion and replacement isolation')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='olap-pin-crash-') as root:
        cluster = CrashCluster(args.binary.resolve(), root)
        try:
            exercise(cluster)
        finally:
            cluster.close()
