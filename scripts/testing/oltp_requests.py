#!/usr/bin/env python3.11
"""Time point requests, inserts and queries of one OLTP server, one at a time.

`docs/testing/perf/oltp/requests.toml` runs it for two binaries. A binary from before query plans gets the forms its
ORMs sent, and a newer one gets plans and columns, so each side does the work of the same ORM call. Loopback, RF1.
"""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'server/tests'), str(ROOT / 'orm/python/src')]
from oltp_direct_cluster import Http, call, operation, uid

OPERATIONS = '/v1/operations'
ROWS_PER_CATEGORY = 20


class Forms:
    """The payloads of the ORM calls that this script times."""

    def __init__(self, client, rows):
        self.client, self.rows = client, rows
        self.plans = self.exchange(
            'query.count', {'plan': {'version': 2, 'from': {'table': uid()}, 'steps': []}})[1]['error']['code'] == 'not_found'

    def exchange(self, name, payload):
        return self.client.exchange(OPERATIONS, operation(name, payload))

    def data(self, name, payload):
        status, reply = self.exchange(name, payload)
        assert status == 200, (name, status, reply)
        return reply['data']

    def create(self):
        shape = {'columns': [['id', 'int'], ['category', 'int'], ['label', 'text']]} if self.plans else {
            'schema': {'id': 'int64', 'category': 'int64', 'label': 'utf8'}}
        self.table = self.data('table.create', dict(name='requests', key='id', format='parquet', **shape))['id']

    def row(self, key):
        return dict(id=key, category=key % (self.rows // ROWS_PER_CATEGORY), label=f'label-{key}')

    def insert(self, rows):
        if self.plans:
            names = list(rows[0])
            payload = dict(columns=names, values=[[row[name] for row in rows] for name in names])
        elif len(rows) == 1:
            return 'table.insert', dict(table_id=self.table, row=rows[0]), None
        else:
            payload = dict(rows=rows)
        return 'table.insert_many', dict(table_id=self.table, **payload), len(rows)

    def where(self, column, value, expected):
        """The rows where a column has this value."""
        if self.plans:
            condition = ['eq', ['col', ['id', 'category'].index(column)], ['int', str(value)]]
            plan = {'version': 2, 'from': {'table': self.table}, 'steps': [{'do': 'where', 'all': [condition]}]}
            result = dict(columns=[['id', 'int'], ['category', 'int'], ['label', 'text']],
                          values=[[row[name] for row in expected] for name in ('id', 'category', 'label')], next=None)
            return 'query.collect', dict(plan=plan), result
        query = dict(select=None, filter=dict(op='eq', column=column, value=value), group_by=None, aggregates=None,
                     order_by=None, limit=None)
        return 'query.collect', dict(table_id=self.table, query=query), expected

    def request(self, kind, index):
        """What one ORM call sends, and what the server answers."""
        key = index * 7919 % self.rows
        if kind == 'get':
            return 'table.get', dict(table_id=self.table, key=key), self.row(key)
        if kind == 'update':
            return 'table.update', dict(table_id=self.table, key=key, values=dict(label=f'label-{key}')), True
        if kind == 'insert':
            return self.insert([dict(id=self.rows + index, category=-1, label='new')])
        if kind == 'query_key':
            return self.where('id', key, [self.row(key)])
        categories = self.rows // ROWS_PER_CATEGORY
        category = key % categories
        return self.where('category', category, [self.row(category + n * categories) for n in range(ROWS_PER_CATEGORY)])


def create_index(url, token, table, name, column, covering):
    index_id, build_id = uid(), uid()
    definition = dict(table_id=table, index_id=index_id, name=name, columns=[column], covering=covering)

    def ask(kind, payload, request_id=None):
        return call(url, '/v1/cluster/operations', operation(kind, payload, request_id), token=token, timeout=180)

    status, reply = ask('storage.index.create', definition, build_id)
    assert status == 200, reply
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        status, reply = ask('storage.index.status', dict(table_id=table, index_id=index_id, build_id=build_id, attempt=1))
        if status == 200 and reply['data']['state'] == 'ready':
            return
        # A status read can meet the write that makes the index ready.
        assert status in (200, 429, 503), reply
        time.sleep(0.5)
    raise AssertionError(f'the index {name} is not ready after 2 minutes')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--direct', choices=('on', 'off'), default='on')
    parser.add_argument('--rows', type=int, default=20_000)
    parser.add_argument('--requests', type=int, default=300, help='of each kind, after a tenth as many to warm up')
    args = parser.parse_args()
    os.environ['NABEDRA_TEST_DIRECT_OLTP'] = args.direct
    from oltp_runtime_acceptance import RuntimeServer, wait_direct_active

    args.output.mkdir(parents=True, exist_ok=True)
    kinds = ('get', 'update', 'insert', 'query_key', 'query_index')
    samples = {kind: [] for kind in kinds}
    with RuntimeServer(args.binary, args.output, cli=True) as server:
        if args.direct == 'on':
            wait_direct_active(server)
        token = json.loads((args.output / 'auth.json').read_text())['admin_token']
        with closing(Http(server.url, server.token, 60)) as client:
            forms = Forms(client, args.rows)
            forms.create()
            # On the empty table: building an index of this many rows takes longer than the rest of the round.
            create_index(server.url, token, forms.table, 'by_category', 'category', ['label'])
            for start in range(0, args.rows, 1_000):
                name, payload, count = forms.insert([forms.row(key) for key in range(start, min(start + 1_000, args.rows))])
                assert forms.data(name, payload) == count
            name, payload, _ = forms.where('category', 1, [])
            assert 'by_category' in forms.data('query.explain', payload)
            warmup = args.requests // 10
            for index in range(-warmup, args.requests):
                for kind in kinds:
                    name, payload, expected = forms.request(kind, index + warmup)
                    start = time.perf_counter_ns()
                    status, reply = forms.exchange(name, payload)
                    elapsed = (time.perf_counter_ns() - start) / 1e6
                    assert status == 200 and reply['data'] == expected, (kind, status, reply)
                    if index >= 0:
                        samples[kind].append(elapsed)
    results = dict(plans=forms.plans, direct=args.direct, rows=args.rows, requests=args.requests)
    for kind, times in samples.items():
        times.sort()
        results[f'{kind}_p50_ms'] = times[len(times) // 2]
        results[f'{kind}_p95_ms'] = times[len(times) * 95 // 100]
    (args.output / 'results.json').write_text(json.dumps(results, indent=2))
    print(json.dumps(results))


if __name__ == '__main__':
    main()
