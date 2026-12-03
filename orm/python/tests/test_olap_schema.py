"""Exercise OLAP schema evolution through the public SDK and scripted wire replies."""
from collections import deque
from importlib.util import find_spec
from io import BytesIO
import json
import unittest
from unittest.mock import patch

from nabedra import Database, NabedraError, ProtocolError, UnknownOutcomeError, ValidationError, agg, col
from nabedra._stream_transport import _StreamChannel

TABLE_ID = '10000000-0000-0000-0000-000000000001'
RUN_ID = '20000000-0000-0000-0000-000000000002'
STREAM_ID = '30000000-0000-0000-0000-000000000003'
JSON = 'application/json'
ARROW = 'application/vnd.apache.arrow.stream'
BASE = {
    'id': TABLE_ID, 'name': 'sales', 'key': 'id', 'format': 'parquet',
    'schema': {'id': 'utf8', 'region': 'utf8', 'paid': 'bool'}, 'nullable_columns': ['region'],
    'column_ids': {'id': 1, 'region': 2, 'paid': 3},
}
EVOLVED = BASE | {
    'schema': BASE['schema'] | {'amount': 'float64'}, 'nullable_columns': ['amount', 'region'],
    'column_ids': BASE['column_ids'] | {'amount': 2**64 - 1},
}


class OlapSchemaTests(unittest.TestCase):
    def setUp(self):
        self.db = Database('http://example.test', 'fixture', mode='olap', read_retries=2)
        self.requests = []
        self.replies = deque()

        def open_request(request, *, timeout):
            envelope = json.loads(request.data)
            self.requests.append((envelope['operation'], envelope['payload']))
            status, key, value = self.replies.popleft()
            result = BytesIO(json.dumps({'request_id': envelope['request_id'], key: value}).encode())
            result.status = status
            result.headers = {'Content-Type': JSON}
            return result

        self.enterContext(patch.object(self.db._transport._opener, 'open', open_request))
        self.addCleanup(self.db.close)

    def reply(self, value, *, status=200):
        self.replies.append((status, 'data' if status == 200 else 'error', value))

    def test_create_add_drop_and_rows(self):
        self.reply(BASE)
        original = self.db.create_table('sales', dict(id=str, region=str, paid=bool), 'id',
                                        nullable_columns=['region'])
        self.assertEqual(self.requests[-1], ('table.create', {
            'name': 'sales', 'key': 'id', 'format': 'parquet', 'schema': BASE['schema'],
            'nullable_columns': ['region'],
        }))
        self.reply(EVOLVED)
        evolved = original.add_column('amount', float)
        self.assertEqual(self.requests[-1], ('table.add_column', {
            'table_id': TABLE_ID, 'column': 'amount', 'type': 'float64',
        }))
        self.assertNotIn('amount', original.schema)
        self.assertEqual(evolved.nullable_columns, {'region', 'amount'})
        self.assertEqual(evolved.column_ids['amount'], 2**64 - 1)
        evolved.column_ids.clear()
        self.assertEqual(evolved.column_ids['id'], 1)

        for values in ({}, {'amount': None}, {'amount': 0.0}):
            self.reply(True)
            self.assertTrue(evolved.update('s1', values))
            self.assertEqual(self.requests[-1], ('table.update', {
                'table_id': TABLE_ID, 'key': 's1', 'values': values,
            }))
        sparse = {'id': 's1', 'paid': False}
        self.reply(None)
        evolved.insert(sparse)
        self.assertEqual(self.requests[-1][1]['row'], sparse)
        self.reply(1)
        self.assertEqual(evolved.insert_many([sparse | {'region': None}]), 1)
        self.assertEqual(self.requests[-1][1]['rows'], [sparse | {'region': None}])
        self.reply(sparse | {'region': None})
        self.assertEqual(evolved.get('s1'), sparse | {'region': None, 'amount': None})
        with self.assertRaises(ValidationError):
            evolved.update('s1', {'paid': None})
        with self.assertRaises(ValidationError):
            evolved.insert({'id': 's1'})
        with self.assertRaises(ValidationError):
            evolved.drop_column('id')

        self.reply(BASE)
        dropped = evolved.drop_column('amount')
        self.assertEqual(self.requests[-1], ('table.drop_column', {'table_id': TABLE_ID, 'column': 'amount'}))
        self.assertIn('amount', evolved.schema)
        self.assertNotIn('amount', dropped.schema)
        self.reply(EVOLVED | {'id': RUN_ID})
        with self.assertRaises(UnknownOutcomeError):
            dropped.add_column('amount', float)

    def test_legacy_descriptors_and_required_columns(self):
        legacy = {key: value for key, value in BASE.items() if key not in ('nullable_columns', 'column_ids')}
        self.reply(legacy)
        table = self.db.create_table('sales', dict(id=str, region=str, paid=bool), 'id')
        self.assertNotIn('nullable_columns', self.requests[-1][1])
        self.assertEqual(table.nullable_columns, frozenset())
        self.assertEqual(table.column_ids, {})
        with self.assertRaises(ValidationError):
            table.update('s1', {'region': None})
        self.reply({'id': 's1', 'paid': False})
        with self.assertRaises(ProtocolError):
            table.get('s1')

    def test_null_predicates_aggregates_and_descriptor_errors(self):
        self.reply(EVOLVED)
        table = self.db.table('sales')
        self.reply([{'region': None}, {}])
        projected = table.where(col('region').is_null() & ~col('amount').is_not_null()).select('region')
        self.assertEqual(projected.collect(), [{'region': None}, {'region': None}])
        self.assertEqual(self.requests[-1][1]['query']['filter'], {
            'op': 'and', 'args': [{'op': 'is_null', 'column': 'region'},
                                  {'op': 'not', 'arg': {'op': 'is_not_null', 'column': 'amount'}}],
        })
        result = {'region': None, 'rows': 2, 'paid': 2, 'filled': 0,
                  'total': None, 'average': None, 'maximum': None}
        self.reply([result | {'rows': '2', 'paid': '2', 'filled': '0'}])
        stats = table.group_by('region').aggregate(
            rows=agg.count(), paid=agg.count('paid'), filled=agg.count('amount'),
            total=agg.sum('amount'), average=agg.avg('amount'), maximum=agg.max('amount'),
        )
        self.assertEqual(stats.collect(), [result])
        self.assertEqual(self.requests[-1][1]['query']['aggregates'][:3], [
            {'name': 'rows', 'fn': 'count', 'column': None},
            {'name': 'paid', 'fn': 'count', 'column': 'paid'},
            {'name': 'filled', 'fn': 'count', 'column': 'amount'},
        ])
        self.reply([result | {'rows': '2', 'paid': '2', 'filled': None}])
        with self.assertRaises(ProtocolError):
            stats.collect()
        totals = {'filled': 0, 'total': None}
        self.reply([totals | {'filled': '0'}])
        self.assertEqual(table.aggregate(filled=agg.count('amount'), total=agg.sum('amount')).collect(), [totals])
        for malformed in (
            EVOLVED | {'nullable_columns': ['id']}, EVOLVED | {'column_ids': {'id': 1}},
            EVOLVED | {'column_ids': EVOLVED['column_ids'] | {'region': 1}},
            EVOLVED | {'column_ids': EVOLVED['column_ids'] | {'amount': 2**64}},
        ):
            self.reply(malformed)
            with self.assertRaises(ProtocolError):
                self.db.table('sales')

        self.reply({'code': 'unsupported_operation', 'message': 'OLAP only', 'outcome': 'not_applied'},
                   status=400)
        with self.assertRaises(NabedraError) as failure:
            table.drop_column('amount')
        self.assertEqual(failure.exception.outcome, 'not_applied')

    def stream_batch(self, body, content_type, *, format):
        self.reply(EVOLVED)
        query = self.db.table('sales').query().select('amount')
        batches = deque([(200, content_type, body), (204, '', b'')])

        def exchange(_, method, route, **options):
            if route.endswith('/capabilities'):
                data = {'version': 1, 'run_id': RUN_ID, 'max_batch_rows': 64,
                        'max_batch_bytes': 4096, 'max_prefetch_batches': 2}
                return 200, JSON, json.dumps(data).encode()
            if route == '/v1/streams':
                data = {'run_id': RUN_ID, 'stream_id': STREAM_ID, 'expires_at': 1, 'prefetch_batches': 1}
                return 201, JSON, json.dumps(data).encode()
            if method == 'DELETE':
                return 204, '', b''
            return batches.popleft()

        with patch.object(_StreamChannel, 'exchange', exchange):
            with query.stream(format=format) as stream:
                batch, = list(stream)
                return batch

    def test_nullable_json_stream(self):
        batch = self.stream_batch(b'{"rows":[{},{"amount":null},{"amount":0.0}]}', JSON, format='rows')
        self.assertEqual(batch, [{'amount': None}, {'amount': None}, {'amount': 0.0}])

    @unittest.skipUnless(find_spec('pyarrow'), 'requires the arrow extra')
    def test_nullable_arrow_stream(self):
        import pyarrow as pa

        def ipc(values):
            schema = pa.schema([pa.field('amount', pa.float64(), nullable=True)])
            record = pa.RecordBatch.from_arrays([pa.array(values, type=pa.float64())], schema=schema)
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, schema) as writer:
                writer.write_batch(record)
            return sink.getvalue().to_pybytes()

        for values in ([None, 1.0], [None, None]):
            batch = self.stream_batch(ipc(values), ARROW, format='arrow')
            self.assertEqual(batch.column(0).to_pylist(), values)
        with self.assertRaises(ProtocolError):
            self.stream_batch(ipc([None, float('inf')]), ARROW, format='arrow')
