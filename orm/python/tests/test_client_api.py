"""Public Database and terminal queries through a local HTTP fixture."""
import json
import os
import threading
import unittest
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import nabedra
from nabedra import errors

TABLE_ID = '12345678-1234-4234-8234-123456789abc'
OTHER_ID = '22345678-1234-4234-8234-123456789abc'
CURSOR = '32345678-1234-4234-8234-123456789abc'
NEXT_CURSOR = '42345678-1234-4234-8234-123456789abc'
SCHEMA = {'id': str, 'age': int, 'active': bool, 'score': float}
UNSUPPORTED = {'code': 'unsupported_operation', 'message': 'OLAP only', 'outcome': 'not_applied'}
MISSING = {'code': 'not_found', 'message': 'Missing table or cursor', 'outcome': 'not_applied'}


def descriptor(**changes):
    return dict(dict(id=TABLE_ID, name='users', key='id', format='parquet',
                     schema={'id': 'utf8', 'age': 'int64', 'active': 'bool', 'score': 'float64'}), **changes)


class ClientAPITests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                cls.seen.append(request)
                cls.auth_and_selectors.append((self.headers['Authorization'], self.headers['X-Nabedra-Database']))
                status, result = cls.replies.popleft() if cls.replies else (cls.status, cls.result)
                body = json.dumps({'request_id': request['request_id'],
                                   'data' if status == 200 else 'error': result}).encode()
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass
        cls.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def setUp(self):
        type(self).seen = []
        type(self).auth_and_selectors = []
        type(self).replies = deque()
        self.reply(descriptor())
        self.url = f'http://127.0.0.1:{self.server.server_port}/'
        self.db = nabedra.Database(self.url, 'test', timeout=5)

    def reply(self, result, status=200):
        type(self).result, type(self).status = result, status

    def test_environment_auth_and_explicit_override_reach_the_peer(self):
        self.reply({'entries': [], 'next': None})
        with patch.dict(os.environ, {'NABEDRA_TOKEN': 'environment-token'}):
            for token in (None, 'explicit-token'):
                with nabedra.Database(self.url, token=token, database='tenant-a') as database:
                    self.assertEqual(database.tables(), [])
        self.assertEqual(self.auth_and_selectors, [
            ('Bearer environment-token', 'tenant-a'),
            ('Bearer explicit-token', 'tenant-a'),
        ])
        for token in ('', 'unsafe\nsecret'):
            with self.subTest(token=token), patch.dict(os.environ, {'NABEDRA_TOKEN': token}):
                with self.assertRaises(errors.ValidationError):
                    with nabedra.Database(self.url, database='tenant-a') as database:
                        database.tables()
        self.assertEqual(len(self.seen), 2)

    def test_create_discover_list_and_fixed_handles(self):
        created = self.db.create_table('users', SCHEMA, 'id')
        self.assertIsInstance(created, nabedra.Table)
        self.assertEqual(created.schema, SCHEMA)
        self.assertEqual(self.seen[-1]['payload'], {k: v for k, v in descriptor().items() if k != 'id'})
        self.assertEqual(self.seen[-1]['operation'], 'table.create')
        discovered = self.db.table('users')
        self.assertEqual(self.seen[-1]['payload'], {'name': 'users'})
        self.assertEqual(self.seen[-1]['operation'], 'table.describe')
        self.reply([descriptor(name='accounts'), descriptor(id=OTHER_ID)])
        self.replies.append((400, UNSUPPORTED))
        tables = self.db.tables()
        self.assertEqual([t.name for t in tables], ['accounts', 'users'])
        self.assertEqual(self.seen[-1]['operation'], 'table.list')
        self.assertEqual(self.seen[-1]['payload'], {})
        for table in [created, discovered, *tables]:
            self.reply(None)
            self.assertIsNone(table.get('missing'))
            self.assertEqual(self.seen[-1]['payload'], {'table_id': table.id, 'key': 'missing'})
        self.reply([])
        self.replies.append((400, UNSUPPORTED))
        self.assertEqual(self.db.tables(), [])

    def test_malformed_discovery_and_mutation_ambiguity(self):
        bad = [None, [], {}, descriptor(name='other'), descriptor(schema={'id': 'unknown'}),
               descriptor(id='bad'), descriptor(id=1), descriptor(key=None), descriptor(key='active'),
               descriptor(format='csv'), descriptor(extra=1)]
        for result in bad:
            self.reply(result)
            for call, expected in [(lambda: self.db.table('users'), errors.ProtocolError),
                                   (lambda: self.db.create_table('users', SCHEMA, 'id'), errors.UnknownOutcomeError)]:
                with self.subTest(result=result), self.assertRaises(expected) as caught:
                    call()
                self.assertEqual(caught.exception.request_id, self.seen[-1]['request_id'])
                self.assertEqual(caught.exception.status_code, 200)
        for result in [descriptor(schema={'id': 'utf8'}), descriptor(key='age')]:
            self.reply(result)
            with self.assertRaises(errors.UnknownOutcomeError):
                self.db.create_table('users', SCHEMA, 'id')
        other = descriptor(name='accounts', id='22345678-1234-4234-8234-123456789abc')
        for result in [{}, None, [None], [descriptor(), other], [descriptor(), descriptor()],
                       [other, descriptor(id=other['id'])],
                       [other, descriptor(id=other['id'].upper())]]:
            self.reply(result)
            self.replies.append((400, UNSUPPORTED))
            with self.subTest(result=result), self.assertRaises(errors.ProtocolError):
                self.db.tables()

    def test_membership_is_lazy_and_keeps_captured_generation(self):
        iterator = self.db.table_memberships(page_size=1)
        self.assertEqual(self.seen, [])
        self.reply({'entries': [{'name': 'accounts', 'table_id': OTHER_ID}], 'next': CURSOR})
        first = next(iterator)
        self.assertIsInstance(first, nabedra.TableMembership)
        self.assertEqual((first.name, first.table_id), ('accounts', OTHER_ID))
        self.assertEqual(self.seen[-1]['payload'], {'limit': 1})

        replacement_id = '52345678-1234-4234-8234-123456789abc'
        self.reply(descriptor(id=replacement_id))
        self.assertEqual(self.db.table('users').id, replacement_id)
        self.replies.extend([
            (200, {'entries': [], 'next': NEXT_CURSOR}),
            (200, {'entries': [{'name': 'users', 'table_id': TABLE_ID}], 'next': None}),
        ])
        entry = next(iterator)
        self.assertEqual((entry.name, entry.table_id), ('users', TABLE_ID))
        self.assertEqual([req['payload'] for req in self.seen[-2:]], [
            {'limit': 1, 'cursor': CURSOR}, {'limit': 1, 'cursor': NEXT_CURSOR},
        ])
        self.reply(MISSING, 404)
        with self.assertRaises(errors.NotFoundError):
            self.db.table_by_id(entry.table_id)
        self.assertEqual(self.seen[-1]['payload'], {'table_id': TABLE_ID})
        self.assertEqual(list(iterator), [])

    def test_paged_tables_skip_missing_generations_and_keep_current_schema(self):
        self.replies.extend([
            (200, {'entries': [{'name': 'accounts', 'table_id': OTHER_ID}], 'next': CURSOR}),
            (404, MISSING),
            (200, {'entries': [{'name': 'users', 'table_id': TABLE_ID}], 'next': None}),
            (200, descriptor(schema={'id': 'utf8'})),
        ])
        tables = self.db.tables()
        self.assertEqual([(t.name, t.id, t.schema) for t in tables], [('users', TABLE_ID, {'id': str})])
        self.assertEqual([req['operation'] for req in self.seen], [
            'table.list_page', 'table.describe_id', 'table.list_page', 'table.describe_id',
        ])

    def test_membership_invalid_inputs_and_order(self):
        for value in (0, 1001, True, 1.5, '1'):
            with self.assertRaises(errors.ValidationError):
                next(self.db.table_memberships(page_size=value))
        with self.assertRaises(errors.ValidationError):
            self.db.table_by_id('bad')
        self.assertEqual(self.seen, [])

        self.reply(descriptor(id=OTHER_ID))
        with self.assertRaises(errors.ProtocolError):
            self.db.table_by_id(TABLE_ID)
        self.replies.extend([
            (200, {'entries': [{'name': 'users', 'table_id': TABLE_ID}], 'next': CURSOR}),
            (200, {'entries': [{'name': 'accounts', 'table_id': OTHER_ID}], 'next': None}),
        ])
        with self.assertRaises(errors.ProtocolError):
            list(self.db.table_memberships())

    def test_long_legal_count_does_not_change_interpreter_limit(self):
        import sys

        query = self.db.table('users').query()
        limit = sys.get_int_max_str_digits()
        self.reply('1' + '0' * 6000)
        self.assertEqual(query.count(), 10**6000)
        self.reply([{'total': '1' + '0' * 6000}])
        self.assertEqual(query.aggregate(total=nabedra.agg.count()).collect(), [{'total': 10**6000}])
        self.assertEqual(sys.get_int_max_str_digits(), limit)

    def test_terminals_are_fresh_and_projected_rows_can_omit_key(self):
        table = self.db.table('users')
        query = table.where(active=True).select('age', 'score').order_by('age').limit(2)
        before = len(self.seen)
        for invalid in [lambda: query.select('unknown'), lambda: query.limit(True), lambda: query.where(age='24')]:
            with self.assertRaises(errors.ValidationError):
                invalid()
        self.assertEqual(len(self.seen), before)
        for method, results in [('collect', [[{'age': 24, 'score': 1.5}], []]),
                                ('count', [2, 1]), ('explain', ['scan then project', 'new plan'])]:
            for result in results:
                self.reply(result)
                self.assertEqual(getattr(query, method)(), result)
                self.assertEqual(self.seen[-1]['operation'], 'query.' + method)
                self.assertEqual(self.seen[-1]['payload'], {'table_id': TABLE_ID, 'query': query._to_wire()})
        self.assertEqual(len(self.seen) - before, 6)
        self.assertEqual(len({request['request_id'] for request in self.seen}), len(self.seen))
        self.reply([{'id': 'a', 'age': 24, 'active': True, 'score': 1.5}])
        self.assertEqual(table.query().collect()[0]['id'], 'a')
        self.reply([])
        self.assertEqual(query.limit(0).collect(), [])
        self.reply(0)
        self.assertEqual(query.limit(0).count(), 0)
        self.reply(100001)
        self.assertEqual(table.query().limit(10**100).count(), 100001)
        self.reply(2**63)
        self.assertEqual(table.query().count(), 2**63)
        self.reply([{'age': 1}] * 10000)
        self.assertEqual(len(table.query().select('age').collect()), 10000)

    def test_terminal_result_validation(self):
        table = self.db.table('users')
        query = table.query().select('age').limit(1)
        for result in [None, {}, [None], [{}], [{'age': None}], [{'age': True}], [{'age': 1.0}],
                       [{'age': 2**63}], [{'age': 1, 'id': 'a'}], [{'age': 1}] * 2]:
            self.reply(result)
            with self.subTest(result=result), self.assertRaises(errors.ProtocolError):
                query.collect()
        self.reply([{'age': 1}] * 10001)
        with self.assertRaises(errors.ProtocolError):
            table.query().select('age').collect()
        self.reply([{'age': 1}])
        with self.assertRaises(errors.ProtocolError):
            query.limit(0).collect()
        with self.assertRaises(errors.ProtocolError):
            table.query().collect()
        for result in [True, -1, 1.0, None, {}, 2, 100001]:
            self.reply(result)
            with self.subTest(result=result), self.assertRaises(errors.ProtocolError):
                query.count()
        for result in [None, [], {'text': 'plan'}, 1]:
            self.reply(result)
            with self.assertRaises(errors.ProtocolError):
                query.explain()
        self.reply({'code': 'limit_exceeded', 'message': 'too many rows', 'outcome': 'not_applied'}, 413)
        with self.assertRaises(errors.LimitExceededError):
            query.collect()


if __name__ == '__main__':
    unittest.main()
