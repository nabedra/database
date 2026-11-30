"""Reads never raise UnknownOutcomeError; opt-in read retries never resend mutations."""
import json
import threading
import time
import unittest
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from nabedra import (
    Database, OverloadedError, StorageError, TransportError, UnknownOutcomeError, ValidationError,
)
from nabedra._stream_transport import _raise_response_error

TABLE_ID = '12345678-1234-4234-8234-123456789abc'
DESCRIPTOR = {'id': TABLE_ID, 'name': 'users', 'schema': {'id': 'utf8', 'age': 'int64'},
              'key': 'id', 'format': 'parquet'}
UNKNOWN = (503, {'code': 'outcome_unknown', 'message': 'result unavailable', 'outcome': 'unknown'})
UNKNOWN_STORAGE = (503, {'code': 'storage_unavailable', 'message': 'store slow', 'outcome': 'unknown'})


class Peer:
    """Answer each request with the next scripted reply; then 200 with `fallback` data."""

    def __init__(self):
        self.seen, self.replies, self.fallback = [], [], None
        peer = self

        class Handler(BaseHTTPRequestHandler):
            def reply(self, request_id):
                status, value, *delay = peer.replies.pop(0) if peer.replies else (200, peer.fallback)
                if delay:
                    time.sleep(delay[0])
                if status in (200, 202):
                    body = value if self.path.startswith('/v1/requests') else {'request_id': request_id, 'data': value}
                else:
                    body = {'request_id': request_id, 'error': value}
                encoded = json.dumps(body).encode()
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(encoded)))
                try:
                    self.end_headers()
                    self.wfile.write(encoded)
                except (BrokenPipeError, ConnectionResetError):
                    pass  # The client gave up at its deadline.

            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                peer.seen.append((self.path, request))
                self.reply(request['request_id'])

            def do_GET(self):
                peer.seen.append((self.path, None))
                self.reply(self.path.rsplit('/', 1)[-1])

            def log_message(self, *args):
                pass

        self.http = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)
        self.thread.start()
        self.url = f'http://127.0.0.1:{self.http.server_port}'

    def close(self):
        self.http.shutdown()
        self.http.server_close()
        self.thread.join()


class ReadOutcomeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.peer = Peer()

    @classmethod
    def tearDownClass(cls):
        cls.peer.close()

    def setUp(self):
        self.peer.seen.clear()
        self.peer.replies.clear()
        self.peer.fallback = DESCRIPTOR

    def table(self, **options):
        db = Database(self.peer.url, 'test', mode='olap', **options)
        self.addCleanup(db.close)
        table = db.table('users')
        self.peer.seen.clear()
        return db, table

    def test_a_read_without_a_result_is_a_retryable_transport_error(self):
        _, users = self.table()
        reads = {
            'table.get': lambda: users.get('ada'), 'query.count': lambda: users.query().count(),
            'query.collect': lambda: users.query().collect(), 'query.explain': lambda: users.query().explain(),
        }
        for operation, read in reads.items():
            self.peer.replies.append(UNKNOWN)
            with self.subTest(operation=operation), self.assertRaises(TransportError) as caught:
                read()
            error = caught.exception
            self.assertNotIsInstance(error, UnknownOutcomeError)
            self.assertEqual((error.code, error.status_code, error.outcome), ('outcome_unknown', 503, 'not_applied'))
            self.assertEqual(error.request_id, self.peer.seen[-1][1]['request_id'])
            self.assertEqual(self.peer.seen[-1][1]['operation'], operation)
            self.assertIn('retry', str(error))
        self.peer.replies.append(UNKNOWN_STORAGE)
        with self.assertRaises(StorageError) as caught:
            users.query().count()
        self.assertEqual(caught.exception.outcome, 'not_applied')

    def test_a_mutation_keeps_its_unknown_outcome_and_request_id(self):
        _, users = self.table()
        mutations = {
            'table.insert': lambda: users.insert({'id': 'ada', 'age': 36}),
            'table.insert_many': lambda: users.insert_many([{'id': 'ada', 'age': 36}]),
            'table.delete': lambda: users.delete('ada'),
        }
        for operation, mutate in mutations.items():
            for reply in (UNKNOWN, UNKNOWN_STORAGE):
                self.peer.replies.append(reply)
                with self.subTest(operation=operation, code=reply[1]['code']), \
                        self.assertRaises(UnknownOutcomeError) as caught:
                    mutate()
                error = caught.exception
                self.assertEqual((error.code, error.status_code, error.outcome), (reply[1]['code'], 503, 'unknown'))
                self.assertEqual(error.request_id, self.peer.seen[-1][1]['request_id'])

    def test_receipt_reads_and_read_submissions_are_transport_errors(self):
        db, users = self.table()
        run_id, request_id = str(uuid.uuid4()), str(uuid.uuid4())
        self.peer.replies.append(UNKNOWN)
        with self.assertRaises(TransportError) as caught:
            db.receipt(run_id, request_id)
        self.assertEqual((caught.exception.request_id, caught.exception.outcome), (request_id, 'not_applied'))
        query = {'select': None, 'filter': None, 'group_by': None, 'aggregates': None, 'order_by': None, 'limit': None}
        self.peer.replies.append(UNKNOWN)
        with self.assertRaises(TransportError) as caught:
            db.submit('query.count', {'table_id': users.id, 'query': query}, request_id=request_id)
        self.assertNotIsInstance(caught.exception, UnknownOutcomeError)
        self.peer.replies.append(UNKNOWN)
        with self.assertRaises(UnknownOutcomeError) as caught:
            db.submit('table.delete', {'table_id': users.id, 'key': 'ada'}, request_id=request_id)
        self.assertEqual(caught.exception.request_id, request_id)

    def test_stream_errors_are_reads(self):
        body = json.dumps({'request_id': None, 'error': UNKNOWN[1]}).encode()
        with self.assertRaises(TransportError) as caught:
            _raise_response_error(503, 'application/json', body, 'r-1')
        self.assertEqual((caught.exception.code, caught.exception.outcome), ('outcome_unknown', 'not_applied'))

    def test_read_retries_resend_reads_only(self):
        _, users = self.table(read_retries=3)
        self.peer.replies.extend([UNKNOWN, (429, {'code': 'overloaded', 'message': 'busy', 'outcome': 'not_applied'})])
        self.peer.fallback = 7
        self.assertEqual(users.query().count(), 7)
        ids = [request['request_id'] for _, request in self.peer.seen]
        self.assertEqual(len(ids), 3)
        self.assertEqual(len(set(ids)), 3)  # Each attempt is a new request.
        self.peer.seen.clear()
        self.peer.replies.extend([UNKNOWN] * 4)
        with self.assertRaises(TransportError):
            users.query().count()
        self.assertEqual(len(self.peer.seen), 4)
        self.peer.seen.clear()
        self.peer.replies.clear()
        self.peer.replies.append(UNKNOWN)
        with self.assertRaises(UnknownOutcomeError):
            users.insert({'id': 'ada', 'age': 36})
        self.assertEqual(len(self.peer.seen), 1)  # Mutations are never resent.
        self.peer.seen.clear()
        self.peer.replies.append((404, {'code': 'not_found', 'message': 'gone', 'outcome': 'not_applied'}))
        with self.assertRaises(Exception):
            users.query().count()
        self.assertEqual(len(self.peer.seen), 1)  # Only transient failures are retried.

    def test_read_retries_share_one_deadline(self):
        _, users = self.table(read_retries=1, timeout=0.5)
        self.peer.replies.extend([(*UNKNOWN, 0.3), (200, 7, 0.35)])
        started = time.monotonic()
        with self.assertRaises(TransportError):
            users.query().count()
        self.assertLess(time.monotonic() - started, 0.65)  # Not 0.3 + a fresh 0.5 s socket timeout.
        self.assertEqual(len(self.peer.seen), 2)

    def test_a_backoff_that_wakes_after_the_deadline_stops_with_the_last_error(self):
        _, users = self.table(read_retries=3, timeout=0.5)
        self.peer.replies.append(UNKNOWN)
        self.peer.fallback = 7
        real_sleep = time.sleep
        with patch('nabedra.client.random.uniform', return_value=0.01),                 patch('nabedra.client.time.sleep', side_effect=lambda delay: real_sleep(delay + 0.6)):
            with self.assertRaises(TransportError) as caught:
                users.query().count()
        self.assertEqual(len(self.peer.seen), 1)
        self.assertEqual(caught.exception.request_id, self.peer.seen[0][1]['request_id'])

    def test_writes_are_sent_once_with_read_retries(self):
        db, users = self.table(read_retries=5)
        writes = {
            'table.create': lambda: db.create_table('other', {'id': str}, 'id'),
            'table.drop': lambda: users.drop(),
            'table.insert': lambda: users.insert({'id': 'ada', 'age': 36}),
            'table.insert_many': lambda: users.insert_many([{'id': 'ada', 'age': 36}]),
            'table.update': lambda: users.update('ada', {'age': 37}),
            'table.upsert': lambda: users.upsert({'id': 'ada', 'age': 36}),
            'table.delete': lambda: users.delete('ada'),
        }
        replies = {
            'overloaded': ((429, {'code': 'overloaded', 'message': 'busy', 'outcome': 'not_applied'}), OverloadedError),
            'storage': ((503, {'code': 'storage_unavailable', 'message': 'down', 'outcome': 'not_applied'}), StorageError),
            'unknown': (UNKNOWN, UnknownOutcomeError),
        }
        for operation, write in writes.items():
            for name, (reply, expected) in replies.items():
                self.peer.seen.clear()
                self.peer.replies[:] = [reply, reply]
                with self.subTest(operation=operation, reply=name), self.assertRaises(expected):
                    write()
                self.assertEqual([request['operation'] for _, request in self.peer.seen], [operation])
        self.peer.replies.clear()

    def test_read_retries_default_to_none_and_are_bounded(self):
        _, users = self.table()
        self.peer.replies.extend([UNKNOWN, UNKNOWN])
        with self.assertRaises(TransportError):
            users.query().count()
        self.assertEqual(len(self.peer.seen), 1)
        for bad in (-1, 11, True, 1.0, '2'):
            with self.subTest(read_retries=bad), self.assertRaises(ValidationError):
                Database(self.peer.url, 'test', read_retries=bad)


if __name__ == '__main__':
    unittest.main()
