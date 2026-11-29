"""Batch writes against a fake server: chunk bounds, partial failure, lost replies and waiting."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import unittest
from uuid import UUID

from nabedra import BatchError, Database, LimitExceededError, ProtocolError, TransportError, UnknownOutcomeError, ValidationError

LIMIT = 8 * 1024 * 1024
TABLE_ID = '12345678-1234-4234-8234-123456789abc'
APPLIED = {'o': 'applied'}
REJECTED = {'o': 'not_applied', 'error': {'code': 'conflict', 'message': 'no', 'outcome': 'not_applied'}}
UNKNOWN = {'o': 'outcome_unknown', 'error': {'code': 'outcome_unknown', 'message': 'lost', 'outcome': 'unknown'}}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers['Content-Length']))
        request = json.loads(raw)
        payload = request['payload']
        if request['operation'] == 'table.describe':
            data = self.server.descriptor
        elif request['operation'] == 'table.embedding_status':
            self.server.polls.append((len(self.server.chunks), payload))
            data = self.server.statuses.pop(0) if len(self.server.statuses) > 1 else self.server.statuses[0]
        else:
            items = payload.get('rows', payload.get('keys'))
            self.server.chunks.append((request['request_id'], items, len(raw)))
            data = self.server.answer(len(self.server.chunks), items)
        if data is None:
            self.close_connection = True
            self.connection.close()
            return
        if 'error' in data:
            body = json.dumps({'request_id': request['request_id'], **data}).encode()
            self.send_response(503)
        else:
            body = json.dumps({'request_id': request['request_id'], 'data': data}).encode()
            self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def all_applied(_, items):
    return {'outcomes': [APPLIED] * len(items)}


def status(pending=(), failed=(), count=1):
    return {'keys': [{'pending': list(pending), 'failed': list(failed)} for _ in range(count)]}


class BatchTests(unittest.TestCase):
    def setUp(self):
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.server.descriptor = {'id': TABLE_ID, 'name': 'users', 'schema': {'id': 'int64', 'note': 'utf8'},
                                  'key': 'id', 'format': 'parquet'}
        self.server.chunks, self.server.polls = [], []
        self.server.answer, self.server.statuses = all_applied, [status()]
        thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': 0.01})
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def table(self, timeout=10.0):
        db = Database(f'http://127.0.0.1:{self.server.server_port}', 'test', timeout=timeout)
        self.addCleanup(db.close)
        return db.table('users')

    def sizes(self):
        return [len(items) for _, items, _ in self.server.chunks]

    def test_vs17_chunks_hold_at_most_10000_rows_in_order_with_one_call_id_each(self):
        table = self.table()
        self.assertEqual(table.upsert_many({'id': n, 'note': ''} for n in range(25_000)), 25_000)
        self.assertEqual(self.sizes(), [10_000, 10_000, 5_000])
        self.assertEqual([row['id'] for _, items, _ in self.server.chunks for row in items], list(range(25_000)))
        identities = [identity for identity, _, _ in self.server.chunks]
        self.assertEqual(len(set(identities)), 3)
        for identity in identities:
            self.assertEqual(str(UUID(identity)), identity)
        self.server.chunks.clear()
        self.assertEqual(table.delete_many(iter(range(10_001))), 10_001)
        self.assertEqual(self.sizes(), [10_000, 1])

    def test_vs17_chunks_fill_8_mib_exactly_and_never_exceed_it(self):
        table = self.table()
        self.assertEqual(table.upsert_many([{'id': 1, 'note': ''}]), 1)
        overhead = self.server.chunks.pop()[2]
        # Two rows and the comma between them fill one request to the last byte.
        second = len('{"id":2,"note":""},')
        half = (LIMIT - overhead - second) // 2
        rest = LIMIT - overhead - second - half
        rows = [{'id': 1, 'note': 'a' * half}, {'id': 2, 'note': 'é' * (rest // 2) + 'a' * (rest % 2)}]
        self.assertEqual(table.upsert_many(rows), 2)
        self.assertEqual([size for _, _, size in self.server.chunks], [LIMIT])
        self.server.chunks.clear()
        rows[1]['note'] += 'a'
        self.assertEqual(table.upsert_many(rows), 2)
        self.assertEqual(self.sizes(), [1, 1])
        self.server.chunks.clear()
        self.assertEqual(table.upsert_many({'id': n, 'note': 'a' * 900_000} for n in range(20)), 20)
        self.assertEqual(self.sizes(), [9, 9, 2])
        self.assertTrue(all(size <= LIMIT for _, _, size in self.server.chunks))
        self.server.chunks.clear()
        with self.assertRaises(LimitExceededError):
            table.upsert_many([{'id': 1, 'note': 'a' * LIMIT}])
        self.assertEqual(self.server.chunks, [])

    def test_vs15_a_failed_chunk_stops_an_endless_iterable_and_is_not_sent_again(self):
        table = self.table()
        consumed = 0

        def endless():
            nonlocal consumed
            while True:
                yield {'id': consumed, 'note': ''}
                consumed += 1

        def answer(number, items):
            outcomes = [APPLIED] * len(items)
            if number == 2:
                outcomes[3], outcomes[5] = REJECTED, UNKNOWN
            return {'outcomes': outcomes}
        self.server.answer = answer
        with self.assertRaises(BatchError) as caught:
            table.upsert_many(endless())
        error = caught.exception
        self.assertEqual(self.sizes(), [10_000, 10_000])
        self.assertLessEqual(consumed, 20_001)
        self.assertEqual((error.applied, error.outcome, error.code), (19_998, 'unknown', 'batch_error'))
        self.assertEqual(error.request_id, self.server.chunks[1][0])
        self.assertEqual([row['key'] for row in error.outcomes], list(range(10_000, 20_000)))
        self.assertEqual([(row['key'], row['outcome']) for row in error.outcomes if row['outcome'] != 'applied'],
                         [(10_003, 'not_applied'), (10_005, 'outcome_unknown')])
        self.assertIs(error.__cause__, error.outcomes[3]['error'])

    def test_vs15_a_lost_reply_is_unknown_for_every_row_of_that_chunk_only(self):
        table = self.table()
        self.server.answer = lambda number, items: None if number == 2 else all_applied(number, items)
        with self.assertRaises(BatchError) as caught:
            table.delete_many(range(30_000))
        error = caught.exception
        self.assertEqual(self.sizes(), [10_000, 10_000])
        self.assertEqual((error.applied, error.outcome), (10_000, 'unknown'))
        self.assertEqual([row['key'] for row in error.outcomes], list(range(10_000, 20_000)))
        self.assertEqual({row['outcome'] for row in error.outcomes}, {'outcome_unknown'})
        self.assertIsInstance(error.__cause__, UnknownOutcomeError)

    def test_vs15_a_short_outcome_list_is_unknown(self):
        self.server.answer = lambda _, items: {'outcomes': [APPLIED] * (len(items) - 1)}
        with self.assertRaises(BatchError) as caught:
            self.table().delete_many([1, 2])
        self.assertEqual((caught.exception.applied, caught.exception.outcome), (0, 'unknown'))

    def test_vs15_later_input_errors_keep_the_applied_count(self):
        table = self.table()

        def rows(last):
            for number in range(10_001):
                yield {'id': number, 'note': ''}
            if isinstance(last, Exception):
                raise last
            yield last
        for last, cause in (({'id': 'x', 'note': ''}, ValidationError), (KeyError('source'), KeyError),
                            ({'id': 10_000, 'note': ''}, ValidationError)):
            self.server.chunks.clear()
            with self.subTest(last=last), self.assertRaises(BatchError) as caught:
                table.upsert_many(rows(last))
            self.assertEqual(self.sizes(), [10_000])
            self.assertEqual((caught.exception.applied, caught.exception.outcomes), (10_000, []))
            self.assertEqual(caught.exception.outcome, 'partial')
            self.assertIsInstance(caught.exception.__cause__, cause)
        self.server.chunks.clear()
        # Nothing was sent, so the original error is the whole story.
        for last, kind in (({'id': 'x', 'note': ''}, ValidationError), (KeyError('source'), KeyError)):
            def first():
                yield {'id': 1, 'note': ''}
                if isinstance(last, Exception):
                    raise last
                yield last
            with self.assertRaises(kind):
                table.upsert_many(first())
        self.assertEqual(self.server.chunks, [])

    def test_vs15_duplicate_delete_keys_stop_at_the_chunk_boundary(self):
        table = self.table()
        with self.assertRaises(ValidationError):
            table.delete_many([*range(10_000), 0])
        self.assertEqual(self.sizes(), [])

        with self.assertRaises(BatchError) as caught:
            table.delete_many([*range(10_001), 0])
        self.assertEqual(self.sizes(), [10_000])
        self.assertEqual((caught.exception.applied, caught.exception.outcome), (10_000, 'partial'))
        self.assertIsInstance(caught.exception.__cause__, ValidationError)

    def embedded(self):
        self.server.descriptor['schema']['vec'] = {'type': 'vector', 'dim': 2}
        self.server.descriptor['embed'] = {'vec': {'source': 'note', 'model': 'm'}}
        return self.table

    def test_vs13_wait_for_embedding_polls_only_this_calls_keys(self):
        table = self.embedded()()
        self.assertEqual(table.upsert_many([{'id': 9, 'note': 'unrelated'}]), 1)
        unavailable = {'error': {'code': 'search_unavailable', 'message': 'leader changed', 'outcome': 'not_applied'}}
        self.server.statuses = [unavailable, status(['vec']), status(failed=['vec'])]
        with self.assertRaises(BatchError) as caught:
            table.upsert_many([{'id': 1, 'note': 'a'}], wait_for_embedding=True)
        self.assertEqual(caught.exception.applied, 1)
        self.assertEqual(caught.exception.failed_embedding_keys, [1])
        self.assertEqual(caught.exception.done_embedding_keys, [])
        self.assertEqual(self.server.polls, [(2, {'table_id': TABLE_ID, 'keys': [1], 'columns': ['vec']})] * 3)
        self.assertEqual(table.upsert_many([], wait_for_embedding=True), 0)
        self.assertEqual(len(self.server.polls), 3)

    def test_vs13_wait_reports_failed_keys_separately_from_done_across_pages(self):
        self.embedded()
        self.server.descriptor['schema']['other_vec'] = {'type': 'vector', 'dim': 2}
        self.server.descriptor['embed']['other_vec'] = {'source': 'note', 'model': 'm'}
        table = self.table()
        keys = list(range(129, -1, -1))
        first = status(count=128)
        first['keys'][2] = {'pending': [], 'failed': ['vec']}
        self.server.statuses = [first, {'keys': [
            {'pending': ['other_vec'], 'failed': ['vec']}, {'pending': [], 'failed': []},
        ]}, {'keys': [
            {'pending': [], 'failed': ['vec', 'other_vec']}, {'pending': [], 'failed': []},
        ]}]
        with self.assertRaises(BatchError) as caught:
            table.upsert_many([{'id': key, 'note': 'a'} for key in keys], wait_for_embedding=True)
        error = caught.exception
        self.assertEqual((error.applied, error.outcomes, error.outcome), (130, [], 'applied'))
        self.assertEqual(error.failed_embedding_keys, [127, 1])
        self.assertEqual(error.done_embedding_keys, [key for key in keys if key not in (127, 1)])
        self.assertEqual([payload['keys'] for _, payload in self.server.polls], [keys[:128], keys[128:], keys[128:]])
        self.assertEqual(self.sizes(), [130])

    def test_vs13_wait_paginates_keys_after_all_write_chunks_apply(self):
        table = self.embedded()()
        self.server.statuses = [status(count=128)] * 78 + [status(count=17)]
        keys = range(20_010, 10_009, -1)
        self.assertEqual(table.upsert_many(
            ({'id': key, 'note': 'a'} for key in keys), wait_for_embedding=True), len(keys))
        self.assertEqual(self.sizes(), [10_000, 1])
        self.assertEqual([count for count, _ in self.server.polls], [2] * 79)
        pages = [payload['keys'] for _, payload in self.server.polls]
        self.assertEqual([len(page) for page in pages], [128] * 78 + [17])
        self.assertEqual([key for page in pages for key in page], list(keys))

    def test_vs13_wait_paginates_keys_by_encoded_bytes(self):
        self.server.descriptor['schema']['id'] = 'utf8'
        table = self.embedded()()
        self.server.statuses = [status(count=8), status()]
        self.assertEqual(table.upsert_many(
            ({'id': str(n) + 'x' * 960_000, 'note': 'a'} for n in range(9)),
            wait_for_embedding=True), 9)
        self.assertEqual([len(payload['keys']) for _, payload in self.server.polls], [8, 1])

    def test_vs13_wait_for_embedding_reports_applied_rows_when_it_times_out_or_fails(self):
        self.embedded()
        self.server.descriptor['schema']['other_vec'] = {'type': 'vector', 'dim': 2}
        self.server.descriptor['embed']['other_vec'] = {'source': 'note', 'model': 'm'}
        table = self.table(0.3)
        scenarios = (([status(['vec'])], None), ([None], TransportError),
                     ([status(count=0)], ProtocolError), ([status(['other'])], ProtocolError),
                     ([status(['vec'], ['vec'])], ProtocolError))
        for answers, cause in scenarios:
            self.server.statuses = answers
            with self.subTest(cause=cause), self.assertRaises(BatchError) as caught:
                table.upsert_many([{'id': 1, 'note': 'a'}], wait_for_embedding=True)
            error = caught.exception
            self.assertEqual((error.applied, error.outcomes, error.outcome), (1, [], 'applied'))
            self.assertEqual(str(error), '1 rows were applied and their embeddings can still be pending')
            self.assertEqual(type(error.__cause__), cause or type(None))

    def test_vs13_wait_timeout_keeps_observed_failed_and_done_keys(self):
        table = self.embedded()(0.3)
        self.server.statuses = [
            {'keys': [
                {'pending': [], 'failed': ['vec']}, {'pending': [], 'failed': []},
                {'pending': ['vec'], 'failed': []},
            ]},
            {'error': {'code': 'search_unavailable', 'message': 'leader changed', 'outcome': 'not_applied'}},
        ]
        with self.assertRaisesRegex(BatchError, 'can still be pending') as caught:
            table.upsert_many([{'id': key, 'note': 'a'} for key in [3, 1, 2]], wait_for_embedding=True)
        self.assertEqual(caught.exception.applied, 3)
        self.assertEqual(caught.exception.failed_embedding_keys, [3])
        self.assertEqual(caught.exception.done_embedding_keys, [1])

    def test_vs60_delete_many_refuses_one_string_key_as_its_iterable(self):
        # A str is iterable: delete_many('doc7') would delete the keys 'd', 'o', 'c' and '7'.
        # contains_any refuses a bare string for the same reason.
        self.server.descriptor = {'id': TABLE_ID, 'name': 'users', 'schema': {'id': 'utf8', 'note': 'utf8'},
                                  'key': 'id', 'format': 'parquet'}
        with self.assertRaisesRegex(ValidationError, '^Keys must be an iterable of keys, not one string$'):
            self.table().delete_many('doc7')
        self.assertEqual(self.server.chunks, [])
        # A list of one string is one key.
        self.assertEqual(self.table().delete_many(['doc7']), 1)
        self.assertEqual([items for _, items, _ in self.server.chunks], [['doc7']])


if __name__ == '__main__':
    unittest.main()
