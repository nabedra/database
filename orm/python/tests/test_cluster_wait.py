"""Wait contract checks; real TCP peers and separate deterministic clock cases."""
import json
import socket
import threading
import time
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from nabedra import errors
from nabedra.cluster import Cluster
from test_cluster import policy, status


def ready(intent='completed', revision=1):
    data = status()
    data.update(policy(1), revision=revision)
    data['nodes'][0]['state'] = 'ready'
    data['counts'].update(ready=1, starting=0)
    data['intents'][0]['state'] = intent
    return data


@contextmanager
def peer(respond, hostname='127.0.0.1'):
    seen = []
    release = threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            seen.append(request)
            data = respond(request, len(seen), release)
            if data is None:
                try:
                    self.connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass  # The deadline may already have closed the peer.
                self.close_connection = True
                return
            raw = json.dumps(dict(request_id=request['request_id'], data=data)).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        def log_message(self, *args):
            pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.daemon_threads = False
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield Cluster(f'http://{hostname}:{server.server_port}', 'token'), seen
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join()


class ClusterWaitTests(unittest.TestCase):
    def test_tcp_pending_intent_requires_another_poll_and_returns_acceptance(self):
        def respond(request, count, release):
            if count == 1:
                return policy(1)
            return ready('pending' if count == 2 else 'completed')
        with peer(respond) as (client, seen):
            self.assertEqual(seen, [])
            self.assertEqual(client.scale(1, wait=True, timeout=2), policy(1))
            self.assertEqual([r['operation'] for r in seen],
                             ['cluster.scale', 'cluster.status', 'cluster.status'])

    def test_a02_zero_waits_for_draining_member_before_stop_intent_exists(self):
        def respond(request, count, release):
            if count == 1:
                return policy(0)
            data = status()
            data.update(policy(0))
            data['nodes'][0]['state'] = 'draining' if count == 2 else 'stopped'
            data['counts'].update(ready=0, starting=0, draining=1 if count == 2 else 0)
            data['intents'] = []
            return data
        with peer(respond) as (client, seen):
            self.assertEqual(client.scale(0, wait=True, timeout=2), policy(0))
            self.assertEqual([r['operation'] for r in seen],
                             ['cluster.scale', 'cluster.status', 'cluster.status'])

    def test_tcp_stalled_poll_expires_after_one_accepted_mutation(self):
        polled = threading.Event()
        def respond(request, count, release):
            if count == 1:
                return policy(1)
            polled.set()
            release.wait(5)
            return None
        with peer(respond) as (client, seen):
            start = time.monotonic()
            with self.assertRaises(errors.TransportError) as caught:
                client.scale(1, wait=True, timeout=0.3)
            self.assertTrue(polled.is_set())
            self.assertLess(time.monotonic() - start, 2)
            self.assertEqual([r['operation'] for r in seen], ['cluster.scale', 'cluster.status'])
            error = caught.exception
            self.assertEqual((error.code, error.outcome, error.request_id, error.status_code),
                             ('wait_timeout', None, seen[0]['request_id'], None))

    def test_large_finite_wait_bounds_native_waits_and_rechecks_deadline(self):
        native_wait = threading.Event.wait
        for limit, hostname in ((threading.TIMEOUT_MAX, '127.0.0.1'),
                                (threading.TIMEOUT_MAX, 'localhost'), (0.01, '127.0.0.1')):
            with self.subTest(platform_wait_limit=limit, hostname=hostname):
                budgets = []
                failures = []
                waiting = threading.Event()
                required = 2 if limit == 0.01 else 1

                def observe_wait(event, timeout=None):
                    # Observe real native waits without replacing the clock or timer.
                    if threading.current_thread().name == 'nabedra-control-deadline':
                        budgets.append(timeout)
                        if len(budgets) >= required:
                            waiting.set()
                    return native_wait(event, timeout)

                def respond(request, count, release):
                    if not waiting.wait(2):
                        return None
                    return policy(1) if count == 1 else ready()

                with patch.object(threading, 'TIMEOUT_MAX', limit), \
                        patch.object(threading.Event, 'wait', observe_wait), \
                        patch.object(threading, 'excepthook',
                                     lambda args: failures.append(args.exc_type)):
                    with peer(respond, hostname) as (client, seen):
                        self.assertEqual(client.scale(1, wait=True, timeout=1e20), policy(1))
                        self.assertEqual([r['operation'] for r in seen],
                                         ['cluster.scale', 'cluster.status'])
                self.assertGreaterEqual(len(budgets), required)
                self.assertTrue(all(0 < value <= limit for value in budgets),
                                'deadline exceeded the native wait limit')
                self.assertEqual(failures, [], 'deadline thread raised an exception')
                self.assertFalse(any(t.name == 'nabedra-control-deadline'
                                     for t in threading.enumerate()))

    def test_invalid_inputs_no_io_and_pre_ack_failures_keep_classification(self):
        with peer(lambda *args: None) as (client, seen):
            for args in [dict(wait=v) for v in (0, 1, None, 'yes')]+[
                    dict(timeout=v) for v in (True, False, 0, -1, float('inf'),
                                               float('nan'), '1', None, 10**1000)]+[
                    dict(nodes=v, wait=True) for v in (True, -1, 1025, 1.0)]:
                with self.subTest(args=args), self.assertRaises(errors.ValidationError):
                    client.scale(**dict(dict(nodes=1), **args))
            self.assertEqual(seen, [])
            with self.assertRaises(errors.UnknownOutcomeError) as caught:
                client.scale(1, wait=True, timeout=1)
            self.assertEqual(caught.exception.request_id, seen[0]['request_id'])
            self.assertEqual(caught.exception.outcome, 'unknown')
            self.assertEqual(len(seen), 1)
        client = Cluster('http://127.0.0.1:1', 'token')
        with patch.object(client._transport, 'request', side_effect=errors.TransportError('pre-send')):
            with self.assertRaises(errors.TransportError) as caught:
                client.scale(1, wait=True, timeout=1)
            self.assertNotIsInstance(caught.exception, errors.UnknownOutcomeError)
