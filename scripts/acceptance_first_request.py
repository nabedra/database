"""The README path: a fixed config, `nabedra database serve --config`, poll
/health/ready until 200, then send the first data request at once. Ready must mean
that request succeeds. Repeats on fresh databases against the local CAS store.

Requires Python 3.11, the repository Python client on PYTHONPATH (orm/python/src)
and a supplied nabedra-db binary. No AWS/provider claim.
"""
import argparse
import http.client
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

from acceptance_nodes import announcement
from nabedra._cli_config import example, protected_write

SCRIPTS = Path(__file__).resolve().parent


def one_round(binary, operation):
    with tempfile.TemporaryDirectory(prefix='nabedra-first-request-') as temp:
        root = Path(temp)
        auth = {f'{name}_token': secrets.token_urlsafe(32) for name in ('admin', 'data', 'enrollment')}
        store_token = secrets.token_urlsafe(32)
        protected_write(root / 'auth', auth)
        protected_write(root / 'token', (store_token + '\n').encode())
        env = {'PATH': os.defpath, 'PYTHONPATH': os.environ.get('PYTHONPATH', ''),
               'NABEDRA_SERVER_BINARY': str(binary), 'NABEDRA_STORE_TOKEN': store_token}
        with open(root / 'diagnostics', 'wb') as diagnostics:
            store = subprocess.Popen([sys.executable, str(SCRIPTS / 'local_store.py'), '--database',
                                      str(root / 'objects.sqlite'), '--port', '0'],
                                     stdout=subprocess.PIPE, stderr=diagnostics, env=env)
            serve = None
            try:
                storage = {'driver': 'http', 'options': {
                    'base_url': f"http://127.0.0.1:{announcement(store)['port']}",
                    'namespace': 'first/', 'token_file': str(root / 'token'), 'ca_file': None}}
                with socket.socket() as probe:
                    probe.bind(('127.0.0.1', 0))
                    port = probe.getsockname()[1]
                protected_write(root / 'config', example('fixed', storage, root / 'auth', threads=2,
                                                         bind=f'127.0.0.1:{port}'))

                def call(method, path, body=None, timeout=30):
                    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)
                    try:
                        headers = {}
                        if body is not None:
                            headers = {'Authorization': 'Bearer ' + auth['data_token'],
                                       'Content-Type': 'application/json'}
                            body = json.dumps(body)
                        connection.request(method, path, body, headers)
                        response = connection.getresponse()
                        data = response.read()
                        try:
                            data = json.loads(data)
                        except ValueError:
                            pass
                        return response.status, data
                    finally:
                        connection.close()

                began = time.monotonic()
                serve = subprocess.Popen([sys.executable, '-m', 'nabedra.cli', 'database', 'serve', '--config',
                                          str(root / 'config'), '--local-workers', '1', '--threads-per-worker', '2'],
                                         stdout=subprocess.PIPE, stderr=diagnostics, env=env)
                announcement(serve)
                while True:
                    try:
                        if call('GET', '/health/ready')[0] == 200:
                            break
                    except OSError:
                        pass
                    assert time.monotonic() - began < 60, 'never ready'
                    time.sleep(0.01)
                ready = time.monotonic() - began
                payload = ({'name': 'items', 'columns': [['id', 'int']], 'key': 'id', 'format': 'parquet'}
                           if operation == 'table.create' else {})
                status, body = call('POST', '/v1/operations',
                                    {'request_id': str(uuid.uuid4()), 'operation': operation, 'payload': payload})
                return ready, status, body
            finally:
                if serve is not None and serve.poll() is None:
                    serve.send_signal(signal.SIGTERM)
                    try:
                        serve.wait(60)
                    except subprocess.TimeoutExpired:
                        serve.kill()
                        serve.wait()
                store.terminate()
                store.wait(10)


def run(binary, rounds):
    failures = []
    for index in range(rounds):
        operation = 'table.create' if index % 2 else 'table.list'
        ready, status, body = one_round(binary, operation)
        print(json.dumps({'round': index, 'operation': operation, 'ready_seconds': round(ready, 2),
                          'status': status}), file=sys.stderr, flush=True)
        if status != 200:
            failures.append((index, operation, status, body.get('error') if isinstance(body, dict) else body))
    assert not failures, failures
    print(json.dumps({'passed': f'first request after readiness succeeded in {rounds} of {rounds} fresh starts',
                      'provider_evidence': False}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--rounds', type=int, default=50)
    arguments = parser.parse_args()
    run(arguments.binary.resolve(), arguments.rounds)
