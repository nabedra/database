"""What the CLI says when a database, its settings or its auth file are not as they were."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest

from nabedra._binary import CLI_VERSION

STORAGE = 's3://test-bucket/fixed/'
FIXTURE = '''import json, os, signal, socket, struct, sys
from pathlib import Path
if sys.argv[1:] == ['--version']:
    print('nabedra-db @VERSION@ olap')
    sys.exit(0)
assert sys.argv[1:3] == ['api', '--config']
config = json.loads(Path(sys.argv[3]).read_text())
auth = json.loads(Path(config['auth_file']).read_text())
store = Path(os.environ['FIXTURE_STORE'])
root = store / 'control.json'
s = socket.socket(fileno=int(os.environ['NABEDRA_SUPERVISOR_FD']))
def explain(reason):
    # Server-style refusal text, one unrelated line, and a token that must not leak.
    sys.stderr.write('unrelated diagnostic\\nnabedra-db: ' + reason + '\\n'
                     'nabedra-db: token ' + auth['data_token'] + ' was configured\\n')
    sys.stderr.flush()
def receive():
    h = s.recv(4)
    if len(h) != 4: sys.exit(1)
    n = struct.unpack('!I', h)[0]; d = b''
    while len(d) < n: d += s.recv(n - len(d))
    return json.loads(d)
def send(value):
    d = json.dumps(value).encode(); s.sendall(struct.pack('!I', len(d)) + d)
init = receive()
identity = json.dumps(dict(name=init['name'], auth=auth), sort_keys=True)
with (store / 'launches.jsonl').open('a') as log:
    log.write(json.dumps(dict(cold_start='--cold-start' in sys.argv)) + '\\n')
if not root.exists():
    root.write_text(identity)
elif root.read_text() != identity:
    explain('the storage prefix holds a different cluster, or the same cluster with other credentials')
    send(dict(version=1, type='fatal', code=os.environ.get('FIXTURE_REFUSAL', 'incompatible_cluster')))
    receive()
    sys.exit(1)
r = dict(version=1, type='prepared', cluster_id='11111111-1111-4111-8111-111111111111',
         bound_url='http://127.0.0.1:8000', authorize_url=None)
send(r); receive(); del r['authorize_url']; r['type'] = 'ready'; send(r)
receive()
'''.replace('@VERSION@', CLI_VERSION)


@unittest.skipUnless(os.name == 'posix', 'POSIX supervisor')
class FixedRestartTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        binary = self.root / 'nabedra-db'
        binary.write_text('#!' + sys.executable + '\n' + FIXTURE)
        binary.chmod(0o700)
        self.store = self.root / 'store'
        self.store.mkdir()
        self.env = dict(os.environ, NABEDRA_SERVER_BINARY=str(binary), FIXTURE_STORE=str(self.store),
                        PYTHONPATH=str(Path(__file__).resolve().parents[1] / 'src'))
        self.env.pop('NABEDRA_TOKEN', None)

    def directory(self, name='app'):
        path = self.root / name
        path.mkdir(exist_ok=True)
        return path

    def count(self, name='launches'):
        path = self.store / (name + '.jsonl')
        return len(path.read_text().splitlines()) if path.exists() else 0

    def snapshot(self):
        return {path.name: path.read_bytes() for path in self.store.iterdir() if path.suffix != '.jsonl'}

    def cli(self, cwd, *args, env=None):
        command = [sys.executable, '-m', 'nabedra.cli', 'database', *args]
        return subprocess.Popen(command, cwd=cwd, env=env or self.env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def finished(self, cwd, *args, env=None):
        child = self.cli(cwd, *args, env=env)
        try:
            out, err = child.communicate(timeout=15)
        except subprocess.TimeoutExpired:
            child.kill()
            out, err = child.communicate()
        return child.returncode, out.decode(), err.decode()

    def launched(self, cwd, *args, env=None):
        child = self.cli(cwd, 'serve', *args, env=env)
        self.addCleanup(lambda: child.poll() is None and child.kill())
        line = child.stdout.readline()
        if b'nabedra.serve.launched' not in line:
            child.kill()
            self.fail(child.communicate()[1].decode())
        child.send_signal(signal.SIGTERM)
        out, err = child.communicate(timeout=15)
        self.assertEqual(child.returncode, -signal.SIGTERM, err)
        return err.decode()

    def init(self, cwd, *extra):
        status, out, err = self.finished(cwd, 'init', '--mode', 'fixed', '--storage', STORAGE, '--region',
                                         'eu-west-1', '--non-interactive', *extra)
        self.assertEqual(status, 0, err)
        return json.loads(out)

    def test_serve_without_a_database_says_what_to_do(self):
        app = self.directory('fresh')
        for extra in ((), ('--cold-start',), ('--cluster-name', 'Retained')):
            with self.subTest(extra=extra):
                status, out, err = self.finished(app, 'serve', *extra)
                self.assertEqual(status, 2, err)
                self.assertIn('There is no nabedra-database.json here.', err)
                self.assertIn('nabedra database init', err)
                self.assertEqual(list(app.iterdir()), [])
        self.assertEqual(self.count(), 0)

    def oltp(self, cwd):
        """An OLTP database, whose API process the CLI itself looks after."""
        auth = json.loads(Path(self.init(cwd)['auth_file']).read_text())
        config = dict(version=1, engine='oltp', bind='127.0.0.1:0', database='app',
                      auth_file='nabedra-database.auth.json', topology=dict(mode='local', data_dir='data'))
        (cwd / 'nabedra-database.json').write_text(json.dumps(config))
        return auth

    def test_serve_config_reports_refusals(self):
        self.oltp(self.directory())
        self.launched(self.directory())
        other = self.directory('other')
        self.oltp(other)
        status, out, err = self.finished(other, 'serve', '--config', 'nabedra-database.json')
        self.assertEqual(status, 2, err)
        self.assertIn('The storage holds a database this setup cannot open', err)
        status, out, err = self.finished(other, 'serve', '--config', 'nabedra-database.json',
                                         env=dict(self.env, FIXTURE_REFUSAL='startup_failed'))
        self.assertEqual(status, 1, err)
        self.assertIn('server failed to start (startup_failed). If the storage already holds a database', err)
        # The server's own reason comes first, verbatim, without unrelated lines or tokens.
        token = json.loads((other / 'nabedra-database.auth.json').read_text())['data_token']
        self.assertTrue(err.startswith(
            'nabedra-db: the storage prefix holds a different cluster, or the same cluster with other '
            'credentials\nnabedra-db: token <redacted> was configured\nnabedra: the server failed'), err)
        self.assertNotIn(token, err)
        self.assertNotIn('unrelated diagnostic', err)

    def test_auth_file_errors_name_the_file(self):
        app = self.directory()
        files = self.init(app)
        auth = Path(files['auth_file'])
        original = auth.read_bytes()
        restore = "Restore the original auth file from this database's first setup"
        auth.chmod(0o644)
        status, out, err = self.finished(app, 'serve')
        self.assertEqual(status, 2, err)
        self.assertIn('The auth file ' + str(auth) + ' is readable by other users. Run: chmod 600 ' + str(auth), err)
        auth.unlink()
        status, out, err = self.finished(app, 'serve', '--config', 'nabedra-database.json')
        self.assertIn('The auth file ' + str(auth) + ' is missing. ' + restore, err)
        auth.write_bytes(original[:-5])
        auth.chmod(0o600)
        status, out, err = self.finished(app, 'doctor', '--config', 'nabedra-database.json')
        self.assertEqual(status, 2, err)
        self.assertIn('The auth file ' + str(auth) + ' is not a valid auth file. ' + restore, err)
        auth.write_text(json.dumps(dict(json.loads(original), data_token='!' * 43)))
        status, out, err = self.finished(app, 'doctor', '--config', 'nabedra-database.json')
        self.assertEqual(status, 2, err)
        self.assertIn('A token in ' + str(auth) + ' is not valid. A token is 43 to 4096', err)
        self.assertIn(restore, err)
        self.assertEqual(self.count(), 0)

    def test_token_files_follow_the_client_bearer_rule(self):
        from nabedra._cli_config import protected_write
        app = self.directory()
        valid = 'V' * 4096
        for name, data, ok in (('crlf', valid.encode() + b'\r\n', True), ('lf', b'W' * 43 + b'\n', True),
                               ('separator', b'X' * 43 + b'\x1c', False), ('space', b'Y' * 43 + b' \n', False),
                               ('utf8', ('Z' * 42 + 'é').encode(), False),
                               ('long', b'L' * 4097 + b'\n', False), ('punctuation', b'!' * 43, False)):
            with self.subTest(name=name):
                token_file = app / (name + '.token')
                protected_write(token_file, data)
                status, out, err = self.finished(
                    app, 'init', '--mode', 'fixed', '--storage', STORAGE, '--region', 'eu-west-1',
                    '--data-token-file', str(token_file), '--output', str(app / (name + '.json')),
                    '--non-interactive')
                self.assertEqual(status, 0 if ok else 2, err)
                if ok:
                    saved = json.loads((app / (name + '.auth.json')).read_text())['data_token']
                    self.assertEqual(saved, data.decode().rstrip('\r\n'))
                else:
                    self.assertIn('The token in ' + str(token_file) + ' is not valid. A token is 43 to 4096', err)
                    self.assertFalse((app / (name + '.json')).exists())

    def test_valid_token_shapes_match_the_client(self):
        from nabedra._cli_config import valid_token
        from nabedra.client import _Transport
        for token in ('A' * 43, 'a.b_c~d+e/f-' * 4, 'x' * 42 + '==', 'Z' * 4096):
            self.assertTrue(valid_token(token), token[:12])
            _Transport('http://127.0.0.1:8000', token)
        for token in ('A' * 42, 'Z' * 4097, '!' * 43, 'A' * 41 + '=A', 'A' * 43 + ' ', None):
            self.assertFalse(valid_token(token))


if __name__ == '__main__':
    unittest.main()
