"""DR-11/DR-13: the fixed launcher keeps its identity and uses the client's token rule.

The fixture binary models the server's attachment rule: the first launch on a
store writes its identity, and a later launch with any other cluster ID, name or
token is refused with the `incompatible_cluster` startup code.
"""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest

STORAGE = 's3://test-bucket/fixed/'
TOKEN = 'D' * 43
FIXTURE = '''import json, os, signal, socket, struct, sys
from pathlib import Path
if sys.argv[1:] == ['--version']:
    print('nabedra-db 0.1.1 olap')
    sys.exit(0)
assert sys.argv[1:3] in (['api', '--config'], ['doctor', '--config'])
config = json.loads(Path(sys.argv[3]).read_text())
auth = json.loads(Path(config['auth_file']).read_text())
store = Path(os.environ['FIXTURE_STORE'])
root = store / 'control.json'
if sys.argv[1] == 'doctor':
    # Like nabedra-db doctor: a read-only probe of the control object.
    mode = os.environ.get('FIXTURE_DOCTOR')
    if mode == 'fail':
        sys.exit(1)
    read = 'object_absent' if mode == 'absent' or not root.exists() else 'verified'
    print(json.dumps(dict(ok=True, storage_read=read, storage_write='unverified')))
    sys.exit(0)
s = socket.socket(fileno=int(os.environ['NABEDRA_SUPERVISOR_FD']))
def receive():
    h = s.recv(4)
    if len(h) != 4: sys.exit(1)
    n = struct.unpack('!I', h)[0]; d = b''
    while len(d) < n: d += s.recv(n - len(d))
    return json.loads(d)
def send(value):
    d = json.dumps(value).encode(); s.sendall(struct.pack('!I', len(d)) + d)
init = receive()
identity = json.dumps(dict(cluster_id=config['cluster_id'], name=init['name'], auth=auth,
                           storage=config['storage'], worker=config['worker']), sort_keys=True)
with (store / 'launches.jsonl').open('a') as log:
    log.write(json.dumps(dict(cold_start='--cold-start' in sys.argv)) + '\\n')
if not root.exists():
    root.write_text(identity)
elif root.read_text() != identity:
    # Today's server reports startup_failed here; incompatible_cluster is the intended code.
    send(dict(version=1, type='fatal', code=os.environ.get('FIXTURE_REFUSAL', 'incompatible_cluster')))
    receive()
    sys.exit(1)
r = dict(version=1, type='prepared', cluster_id=config['cluster_id'],
         bound_url='http://127.0.0.1:8000', authorize_url=None)
send(r); receive(); del r['authorize_url']; r['type'] = 'ready'; send(r)
receive()
'''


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
                        NABEDRA_TOKEN=TOKEN, PYTHONPATH=str(Path(__file__).resolve().parents[1] / 'src'))

    def directory(self, name='app'):
        path = self.root / name
        path.mkdir(exist_ok=True)
        return path

    def launches(self):
        path = self.store / 'launches.jsonl'
        return path.read_text().splitlines() if path.exists() else []

    def cli(self, cwd, *args, env=None):
        command = [sys.executable, '-m', 'nabedra.cli', 'database', 'serve', *args, '--local-workers', '0']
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

    def serve_until_launched(self, cwd, *args, env=None):
        child = self.cli(cwd, *args, env=env)
        self.addCleanup(lambda: child.poll() is None and child.kill())
        line = child.stdout.readline()
        self.assertIn(b'nabedra.serve.launched', line, child.stderr.read1() if child.poll() is not None else b'')
        child.send_signal(signal.SIGTERM)
        out, err = child.communicate(timeout=15)
        self.assertEqual(child.returncode, -signal.SIGTERM, err)
        return err.decode()

    def shortcut(self, *extra):
        return ('--mode', 'fixed', '--storage', STORAGE, '--region', 'eu-west-1', *extra)

    def test_shortcut_restart_reuses_its_identity(self):
        app = self.directory()
        err = self.serve_until_launched(app, *self.shortcut())
        config_path, auth_path = app / 'nabedra-database.json', app / 'nabedra-database.auth.json'
        self.assertIn('saved the database setup in ' + str(config_path), err)
        self.assertIn('nabedra database serve --config ' + str(config_path) + ' --cold-start', err)
        self.assertNotIn(TOKEN, err)
        for path in (config_path, auth_path):
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        config = json.loads(config_path.read_text())
        auth = json.loads(auth_path.read_text())
        self.assertEqual((config['mode'], config['auth_file']), ('fixed', str(auth_path)))
        self.assertEqual(auth['data_token'], TOKEN)
        # A normal restart, a cold start after it, and the recommended --config form all attach.
        self.assertNotIn('saved', self.serve_until_launched(app, *self.shortcut()))
        self.serve_until_launched(app, *self.shortcut('--cold-start'))
        env = dict(self.env)
        del env['NABEDRA_TOKEN']
        self.serve_until_launched(app, '--config', 'nabedra-database.json', env=env)
        self.serve_until_launched(app, *self.shortcut(), env=env)
        self.assertEqual(json.loads(config_path.read_text()), config)
        self.assertEqual(json.loads(auth_path.read_text()), auth)
        self.assertEqual(len(self.launches()), 5)

    def test_new_setup_over_existing_storage_fails_with_commands(self):
        self.serve_until_launched(self.directory(), *self.shortcut())
        control = (self.store / 'control.json').read_bytes()
        other = self.directory('other')
        launches = len(self.launches())
        # The read-only doctor probe finds the control object before anything is written or launched.
        status, out, err = self.finished(other, *self.shortcut())
        self.assertEqual(status, 2, err)
        self.assertIn(STORAGE + ' already holds a database. Nothing was saved.', err)
        self.assertIn('nabedra database serve --config /path/to/nabedra-database.json', err)
        self.assertEqual((list(other.iterdir()), len(self.launches())), ([], launches))
        # If storage is created between the probe and the launch, the refused setup is removed.
        status, out, err = self.finished(other, *self.shortcut(), env=dict(self.env, FIXTURE_DOCTOR='absent'))
        self.assertEqual(status, 2, err)
        self.assertIn(STORAGE + ' already holds a database that a new setup cannot open', err)
        self.assertEqual(list(other.iterdir()), [])
        self.assertEqual((self.store / 'control.json').read_bytes(), control)
        # An unreadable store saves nothing and is a runtime failure.
        status, out, err = self.finished(other, *self.shortcut(), env=dict(self.env, FIXTURE_DOCTOR='fail'))
        self.assertEqual(status, 1, err)
        self.assertIn('Cannot read ' + STORAGE + ' to check for an existing database', err)
        self.assertEqual((list(other.iterdir()), len(self.launches())), ([], launches + 1))
        # Cold start never runs with a fresh identity.
        status, out, err = self.finished(other, *self.shortcut('--cold-start'))
        self.assertEqual(status, 2, err)
        self.assertIn('--cold-start reopens an existing database', err)
        self.assertEqual((list(other.iterdir()), len(self.launches())), ([], launches + 1))

    def test_reuse_refuses_mismatched_settings(self):
        app = self.directory()
        self.serve_until_launched(app, *self.shortcut())
        launches = len(self.launches())
        cases = (
            (self.shortcut()[:3] + ('s3://test-bucket/other/', '--region', 'eu-west-1'), {},
             'belongs to a different database'),
            (self.shortcut(), dict(NABEDRA_TOKEN='E' * 43), 'NABEDRA_TOKEN does not match the data token'),
            (self.shortcut('--threads-per-worker', '8'), {}, 'was created with --threads-per-worker 4'),
        )
        for args, env, message in cases:
            with self.subTest(message=message):
                status, out, err = self.finished(app, *args, env=dict(self.env, **env))
                self.assertEqual(status, 2, err)
                self.assertIn(message, err)
        self.assertEqual(len(self.launches()), launches)

    def test_serve_config_reports_incompatible_storage(self):
        self.serve_until_launched(self.directory(), *self.shortcut())
        other = self.directory('other')
        from nabedra import cli
        cwd = os.getcwd()
        try:
            os.chdir(other)
            self.assertEqual(cli.main(['database', 'init', '--mode', 'fixed', '--storage', STORAGE,
                                       '--region', 'eu-west-1', '--non-interactive']), 0)
        finally:
            os.chdir(cwd)
        status, out, err = self.finished(other, '--config', 'nabedra-database.json')
        self.assertEqual(status, 2, err)
        self.assertIn('The storage holds a database this setup cannot open', err)
        status, out, err = self.finished(other, '--config', 'nabedra-database.json',
                                         env=dict(self.env, FIXTURE_REFUSAL='startup_failed'))
        self.assertEqual(status, 1, err)
        self.assertIn('server failed to start (startup_failed). If the storage already holds a database', err)

    def test_tokens_follow_the_client_bearer_rule(self):
        punctuated = '!' * 43  # printable, accepted before, rejected by Database(token=...)
        app = self.directory()
        for token in (punctuated, 'D' * 42, 'D' * 40 + ' ab', ''):
            with self.subTest(length=len(token)):
                status, out, err = self.finished(app, *self.shortcut(), env=dict(self.env, NABEDRA_TOKEN=token))
                self.assertEqual(status, 2, err)
                self.assertIn('Set NABEDRA_TOKEN', err)
                self.assertIn('43 to 4096 characters', err)
                self.assertIn('secrets.token_urlsafe(32)', err)
                self.assertEqual(list(app.iterdir()), [])
        from nabedra import cli
        from nabedra._cli_config import protected_write
        token_file = app / 'data-token'
        protected_write(token_file, punctuated.encode())
        status = cli.main(['database', 'init', '--mode', 'fixed', '--storage', STORAGE, '--region',
                           'eu-west-1', '--data-token-file', str(token_file),
                           '--output', str(app / 'db.json'), '--non-interactive'])
        self.assertEqual(status, 2)
        self.assertFalse((app / 'db.json').exists())
        # A hand-written auth file is checked by serve --config before launch.
        auth = app / 'auth.json'
        protected_write(auth, dict(admin_token='A' * 43, data_token='D' * 42 + ',', enrollment_token='E' * 43))
        from nabedra._cli_config import example, s3_storage
        config = example('fixed', s3_storage(STORAGE, 'eu-west-1'), auth)
        protected_write(app / 'config.json', config)
        status, out, err = self.finished(app, '--config', 'config.json')
        self.assertEqual(status, 2, err)
        self.assertIn('A token in ' + str(auth) + ' is not valid', err)
        self.assertEqual(self.launches(), [])

    def test_valid_token_shapes(self):
        from nabedra._cli_config import valid_token
        from nabedra.client import _Transport
        for token in ('A' * 43, 'a.b_c~d+e/f-' * 4, 'x' * 42 + '==', 'Z' * 4096):
            self.assertTrue(valid_token(token), token[:12])
            _Transport('http://127.0.0.1:8000', token)
        for token in ('A' * 42, 'Z' * 4097, '!' * 43, 'A' * 41 + '=A', 'A' * 43 + ' ', None):
            self.assertFalse(valid_token(token))


if __name__ == '__main__':
    unittest.main()
