"""DR-11/DR-13: the fixed shortcut never creates a database and restarts safely.

The fixture binary models the server: `doctor` reports only the control object,
like `nabedra-db doctor`, so a native prefix that holds just a catalog looks
absent. `api` writes its identity on first launch and refuses any other
identity with `incompatible_cluster`.
"""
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
assert sys.argv[1:3] in (['api', '--config'], ['doctor', '--config'])
config = json.loads(Path(sys.argv[3]).read_text())
auth = json.loads(Path(config['auth_file']).read_text())
store = Path(os.environ['FIXTURE_STORE'])
root = store / 'control.json'
if sys.argv[1] == 'doctor':
    with (store / 'doctor.jsonl').open('a') as log:
        log.write('{}\\n')
    if os.environ.get('FIXTURE_DOCTOR') == 'fail':
        sys.exit(1)
    read = 'verified' if root.exists() else 'object_absent'
    print(json.dumps(dict(ok=True, storage_read=read, storage_write='unverified')))
    sys.exit(0)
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
identity = json.dumps(dict(cluster_id=config['cluster_id'], name=init['name'], auth=auth,
                           storage=config['storage'], worker=config['worker']), sort_keys=True)
with (store / 'launches.jsonl').open('a') as log:
    log.write(json.dumps(dict(cold_start='--cold-start' in sys.argv)) + '\\n')
if not root.exists() and (store / 'catalog.json').exists():
    # Like the server with #198: no control state over an existing catalog.
    explain('the storage prefix holds a standalone catalog; reopen it with nabedra-db serve')
    send(dict(version=1, type='fatal', code='incompatible_cluster'))
    receive()
    sys.exit(1)
if not root.exists():
    root.write_text(identity)
elif root.read_text() != identity:
    explain('the storage prefix holds a different cluster, or the same cluster with other credentials')
    send(dict(version=1, type='fatal', code=os.environ.get('FIXTURE_REFUSAL', 'incompatible_cluster')))
    receive()
    sys.exit(1)
r = dict(version=1, type='prepared', cluster_id=config['cluster_id'],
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
        if args[0] == 'serve':
            command += ['--local-workers', '0']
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

    def shortcut(self, *extra):
        return ('serve', '--mode', 'fixed', '--storage', STORAGE, '--region', 'eu-west-1', *extra)

    def test_fresh_directory_never_creates_a_database(self):
        # Native prefix: a catalog without a control object, which doctor cannot see.
        (self.store / 'catalog.json').write_text('{"native": true}')
        for prefix in ('native', 'managed'):
            if prefix == 'managed':
                (self.store / 'control.json').write_text('{"managed": true}')
            before = self.snapshot()
            for extra in ((), ('--cold-start',), ('--cluster-name', 'Retained')):
                with self.subTest(prefix=prefix, extra=extra):
                    app = self.directory('fresh')
                    status, out, err = self.finished(app, *self.shortcut(*extra))
                    self.assertEqual(status, 2, err)
                    self.assertIn('There is no nabedra-database.json in ' + str(app), err)
                    self.assertIn('nabedra database init --mode fixed --storage ' + STORAGE
                                  + ' --region eu-west-1 --non-interactive', err)
                    self.assertIn(' and then: nabedra database serve --config nabedra-database.json', err)
                    if extra[:1] == ('--cluster-name',):
                        self.assertIn('--cluster-name Retained', err)
                    self.assertEqual(list(app.iterdir()), [])
            self.assertEqual(self.snapshot(), before)
        self.assertEqual((self.count(), self.count('doctor')), (0, 0))

    def test_restart_after_shutdown_needs_explicit_cold_start(self):
        app = self.directory()
        files = self.init(app)
        config_bytes = Path(files['config']).read_bytes()
        auth_bytes = Path(files['auth_file']).read_bytes()
        start = 'nabedra database serve --config ' + str(app / 'nabedra-database.json')
        # Never run: --cold-start does not apply; a plain first start works.
        status, out, err = self.finished(app, *self.shortcut('--cold-start'))
        self.assertEqual(status, 2, err)
        self.assertIn('has not run yet, so --cold-start does not apply. Start it with: ' + start, err)
        self.assertEqual(self.count(), 0)
        self.launched(app, *self.shortcut()[1:])
        # The unchanged second run stops at once with the exact command.
        status, out, err = self.finished(app, *self.shortcut())
        self.assertEqual(status, 2, err)
        self.assertIn('A restart needs --cold-start, which fences any server still using this storage. '
                      'Once its previous server has stopped, start it with: ' + start + ' --cold-start', err)
        self.assertEqual(self.count(), 1)
        self.launched(app, *self.shortcut('--cold-start')[1:])
        self.launched(app, '--config', 'nabedra-database.json', '--cold-start')
        self.assertEqual(self.count(), 3)
        self.assertEqual((Path(files['config']).read_bytes(), Path(files['auth_file']).read_bytes()),
                         (config_bytes, auth_bytes))

    def test_init_only_setup_over_a_native_prefix_is_refused(self):
        app = self.directory()
        self.init(app)
        (self.store / 'catalog.json').write_text('{"native": true}')
        before = self.snapshot()
        status, out, err = self.finished(app, *self.shortcut())
        self.assertEqual(status, 2, err)
        self.assertIn(STORAGE + ' already holds data that this new setup cannot open, for example a '
                      'database served by nabedra-db serve. The server refused it.', err)
        self.assertEqual((self.snapshot(), self.count()), (before, 1))
        self.assertTrue((app / 'nabedra-database.json').exists())
        status, out, err = self.finished(app, 'serve', '--config', 'nabedra-database.json')
        self.assertEqual(status, 2, err)
        self.assertIn('A prefix served by nabedra-db serve opens only with nabedra-db serve', err)
        self.assertEqual(self.snapshot(), before)
        self.assertIn('nabedra-db: the storage prefix holds a standalone catalog; reopen it with nabedra-db serve\n', err)

    def test_wrong_directory_recovery_command_runs_from_the_original_directory(self):
        import re
        import shlex
        app = self.directory()
        self.init(app)
        self.launched(app, *self.shortcut('--cluster-name', 'Retained')[1:])
        status, out, err = self.finished(self.directory('elsewhere'), *self.shortcut('--cluster-name', 'Retained'))
        self.assertEqual(status, 2, err)
        command = re.search(r'its nabedra-database\.json and run: (.*?) \(only once', err).group(1)
        self.assertEqual(command, 'nabedra database serve --config nabedra-database.json '
                                  '--cluster-name Retained --cold-start')
        self.launched(app, *shlex.split(command)[3:])
        self.assertEqual(self.count(), 2)

    def test_restart_command_keeps_the_cluster_name(self):
        app = self.directory()
        self.init(app)
        self.launched(app, *self.shortcut('--cluster-name', 'Retained')[1:])
        status, out, err = self.finished(app, *self.shortcut('--cluster-name', 'Retained'))
        self.assertEqual(status, 2, err)
        self.assertIn(str(app / 'nabedra-database.json') + ' --cluster-name Retained --cold-start', err)
        self.launched(app, *self.shortcut('--cluster-name', 'Retained', '--cold-start')[1:])

    def test_reuse_refuses_mismatched_settings_and_unreadable_storage(self):
        app = self.directory()
        self.init(app)
        cases = (
            (('serve', '--mode', 'fixed', '--storage', 's3://test-bucket/other/', '--region', 'eu-west-1'),
             {}, 2, 'belongs to a different database'),
            (self.shortcut(), dict(NABEDRA_TOKEN='E' * 43), 2, 'NABEDRA_TOKEN does not match the data token'),
            (self.shortcut('--threads-per-worker', '8'), {}, 2, 'was created with --threads-per-worker 4'),
            (self.shortcut(), dict(FIXTURE_DOCTOR='fail'), 1, 'Cannot read ' + STORAGE + ' to check the database'),
        )
        for args, env, code, message in cases:
            with self.subTest(message=message):
                status, out, err = self.finished(app, *args, env=dict(self.env, **env))
                self.assertEqual(status, code, err)
                self.assertIn(message, err)
        self.assertEqual(self.count(), 0)

    def test_serve_config_reports_refusals(self):
        self.launched(self.directory(), '--config', self.init(self.directory())['config'])
        other = self.directory('other')
        self.init(other)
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
        status, out, err = self.finished(app, *self.shortcut())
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
