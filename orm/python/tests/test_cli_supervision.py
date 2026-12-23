"""Real subprocess ownership checks using the existing API socket protocol.

These exercise what the CLI hands to the server and cleans up, not the server.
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
from nabedra._cli_config import example, protected_write, s3_storage

FIXTURE = '''import json, os, re, socket, struct, sys
from pathlib import Path
if sys.argv[1:] == ['--version']:
    print('nabedra-db @VERSION@')
    sys.exit(0)
state = Path(os.environ['STATE'])
if sys.argv[1] == 'machine':
    state.write_text(json.dumps({'pid': os.getpid(), 'arguments': sys.argv[1:]}))
    sys.exit(23)
s=socket.socket(fileno=int(os.environ['NABEDRA_SUPERVISOR_FD']))
def receive():
    h=s.recv(4)
    if len(h)!=4: sys.exit(1)
    n=struct.unpack('!I',h)[0]; d=b''
    while len(d)<n: d+=s.recv(n-len(d))
    return json.loads(d)
def send(value):
    d=json.dumps(value).encode(); s.sendall(struct.pack('!I',len(d))+d)
init=receive()
if re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,63}', init.get('name', '')) is None:
    sys.exit(24)
state.write_text(json.dumps({'pid': os.getpid(), 'init': init, 'config': json.loads(Path(sys.argv[3]).read_text())}))
r={'version':1,'type':'prepared','cluster_id':'11111111-1111-4111-8111-111111111111','bound_url':'http://127.0.0.1:8000','authorize_url':None}
send(r); receive()
send({'version':1,'type':'recovering','cluster_id':r['cluster_id']})
del r['authorize_url']; r['type']='ready'; send(r)
receive()
'''.replace('@VERSION@', CLI_VERSION)


@unittest.skipUnless(os.name == 'posix', 'POSIX supervisor')
class SupervisionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.binary = self.root / 'nabedra-db'
        self.binary.write_text('#!' + sys.executable + '\n' + FIXTURE)
        self.binary.chmod(0o700)
        auth = self.root / 'auth.json'
        protected_write(auth, dict(admin_token='A'*43, data_token='D'*43, enrollment_token='E'*43))
        self.oltp = self.root / 'oltp.json'
        protected_write(self.oltp, dict(version=1, engine='oltp', bind='127.0.0.1:0', database='app',
                                        auth_file=str(auth), topology=dict(mode='local', data_dir='data')))
        self.olap = self.root / 'olap.json'
        protected_write(self.olap, example('fixed', s3_storage('s3://test-bucket/db/', None), auth))
        self.state = self.root / 'state.json'
        self.env = dict(os.environ, NABEDRA_SERVER_BINARY=str(self.binary), STATE=str(self.state),
                        PYTHONPATH=str(Path(__file__).resolve().parents[1] / 'src'))

    def start(self, *arguments, env=None, command=(sys.executable, '-m', 'nabedra.cli')):
        child = subprocess.Popen([*command, 'database', *arguments], env=env or self.env,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.addCleanup(self.cleanup, child)
        return child

    def cleanup(self, child):
        if child.poll() is None:
            child.kill()
        child.communicate(timeout=5)

    def test_signal_ends_and_reaps_the_oltp_server(self):
        for name in (None, 'MeshDB'):
            with self.subTest(name=name):
                child = self.start('serve', '--config', str(self.oltp), '--threads-per-worker', '2',
                                   *(['--cluster-name', name] if name else []))
                self.assertIn(b'nabedra.serve.launched', child.stdout.readline())
                record = json.loads(self.state.read_text())
                self.assertEqual(record['init']['name'], name or 'Nabedra')
                self.assertEqual(record['config']['worker']['resources']['max_threads'], 2)
                child.terminate()
                out, err = child.communicate(timeout=8)
                self.assertEqual(child.returncode, -signal.SIGTERM, (out, err))
                with self.assertRaises(ProcessLookupError):
                    os.kill(record['pid'], 0)

    def test_invalid_cluster_name_is_rejected_before_startup(self):
        for name in ('Nabedra Database', 'bad-name', 'a' * 65):
            with self.subTest(name=name):
                child = self.start('serve', '--config', str(self.olap), '--cluster-name', name)
                out, err = child.communicate(timeout=8)
                self.assertEqual(child.returncode, 2, (out, err))
                self.assertIn(b'usage:', err)
                self.assertFalse(self.state.exists())

    def test_the_server_binary_replaces_the_cli_for_the_commands_of_a_machine(self):
        for given, expected in (
                (('serve', '--config', str(self.olap), '--cold-start', '--cluster-name', 'MeshDB'),
                 ['serve', '--config', str(self.olap), '--cluster-name', 'MeshDB', '--cold-start']),
                (('invite', '--reusable', '--until', '2030-01-31'), None),
                (('join', '10.0.0.1:8000', '--token-stdin'), None), (('machines', '--json'), None),
                (('leave',), None)):
            with self.subTest(command=given[0]):
                child = self.start(*given)
                out, err = child.communicate(timeout=8)
                self.assertEqual(child.returncode, 23, (out, err))
                self.assertEqual(json.loads(self.state.read_text()),
                                 dict(pid=child.pid, arguments=['machine', *(expected or given)]))

    def test_compatible_path_binary_is_used(self):
        prefix = self.root / 'incompatible-env'
        (prefix / 'bin').mkdir(parents=True)
        incompatible = prefix / 'bin' / 'nabedra-db'
        incompatible.write_text('#!' + sys.executable + '\nimport sys\n'
                                'print("nabedra-db 9.0.0")\nsys.exit(42)\n')
        incompatible.chmod(0o700)
        env = dict(self.env, PATH=str(self.root) + os.pathsep + os.environ.get('PATH', ''))
        env.pop('NABEDRA_SERVER_BINARY')
        script = 'import sys; sys.prefix=sys.argv.pop(1); from nabedra.cli import main; raise SystemExit(main())'
        child = self.start('serve', '--config', str(self.olap), env=env,
                           command=(sys.executable, '-c', script, str(prefix)))
        out, err = child.communicate(timeout=8)
        self.assertEqual(child.returncode, 23, (out, err))


if __name__ == '__main__':
    unittest.main()
