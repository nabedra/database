"""Focused CLI01/CLI02 checks; runtime acceptance is separate."""
import contextlib
import copy
import uuid
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from nabedra import cli
from nabedra._binary import CLI_VERSION, compatible_version, resolve_server_binary
from nabedra._cli_config import ConfigError, load, protected_write, validate


class ManagementTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = self.root / 'nabedra-database.json'

    def run_cli(self, *args):
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
            status = cli.main(['database', *args])
        return status, out.getvalue(), err.getvalue()

    def init(self):
        return self.run_cli('init', '--mode', 'serverless', '--control-storage', 's3://test-bucket/prod/', '--region', 'eu-west-1', '--output', str(self.config), '--non-interactive')

    def test_init_secrets_and_overwrite(self):
        status, out, err = self.init()
        self.assertEqual((status, err), (0, ''))
        config = load(self.config)
        # The 0.3.0 server defaults, which fit a 4 GiB host and a 64 MiB table.
        self.assertEqual(config['worker']['resources'], dict(
            max_threads=4, memory_limit_bytes=3 << 30, task_memory_limit_bytes=1 << 30,
            control_memory_reserve_bytes=256 << 20))
        self.assertEqual(config['worker']['partition_slots'], 4)
        self.assertEqual((config['version'], config['mode']), (2, 'serverless'))
        auth = Path(config['auth_file'])
        self.assertEqual(auth.stat().st_mode & 0o777, 0o600)
        tokens = json.loads(auth.read_text())
        self.assertEqual(len(set(tokens.values())), 3)
        for token in tokens.values():
            self.assertNotIn(token, out)
        before = auth.read_bytes(), self.config.read_bytes()
        self.assertEqual(self.init()[0], 2)
        self.assertEqual(before, (auth.read_bytes(), self.config.read_bytes()))

    def test_missing_and_conflicting_settings(self):
        for args in (('init', '--non-interactive'), ('init', '--mode', 'fixed', '--control-storage', 's3://test-bucket/db/', '--region', 'eu-west-1')):
            self.assertEqual(self.run_cli(*args)[0], 2)
        self.assertFalse(self.config.exists())

    def test_strict_config_tls_and_v1(self):
        self.init()
        original = load(self.config)
        for mutate in (lambda c: c.update(extra=1), lambda c: c.update(mode='bad'), lambda c: c.update(bind='0.0.0.0:8000'), lambda c: c['worker'].update(extra=1)):
            config = copy.deepcopy(original)
            mutate(config)
            with self.assertRaises(ValueError):
                validate(config)
        self.config.write_text('{"version":2,"version":2}')
        with self.assertRaises(ConfigError):
            load(self.config)
        original['version'] = 1
        del original['mode']
        validate(original)

    def test_local_oltp_config_and_public_cli_composition(self):
        auth = self.root / 'auth.json'
        protected_write(auth, dict(admin_token='A' * 43, data_token='B' * 43,
                                  enrollment_token='C' * 43))
        config = dict(version=1, engine='oltp', bind='127.0.0.1:0', database='application',
                      auth_file='auth.json', topology=dict(mode='local', data_dir='volume'))
        protected_write(self.config, config)
        validate(config)
        with patch('nabedra.cli.resolve_server_binary', return_value='/binary'), \
             patch('nabedra._cli_supervise.supervise', return_value=0) as supervise:
            self.assertEqual(self.run_cli('serve', '--config', str(self.config),
                                         '--threads-per-worker', '8')[0], 0)
            actual = supervise.call_args.args[1]
            self.assertEqual(actual['topology']['data_dir'], str(self.root / 'volume'))
            self.assertEqual(actual['auth_file'], str(auth))
            # Without a resources block, a thread override keeps the server's own memory defaults.
            self.assertEqual(actual['worker']['resources'], dict(
                max_threads=8, memory_limit_bytes=8 << 30, task_memory_limit_bytes=512 << 20,
                control_memory_reserve_bytes=256 << 20))
            self.assertEqual(actual['worker']['resources']['max_threads'], 8)
            self.assertNotIn('partition_slots', actual['worker'])
            self.assertNotIn('storage', actual)
        for mutate in (lambda c: c['topology'].update(mode='remote'),
                       lambda c: c.update(bind='0.0.0.0:8000'),
                       lambda c: c.update(storage={}),
                       lambda c: c.update(worker={'resources': dict(max_threads=0,
                           memory_limit_bytes=8 << 30, task_memory_limit_bytes=512 << 20,
                           control_memory_reserve_bytes=256 << 20)})):
            invalid = copy.deepcopy(config)
            mutate(invalid)
            with self.assertRaises(ValueError):
                validate(invalid)

    def test_serve_resource_overrides_always_give_a_valid_config(self):
        auth = self.root / 'auth.json'
        protected_write(auth, dict(admin_token='A' * 43, data_token='B' * 43, enrollment_token='C' * 43))
        from nabedra._cli_config import example, s3_storage
        base = example('fixed', s3_storage('s3://test-bucket/db/', 'eu-west-1'), auth)
        # A valid config with a 2 GiB queue and no resources block (PR #203 review).
        del base['worker']['resources']
        base['worker']['execution'] = dict(
            max_workers_per_request=4, max_pending_requests=64, max_queue_bytes_per_replica=2 << 30,
            max_retained_result_bytes_per_worker=64 << 20, result_retention_ms=60000,
            queue_replication='all_ready_workers', queue_lifetime='live_cluster', partition_size='64 MiB')
        memory = dict(max_threads=2, memory_limit_bytes=4 << 30, task_memory_limit_bytes=1 << 30,
                      control_memory_reserve_bytes=256 << 20)
        fallback = dict(memory_limit_bytes=8 << 30, task_memory_limit_bytes=512 << 20,
                        control_memory_reserve_bytes=256 << 20)
        cases = (('neither', None, (), None),
                 ('threads only', None, ('--threads-per-worker', '3'), dict(max_threads=3, **fallback)),
                 ('memory only', memory, (), memory),
                 ('both', memory, ('--threads-per-worker', '6'), dict(memory, max_threads=6)))
        for name, resources, flags, expected in cases:
            with self.subTest(name=name):
                config = copy.deepcopy(base)
                if resources is not None:
                    config['worker']['resources'] = dict(resources)
                path = self.root / (name.replace(' ', '-') + '.json')
                protected_write(path, config)
                validate(config)
                with patch('nabedra.cli.resolve_server_binary', return_value='/binary'), \
                     patch('nabedra._cli_supervise.supervise', return_value=0) as supervise:
                    status, out, err = self.run_cli('serve', '--config', str(path), *flags)
                    self.assertEqual((status, err), (0, ''))
                    actual = supervise.call_args.args[1]
                validate(actual)
                self.assertEqual(actual['worker'].get('resources'), expected)
                if flags:
                    self.assertEqual(actual['worker']['partition_slots'], int(flags[1]))
        # The CLI applies the server's memory rule and says what to change.
        config = copy.deepcopy(base)
        config['worker']['resources'] = dict(memory, memory_limit_bytes=3 << 30)
        with self.assertRaisesRegex(ValueError, 'queue, retained results, control reserve and one task need'):
            validate(config)
        protected_write(self.root / 'small.json', config)
        with patch('nabedra.cli.resolve_server_binary', return_value='/binary'), \
             patch('nabedra._cli_supervise.supervise', return_value=0) as supervise:
            status, out, err = self.run_cli('serve', '--config', str(self.root / 'small.json'))
        self.assertEqual(status, 2)
        self.assertIn('nabedra: worker.resources.memory_limit_bytes is 3221225472', err)
        supervise.assert_not_called()

    def test_memory_check_uses_the_server_execution_defaults(self):
        from nabedra._cli_config import example, s3_storage
        config = example('fixed', s3_storage('s3://test-bucket/db/', 'eu-west-1'), self.root / 'auth.json')
        self.assertNotIn('execution', config['worker'])
        validate(config)  # init's 3 GiB worker: 256 MiB queue + 512 MiB receipts + 256 MiB reserve + 1 GiB task
        # Omitted execution means a 256 MiB queue and 512 MiB of retained receipts on the server.
        config['worker']['resources'] = dict(max_threads=4, memory_limit_bytes=2 << 30,
                                             task_memory_limit_bytes=1 << 30, control_memory_reserve_bytes=256 << 20)
        validate(config)
        config['worker']['resources']['memory_limit_bytes'] = (2 << 30) - 1
        with self.assertRaisesRegex(ValueError, 'one task need 2147483648'):
            validate(config)

    def test_d01_t9_oltp_config_accepts_the_direct_oltp_switch(self):
        """T9 finding: `direct_oltp` (plan "Rollout") must reach the server through the CLI."""
        execution = dict(max_workers_per_request=1, max_pending_requests=8, max_queue_bytes_per_replica=1 << 20,
                         max_retained_result_bytes_per_worker=1 << 20, result_retention_ms=1000,
                         queue_replication='all_ready_workers', queue_lifetime='live_cluster',
                         partition_size='64 MiB')
        local = dict(version=1, engine='oltp', bind='127.0.0.1:0', database='application', auth_file='auth.json',
                     topology=dict(mode='local', data_dir='volume'),
                     worker=dict(execution=dict(execution, direct_oltp=False)))
        validate(local)
        peer = dict(worker_id=str(uuid.uuid4()), incarnation=str(uuid.uuid4()), certificate_sha256='a' * 64,
                    endpoint='127.0.0.1:9000', server_name='localhost', enrollment_revision=1)
        remote = dict(version=1, engine='oltp', bind='127.0.0.1:0', database='application', auth_file='auth.json',
                      topology=dict(mode='remote', cluster_id=str(uuid.uuid4()), control_group_id=str(uuid.uuid4()),
                                    enrollment=dict(database='application', enrollment=peer),
                                    worker_tls=dict(cert_file='c.pem', key_file='k.pem', ca_file='ca.pem'),
                                    control_peers=[peer], direct_oltp=False))
        validate(remote)
        for mutate in (lambda c: c['topology'].update(direct_oltp='false'),
                       lambda c: c.update(worker=dict(execution=dict(execution, direct_oltp=0)))):
            invalid = copy.deepcopy(remote)
            mutate(invalid)
            with self.assertRaises(ValueError):
                validate(invalid)
        local['topology']['direct_oltp'] = False
        with self.assertRaises(ValueError):
            validate(local)

    def test_doctor_read_only_and_secret_permissions(self):
        self.init()
        before = self.config.read_bytes()
        with patch('nabedra.cli.resolve_server_binary', return_value='/binary'), patch('os.execv') as execute:
            self.run_cli('doctor', '--config', str(self.config), '--json')
            self.assertEqual(execute.call_args.args[1], ['/binary', 'doctor', '--config', str(self.config), '--json'])
        self.assertEqual(self.config.read_bytes(), before)
        Path(load(self.config)['auth_file']).chmod(0o644)
        with patch('os.execv') as execute:
            self.assertEqual(self.run_cli('doctor', '--config', str(self.config))[0], 2)
            execute.assert_not_called()

    def test_admin_uses_single_attempt_transport_and_tls(self):
        token = self.root / 'admin'
        protected_write(token, b'A' * 43)
        with patch('nabedra._control_transport._ControlTransport') as transport:
            transport.return_value.request.return_value = ('id', {'desired': 2})
            self.assertEqual(self.run_cli('cluster', 'scale', '2', '--url', 'https://compute.example', '--admin-token-file', str(token), '--json')[0], 0)
            self.assertEqual(transport.return_value.request.call_args.args, ('cluster.scale', {'nodes': 2}))
        self.assertEqual(self.run_cli('cluster', 'status', '--url', 'http://compute.example', '--admin-token-file', str(token))[0], 2)

    def test_generated_auth_file_can_administer_cluster(self):
        self.init()
        config = load(self.config)
        with patch('nabedra._control_transport._ControlTransport') as transport:
            transport.return_value.request.return_value = ('id', {})
            self.assertEqual(self.run_cli('cluster', 'status', '--url', 'https://compute.example', '--admin-token-file', config['auth_file'], '--json')[0], 0)
            expected = json.loads(Path(config['auth_file']).read_text())['admin_token']
            self.assertEqual(transport.call_args.args[1], expected)

    def test_migrate_is_not_a_command(self):
        # Catalog format 6 is the only format; there is nothing to migrate.
        with self.assertRaises(SystemExit) as error:
            self.run_cli('migrate', '--storage', 's3://test-bucket/db/', '--region', 'eu-west-1')
        self.assertEqual(error.exception.code, 2)

    def test_environment_binary_precedes_path_and_override_is_final(self):
        import sys
        envbin = self.root / 'bin'
        envbin.mkdir()
        binary = envbin / 'nabedra-db'
        major, minor = map(int, CLI_VERSION.split('.')[:2])
        server = f'{major}.{minor}.17'
        binary.write_text('#!' + sys.executable + '\nprint("nabedra-db ' + server + '")\n')
        binary.chmod(0o700)
        with patch('nabedra._binary.sys.prefix', str(self.root)), patch.dict(os.environ, {}, clear=True):
            for suffix in ('', ' olap', ' oltp'):
                with self.subTest(engine=suffix):
                    binary.write_text('#!' + sys.executable + '\nprint("nabedra-db ' + server + suffix + '")\n')
                    self.assertEqual(resolve_server_binary(check=True), str(binary))
                    with contextlib.redirect_stdout(io.StringIO()) as output:
                        self.assertEqual(cli.main(['--version', '--json']), 0)
                    versions = json.loads(output.getvalue())
                    self.assertEqual(versions['cli'], CLI_VERSION)
                    self.assertEqual(versions['binary'], server)
            with patch.dict(os.environ, {'NABEDRA_SERVER_BINARY': 'absent'}):
                with self.assertRaises(RuntimeError):
                    resolve_server_binary(check=True)
            # REL2 through the public CLI: the same major.minor with any patch or -rc.N.
            for banner, accepted in ((f'{major}.{minor}.0', f'{major}.{minor}.0'),
                                     (f'{major}.{minor}.9 olap', f'{major}.{minor}.9'),
                                     (f'{major}.{minor}.0-rc.1 oltp', f'{major}.{minor}.0-rc.1')):
                binary.write_text('#!' + sys.executable + '\nprint("nabedra-db ' + banner + '")\n')
                with self.subTest(banner=banner), contextlib.redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(cli.main(['--version', '--json']), 0)
                    self.assertEqual(json.loads(output.getvalue())['binary'], accepted)
            previous = f'{major}.{minor - 1}.9' if minor else f'{major - 1}.9.9'
            for invalid in (f'nabedra-db {previous}', f'nabedra-db {major}.{minor + 1}.0',
                            f'nabedra-db {major + 1}.{minor}.0', f'nabedra-db {server} hybrid',
                            f'nabedra-db {major}.{minor}', f'nabedra-db {major}.{minor}.0-beta.1', 'nabedra-db 9.0.0'):
                binary.write_text('#!' + sys.executable + '\nprint("' + invalid + '")\n')
                with self.subTest(banner=invalid):
                    with self.assertRaises(RuntimeError):
                        resolve_server_binary(check=True)
                    with contextlib.redirect_stdout(io.StringIO()) as output, \
                            contextlib.redirect_stderr(io.StringIO()) as error:
                        self.assertEqual(cli.main(['--version', '--json']), 1)
                    self.assertEqual(output.getvalue(), '')
                    self.assertIn('Cannot launch compatible nabedra-db', error.getvalue())

    def test_server_banner_needs_the_client_major_minor(self):
        self.assertEqual(compatible_version(f'nabedra-db {CLI_VERSION}\n'.encode()), CLI_VERSION)
        for client in ('0.3.0', '0.3.4', '0.3.0-rc.2'):
            for banner, version in [(b'nabedra-db 0.3.0', '0.3.0'), (b'nabedra-db 0.3.0-rc.1', '0.3.0-rc.1'),
                                    (b'nabedra-db 0.3.12 olap\n', '0.3.12'), (b'nabedra-db 0.3.1-rc.10 oltp', '0.3.1-rc.10')]:
                with self.subTest(client=client, banner=banner):
                    self.assertEqual(compatible_version(banner, client), version)
            for banner in (b'nabedra-db 0.2.9', b'nabedra-db 0.4.0', b'nabedra-db 1.3.0', b'nabedra-db 0.30.0',
                           b'nabedra-db 0.3', b'nabedra-db 0.3.01', b'nabedra-db 0.3.0-beta.1', b'nabedra-db 0.3.0-rc.',
                           b'nabedra-db 0.3.0-rc.01', b'nabedra-db 0.3.0-rc.1-rc.2', b'nabedra-db 0.3.0 hybrid',
                           b'nabedra-db  0.3.0', b'nabedra-db 0.3.0olap', b'xnabedra-db 0.3.0', b'nabedra 0.3.0',
                           b'nabedra-db 0.3.0\nnabedra-db 0.3.0', b'', b'\xff'):
                with self.subTest(client=client, banner=banner):
                    self.assertIsNone(compatible_version(banner, client))
        with self.assertRaises(ValueError):
            compatible_version(b'nabedra-db 0.3.0', '0.3')


if __name__ == '__main__':
    unittest.main()
