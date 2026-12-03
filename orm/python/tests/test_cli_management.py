"""Focused CLI01/CLI02 checks; runtime acceptance is separate."""
import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from nabedra import cli
from nabedra._binary import CLI_VERSION, resolve_server_binary
from nabedra._cli_config import load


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

if __name__ == '__main__':
    unittest.main()
