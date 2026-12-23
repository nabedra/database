"""Local installation, cluster supervision and administration commands."""
from __future__ import annotations

import argparse
import copy
import json
import os
from pathlib import Path
import secrets
import shlex
import signal
import sys

from ._binary import (BINARY_FAILURE, CLI_VERSION, CONFIG_VERSION, PROTOCOL_VERSION,
                      binary_version, resolve_server_binary)
from ._cli_config import (TOKEN_FORMAT, ConfigError, SetupError, example, fallback_resources, fields,
                          load, protected_write, read_file, read_json, s3_storage, url, valid_token,
                          validate)
from .errors import ValidationError
from .validation import validate_identifier


# The server binary has these commands, so they are the same in every language.
_MACHINE = {
    'invite': 'print the two lines that add a new machine',
    'join': 'add this machine to a database',
    'machines': 'show the machines of the database',
    'leave': 'finish the work of this machine and take it out of the database',
}


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        super().error('missing or unsupported command arguments; see --help')


def _count(value):
    try:
        number = int(value)
        if 0 <= number <= 1024:
            return number
    except ValueError:
        pass
    raise argparse.ArgumentTypeError('count must be in 0..1024')


def _threads(value):
    count = _count(value)
    if not 1 <= count <= 256:
        raise argparse.ArgumentTypeError('threads must be in 1..256')
    return count


def _cluster_name(value):
    try:
        return validate_identifier(value)
    except ValidationError as error:
        raise argparse.ArgumentTypeError(str(error)) from None


def _parser():
    parser = _ArgumentParser(prog='nabedra', allow_abbrev=False,
                             description='Manage Nabedra Database with nabedra database <command>.')
    parser.add_argument('--version', action='store_true')
    parser.add_argument('--json', action='store_true')
    groups = parser.add_subparsers(dest='group')
    database = groups.add_parser('database', allow_abbrev=False,
                                 description='Install, launch and administer a database.')
    database.add_argument('--version', action='store_true', default=argparse.SUPPRESS)
    database.add_argument('--json', action='store_true', default=argparse.SUPPRESS)
    commands = database.add_subparsers(dest='command')
    worker = commands.add_parser('worker', allow_abbrev=False)
    worker.add_argument('--bootstrap', required=True)
    init = commands.add_parser('init', allow_abbrev=False)
    init.add_argument('--mode', choices=('fixed', 'serverless'), default='fixed')
    init.add_argument('--storage')
    init.add_argument('--control-storage')
    init.add_argument('--region', help='needed only if the AWS settings of the machines do not have it')
    init.add_argument('--data-token-file')
    init.add_argument('--admin-token-file')
    init.add_argument('--enrollment-token-file')
    init.add_argument('--auth-file', help='existing protected admin/data/enrollment JSON')
    init.add_argument('--output', default='nabedra-database.json')
    init.add_argument('--non-interactive', action='store_true')
    init.add_argument('--threads-per-worker', type=_threads,
                      help='the most threads each machine uses for queries; without it, all it has')
    serve = commands.add_parser('serve', allow_abbrev=False)
    serve.add_argument('--cluster-name', type=_cluster_name,
                       help='persisted cluster identifier; use the existing name when attaching')
    serve.add_argument('--config', default='nabedra-database.json')
    serve.add_argument('--threads-per-worker', type=_threads, help='OLTP only')
    serve.add_argument('--cold-start', action='store_true')
    for name, text in _MACHINE.items():
        commands.add_parser(name, help=text, add_help=False)
    doctor = commands.add_parser('doctor', allow_abbrev=False)
    doctor.add_argument('--config', default='nabedra-database.json')
    doctor.add_argument('--json', action='store_true')
    cluster = commands.add_parser('cluster', allow_abbrev=False)
    actions = cluster.add_subparsers(dest='action', required=True)
    for name in ('status', 'scale'):
        action = actions.add_parser(name, allow_abbrev=False)
        if name == 'scale':
            action.add_argument('nodes', type=_count)
        action.add_argument('--url', required=True)
        action.add_argument('--admin-token-file', required=True)
        action.add_argument('--ca-file')
        action.add_argument('--json', action='store_true')
    return parser


def _token(path, field=None):
    message = 'The token in ' + str(path) + ' is not valid. ' + TOKEN_FORMAT
    data = read_file(path, secret=True, limit=16384)
    if field and data.lstrip().startswith(b'{'):
        record = read_json(path, secret=True)
        fields(record, ('admin_token', 'data_token', 'enrollment_token'))
        token = record[field]
    else:
        # Only a final line ending is removed; other bytes are part of the token.
        data = data[:-2] if data.endswith(b'\r\n') else data[:-1] if data.endswith(b'\n') else data
        if any(byte > 127 for byte in data):
            raise SetupError(message)
        token = data.decode('ascii')
    if not valid_token(token):
        raise SetupError(message)
    return token


def _auth(config):
    path = str(config['auth_file'])
    restore = (' Restore the original auth file from this database\'s first setup. A new file with '
               'new tokens cannot open a database that has already run.')
    try:
        info = os.stat(path)
    except FileNotFoundError:
        raise SetupError('The auth file ' + path + ' is missing.' + restore) from None
    if info.st_mode & 0o077:
        raise SetupError('The auth file ' + path + ' is readable by other users. Run: chmod 600 '
                         + shlex.quote(path))
    try:
        auth = read_json(path, secret=True)
        fields(auth, ('admin_token', 'data_token', 'enrollment_token'))
    except (ConfigError, OSError):
        raise SetupError('The auth file ' + path + ' is not a valid auth file.' + restore) from None
    for token in auth.values():
        if not valid_token(token):
            raise SetupError('A token in ' + path + ' is not valid. ' + TOKEN_FORMAT + '.' + restore)
    if len(set(auth.values())) != 3:
        raise SetupError('The admin, data and enrollment tokens in ' + path + ' must differ.' + restore)
    return auth


def _write_setup(output, auth_path, config, auth):
    """Write new auth material, then the config that names it."""
    if auth is not None:
        protected_write(auth_path, auth)
    try:
        protected_write(output, config)
    except BaseException:
        if auth is not None:
            auth_path.unlink()
        raise


def _init(args):
    def required(value, prompt):
        if value:
            return value
        if args.non_interactive or not sys.stdin.isatty():
            raise SetupError('Say where the database is: ' + ('--storage' if mode == 'fixed' else
                             '--control-storage') + ' s3://bucket/prefix')
        return input(prompt + ': ').strip()
    mode = args.mode
    if (mode == 'fixed' and args.control_storage) or (mode == 'serverless' and args.storage):
        raise ConfigError('Use storage for fixed mode and control-storage for serverless mode')
    storage = s3_storage(required(args.storage if mode == 'fixed' else args.control_storage, 'S3 storage URI'), args.region)
    output = Path(args.output).absolute()
    auth_path = Path(args.auth_file).absolute() if args.auth_file else output.with_suffix('.auth.json')
    if output.exists() or (not args.auth_file and auth_path.exists()):
        raise ConfigError('Refusing to overwrite configuration or credentials')
    config = validate(example(mode, storage, auth_path, args.threads_per_worker))
    auth = None
    if args.auth_file:
        if any((args.data_token_file, args.admin_token_file, args.enrollment_token_file)):
            raise ConfigError('Use auth-file or individual token files')
        _auth(config)
    else:
        auth = {key: _token(path) if path else secrets.token_urlsafe(32) for key, path in (
            ('admin_token', args.admin_token_file), ('data_token', args.data_token_file),
            ('enrollment_token', args.enrollment_token_file))}
        if len(set(auth.values())) != 3:
            raise ConfigError('Admin, data and enrollment tokens must differ')
    _write_setup(output, auth_path, config, auth)
    print(json.dumps(dict(config=str(output), auth_file=str(auth_path))))
    return 0


def _absolute_config(config, source):
    result = copy.deepcopy(config)
    base = Path(source).absolute().parent
    def absolute(record, key):
        if record.get(key) is not None:
            record[key] = str(base / record[key])
    absolute(result, 'auth_file')
    if result.get('tls'):
        for key in result['tls']:
            absolute(result['tls'], key)
    if result.get('engine') == 'oltp':
        if result['topology']['mode'] == 'local':
            absolute(result['topology'], 'data_dir')
        else:
            for key in ('cert_file', 'key_file', 'ca_file'):
                absolute(result['topology']['worker_tls'], key)
    elif result['storage']['driver'] == 'http':
        for key in ('token_file', 'ca_file'):
            absolute(result['storage']['options'], key)
    return result


def _serve(args, binary):
    config = _absolute_config(load(args.config), args.config)
    _auth(config)
    if config.get('engine') != 'oltp':
        if args.threads_per_worker:
            raise SetupError('A machine uses all its processors. To use fewer, make the database with '
                             'nabedra database init --threads-per-worker.')
        command = ['machine', 'serve', '--config', os.path.abspath(args.config)]
        if args.cluster_name:
            command += ['--cluster-name', args.cluster_name]
        if args.cold_start:
            command.append('--cold-start')
        os.execv(binary, [binary, *command])
    from ._cli_supervise import supervise
    if args.threads_per_worker:
        # Without a resources block the server uses its own defaults; keep them and change only threads.
        resources = config.setdefault('worker', {}).setdefault('resources', fallback_resources(args.threads_per_worker))
        resources['max_threads'] = args.threads_per_worker
        validate(config)
    return supervise(binary, config, cold_start=args.cold_start,
                     cluster_name=args.cluster_name or 'Nabedra')


def main(argv=None):
    argv = sys.argv[1:] if argv is None else list(argv)
    parser = _parser()
    machine = argv[1:2] and argv[0] == 'database' and argv[1] in _MACHINE
    args = parser.parse_args(argv[:2] if machine else argv)
    try:
        if machine:
            binary = resolve_server_binary(check=True)
            os.execv(binary, [binary, 'machine', *argv[1:]])
        if args.version:
            if getattr(args, 'command', None):
                raise ConfigError('Version does not accept a command')
            binary = resolve_server_binary(check=True)
            versions = dict(cli=CLI_VERSION, binary=binary_version(binary), config=CONFIG_VERSION, protocol=PROTOCOL_VERSION)
            print(json.dumps(versions) if args.json else 'nabedra ' + CLI_VERSION + ' (binary ' + versions['binary'] + ', config 2, protocol 1)')
            return 0
        if getattr(args, 'command', None) is None:
            parser.error('command required')
        if args.command == 'init':
            return _init(args)
        if args.command == 'cluster':
            from ._control_transport import _ControlTransport
            import time
            url(args.url)
            transport = _ControlTransport(args.url, _token(args.admin_token_file, 'admin_token'), ca_file=args.ca_file)
            _, response = transport.request('cluster.' + args.action, {} if args.action == 'status' else dict(nodes=args.nodes), deadline=time.monotonic() + 30)
            print(json.dumps(response, indent=None if args.json else 2))
            return 0
        # Invalid configuration is an argument error, even if no binary exists.
        if args.command == 'doctor':
            config = _absolute_config(load(args.config), args.config)
            _auth(config)
            for path in (config['tls'] or {}).values():
                read_file(path, secret=path == (config['tls'] or {}).get('key_file'))
        if args.command == 'serve':
            _auth(_absolute_config(load(args.config), args.config))
        binary = resolve_server_binary(check=True)
        if args.command == 'serve':
            status = _serve(args, binary)
            if status < 0:
                signal.signal(-status, signal.SIG_DFL)
                os.kill(os.getpid(), -status)
            return status
        if args.command == 'worker':
            command = ['worker', '--bootstrap', args.bootstrap]
        else:
            # Backend validates runtime-specific invariants and probes storage GETs.
            # No PUT probe is allowed. Write permissions remain unverified.
            if not args.json:
                print('Config and secret permissions checked. Storage writes remain unverified.', flush=True)
            command = ['doctor', '--config', os.path.abspath(args.config)]
            if args.json:
                command.append('--json')
        os.execv(binary, [binary, *command])
    except SetupError as error:
        print('nabedra: ' + str(error), file=sys.stderr)
        return 2
    except (ConfigError, ValueError, TypeError, KeyError, FileNotFoundError):
        print('nabedra: invalid configuration or arguments; see --help', file=sys.stderr)
        return 2
    except (OSError, RuntimeError):
        print(BINARY_FAILURE, file=sys.stderr)
        return 1
    except Exception:
        print('nabedra: operation failed; outcome may be unknown. No automatic retry was attempted.', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
