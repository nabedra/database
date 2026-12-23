"""CLI ownership of the OLTP API process."""
from __future__ import annotations

import os
from pathlib import Path
import sys
import tempfile
import time

from ._cli_config import IncompatibleCluster, protected_write, read_json
from ._serve_process import _DIAGNOSTIC_BYTES, _Owner, _Interrupted, _message, _receive_ready, _STARTUP_SECONDS
from .validation import validate_identifier

STARTUP_FAILED = ('nabedra: the server failed to start (startup_failed). If the storage already holds a '
                  'database, use the config and auth file from its first launch, unchanged. After a '
                  'full stop, add --cold-start.')


def server_reason(owner, config, *, limit=8):
    """The server's own `nabedra-db: ...` refusal lines, with any token redacted.

    Only lines the server marks as its messages are kept, the last `limit` of them.
    """
    data = bytes(owner._diagnostics[1])
    try:
        while len(data) < _DIAGNOSTIC_BYTES:
            chunk = os.read(owner.child.stderr.fileno(), 65536)
            if not chunk:
                break
            data += chunk
    except (OSError, ValueError, AttributeError):
        pass
    secrets = [os.environ.get('NABEDRA_TOKEN', '')]
    try:
        secrets += [str(v) for v in read_json(config['auth_file'], secret=True).values()]
    except Exception:
        pass
    lines = []
    for line in data.decode('utf-8', 'replace').split('\n'):
        line = line.removesuffix('\r')
        if not line.startswith('nabedra-db: '):
            continue
        for secret in secrets:
            if len(secret) >= 8:
                line = line.replace(secret, '<redacted>')
        lines.append(''.join(c for c in line if c.isprintable())[:2000])
    return lines[-limit:]


def supervise(binary, config, *, cold_start=False, cluster_name='Nabedra'):
    cluster_name = validate_identifier(cluster_name)
    owner = _Owner()
    failure = None
    status = 0
    with tempfile.TemporaryDirectory(prefix='nabedra-') as directory:
        path = Path(directory) / 'api.json'
        protected_write(path, config)
        try:
            owner.install()
            owner.spawn(str(path), cold_start=cold_start, binary=binary)
            deadline = time.monotonic() + _STARTUP_SECONDS
            startup = dict(version=1, type='init', name=cluster_name,
                           initial_policy=dict(mode='fixed', desired=1, min_nodes=1, max_nodes=1),
                           provisioning='external', bridge=None)
            owner.send(startup, deadline)
            first = owner.receive(deadline)
            _message(first, 'prepared', False)
            owner.send(dict(version=1, type='activate'), deadline)
            ready = _receive_ready(owner, first, deadline, False)
            if any(first[k] != ready[k] for k in ('cluster_id', 'bound_url')):
                raise RuntimeError('API readiness mismatch')
            owner.announce(ready['bound_url'], time.monotonic() + _STARTUP_SECONDS,
                           event='nabedra.serve.launched')
            record = owner.receive(None)
            _message(record, 'fatal', False)
            raise RuntimeError('Unexpected API message')
        except _Interrupted:
            pass
        except Exception as error:
            failure = error
        finally:
            try:
                if owner.shutdown():
                    status = 1
            finally:
                owner.reap()
                code = getattr(failure, 'code', None)
                reason = (server_reason(owner, config) if code in ('incompatible_cluster', 'startup_failed')
                          and not owner.signals else [])
                owner.close()
        if owner.signals:
            return -owner.signals[0]
        for line in reason:
            print(line, file=sys.stderr, flush=True)
        if code == 'incompatible_cluster':
            raise IncompatibleCluster()
        if code == 'startup_failed':
            print(STARTUP_FAILED, file=sys.stderr, flush=True)
        if owner.child and owner.child.returncode:
            return owner.child.returncode
        return status or (1 if failure else 0)
