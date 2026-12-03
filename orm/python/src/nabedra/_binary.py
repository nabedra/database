"""Private, on-demand resolution of the installed Rust executable."""
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

CLI_VERSION = '0.5.0'
CONFIG_VERSION = 2
PROTOCOL_VERSION = 1
BINARY_FAILURE = (
    'Cannot launch compatible nabedra-db. Set NABEDRA_SERVER_BINARY to an '
    'executable file path or put nabedra-db on PATH.'
)
_NUMBER = rb'(?:0|[1-9][0-9]*)'


def compatible_version(banner, client_version=CLI_VERSION):
    """Return the server version from a --version banner, or None if incompatible.

    A compatible nabedra-db has the client's major.minor, any patch, and an
    optional -rc.N suffix: client 0.3.0 accepts 0.3.7 and 0.3.0-rc.1.
    """
    major_minor = re.fullmatch(r'([0-9]+\.[0-9]+)\.[0-9]+(?:-rc\.[0-9]+)?', client_version)
    if major_minor is None:
        raise ValueError('Client version must be MAJOR.MINOR.PATCH[-rc.N]')
    pattern = (rb'nabedra-db (' + re.escape(major_minor[1].encode('ascii')) + rb'\.' + _NUMBER
               + rb'(?:-rc\.' + _NUMBER + rb')?)(?: (?:olap|oltp))?\s*')
    match = re.fullmatch(pattern, banner)
    return match[1].decode('ascii') if match else None


def binary_version(path):
    # File-backed output avoids allocating unlimited diagnostics from a bad binary.
    try:
        with tempfile.TemporaryFile() as output:
            result = subprocess.run([path, '--version'], stdin=subprocess.DEVNULL,
                                    stdout=output, stderr=subprocess.DEVNULL, timeout=5)
            output.seek(0)
            data = output.read(257)
        version = compatible_version(data)
        if result.returncode == 0 and version is not None:
            return version
    except (OSError, ValueError, subprocess.TimeoutExpired):
        pass
    raise RuntimeError(BINARY_FAILURE) from None


def resolve_server_binary(*, check=False):
    """Explicit overrides are errors; search the active environment before PATH.

    Launchers set check=True to probe compatibility. Resolution alone remains
    inert for callers that only need to inspect the executable path.
    """
    explicit = 'NABEDRA_SERVER_BINARY' in os.environ
    candidates = [os.environ['NABEDRA_SERVER_BINARY']] if explicit else [
        str(Path(sys.prefix) / 'bin' / 'nabedra-db'), shutil.which('nabedra-db')]
    for candidate in candidates:
        if candidate:
            path = os.path.abspath(candidate)
            try:
                if os.path.isfile(path) and os.access(path, os.X_OK):
                    if check:
                        binary_version(path)
                    return path
            except (OSError, ValueError, RuntimeError):
                pass
        if explicit:
            break
    raise RuntimeError(BINARY_FAILURE) from None
