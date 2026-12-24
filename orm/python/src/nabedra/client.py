"""Private synchronous HTTP transport and public Database creation/discovery."""
from __future__ import annotations

from base64 import b64decode
from collections.abc import Callable, Iterator
from http.client import HTTPException, IncompleteRead
import json
import math
import os
import random
import re
import ssl
from typing import TYPE_CHECKING, Any, Literal, TypeVar, cast, overload
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener, getproxies
import uuid
import time
from dataclasses import dataclass, field

from ._http_pool import ConnectionPool
from .errors import (
    AuthenticationError, ConflictError, LimitExceededError, NabedraError,
    NotFoundError, OverloadedError, ProtocolError, QueryError, StorageError, TransportError,
    UnknownOutcomeError, ValidationError,
)
from ._where import on_user_line
from .validation import validate_identifier

if TYPE_CHECKING:
    from .models import Model, Row
    from .query import Query
    from .table import BadRows, Described, FileFormat, Table

_MAX_BODY = 8 * 1024 * 1024
_ARROW = 'application/vnd.apache.arrow.stream'
_MUTATIONS = frozenset({
    'table.create', 'table.drop', 'table.add_column', 'table.drop_column', 'table.insert', 'table.insert_many',
    'table.update', 'table.upsert', 'table.delete', 'table.load', 'query.save',
})
_READS = frozenset({
    'table.describe', 'table.describe_id', 'table.list', 'table.list_page', 'table.get',
    'query.collect', 'query.count', 'query.explain', 'files.describe', 'table.export',
})
# Changes that take long. A request that was sent before changes nothing twice, so they are sent until the
# database says what they did.
_LONG_CHANGES = frozenset({'table.load', 'query.save'})
# How long another machine needs at most to go on with the work of one that stopped.
_TAKEOVER = 60.0
# How often work may stop after it began. Work that stops its machine each time isn't sent for ever.
_MOST_STOPS = 10
_TABLE_PAGE_SIZE = 100
_MAX_TABLE_PAGE_SIZE = 1000
_ERROR_STATUS = {
    'validation_error': 400, 'unsupported_operation': 400, 'unauthorized': 401,
    'not_found': 404, 'conflict': 409, 'limit_exceeded': 413, 'overloaded': 429,
    'storage_unavailable': 503, 'outcome_unknown': 503, 'interrupted': 409,
}
_ERROR_TYPES = {
    'validation_error': ValidationError, 'unauthorized': AuthenticationError,
    'not_found': NotFoundError, 'conflict': ConflictError,
    'limit_exceeded': LimitExceededError, 'overloaded': OverloadedError,
    'storage_unavailable': StorageError, 'interrupted': StorageError,
}
_LOST_READ = 'The database stopped answering. Nothing was changed, so ask again'
_LOST_CHANGE = ('The database stopped answering, so nobody knows whether this was done. A save() with the same job is '
                'safe to repeat. Look at the table before you repeat another change')
_T = TypeVar('_T')
_S = TypeVar('_S')
_MAX_READ_RETRIES = 10
_RETRY_BASE = 0.1
_RETRY_CAP = 2.0
# Transient read failures that a fresh attempt can fix. Reads change nothing.
_RETRYABLE_READ_ERRORS = (TransportError, OverloadedError, StorageError)


def _server_error(code: str, message: str, outcome: str, *, read: bool, request_id: str | None,
                  status_code: int | None, types: dict = _ERROR_TYPES) -> NabedraError:
    """Build the exception for a valid server error envelope.

    Only a mutation can have an unknown outcome. A read changes nothing, so a
    read the server could not finish (503 outcome_unknown) is a TransportError:
    the read did not complete and can be retried.
    """
    if outcome == 'unknown':
        if not read:
            return UnknownOutcomeError(message, code=code, outcome=outcome,
                                       request_id=request_id, status_code=status_code)
        outcome = 'not_applied'
        if code == 'outcome_unknown':
            return TransportError(f'Read did not complete; it changed nothing, so retry it ({message})',
                                  code=code, outcome=outcome, request_id=request_id, status_code=status_code)
    return types.get(code, NabedraError)(message, code=code, outcome=outcome,
                                         request_id=request_id, status_code=status_code)


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Duplicate JSON field')
        result[key] = value
    return result


def _invalid_constant(value):
    raise ValueError('Nonfinite JSON number')


def _finite_float(value):
    result = float(value)
    if not math.isfinite(result):
        raise ValueError('Nonfinite JSON number')
    return result


class _Transport:
    """Validate connection configuration once; construction sends no requests.

    _Transport(api_url: str, token: str, *, timeout: float = 30.0,
               ca_file: str | None = None)

    Each instance owns its opener and verified TLS context. Timeout is how long
    the server may say nothing. It gives a sign every 5 seconds while it works,
    so work itself has no limit.
    Without a configured proxy for the URL scheme, the opener keeps a few idle
    HTTP/1.1 connections for reuse; it never resends a request.
    """

    def __init__(self, api_url: str, token: str | None, *, timeout: float = 30.0,
                 ca_file: str | None = None, database: str | None = None, read_retries: int = 0) -> None:
        try:
            if (not isinstance(api_url, str) or not api_url
                    or any(ord(c) <= 32 or ord(c) >= 127 for c in api_url)
                    or '?' in api_url or '#' in api_url or '\\' in api_url):
                raise ValueError
            url = urlsplit(api_url)
            if (url.scheme not in {'http', 'https'} or not url.hostname
                    or url.username is not None or url.password is not None):
                raise ValueError
            # Accessing port also checks malformed/out-of-range ports.
            url.port
        except (ValueError, TypeError):
            raise ValidationError('API URL must be absolute HTTP(S), without credentials, query or fragment') from None
        if token is not None and (not isinstance(token, str) or re.fullmatch(r'[A-Za-z0-9._~+/\-]+=*', token) is None):
            raise ValidationError('Token must be a nonempty safe bearer token')
        if type(timeout) not in (int, float):
            raise ValidationError('Timeout must be positive and finite')
        try:
            checked_timeout = float(timeout)
        except OverflowError:
            raise ValidationError('Timeout must be positive and finite') from None
        if not math.isfinite(checked_timeout) or checked_timeout <= 0:
            raise ValidationError('Timeout must be positive and finite')
        if ca_file is not None and (not isinstance(ca_file, str) or not ca_file or '\x00' in ca_file):
            raise ValidationError('CA file must be a nonempty path string')
        try:
            context = ssl.create_default_context()
            if ca_file is not None:
                context.load_verify_locations(cafile=ca_file)
        except (OSError, ValueError):
            raise ValidationError('Could not load TLS trust configuration') from None
        if database is not None and (not isinstance(database, str) or re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}', database) is None):
            raise ValidationError('Invalid database selector')
        if type(read_retries) is not int or not 0 <= read_retries <= _MAX_READ_RETRIES:
            raise ValidationError(f'read_retries must be an integer from 0 to {_MAX_READ_RETRIES}')
        self._read_retries = read_retries
        self._database_headers = {'X-Nabedra-Database': database} if database is not None else {}
        self._url = urlunsplit((url.scheme, url.netloc, url.path.rstrip('/') + '/v1/operations', '', ''))
        self._token = token
        self._timeout = checked_timeout
        self._tls_context = context
        if url.scheme in getproxies():
            # urllib applies the proxy and its bypass rules, one connection per call.
            self._opener = build_opener(_NoRedirect(), HTTPSHandler(context=context))
        else:
            self._opener = ConnectionPool(url.scheme, url.hostname, url.port, context)

    def close(self) -> None:
        if isinstance(self._opener, ConnectionPool):
            self._opener.close()

    def _require_token(self) -> str:
        if self._token is None:
            raise AuthenticationError('Set NABEDRA_TOKEN or pass token before making a request')
        return self._token

    def request(self, operation: str, payload: dict, *,
                decode: Callable[[object], _T] | None = None) -> _T | object:
        """POST one v0 operation and return data, or the exact decode(data) result.

        With read_retries, a read that fails with TransportError,
        OverloadedError or StorageError is sent again with a new request ID,
        after a jittered exponential backoff, for the transport timeout after
        the first failure.

        A change is sent again only when that can't do it twice: as a new
        request when the server says that nothing of it was done, and save and
        load as the same request when their answer is lost.
        """
        if operation in _MUTATIONS:
            return self._change(operation, payload, decode)
        end = None
        for attempt in range(self._read_retries + 1):
            try:
                return self._request_once(operation, payload, decode=decode)
            except _RETRYABLE_READ_ERRORS:
                delay = random.uniform(0, min(_RETRY_CAP, _RETRY_BASE * 2 ** attempt))
                end = end or time.monotonic() + self._timeout
                if attempt == self._read_retries or time.monotonic() + delay >= end:
                    raise
                time.sleep(delay)
                if time.monotonic() >= end:
                    raise
        raise AssertionError('A read makes at least one attempt')

    def _change(self, operation: str, payload: dict, decode: Callable[[object], _T] | None) -> _T | object:
        request_id, attempt, stops, end = str(uuid.uuid4()), 0, 0, None
        while True:
            try:
                return self._request_once(operation, payload, decode=decode, request_id=request_id)
            except NabedraError as error:
                if error.code == 'interrupted':
                    request_id = str(uuid.uuid4())
                elif operation not in _LONG_CHANGES or not isinstance(error, UnknownOutcomeError):
                    raise
                # The beginning of an answer says that somebody did the work until then.
                began = error.status_code == 200
                stops += began
                if end is None or began:
                    end, attempt = time.monotonic() + max(self._timeout, _TAKEOVER), 0
                delay = random.uniform(0, min(_RETRY_CAP, _RETRY_BASE * 2 ** attempt))
                if stops > _MOST_STOPS or time.monotonic() + delay >= end:
                    raise
            attempt += 1
            time.sleep(delay)

    def _request_once(self, operation: str, payload: dict, *,
                      decode: Callable[[object], _T] | None = None,
                      request_id: str | None = None) -> _T | object:
        """POST one v0 operation once and return data, or the exact decode(data) result.

        Decoders must validate server data and raise ValidationError,
        LimitExceededError or ProtocolError for invalid results. Those failures
        become ProtocolError for reads and UnknownOutcomeError for mutations.
        Other decoder exceptions propagate as programming errors. Never retry;
        request IDs identify one queued operation and are never automatically resubmitted.
        All raised transport/server failures retain the client's request ID and
        HTTP status when available. Successful results are returned unwrapped.
        """
        if not isinstance(operation, str) or operation not in _READS | _MUTATIONS:
            raise ValidationError('Unsupported v0 operation')
        if not isinstance(payload, dict):
            raise ValidationError('Operation payload must be a dictionary')
        if decode is not None and not callable(decode):
            raise ValidationError('Result decoder must be callable')
        request_id = request_id or str(uuid.uuid4())
        try:
            body = json.dumps({'request_id': request_id, 'operation': operation, 'payload': payload},
                              ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode('utf-8')
        except (ValueError, TypeError, UnicodeError, RecursionError):
            raise ValidationError('Operation payload must encode as finite UTF-8 JSON') from None
        if len(body) > _MAX_BODY:
            raise LimitExceededError('Encoded request exceeds 8 MiB')
        request = Request(self._url, data=body, method='POST', headers={
            **self._database_headers,
            'Content-Type': 'application/json',
            'Accept': f'application/json, {_ARROW}' if operation == 'query.collect' else 'application/json',
            'Authorization': 'Bearer ' + self._require_token(),
        })
        mutation = operation in _MUTATIONS
        status = None

        def failure(message, *, network=False):
            error_type = UnknownOutcomeError if mutation else (TransportError if network else ProtocolError)
            return error_type(message, request_id=request_id, status_code=status)

        try:
            try:
                response = self._opener.open(request, timeout=self._timeout)
            except HTTPError as error:
                # HTTPError is also a response stream and must always be closed.
                response = error
            try:
                status = response.status
                raw = response.read(_MAX_BODY + 1)
                content_type = response.headers.get('Content-Type', '').split(';', 1)[0].strip().lower()
                length = response.headers.get('Content-Length')
            finally:
                response.close()
        except (OSError, URLError, IncompleteRead):
            # RemoteDisconnected is also an OSError; a lost response is not
            # evidence that the peer sent malformed HTTP.
            raise failure(_LOST_CHANGE if mutation else _LOST_READ, network=True) from None
        except HTTPException:
            raise failure('Malformed HTTP response') from None
        if len(raw) > _MAX_BODY:
            raise failure('Response exceeds 8 MiB')
        if length is not None:
            try:
                if not length.isascii() or not length.isdecimal():
                    raise ValueError
                expected_length = int(length)
            except ValueError:
                raise failure('Invalid response Content-Length') from None
            if expected_length != len(raw):
                raise failure('Incomplete response body', network=True)
        arrow = status == 200 and content_type == _ARROW and operation == 'query.collect'
        if not arrow and content_type != 'application/json':
            raise failure('Response is not application/json')
        try:
            envelope = {'request_id': request_id, 'data': (raw, response.headers.get('X-Nabedra-Next'))} if arrow else \
                       json.loads(raw.decode('utf-8'), object_pairs_hook=_unique_object,
                                  parse_constant=_invalid_constant,
                                  # A result can have millions of numbers, which its decoder checks by column.
                                  parse_float=None if operation == 'query.collect' else _finite_float)
        except (ValueError, UnicodeError, RecursionError):
            raise failure('Malformed response JSON') from None
        if not isinstance(envelope, dict):
            raise failure('Invalid response envelope')
        # An answer that took long began before anybody knew whether it is an error.
        late_error = status == 200 and set(envelope) == {'request_id', 'error'}
        if status == 200 and not late_error:
            if set(envelope) != {'request_id', 'data'} or envelope['request_id'] != request_id:
                raise failure('Invalid success envelope or request ID')
            data = envelope['data']
            if operation == 'query.collect' and isinstance(data, dict) and data.keys() == {'arrow', 'next'}:
                try:
                    data = (b64decode(data['arrow'], validate=True), data['next'])
                except (ValueError, TypeError):
                    raise failure('Invalid Arrow data') from None
            if decode is None:
                return data
            try:
                return decode(data)
            except (ValidationError, LimitExceededError, ProtocolError) as error:
                raise failure(str(error)) from None
        if not late_error and (type(status) is not int or not 400 <= status <= 599):
            raise failure('Invalid response status')
        if set(envelope) != {'request_id', 'error'}:
            raise failure('Invalid error envelope')
        if envelope['request_id'] is not None and envelope['request_id'] != request_id:
            raise failure('Mismatched error request ID')
        error = envelope['error']
        if (not isinstance(error, dict) or set(error) != {'code', 'message', 'outcome'}
                or not isinstance(error['code'], str) or not error['code']
                or not isinstance(error['message'], str)
                or error['outcome'] not in ('not_applied', 'unknown')):
            raise failure('Invalid error details')
        code, outcome = error['code'], error['outcome']
        if late_error:
            status = _ERROR_STATUS.get(code, 500)
        if _ERROR_STATUS.get(code, 500) != status or (code == 'outcome_unknown' and outcome != 'unknown'):
            raise failure('Error code/status/outcome mismatch')
        raise _server_error(code, error['message'], outcome, read=not mutation,
                            request_id=request_id, status_code=status)

    def _receipt_exchange(self, method: str, suffix: str, body: bytes | None,
                          request_id: str, *, mutation: bool, timeout: float | None = None) -> tuple[int, dict]:
        request = Request(self._url.removesuffix('/v1/operations') + suffix,
                          data=body, method=method, headers={
                              **self._database_headers,
                              'Content-Type': 'application/json', 'Accept': 'application/json',
                              'Authorization': 'Bearer ' + self._require_token(),
                          })
        status = None
        def failure(message, *, network=False):
            kind = UnknownOutcomeError if mutation else (TransportError if network else ProtocolError)
            return kind(message, request_id=request_id, status_code=status)
        try:
            try:
                response = self._opener.open(request, timeout=self._timeout if timeout is None else min(timeout, self._timeout))
            except HTTPError as error:
                response = error
            try:
                status = response.status
                raw = response.read(_MAX_BODY + 1)
                content_type = response.headers.get('Content-Type', '').split(';', 1)[0].strip().lower()
                length = response.headers.get('Content-Length')
            finally:
                response.close()
        except (OSError, URLError, IncompleteRead):
            raise failure(_LOST_CHANGE if mutation else _LOST_READ, network=True) from None
        except HTTPException:
            raise failure('Malformed HTTP response') from None
        if len(raw) > _MAX_BODY or content_type != 'application/json':
            raise failure('Invalid receipt response body')
        if length is not None and (not length.isascii() or not length.isdecimal() or int(length) != len(raw)):
            raise failure('Incomplete receipt response body', network=True)
        try:
            value = json.loads(raw.decode('utf-8'), object_pairs_hook=_unique_object,
                               parse_constant=_invalid_constant, parse_float=_finite_float)
        except (ValueError, UnicodeError, RecursionError):
            raise failure('Malformed receipt response JSON') from None
        if not isinstance(value, dict):
            raise failure('Invalid receipt envelope')
        if status in (200, 202):
            return status, value
        if (type(status) is not int or not 400 <= status <= 599
                or set(value) != {'request_id', 'error'}
                or value['request_id'] not in (None, request_id)):
            raise failure('Invalid receipt error envelope')
        error = value['error']
        if (not isinstance(error, dict) or set(error) != {'code', 'message', 'outcome'}
                or not isinstance(error['code'], str) or not isinstance(error['message'], str)
                or error['outcome'] not in ('not_applied', 'unknown')
                or _ERROR_STATUS.get(error['code'], 500) != status
                or error['code'] == 'outcome_unknown' and error['outcome'] != 'unknown'):
            raise failure('Invalid receipt error details')
        raise _server_error(error['code'], error['message'], error['outcome'], read=not mutation,
                            request_id=request_id, status_code=status)

    def submit(self, operation: str, payload: dict, *, request_id: str | None = None) -> RequestReceipt:
        if not isinstance(operation, str) or operation not in _READS | _MUTATIONS:
            raise ValidationError('Unsupported operation')
        if not isinstance(payload, dict):
            raise ValidationError('Operation payload must be a dictionary')
        request_id = _receipt_uuid(request_id) if request_id is not None else str(uuid.uuid4())
        try:
            body = json.dumps({'request_id': request_id, 'operation': operation, 'payload': payload},
                              ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode('utf-8')
        except (ValueError, TypeError, UnicodeError, RecursionError):
            raise ValidationError('Operation payload must encode as finite UTF-8 JSON') from None
        if len(body) > _MAX_BODY:
            raise LimitExceededError('Encoded request exceeds 8 MiB')
        status, value = self._receipt_exchange('POST', '/v1/requests', body, request_id,
                                               mutation=operation in _MUTATIONS)
        if status != 202 or set(value) != {'request_id', 'run_id', 'state'} or value['request_id'] != request_id or value['state'] != 'queued':
            kind = UnknownOutcomeError if operation in _MUTATIONS else ProtocolError
            raise kind('Invalid acceptance receipt', request_id=request_id, status_code=status)
        try:
            run_id = _receipt_uuid(value['run_id'], protocol=True)
        except ProtocolError:
            kind = UnknownOutcomeError if operation in _MUTATIONS else ProtocolError
            raise kind('Invalid acceptance run identity', request_id=request_id, status_code=status) from None
        return RequestReceipt(request_id, run_id, 'queued', None, None, self)

    def receipt(self, run_id: str, request_id: str, *, timeout: float | None = None) -> RequestReceipt:
        run_id, request_id = _receipt_uuid(run_id), _receipt_uuid(request_id)
        status, value = self._receipt_exchange('GET', f'/v1/requests/{run_id}/{request_id}', None,
                                               request_id, mutation=False, timeout=timeout)
        if (status != 200 or set(value) != {'request_id', 'run_id', 'state', 'result', 'error'}
                or value['request_id'] != request_id or value['run_id'] != run_id
                or value['state'] not in {'queued', 'running', 'committing', 'reconciling', 'succeeded', 'failed', 'abandoned'}):
            raise ProtocolError('Invalid request receipt', request_id=request_id, status_code=status)
        error = value['error']
        if error is not None and (not isinstance(error, dict) or set(error) != {'code', 'message', 'outcome'}
                                  or not isinstance(error['code'], str) or not isinstance(error['message'], str)
                                  or error['outcome'] not in ('not_applied', 'unknown')):
            raise ProtocolError('Invalid receipt error', request_id=request_id, status_code=status)
        if (value['state'] == 'failed' and error is None
                or value['state'] in {'queued', 'running', 'committing', 'reconciling', 'abandoned'}
                and (value['result'] is not None or error is not None)
                or value['state'] == 'succeeded' and error is not None):
            raise ProtocolError('Invalid receipt state', request_id=request_id, status_code=status)
        return RequestReceipt(request_id, run_id, value['state'], value['result'], error, self)


def _receipt_uuid(value, *, protocol=False):
    kind = ProtocolError if protocol else ValidationError
    if not isinstance(value, str):
        raise kind('Receipt identity must be a UUID')
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        raise kind('Receipt identity must be a UUID') from None
    if str(parsed) != value:
        raise kind('Receipt identity must be a canonical UUID')
    return value


def _table_uuid(value: object, *, protocol: bool = False) -> str:
    if isinstance(value, str) and re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', value):
        return value
    error = ProtocolError if protocol else ValidationError
    raise error('Table identity or cursor must be a canonical UUID')


@dataclass(frozen=True, slots=True, eq=False)
class TableMembership:
    """A name and table generation captured in an OLAP membership snapshot."""

    name: str
    table_id: str


_MembershipPage = tuple[list[TableMembership], str | None]


@dataclass(frozen=True)
class RequestReceipt:
    """A recoverable queue identity. Polling never submits an operation again."""
    request_id: str
    run_id: str
    state: str
    result: object
    error: dict[str, object] | None
    _transport: _Transport = field(repr=False, compare=False)

    @property
    def terminal(self) -> bool:
        return self.state in {'succeeded', 'failed', 'abandoned'}

    def poll(self) -> RequestReceipt:
        return self._transport.receipt(self.run_id, self.request_id)

    def wait(self, *, timeout: float = 30.0, poll_interval: float = 0.05) -> RequestReceipt:
        if type(timeout) not in (int, float) or type(poll_interval) not in (int, float):
            raise ValidationError('Receipt wait durations must be positive and finite')
        try:
            timeout, poll_interval = float(timeout), float(poll_interval)
        except OverflowError:
            raise ValidationError('Receipt wait durations must be positive and finite') from None
        if not math.isfinite(timeout) or timeout <= 0 or not math.isfinite(poll_interval) or poll_interval <= 0:
            raise ValidationError('Receipt wait durations must be positive and finite')
        deadline = time.monotonic() + timeout
        receipt = self
        interval = poll_interval
        while not receipt.terminal:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TransportError('Receipt wait timed out; work remains queued', request_id=self.request_id)
            time.sleep(min(interval, remaining))
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TransportError('Receipt wait timed out; work remains queued', request_id=self.request_id)
            try:
                receipt = self._transport.receipt(self.run_id, self.request_id, timeout=remaining)
                interval = poll_interval
            except _RETRYABLE_READ_ERRORS:
                interval = max(poll_interval, min(_RETRY_CAP, max(_RETRY_BASE, 2 * interval)))
        return receipt


class Database:
    """Synchronous table operations through the server API.

    Mode records the workload preference. The server selects the engine.
    Construction performs no network I/O. Authentication uses
    an explicit token or NABEDRA_TOKEN and is required when an operation starts.
    """

    def __init__(self, url: str | None = None, token: str | None = None, *,
                 mode: Literal['olap', 'oltp'] = 'oltp', timeout: float = 30.0,
                 ca_file: str | None = None, database: str | None = None,
                 api_url: str | None = None, read_retries: int = 0) -> None:
        """timeout is how many seconds the server may say nothing. Work that
        goes on has no limit, because the server gives a sign every 5 seconds.

        read_retries (0 to 10, default 0) sends table discovery, get,
        collect, count and explain again, as new requests, after TransportError,
        OverloadedError or StorageError, with jittered backoff, for timeout
        seconds after the first failure. Writes, submit, receipt polls and
        streams are never retried by this option.
        """
        if not isinstance(mode, str) or mode not in ('olap', 'oltp'):
            raise ValidationError('Mode must be olap or oltp')
        if api_url is not None:
            if url is not None:
                raise ValidationError('Supply url only once')
            url = api_url
        if token is None:
            token = os.environ.get('NABEDRA_TOKEN')
        self._transport = _Transport(url, token, timeout=timeout, ca_file=ca_file, database=database,
                                     read_retries=read_retries)
        self._mode: Literal['olap', 'oltp'] = mode
        self._tables: dict[str, Described] = {}

    @property
    def mode(self) -> Literal['olap', 'oltp']:
        """Requested workload preference. The server selects the engine."""
        return self._mode

    def submit(self, operation: str, payload: dict[str, object], *, request_id: str | None = None) -> RequestReceipt:
        """Accept one operation and return its stable queue identity."""
        return self._transport.submit(operation, payload, request_id=request_id)

    def receipt(self, run_id: str, request_id: str) -> RequestReceipt:
        """Reconnect to an accepted request using the same database credentials."""
        return self._transport.receipt(run_id, request_id)

    # Tables

    @overload
    def table(self, model: type[_S], /) -> Table[_S]: ...
    @overload
    def table(self, model: str, /) -> Table[Row]: ...
    def table(self, model: object, /) -> object:
        """The table of a model, to ask questions or to change it. Nothing is sent yet.

        With the name of a table instead, the server is asked for its columns at once.
        """
        from .models import Model, Row
        from .table import Table, model_scope

        if isinstance(model, str):
            described = self._describe(validate_identifier(model), fresh=True)[0]
            return self._start(Table, described, described.scope, Row)
        if not isinstance(model, type) or not issubclass(model, Model):
            raise QueryError("table() takes a model or the name of a table. Write db.table(Order).")
        if model.__table__ is None:
            raise QueryError(f"{model.__name__} is the shape of an answer, not a table. Write "
                             f'class {model.__name__}(Model, table="...", key="...").')
        return self._start(Table, model, model_scope(model), model)

    def _start(self, kind: type[Any], source: object, scope: object, shape: type[object]) -> Any:
        made = kind.__new__(kind)
        made._db, made._source, made._steps, made._scope, made._shape = self, source, (), scope, shape
        return made

    def create_table(self, model: type[_S], /) -> Table[_S]:
        """Create the table of a model."""
        from .models import Model
        from .table import described, wire_columns

        table = self.table(model)
        assert issubclass(model, Model)
        name = validate_identifier(model.__table__)
        if model.__key__ is None:
            raise QueryError(f'{model.__name__} needs a key: the column that identifies a row. Write '
                             f'class {model.__name__}(Model, table="{name}", key="...").')
        columns = wire_columns(model)
        for column, kind in columns:
            validate_identifier(column)
            if self._mode == 'oltp' and kind.removesuffix('?') not in ('text', 'int', 'float', 'bool'):
                raise QueryError(f'"{column}" is {kind.removesuffix("?")}, which needs an OLAP table. An OLTP one has str, '
                                 f'int, float and bool. Write {column}: Column[str], or open Database(url, mode="olap").')
        made = model.__columns__[model.__key__]
        assert made._type is not None
        if made._says or made._type.kind not in ('text', 'int'):
            raise QueryError(f'The key "{model.__key__}" is {made._type.wire}{"?" if made._says else ""}. '
                             f'Write {model.__key__}: Column[str] or Column[int].')

        def created(data: object) -> Described:
            found = described(data)
            if found.name != name or found.key != model.__key__ or data['columns'] != columns:  # type: ignore[index]
                raise ProtocolError('The server created another table than the one asked for')
            return found

        self._tables[name] = cast('Described', self._send('table.create', {
            'name': name, 'columns': columns, 'key': model.__key__, 'format': 'parquet'}, created))
        return table

    @overload
    def read(self, path: str, model: type[_S], /, *, format: FileFormat | None = None,
             bad_rows: Literal['stop', 'skip'] = 'stop') -> Query[_S]: ...
    @overload
    def read(self, path: str, model: type[object] | None = None, /, *, format: FileFormat | None = None,
             bad_rows: BadRows = 'stop') -> Query[Row]: ...
    def read(self, path: str, model: type[object] | None = None, /, *, format: str | None = None,
             bad_rows: str = 'stop') -> object:
        """Ask questions to files in a bucket, by pattern: db.read("s3://raw/orders/*.parquet", Order).

        Without a model the server looks at the files and says which columns they have. A bad row stops the
        query, or bad_rows="skip" leaves it out, or bad_rows="keep" has its text in the column bad_row.
        """
        from ._plan import VALUE, Scope, Slot
        from ._types import TEXT
        from .models import Model, Row
        from .query import Query
        from .table import bad_rows_option, file_format, model_scope, read_types

        if self._mode == 'oltp':
            raise QueryError('read() needs an OLAP database. Write Database(url, mode="olap").')
        kind, bad = file_format(path, format), bad_rows_option(bad_rows)
        if model is None:
            def columns_of(data: object) -> Scope:
                if type(data) is not dict or data.keys() != {'columns'}:
                    raise ProtocolError('The server sent files without their columns')
                return Scope(read_types(data['columns']), {})

            scope = cast(Scope, self._send('files.describe', {'files': path, 'format': kind}, columns_of))
        elif isinstance(model, type) and issubclass(model, Model):
            scope = model_scope(model, empty=bad == 'keep')
        else:
            raise QueryError('read() takes a model after the path. Write db.read("s3://bucket/orders/*.parquet", Order).')
        source = {'files': path, 'format': kind, 'columns': {
            slot.name: slot.type.wire + ('?' if slot.empty is not None else '') for slot in scope.slots}, 'bad_rows': bad}
        if bad == 'keep':
            if 'bad_row' in scope.named:
                raise QueryError('bad_rows="keep" adds a column "bad_row", and these files already have one. '
                                 'Write bad_rows="skip".')
            scope = Scope((*scope.slots, Slot('bad_row', TEXT, VALUE)), scope.typed)
        return self._start(Query, source, scope, Row if model is None or bad == 'keep' else model)

    # What tables and queries use

    def _describe(self, name: str, *, fresh: bool = False) -> tuple[Described, bool]:
        """A table as the server knows it, and whether that was already known here."""
        from .table import described

        known = None if fresh else self._tables.get(name)
        if known is not None:
            return known, True

        def named(data: object) -> Described:
            found = described(data)
            if found.name != name:
                raise ProtocolError('Described table name does not match requested name')
            return found

        found = self._tables[name] = cast('Described', self._send('table.describe', {'name': name}, named))
        return found, False

    def _forget(self) -> None:
        self._tables = {}

    def _resolve(self, source: object) -> tuple[dict[str, object], bool]:
        """The "from" of a plan, and whether the table was already known. Positions count in its columns."""
        from .table import Described, matched

        if isinstance(source, dict):
            return source, False
        if isinstance(source, Described):
            return {'table': source.id, 'columns': list(source.scope.named)}, False
        model = cast('type[Model]', source)
        table, known = self._describe(cast(str, model.__table__))
        matched(model, table)
        return {'table': table.id, 'columns': list(model.__columns__)}, known

    def _send(self, operation: str, payload: dict[str, object], decode: object) -> object:
        return self._transport.request(operation, payload, decode=decode)  # type: ignore[arg-type]

    def table_by_id(self, table_id: str) -> Table[Row]:
        """An exact table by its identity, also when its name is used again."""
        from .models import Row
        from .table import Table, described

        table_id = _table_uuid(table_id)

        def identified(data: object) -> Described:
            found = described(data)
            if found.id != table_id:
                raise ProtocolError('Described table ID does not match requested ID')
            return found

        found = cast('Described', self._send('table.describe_id', {'table_id': table_id}, identified))
        return cast('Table[Row]', self._start(Table, found, found.scope, Row))

    def table_memberships(self, *, page_size: int = _TABLE_PAGE_SIZE) -> Iterator[TableMembership]:
        """Yield sorted OLAP names and IDs from one snapshot, a page at a time."""
        if type(page_size) is not int or not 1 <= page_size <= _MAX_TABLE_PAGE_SIZE:
            raise ValidationError('Table page size must be an integer from 1 to 1000')
        yield from self._table_memberships(self._membership_page(page_size), page_size)

    def _table_memberships(self, page: _MembershipPage, limit: int) -> Iterator[TableMembership]:
        last_name = None
        while True:
            entries, cursor = page
            yield from entries
            if cursor is None:
                return
            if entries:
                last_name = entries[-1].name
            page = self._membership_page(limit, cursor, last_name)

    def _membership_page(self, limit: int, cursor: str | None = None,
                         last_name: str | None = None) -> _MembershipPage:
        payload: dict[str, int | str] = {'limit': limit}
        if cursor is not None:
            payload['cursor'] = cursor

        def decode(data: object) -> _MembershipPage:
            if (type(data) is not dict or data.keys() != {'entries', 'next'}
                    or type(data['entries']) is not list or len(data['entries']) > limit):
                raise ProtocolError('Invalid table membership page')
            next_cursor = data['next']
            if next_cursor is not None and _table_uuid(next_cursor, protocol=True) == cursor:
                raise ProtocolError('Table membership cursor did not advance')
            entries = []
            seen_ids = set()
            previous = last_name
            for entry in data['entries']:
                if type(entry) is not dict or entry.keys() != {'name', 'table_id'}:
                    raise ProtocolError('Invalid table membership entry')
                name = validate_identifier(entry['name'])
                table_id = _table_uuid(entry['table_id'], protocol=True)
                if (previous is not None and name <= previous) or table_id in seen_ids:
                    raise ProtocolError('Table memberships must have sorted unique names and unique IDs')
                entries.append(TableMembership(name, table_id))
                seen_ids.add(table_id)
                previous = name
            return entries, next_cursor

        return self._transport.request('table.list_page', payload, decode=decode)

    def tables(self) -> list[Table[Row]]:
        """Load live descriptors for captured memberships, sorted by name."""
        try:
            page = self._membership_page(_TABLE_PAGE_SIZE)
        except NabedraError as error:
            if error.code == 'unsupported_operation':
                return self._legacy_tables()
            raise

        tables = []
        for entry in self._table_memberships(page, _TABLE_PAGE_SIZE):
            try:
                table = self.table_by_id(entry.table_id)
            except NotFoundError:
                continue
            if table.name != entry.name:
                raise ProtocolError('Described table name does not match captured membership')
            tables.append(table)
        return tables

    def _legacy_tables(self) -> list[Table[Row]]:
        from .models import Row
        from .table import Table, described

        def list_result(data: object) -> list[Table[Row]]:
            if type(data) is not list:
                raise ProtocolError('Expected a table descriptor list')
            found = [described(item) for item in data]
            names = [table.name for table in found]
            if names != sorted(names) or len(set(names)) != len(names) or len({table.id for table in found}) != len(found):
                raise ProtocolError('Table list must have sorted unique names and unique IDs')
            return [self._start(Table, table, table.scope, Row) for table in found]

        return cast('list[Table[Row]]', self._send('table.list', {}, list_result))

    def close(self) -> None:
        """Close idle pooled connections. The database stays usable and reconnects as needed."""
        self._transport.close()

    def __enter__(self) -> Database:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


if not TYPE_CHECKING:
    for _name in ('table', 'create_table', 'read'):
        setattr(Database, _name, on_user_line(getattr(Database, _name)))

# Convenience alias within the nabedra package.
DB = Database
