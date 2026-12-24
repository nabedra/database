"""The transport of requests, and Database and AsyncDatabase, which start from a table or from files.

_Transport says once what is sent, when it is sent again and how the answer is read. How bytes travel is in _exchange, _begin,
_pause, _finish, _load and _afterwards: here they block the thread, and in _aio.py they wait in an event loop.
"""
from __future__ import annotations

from base64 import b64decode
from collections.abc import AsyncIterator, Callable, Coroutine, Generator, Iterator, Mapping
from http.client import HTTPException, IncompleteRead
import importlib
import json
import math
import os
import random
import re
import ssl
from typing import TYPE_CHECKING, Any, Literal, Self, TypeVar, cast, overload
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener, getproxies
import uuid
import time
from dataclasses import dataclass, field
from types import GeneratorType, ModuleType

from ._http_pool import ConnectionPool
from ._run import run, whole
from .errors import (
    AuthenticationError, ConflictError, LimitExceededError, NabedraError,
    NotFoundError, OverloadedError, ProtocolError, QueryError, StorageError, TransportError,
    UnknownOutcomeError, ValidationError,
)
from ._where import on_user_line
from .validation import validate_identifier

if TYPE_CHECKING:
    from ._aio import _AsyncTransport
    from ._plan import Scope
    from .models import Model, Row
    from .query import AsyncQuery, Query
    from .table import AsyncTable, BadRows, Described, FileFormat, Table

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
    'storage_unavailable': 503, 'outcome_unknown': 503, 'interrupted': 410,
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


_LARGE = 64 * 1024
_VALUES = '"values":['


def _encoded(value: dict) -> Generator[None, None, bytes]:
    """A request as JSON. One with many rows is written a column at a time."""
    write = json.JSONEncoder(ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode
    columns = value['payload'].get('values')
    if type(columns) is list and columns and type(columns[0]) is list and len(columns[0]) > 500:
        head = write({**value, 'payload': {**value['payload'], 'values': []}})
        if head.endswith('[]}}'):
            parts = []
            for column in columns:
                parts.append(write(column))
                yield
            return f"{head[:-3]}{','.join(parts)}]}}}}".encode()
    return write(value).encode()


def _read_json(raw: bytes, parse_float: Callable[[str], float] | None = _finite_float) -> Generator[None, None, Any]:
    """Strict JSON. A large result is read a column at a time."""
    text = raw.decode('utf-8')
    decoder = json.JSONDecoder(object_pairs_hook=_unique_object, parse_constant=_invalid_constant, parse_float=parse_float)
    # In JSON this text can only be a key, because inside a string its quotes would have a backslash.
    start = text.find(_VALUES) + len(_VALUES) if len(raw) > _LARGE and _VALUES in text else 0
    if start and text[start] != ']':
        columns, at = [], start
        try:
            while True:
                column, at = decoder.raw_decode(text, at)
                columns.append(column)
                yield
                if text[at] != ',':
                    break
                at += 1
            value = decoder.decode(text[:start] + text[at:])
            for part in (value, value.get('data')):
                if type(part) is dict and part.get('values') == []:
                    part['values'] = columns
                    return value
        except (ValueError, IndexError, AttributeError):
            pass  # Not written as the server does. What follows reads it whole, or says what is wrong.
    return decoder.decode(text)


class _Answer:
    """What is known of a request: if it was sent, and the answer as far as it arrived."""

    __slots__ = ('headers', 'raw', 'sent', 'status')

    def __init__(self) -> None:
        self.sent = False
        self.status: int | None = None
        self.headers: Any = {}
        self.raw = b''


class _Line:
    """What a stream sends its requests over."""

    async def send(self, answer: _Answer, method: str, route: str, body: bytes | None, headers: Mapping[str, str],
                   timeout: float, limit: Callable[[int, Any], int]) -> None:
        """Send one request, once. limit says how many bytes the body may have, or refuses the status and the headers."""
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError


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

    # What stops a wait that the program cancels. Nothing does while the thread is blocked.
    _cancelled: tuple[type[BaseException], ...] = ()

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
        self._open(url, context)

    def _open(self, url: Any, context: ssl.SSLContext) -> None:
        if url.scheme in getproxies():
            # urllib applies the proxy and its bypass rules, one connection per call.
            self._opener = build_opener(_NoRedirect(), HTTPSHandler(context=context))
        else:
            self._opener = ConnectionPool(url.scheme, url.hostname, url.port, context)

    async def _exchange(self, answer: _Answer, method: str, route: str, body: bytes | None, headers: dict[str, str],
                        timeout: float) -> None:
        """Send one request, once, and read its answer. A body over the limit stops one byte after it."""
        request = Request(self._url.removesuffix('/v1/operations') + route, data=body, method=method, headers=headers)
        answer.sent = True
        try:
            response = self._opener.open(request, timeout=timeout)
        except HTTPError as error:
            # HTTPError is also a response stream and must always be closed.
            response = error
        try:
            answer.status, answer.headers = response.status, response.headers
            answer.raw = response.read(_MAX_BODY + 1)
        finally:
            response.close()

    def _line(self) -> _Line:
        from ._stream_transport import _OwnLine

        return _OwnLine(self)

    async def _begin(self) -> None:
        """Wait for a turn to prepare a request."""

    async def _pause(self, seconds: float) -> None:
        time.sleep(seconds)

    async def _finish(self, work: Generator[None, None, _T]) -> _T:
        """Do work that can take long. It yields where others could have a turn."""
        return whole(work)

    async def _load(self, module: str) -> ModuleType:
        """Import a library that the program installed."""
        return importlib.import_module(module)

    async def _together(self, name: str, ask: Callable[[], Coroutine[object, object, _T]]) -> _T:
        """Ask once for what several wait for at the same time."""
        return await ask()

    async def _afterwards(self, work: Coroutine[object, object, None], error: BaseException | None) -> None:
        """Give something back to the server, after this error if there was one."""
        await work

    def close(self) -> None:
        if isinstance(self._opener, ConnectionPool):
            self._opener.close()

    def _require_token(self) -> str:
        if self._token is None:
            raise AuthenticationError('Set NABEDRA_TOKEN or pass token before making a request')
        return self._token

    async def request(self, operation: str, payload: dict, *,
                      decode: Callable[[object], object] | None = None) -> Any:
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
            return await self._change(operation, payload, decode)
        end = None
        for attempt in range(self._read_retries + 1):
            try:
                return await self._request_once(operation, payload, decode=decode)
            except _RETRYABLE_READ_ERRORS:
                delay = random.uniform(0, min(_RETRY_CAP, _RETRY_BASE * 2 ** attempt))
                end = end or time.monotonic() + self._timeout
                if attempt == self._read_retries or time.monotonic() + delay >= end:
                    raise
                await self._pause(delay)
                if time.monotonic() >= end:
                    raise
        raise AssertionError('A read makes at least one attempt')

    async def _change(self, operation: str, payload: dict, decode: Callable[[object], object] | None) -> Any:
        request_id, attempt, stops, end = str(uuid.uuid4()), 0, 0, None
        uncertain: UnknownOutcomeError | None = None
        delay = 0.0
        while True:
            try:
                if attempt:
                    await self._pause(delay)
                return await self._request_once(operation, payload, decode=decode, request_id=request_id)
            except self._cancelled as stopped:
                if uncertain is not None and stopped.__cause__ is None:
                    raise stopped from uncertain
                raise
            except NabedraError as error:
                if error.code == 'interrupted' and error.outcome == 'not_applied':
                    request_id = str(uuid.uuid4())
                    uncertain = None
                elif operation in _LONG_CHANGES and isinstance(error, UnknownOutcomeError):
                    uncertain = error
                elif uncertain is not None and isinstance(error, TransportError):
                    raise uncertain from error
                else:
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

    async def _request_once(self, operation: str, payload: dict, *,
                            decode: Callable[[object], object] | None = None,
                            request_id: str | None = None) -> Any:
        """POST one v0 operation once and return data, or the exact decode(data) result.

        A decoder can be a generator, which yields between two columns of a
        large result. Decoders must validate server data and raise ValidationError,
        LimitExceededError or ProtocolError for invalid results. Those failures
        become ProtocolError for reads and UnknownOutcomeError for mutations.
        Other decoder exceptions propagate as programming errors. The caller handles retries.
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
            body = await self._finish(_encoded({'request_id': request_id, 'operation': operation, 'payload': payload}))
        except (ValueError, TypeError, UnicodeError, RecursionError):
            raise ValidationError('Operation payload must encode as finite UTF-8 JSON') from None
        if len(body) > _MAX_BODY:
            raise LimitExceededError('Encoded request exceeds 8 MiB')
        headers = {
            **self._database_headers,
            'Content-Type': 'application/json',
            'Accept': f'application/json, {_ARROW}' if operation == 'query.collect' else 'application/json',
            'Authorization': 'Bearer ' + self._require_token(),
        }
        mutation = operation in _MUTATIONS
        answer = _Answer()

        def failure(message, *, network=False):
            error_type = UnknownOutcomeError if mutation else (TransportError if network else ProtocolError)
            return error_type(message, request_id=request_id, status_code=answer.status)

        try:
            await self._exchange(answer, 'POST', '/v1/operations', body, headers, self._timeout)
        except self._cancelled as stopped:
            if mutation and answer.sent:
                raise stopped from failure('It was cancelled after it was sent, so it may have been saved')
            raise
        except (OSError, URLError, IncompleteRead):
            # RemoteDisconnected is also an OSError; a lost response is not
            # evidence that the peer sent malformed HTTP.
            raise failure(_LOST_CHANGE if mutation else _LOST_READ, network=True) from None
        except HTTPException:
            raise failure('Malformed HTTP response') from None
        status, raw = answer.status, answer.raw
        content_type = answer.headers.get('Content-Type', '').split(';', 1)[0].strip().lower()
        length = answer.headers.get('Content-Length')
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
            envelope = {'request_id': request_id, 'data': (raw, answer.headers.get('X-Nabedra-Next'))} if arrow else \
                       await self._finish(_read_json(
                           # A result can have millions of numbers, which its decoder checks by column.
                           raw, None if operation == 'query.collect' else _finite_float))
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
                made = decode(data)
                return await self._finish(made) if isinstance(made, GeneratorType) else made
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

    async def _receipt_exchange(self, method: str, suffix: str, body: bytes | None,
                                request_id: str, *, mutation: bool, timeout: float | None = None) -> tuple[int, dict]:
        headers = {
            **self._database_headers,
            'Content-Type': 'application/json', 'Accept': 'application/json',
            'Authorization': 'Bearer ' + self._require_token(),
        }
        answer = _Answer()

        def failure(message, *, network=False):
            kind = UnknownOutcomeError if mutation else (TransportError if network else ProtocolError)
            return kind(message, request_id=request_id, status_code=answer.status)

        try:
            await self._exchange(answer, method, suffix, body, headers,
                                 self._timeout if timeout is None else min(timeout, self._timeout))
        except self._cancelled as stopped:
            if mutation and answer.sent:
                raise stopped from failure('It was cancelled after it was sent, so it may have been accepted')
            raise
        except (OSError, URLError, IncompleteRead):
            raise failure(_LOST_CHANGE if mutation else _LOST_READ, network=True) from None
        except HTTPException:
            raise failure('Malformed HTTP response') from None
        status, raw = answer.status, answer.raw
        content_type = answer.headers.get('Content-Type', '').split(';', 1)[0].strip().lower()
        length = answer.headers.get('Content-Length')
        if len(raw) > _MAX_BODY or content_type != 'application/json':
            raise failure('Invalid receipt response body')
        if length is not None and (not length.isascii() or not length.isdecimal() or int(length) != len(raw)):
            raise failure('Incomplete receipt response body', network=True)
        try:
            value = await self._finish(_read_json(raw))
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

    async def submit(self, operation: str, payload: dict, *, request_id: str | None = None) -> tuple[str, str, str, object, Any]:
        if not isinstance(operation, str) or operation not in _READS | _MUTATIONS:
            raise ValidationError('Unsupported operation')
        if not isinstance(payload, dict):
            raise ValidationError('Operation payload must be a dictionary')
        request_id = _receipt_uuid(request_id) if request_id is not None else str(uuid.uuid4())
        try:
            body = await self._finish(_encoded({'request_id': request_id, 'operation': operation, 'payload': payload}))
        except (ValueError, TypeError, UnicodeError, RecursionError):
            raise ValidationError('Operation payload must encode as finite UTF-8 JSON') from None
        if len(body) > _MAX_BODY:
            raise LimitExceededError('Encoded request exceeds 8 MiB')
        status, value = await self._receipt_exchange('POST', '/v1/requests', body, request_id,
                                                     mutation=operation in _MUTATIONS)
        if status != 202 or set(value) != {'request_id', 'run_id', 'state'} or value['request_id'] != request_id or value['state'] != 'queued':
            kind = UnknownOutcomeError if operation in _MUTATIONS else ProtocolError
            raise kind('Invalid acceptance receipt', request_id=request_id, status_code=status)
        try:
            run_id = _receipt_uuid(value['run_id'], protocol=True)
        except ProtocolError:
            kind = UnknownOutcomeError if operation in _MUTATIONS else ProtocolError
            raise kind('Invalid acceptance run identity', request_id=request_id, status_code=status) from None
        return request_id, run_id, 'queued', None, None

    async def receipt(self, run_id: str, request_id: str, *,
                      timeout: float | None = None) -> tuple[str, str, str, object, Any]:
        run_id, request_id = _receipt_uuid(run_id), _receipt_uuid(request_id)
        status, value = await self._receipt_exchange('GET', f'/v1/requests/{run_id}/{request_id}', None,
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
        return request_id, run_id, value['state'], value['result'], error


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
class _Receipt:
    request_id: str
    run_id: str
    state: str
    result: object
    error: dict[str, object] | None
    _transport: _Transport = field(repr=False, compare=False)

    @property
    def terminal(self) -> bool:
        return self.state in {'succeeded', 'failed', 'abandoned'}

    async def _poll(self, timeout: float | None = None) -> Self:
        return type(self)(*await self._transport.receipt(self.run_id, self.request_id, timeout=timeout), self._transport)

    async def _wait(self, timeout: float, poll_interval: float) -> Self:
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
            await self._transport._pause(min(interval, remaining))
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TransportError('Receipt wait timed out; work remains queued', request_id=self.request_id)
            try:
                receipt = await self._poll(remaining)
                interval = poll_interval
            except _RETRYABLE_READ_ERRORS:
                interval = max(poll_interval, min(_RETRY_CAP, max(_RETRY_BASE, 2 * interval)))
        return receipt


class RequestReceipt(_Receipt):
    """A recoverable queue identity. Polling never submits an operation again."""

    def poll(self) -> RequestReceipt:
        """The receipt as it is now."""
        return run(self._poll())

    def wait(self, *, timeout: float = 30.0, poll_interval: float = 0.05) -> RequestReceipt:
        """Poll until the work ends. After timeout seconds it raises TransportError, and the work goes on."""
        return run(self._wait(timeout, poll_interval))


class AsyncRequestReceipt(_Receipt):
    """A recoverable queue identity. Polling never submits an operation again."""

    async def poll(self) -> AsyncRequestReceipt:
        """The receipt as it is now."""
        return await self._poll()

    async def wait(self, *, timeout: float = 30.0, poll_interval: float = 0.05) -> AsyncRequestReceipt:
        """Poll until the work ends. After timeout seconds it raises TransportError, and the work goes on."""
        return await self._wait(timeout, poll_interval)


class _Database:
    """What Database and AsyncDatabase do. A method that waits is a coroutine here, and each of them runs it in its way."""

    _transport: _Transport
    _receipts: type[Any]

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
        self._transport = self._travel()(url, token, timeout=timeout, ca_file=ca_file, database=database,
                                         read_retries=read_retries)
        self._mode: Literal['olap', 'oltp'] = mode
        self._tables: dict[str, Described] = {}

    @property
    def mode(self) -> Literal['olap', 'oltp']:
        """Requested workload preference. The server selects the engine."""
        return self._mode

    @staticmethod
    def _travel() -> type[_Transport]:
        return _Transport

    @staticmethod
    def _kinds() -> tuple[type[Any], type[Any]]:
        """The classes of a table and of a query."""
        raise NotImplementedError

    async def _submit(self, operation: str, payload: dict[str, object], request_id: str | None) -> Any:
        return self._receipts(*await self._transport.submit(operation, payload, request_id=request_id), self._transport)

    async def _receipt(self, run_id: str, request_id: str) -> Any:
        return self._receipts(*await self._transport.receipt(run_id, request_id), self._transport)

    # Tables

    def _table(self, model: object) -> Any:
        """The table of a model, or for a name a coroutine that asks the server for its columns."""
        from .models import Model, Row
        from .table import model_scope

        table, _ = self._kinds()
        if isinstance(model, str):
            async def named(name: str) -> Any:
                described = (await self._describe(name, fresh=True))[0]
                return self._start(table, described, described.scope, Row)

            return named(validate_identifier(model))
        if not isinstance(model, type) or not issubclass(model, Model):
            raise QueryError("table() takes a model or the name of a table. Write db.table(Order).")
        if model.__table__ is None:
            raise QueryError(f"{model.__name__} is the shape of an answer, not a table. Write "
                             f'class {model.__name__}(Model, table="...", key="...").')
        return self._start(table, model, model_scope(model), model)

    def _start(self, kind: type[Any], source: object, scope: object, shape: type[object]) -> Any:
        made: Any = object.__new__(kind)
        made._db, made._source, made._steps, made._scope, made._shape = self, source, (), scope, shape
        return made

    def _create_table(self, model: type[Any]) -> Coroutine[object, object, Any]:
        from .models import Model
        from .table import described, wire_columns

        if isinstance(model, str):
            raise QueryError("create_table() takes a model, not a name. Write db.create_table(Order).")
        table = self._table(model)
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
                                 f'int, float and bool. Write {column}: Column[str], or open {type(self).__name__}(url, mode="olap").')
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

        async def create() -> Any:
            self._tables[name] = cast('Described', await self._send('table.create', {
                'name': name, 'columns': columns, 'key': model.__key__, 'format': 'parquet'}, created))
            return table

        return create()

    def _read(self, path: str, model: type[object] | None, format: str | None, bad_rows: str) -> Any:
        """A query over files, or without a model a coroutine that asks the server for their columns."""
        from ._plan import VALUE, Scope, Slot
        from ._types import TEXT
        from .models import Model, Row
        from .table import bad_rows_option, file_format, model_scope, read_types

        if self._mode == 'oltp':
            raise QueryError(f'read() needs an OLAP database. Write {type(self).__name__}(url, mode="olap").')
        kind, bad = file_format(path, format), bad_rows_option(bad_rows)

        def over(scope: Scope) -> Any:
            source = {'files': path, 'format': kind, 'columns': {
                slot.name: slot.type.wire + ('?' if slot.empty is not None else '') for slot in scope.slots}, 'bad_rows': bad}
            if bad == 'keep':
                if 'bad_row' in scope.named:
                    raise QueryError('bad_rows="keep" adds a column "bad_row", and these files already have one. '
                                     'Write bad_rows="skip".')
                scope = Scope((*scope.slots, Slot('bad_row', TEXT, VALUE)), scope.typed)
            return self._start(self._kinds()[1], source, scope, Row if model is None or bad == 'keep' else model)

        if model is None:
            def columns_of(data: object) -> Scope:
                if type(data) is not dict or data.keys() != {'columns'}:
                    raise ProtocolError('The server sent files without their columns')
                return Scope(read_types(data['columns']), {})

            async def described() -> Any:
                return over(cast(Scope, await self._send('files.describe', {'files': path, 'format': kind}, columns_of)))

            return described()
        if not isinstance(model, type) or not issubclass(model, Model):
            raise QueryError('read() takes a model after the path. Write db.read("s3://bucket/orders/*.parquet", Order).')
        return over(model_scope(model, empty=bad == 'keep'))

    # What tables and queries use

    async def _describe(self, name: str, *, fresh: bool = False) -> tuple[Described, bool]:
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

        async def ask() -> Described:
            found = self._tables[name] = cast('Described', await self._send('table.describe', {'name': name}, named))
            return found

        return await (ask() if fresh else self._transport._together(name, ask)), False

    def _forget(self) -> None:
        self._tables = {}

    async def _resolve(self, source: object) -> tuple[dict[str, object], bool]:
        """The "from" of a plan, and whether the table was already known. Positions count in its columns."""
        from .table import Described, matched

        if isinstance(source, dict):
            return source, False
        if isinstance(source, Described):
            return {'table': source.id, 'columns': list(source.scope.named)}, False
        model = cast('type[Model]', source)
        table, known = await self._describe(cast(str, model.__table__))
        matched(model, table)
        return {'table': table.id, 'columns': list(model.__columns__)}, known

    async def _send(self, operation: str, payload: dict[str, object], decode: object) -> object:
        return await self._transport.request(operation, payload, decode=decode)  # type: ignore[arg-type]

    async def _table_by_id(self, table_id: str) -> Any:
        from .models import Row
        from .table import described

        table_id = _table_uuid(table_id)

        def identified(data: object) -> Described:
            found = described(data)
            if found.id != table_id:
                raise ProtocolError('Described table ID does not match requested ID')
            return found

        found = cast('Described', await self._send('table.describe_id', {'table_id': table_id}, identified))
        return self._start(self._kinds()[0], found, found.scope, Row)

    @staticmethod
    def _page_size(value: object) -> int:
        if type(value) is not int or not 1 <= value <= _MAX_TABLE_PAGE_SIZE:
            raise ValidationError('Table page size must be an integer from 1 to 1000')
        return value

    async def _membership_page(self, limit: int, after: _MembershipPage | None = None,
                               last_name: str | None = None) -> _MembershipPage:
        """The first page, or the one after another."""
        cursor = None
        if after is not None:
            entries, cursor = after
            last_name = entries[-1].name if entries else last_name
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

        return cast(_MembershipPage, await self._transport.request('table.list_page', payload, decode=decode))

    async def _all_tables(self) -> list[Any]:
        try:
            page = await self._membership_page(_TABLE_PAGE_SIZE)
        except NabedraError as error:
            if error.code == 'unsupported_operation':
                return await self._legacy_tables()
            raise

        tables: list[Any] = []
        last_name = None
        while True:
            for entry in page[0]:
                last_name = entry.name
                try:
                    table = await self._table_by_id(entry.table_id)
                except NotFoundError:
                    continue
                if table.name != entry.name:
                    raise ProtocolError('Described table name does not match captured membership')
                tables.append(table)
            if page[1] is None:
                return tables
            page = await self._membership_page(_TABLE_PAGE_SIZE, page, last_name)

    async def _legacy_tables(self) -> list[Any]:
        from .models import Row
        from .table import described

        def list_result(data: object) -> list[Any]:
            if type(data) is not list:
                raise ProtocolError('Expected a table descriptor list')
            found = [described(item) for item in data]
            names = [table.name for table in found]
            if names != sorted(names) or len(set(names)) != len(names) or len({table.id for table in found}) != len(found):
                raise ProtocolError('Table list must have sorted unique names and unique IDs')
            return [self._start(self._kinds()[0], table, table.scope, Row) for table in found]

        return cast('list[Any]', await self._send('table.list', {}, list_result))


class Database(_Database):
    """Synchronous table operations through the server API.

    Mode records the workload preference. The server selects the engine.
    Construction performs no network I/O. Authentication uses
    an explicit token or NABEDRA_TOKEN and is required when an operation starts.
    """

    _receipts = RequestReceipt

    @staticmethod
    def _kinds() -> tuple[type[Any], type[Any]]:
        from .query import Query
        from .table import Table

        return Table, Query

    def submit(self, operation: str, payload: dict[str, object], *, request_id: str | None = None) -> RequestReceipt:
        """Accept one operation and return its stable queue identity."""
        return cast(RequestReceipt, run(self._submit(operation, payload, request_id)))

    def receipt(self, run_id: str, request_id: str) -> RequestReceipt:
        """Reconnect to an accepted request using the same database credentials."""
        return cast(RequestReceipt, run(self._receipt(run_id, request_id)))

    @overload
    def table(self, model: type[_S], /) -> Table[_S]: ...
    @overload
    def table(self, model: str, /) -> Table[Row]: ...
    def table(self, model: object, /) -> object:
        """The table of a model, to ask questions or to change it. Nothing is sent yet.

        With the name of a table instead, the server is asked for its columns at once.
        """
        found = self._table(model)
        return run(found) if isinstance(model, str) else found

    def create_table(self, model: type[_S], /) -> Table[_S]:
        """Create the table of a model."""
        return cast('Table[_S]', run(self._create_table(model)))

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
        found = self._read(path, model, format, bad_rows)
        return run(found) if model is None else found

    def table_by_id(self, table_id: str) -> Table[Row]:
        """An exact table by its identity, also when its name is used again."""
        return cast('Table[Row]', run(self._table_by_id(table_id)))

    def table_memberships(self, *, page_size: int = _TABLE_PAGE_SIZE) -> Iterator[TableMembership]:
        """Yield sorted OLAP names and IDs from one snapshot, a page at a time."""
        page = run(self._membership_page(self._page_size(page_size)))
        last_name = None
        while True:
            yield from page[0]
            if page[1] is None:
                return
            last_name = page[0][-1].name if page[0] else last_name
            page = run(self._membership_page(page_size, page, last_name))

    def tables(self) -> list[Table[Row]]:
        """Load live descriptors for captured memberships, sorted by name."""
        return run(self._all_tables())

    def close(self) -> None:
        """Close idle pooled connections. The database stays usable and reconnects as needed."""
        self._transport.close()

    def __enter__(self) -> Database:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


class AsyncDatabase(_Database):
    """Database for programs with asyncio. The names are the same, and what waits for the server is awaited.

    Models, columns and the steps of a query are the same objects, and building a query needs no await. Requests at once
    share up to 24 connections. A task that is cancelled stops waiting at once, and the database stays usable.
    """

    _transport: _AsyncTransport
    _receipts = AsyncRequestReceipt

    @staticmethod
    def _travel() -> type[_Transport]:
        from ._aio import _AsyncTransport

        return _AsyncTransport

    @staticmethod
    def _kinds() -> tuple[type[Any], type[Any]]:
        from .query import AsyncQuery
        from .table import AsyncTable

        return AsyncTable, AsyncQuery

    async def submit(self, operation: str, payload: dict[str, object], *,
                     request_id: str | None = None) -> AsyncRequestReceipt:
        """Accept one operation and return its stable queue identity."""
        return cast(AsyncRequestReceipt, await self._submit(operation, payload, request_id))

    async def receipt(self, run_id: str, request_id: str) -> AsyncRequestReceipt:
        """Reconnect to an accepted request using the same database credentials."""
        return cast(AsyncRequestReceipt, await self._receipt(run_id, request_id))

    @overload
    def table(self, model: type[_S], /) -> AsyncTable[_S]: ...
    @overload
    def table(self, model: str, /) -> Coroutine[object, object, AsyncTable[Row]]: ...
    def table(self, model: object, /) -> object:
        """The table of a model, to ask questions or to change it. Nothing is sent yet.

        With the name of a table instead, the server is asked for its columns: await db.table("orders").
        """
        return self._table(model)

    def create_table(self, model: type[_S], /) -> Coroutine[object, object, AsyncTable[_S]]:
        """Create the table of a model."""
        return self._create_table(model)

    @overload
    def read(self, path: str, model: type[_S], /, *, format: FileFormat | None = None,
             bad_rows: Literal['stop', 'skip'] = 'stop') -> AsyncQuery[_S]: ...
    @overload
    def read(self, path: str, model: type[object], /, *, format: FileFormat | None = None,
             bad_rows: BadRows = 'stop') -> AsyncQuery[Row]: ...
    @overload
    def read(self, path: str, model: None = None, /, *, format: FileFormat | None = None,
             bad_rows: BadRows = 'stop') -> Coroutine[object, object, AsyncQuery[Row]]: ...
    def read(self, path: str, model: type[object] | None = None, /, *, format: str | None = None,
             bad_rows: str = 'stop') -> object:
        """Ask questions to files in a bucket, by pattern: db.read("s3://raw/orders/*.parquet", Order).

        Without a model the server looks at the files and says which columns they have: await db.read(path). A bad row
        stops the query, or bad_rows="skip" leaves it out, or bad_rows="keep" has its text in the column bad_row.
        """
        return self._read(path, model, format, bad_rows)

    async def table_by_id(self, table_id: str) -> AsyncTable[Row]:
        """An exact table by its identity, also when its name is used again."""
        return cast('AsyncTable[Row]', await self._table_by_id(table_id))

    async def table_memberships(self, *, page_size: int = _TABLE_PAGE_SIZE) -> AsyncIterator[TableMembership]:
        """Yield sorted OLAP names and IDs from one snapshot, a page at a time."""
        page = await self._membership_page(self._page_size(page_size))
        last_name = None
        while True:
            for entry in page[0]:
                yield entry
            if page[1] is None:
                return
            last_name = page[0][-1].name if page[0] else last_name
            page = await self._membership_page(page_size, page, last_name)

    async def tables(self) -> list[AsyncTable[Row]]:
        """Load live descriptors for captured memberships, sorted by name."""
        return await self._all_tables()

    async def close(self) -> None:
        """Close idle pooled connections. The database stays usable and reconnects as needed."""
        await self._transport.end()

    async def __aenter__(self) -> AsyncDatabase:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()


if not TYPE_CHECKING:
    for _kind in (Database, AsyncDatabase):
        for _name in ('table', 'create_table', 'read'):
            setattr(_kind, _name, on_user_line(getattr(_kind, _name)))

# Convenience alias within the nabedra package.
DB = Database
