"""How the requests of AsyncDatabase travel: HTTP/1.1 connections of an asyncio loop, shared by all its tasks.

The bytes of an answer are read here and nowhere else. What they mean is in client.py, the same as for Database.
"""
from __future__ import annotations

import asyncio
from base64 import b64encode
from collections import deque
from collections.abc import Callable, Coroutine, Generator, Mapping
from http import HTTPStatus
from http.client import BadStatusLine, HTTPException, IncompleteRead, LineTooLong, RemoteDisconnected
import importlib
import re
import ssl
import sys
import time
from types import ModuleType
from typing import Any, TypeVar
from urllib.parse import unquote, urlsplit
from urllib.request import getproxies, proxy_bypass

from .client import _MAX_BODY, _Answer, _Line, _Transport
from .errors import TransportError

_T = TypeVar("_T")
# A machine takes 64 requests at once from all its programs, and drops connections when more than 24 begin together.
MAX_CONNECTIONS = 24
# What stays open without work, as in _http_pool.py, and after how long the others go.
KEPT_IDLE = 4
KEPT_SECONDS = 25.0
SPARE_SECONDS = 1.0
# How many requests are prepared, or answers read, in one turn of the loop. Each takes a few tenths of a millisecond.
TURN_REQUESTS = 8
# Other tasks get a turn after this long. 10,000 rows take longer to read.
_TURN = 0.002
_LINE = 65_536
_HEAD_END = re.compile(rb"\r?\n\r?\n")


class Headers:
    """The headers of an answer, by name in any case."""

    __slots__ = ("_all",)

    def __init__(self, lines: list[str]) -> None:
        self._all: dict[str, list[str]] = {}
        for line in lines:
            name, colon, value = line.partition(":")
            if not colon or not name or name != name.strip():
                raise HTTPException("Malformed header")
            self._all.setdefault(name.lower(), []).append(value.strip())

    def get(self, name: str, default: Any = None) -> Any:
        found = self._all.get(name.lower())
        return default if found is None else found[0]

    def get_all(self, name: str, default: Any = None) -> Any:
        return self._all.get(name.lower(), default)



def _reading(answer: _Answer, limit: Callable[[int, Any], int]) -> Generator[None, bytes, bool]:
    """Read one answer from the bytes sent in, b"" at the end of the connection. Gives whether it can take another request."""
    data = bytearray()

    def more(got: bytes, lost: Exception) -> None:
        if not got:
            raise lost
        data.extend(got)

    while True:
        while (end := _HEAD_END.search(data)) is None:
            if len(data) > _LINE:
                raise LineTooLong("header")
            more((yield), IncompleteRead(b"") if data else RemoteDisconnected("The server closed the connection"))
        first, *lines = data[:end.start()].decode("latin-1").splitlines()
        del data[:end.end()]
        found = re.fullmatch(r"HTTP/1\.([01]) +([1-9][0-9]{2})(?: .*)?", first)
        if found is None or any(len(line) > _LINE for line in lines) or len(lines) > 100:
            raise BadStatusLine(first[:100])
        answer.status, answer.headers = int(found[2]), Headers(lines)
        if answer.status >= HTTPStatus.OK:
            break
    status, headers = answer.status, answer.headers
    says = headers.get("Connection", "").lower()
    keep = "close" not in says and (found[1] == "1" or "keep-alive" in says)
    most = limit(status, headers)
    if most < 0:
        return True  # The tunnel of a proxy begins here.
    if status in (HTTPStatus.NO_CONTENT, HTTPStatus.NOT_MODIFIED):
        return keep and not data
    if headers.get("Transfer-Encoding", "").strip().lower() == "chunked":
        body = bytearray()
        while True:
            while (at := data.find(b"\r\n")) < 0:
                if len(data) > _LINE:
                    raise LineTooLong("chunk size")
                more((yield), IncompleteRead(bytes(body)))
            head = re.fullmatch(rb"([0-9a-fA-F]{1,16})[ \t]*(?:;.*)?", data[:at])
            if head is None:
                raise IncompleteRead(bytes(body))
            need = int(head[1], 16)
            del data[:at + 2]
            if need == 0:
                break
            if len(body) + need > most:
                answer.raw = bytes(body) + b"\0" * (most + 1 - len(body))
                return False
            while len(data) < need + 2:
                more((yield), IncompleteRead(bytes(body)))
            if data[need:need + 2] != b"\r\n":
                raise IncompleteRead(bytes(body))
            body += data[:need]
            del data[:need + 2]
        # Headers can follow the last chunk. An empty line ends them.
        while (at := data.find(b"\r\n")) != 0:
            if at > 0:
                del data[:at + 2]
            elif len(data) > _LINE:
                raise HTTPException("The headers after the answer are too long")
            else:
                more((yield), IncompleteRead(bytes(body)))
        answer.raw = bytes(body)
        return keep and len(data) == 2
    length = headers.get("Content-Length")
    if length is not None and not (length.isascii() and length.isdecimal()):
        return False  # client.py says what is wrong with it.
    size = most + 1 if length is None else min(int(length), most + 1)
    while len(data) < size:
        got = yield
        if not got:
            break
        data.extend(got)
    answer.raw = bytes(data[:size])
    return keep and length is not None and len(data) == int(length)


class _Connection(asyncio.Protocol):
    """One connection, which one request has at a time."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._transport: asyncio.Transport | None = None
        self._reading: Generator[None, bytes, bool] | None = None
        self._done: asyncio.Future[bool] | None = None
        self._heard = 0.0
        self._unsent = 0
        self.closed: asyncio.Future[None] = loop.create_future()

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self._transport = transport  # type: ignore[assignment]

    def data_received(self, data: bytes) -> None:
        self._heard = self._loop.time()
        self._more(data)

    def eof_received(self) -> None:
        self._more(b"")

    def connection_lost(self, error: Exception | None) -> None:
        self._more(b"")
        if not self.closed.done():
            self.closed.set_result(None)

    def _more(self, data: bytes) -> None:
        reading, done = self._reading, self._done
        if reading is None or done is None or done.done():
            # Nobody asked for this, so nobody may take it for an answer.
            self.end()
            return
        try:
            reading.send(data)
        except StopIteration as end:
            done.set_result(end.value)
        except Exception as error:
            done.set_exception(error)

    @property
    def usable(self) -> bool:
        return self._transport is not None and not self._transport.is_closing()

    def end(self) -> None:
        if self._transport is not None:
            self._transport.abort()

    async def exchange(self, answer: _Answer, request: bytes, limit: Callable[[int, Any], int], timeout: float) -> bool:
        """Send a request and read its answer. Gives whether the connection can take another one.

        As on a blocking socket, the time counts from the last bytes that went or came.
        """
        transport = self._transport
        assert transport is not None
        done = self._done = self._loop.create_future()
        self._reading = _reading(answer, limit)
        next(self._reading)
        self._heard = self._loop.time()
        answer.sent = True
        transport.write(request)
        self._unsent = transport.get_write_buffer_size()
        timer = self._loop.call_later(timeout, self._late, timeout)
        self._timer = timer
        try:
            keep = await done
        except BaseException:
            self.end()
            raise
        finally:
            self._timer.cancel()
            self._reading = self._done = None
        if keep and transport.get_write_buffer_size() == 0 and self.usable:
            return True
        self.end()
        return False

    def _late(self, timeout: float) -> None:
        transport, done = self._transport, self._done
        if transport is None or done is None or done.done():
            return
        unsent = transport.get_write_buffer_size()
        if unsent < self._unsent:
            self._unsent, self._heard = unsent, self._loop.time()
        left = self._heard + timeout - self._loop.time()
        if left > 0:
            self._timer = self._loop.call_later(left, self._late, timeout)
        else:
            done.set_exception(TimeoutError())


class _Shared:
    """The connections of one loop, and what its tasks wait for together."""

    def __init__(self, loop: asyncio.AbstractEventLoop, connect: Callable[[asyncio.AbstractEventLoop], Coroutine[object, object, _Connection]]) -> None:
        self._loop = loop
        self._connect = connect
        self._open = 0
        self._idle: list[tuple[_Connection, float]] = []
        # Each one gets a connection, or None when it may open one.
        self._waiting: deque[asyncio.Future[_Connection | None]] = deque()
        self._sweep: asyncio.TimerHandle | None = None
        self.asked: dict[str, tuple[asyncio.Task[Any], list[None]]] = {}
        self.long = asyncio.Lock()
        self._started = 0
        # What waits for a turn: answers to read, which go first, and requests to prepare.
        self._answered: deque[asyncio.Future[None]] = deque()
        self._starting: deque[asyncio.Future[None]] = deque()
        self.last: set[asyncio.Task[None]] = set()

    async def start(self, answered: bool = False) -> None:
        """Thousands of requests at once are prepared, and their answers read, in several turns of the loop, so that the
        other tasks go on."""
        if self._started == 0:
            self._loop.call_soon(self._more)
        if self._started < TURN_REQUESTS:
            self._started += 1
            return
        turn = self._loop.create_future()
        (self._answered if answered else self._starting).append(turn)
        await turn

    def _more(self) -> None:
        self._started = 0
        while (waiting := self._answered or self._starting) and self._started < TURN_REQUESTS:
            turn = waiting.popleft()
            if not turn.done():
                turn.set_result(None)
                self._started += 1
        if self._started:
            self._loop.call_soon(self._more)

    async def take(self, timeout: float) -> _Connection:
        while self._idle:
            connection, since = self._idle.pop()
            if connection.usable and self._loop.time() - since < KEPT_SECONDS:
                return connection
            connection.end()
            self._open -= 1
        if self._open < MAX_CONNECTIONS:
            self._open += 1
        else:
            given = await self._turn(timeout)
            if given is not None and given.usable:
                return given
        try:
            async with asyncio.timeout(timeout):
                return await self._connect(self._loop)
        except BaseException:
            self._gone()
            raise

    async def _turn(self, timeout: float) -> _Connection | None:
        turn: asyncio.Future[_Connection | None] = self._loop.create_future()
        self._waiting.append(turn)
        try:
            async with asyncio.timeout(timeout):
                return await turn
        except BaseException as error:
            if turn.done() and not turn.cancelled():
                # It came at the same moment, so it goes to the next one.
                given = turn.result()
                if given is None:
                    self._gone()
                else:
                    self.give(given, True)
            else:
                turn.cancel()
            if isinstance(error, TimeoutError):
                raise TransportError(f"Nothing was sent. All {MAX_CONNECTIONS} connections were busy for {timeout:g} seconds. "
                                     "Ask for less at once, or open the database with a longer timeout=",
                                     outcome="not_applied") from None
            raise

    def _next(self) -> asyncio.Future[_Connection | None] | None:
        while self._waiting:
            turn = self._waiting.popleft()
            if not turn.done():
                return turn
        return None

    def _gone(self) -> None:
        """A connection ended. The first that waits may open another."""
        turn = self._next()
        if turn is None:
            self._open -= 1
        else:
            turn.set_result(None)

    def give(self, connection: _Connection, keep: bool) -> None:
        """Take a connection back after its request."""
        if not keep or not connection.usable:
            connection.end()
            self._gone()
            return
        turn = self._next()
        if turn is not None:
            turn.set_result(connection)
            return
        self._idle.append((connection, self._loop.time()))
        if self._sweep is None:
            self._sweep = self._loop.call_later(SPARE_SECONDS, self._tidy)

    def _tidy(self) -> None:
        """Close what had no work for a while, the oldest first."""
        now, kept = self._loop.time(), []
        for at, (connection, since) in enumerate(self._idle):
            spare = len(self._idle) - at > KEPT_IDLE
            if connection.usable and now - since < (SPARE_SECONDS if spare else KEPT_SECONDS):
                kept.append((connection, since))
            else:
                connection.end()
                self._open -= 1
        self._idle = kept
        self._sweep = self._loop.call_later(SPARE_SECONDS, self._tidy) if kept else None

    async def end(self) -> None:
        if self.last:
            await asyncio.wait(self.last, timeout=SPARE_SECONDS)
        idle, self._idle = self._idle, []
        if self._sweep is not None:
            self._sweep.cancel()
            self._sweep = None
        for connection, _ in idle:
            connection.end()
            self._open -= 1
        if idle:
            await asyncio.wait([connection.closed for connection, _ in idle], timeout=SPARE_SECONDS)


class _SharedLine(_Line):
    """What a stream sends goes over the same connections as everything else."""

    def __init__(self, transport: _AsyncTransport) -> None:
        self._transport = transport

    async def send(self, *asked: Any) -> None:
        await self._transport.send(*asked)

    def close(self) -> None:
        pass


class _AsyncTransport(_Transport):
    """The transport of client.py for an event loop."""

    _cancelled = (asyncio.CancelledError,)

    def _open(self, url: Any, context: ssl.SSLContext) -> None:
        self._secure = url.scheme == "https"
        self._host = url.hostname
        self._port = url.port or (443 if self._secure else 80)
        named = f"[{self._host}]" if ":" in self._host else self._host
        self._authority = named if url.port in (None, 443 if self._secure else 80) else f"{named}:{url.port}"
        self._prefix = url.path.rstrip("/")
        proxy = getproxies().get(url.scheme)
        self._proxy = None if proxy is None or proxy_bypass(self._host) else urlsplit(proxy if "//" in proxy else "//" + proxy)
        # A program can have several loops, one after the other or in several threads, and a connection belongs to one.
        self._loops: dict[asyncio.AbstractEventLoop, _Shared] = {}

    def _here(self) -> _Shared:
        loop = asyncio.get_running_loop()
        found = self._loops.get(loop)
        if found is None:
            for other in list(self._loops):
                if other.is_closed():
                    self._loops.pop(other, None)
            found = self._loops[loop] = _Shared(loop, self._connect)
        return found

    async def _connect(self, loop: asyncio.AbstractEventLoop) -> _Connection:
        def made() -> _Connection:
            return _Connection(loop)

        secure = {"ssl": self._tls_context, "server_hostname": self._host} if self._secure else {}
        proxy = self._proxy
        if proxy is None:
            _, connection = await loop.create_connection(made, self._host, self._port, **secure)
            return connection
        transport, connection = await loop.create_connection(made, proxy.hostname or "", proxy.port or 80)
        if not self._secure:
            return connection
        try:
            asked = f"CONNECT {self._host}:{self._port} HTTP/1.1\r\nHost: {self._host}:{self._port}\r\n{self._proxy_login()}\r\n"
            answer = _Answer()
            await connection.exchange(answer, asked.encode("latin-1"), lambda status, headers: -1, self._timeout)
            if answer.status != HTTPStatus.OK:
                raise OSError(f"The proxy answered {answer.status}")
            made_secure = await loop.start_tls(transport, connection, self._tls_context, server_hostname=self._host)
            assert made_secure is not None
            connection.connection_made(made_secure)
        except BaseException:
            transport.abort()
            raise
        return connection

    def _proxy_login(self) -> str:
        user = self._proxy
        if user is None or user.username is None:
            return ""
        login = b64encode(f"{unquote(user.username)}:{unquote(user.password or '')}".encode()).decode()
        return f"Proxy-Authorization: Basic {login}\r\n"

    async def send(self, answer: _Answer, method: str, route: str, body: bytes | None, headers: Mapping[str, str],
                   timeout: float, limit: Callable[[int, Any], int]) -> None:
        """One request over a shared connection."""
        target, login = self._prefix + route, ""
        if self._proxy is not None and not self._secure:
            target, login = f"http://{self._authority}{target}", self._proxy_login()
        lines = "".join(f"{name}: {value}\r\n" for name, value in headers.items())
        size = "" if body is None and method == "GET" else f"Content-Length: {len(body or b'')}\r\n"
        head = f"{method} {target} HTTP/1.1\r\nHost: {self._authority}\r\n{login}{lines}{size}\r\n".encode("latin-1")
        shared = self._here()
        connection = await shared.take(timeout)
        keep = False
        try:
            keep = await connection.exchange(answer, head + body if body else head, limit, timeout)
        finally:
            shared.give(connection, keep)

    async def _exchange(self, answer: _Answer, method: str, route: str, body: bytes | None, headers: dict[str, str],
                        timeout: float) -> None:
        await self.send(answer, method, route, body, {**headers, "Accept-Encoding": "identity"}, timeout,
                        lambda status, headers: _MAX_BODY)
        await self._here().start(answered=True)

    def _line(self) -> _Line:
        return _SharedLine(self)

    async def _begin(self) -> None:
        await self._here().start()

    async def _pause(self, seconds: float) -> None:
        await asyncio.sleep(seconds)

    async def _finish(self, work: Generator[None, None, _T]) -> _T:
        began = time.perf_counter()
        try:
            while time.perf_counter() - began < _TURN:
                next(work)
            # One at a time, so that the other tasks wait for one piece of work and not for one of each answer.
            async with self._here().long:
                while True:
                    await asyncio.sleep(0)
                    next(work)
        except StopIteration as done:
            return done.value  # type: ignore[no-any-return]

    async def _load(self, module: str) -> ModuleType:
        # Reading pandas from disk takes a second, and only the first time.
        return sys.modules.get(module) or await asyncio.to_thread(importlib.import_module, module)

    async def _together(self, name: str, ask: Callable[[], Coroutine[object, object, _T]]) -> _T:
        asked = self._here().asked
        found = asked.get(name)
        if found is None:
            found = asked[name] = (asyncio.create_task(ask()), [])
        task, waiting = found
        waiting.append(None)
        try:
            return await asyncio.shield(task)  # type: ignore[no-any-return]
        finally:
            waiting.pop()
            if not waiting:
                if asked.get(name) is found:
                    del asked[name]
                task.cancel()

    async def _afterwards(self, work: Coroutine[object, object, None], error: BaseException | None) -> None:
        if not isinstance(error, asyncio.CancelledError | GeneratorExit):
            await work
            return
        # Who is cancelled doesn't wait for this.
        last = self._here().last
        task = asyncio.create_task(work)
        # The program may end before the server answers. The server then takes back by itself what the stream had.
        task._log_destroy_pending = False  # type: ignore[attr-defined]
        last.add(task)
        task.add_done_callback(last.discard)

    async def end(self) -> None:
        """Close the idle connections of this loop."""
        shared = self._loops.get(asyncio.get_running_loop())
        if shared is not None:
            await shared.end()
