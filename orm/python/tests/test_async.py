"""AsyncDatabase: the programs of the other files again, and what only a program with an event loop does."""
from __future__ import annotations

import asyncio
import importlib.util
import inspect
import threading
import time
from typing import Any
import unittest
from unittest.mock import patch

from local_server import LocalServer, result, table
from test_streaming import Example, Reply, StreamFixture

import nabedra
from nabedra import _aio, client
from nabedra import (
    AsyncBatchStream, AsyncDatabase, AsyncQuery, AsyncRequestReceipt, AsyncStreamSnapshot, AsyncTable, Column, Database, Model,
    QueryError, TransportError, UnknownOutcomeError,
)

LOOP = asyncio.new_event_loop()
unittest.addModuleCleanup(LOOP.close)
WAITED = (AsyncDatabase, AsyncTable, AsyncQuery, AsyncBatchStream, AsyncStreamSnapshot, AsyncRequestReceipt)


def bare(value: Any) -> Any:
    return object.__getattribute__(value, "inner") if type(value) is Waited else value


def waited(value: Any) -> Any:
    """The answer of a call, waited for where it has to be."""
    if inspect.iscoroutine(value):
        value = LOOP.run_until_complete(value)
    if isinstance(value, list):
        return [waited(each) for each in value]
    if isinstance(value, WAITED):
        return Waited(value)
    return through(value) if hasattr(value, "__anext__") else value


def through(rows: Any) -> Any:
    while True:
        try:
            row = LOOP.run_until_complete(rows.__anext__())
        except StopAsyncIteration:
            return
        yield row


class Waited:
    """An object of AsyncDatabase, for a program that was written for the one of Database."""

    def __init__(self, inner: Any) -> None:
        object.__setattr__(self, "inner", inner)

    def __getattribute__(self, name: str) -> Any:
        if name == "__class__":  # What isinstance() asks for.
            return getattr(nabedra, type(bare(self)).__name__.removeprefix("Async"))
        found = getattr(object.__getattribute__(self, "inner"), name)
        if not callable(found) or name.startswith("_"):
            return found
        return lambda *args, **named: waited(found(*map(bare, args), **{key: bare(value) for key, value in named.items()}))

    def __iter__(self) -> Any:
        return through(bare(self).__aiter__())

    def __next__(self) -> Any:
        try:
            return LOOP.run_until_complete(bare(self).__anext__())
        except StopAsyncIteration:
            raise StopIteration from None

    def __enter__(self) -> Any:
        return waited(bare(self).__aenter__())

    def __exit__(self, *why: Any) -> Any:
        return waited(bare(self).__aexit__(*why))

    def __bool__(self) -> bool:
        return bool(bare(self))

    def __eq__(self, other: object) -> bool:
        return bool(bare(self) == bare(other))


def database(*args: Any, **named: Any) -> Any:
    return Waited(AsyncDatabase(*args, **named))


def again(module: Any, case: type[unittest.TestCase]) -> type[unittest.TestCase]:
    class Again(case):  # type: ignore[misc, valid-type]
        def setUp(self) -> None:
            for where in {module, importlib.import_module("local_server"), nabedra}:
                if hasattr(where, "Database"):
                    change = patch.object(where, "Database", database)
                    change.start()
                    self.addCleanup(change.stop)
            if "backoff" in self._testMethodName:  # It makes time.sleep() slow, so this one waits with it.
                change = patch.object(_aio._AsyncTransport, "_pause", client._Transport._pause)
                change.start()
                self.addCleanup(change.stop)
            super().setUp()

    Again.__name__ = Again.__qualname__ = f"{module.__name__}_{case.__name__}"
    return Again


for name in ("test_orm_journey", "test_streaming", "test_receipts", "test_read_outcomes", "test_client_api"):
    program = importlib.import_module(name)
    for case in list(vars(program).values()):
        if isinstance(case, type) and issubclass(case, unittest.TestCase) and case.__module__ == name:
            made = again(program, case)
            globals()[made.__name__] = made
del case, made


class User(Model, table="users", key="id"):
    id: Column[int]
    name: Column[str]


COLUMNS = [["id", "int"], ["name", "text"]]


def loops() -> list[Any]:
    """The loop of Python, and uvloop where it is installed."""
    if importlib.util.find_spec("uvloop") is None:
        return [asyncio.new_event_loop]
    import uvloop

    return [asyncio.new_event_loop, uvloop.new_event_loop]


class WithALoop(unittest.TestCase):
    def setUp(self) -> None:
        self.lock, self.busy, self.most = threading.Lock(), 0, 0
        self.go = threading.Event()
        self.go.set()
        self.server = LocalServer(self.answer)
        self.addCleanup(self.server.close)
        self.addCleanup(self.go.set)
        self.url = f"http://127.0.0.1:{self.server.http.server_port}"

    def answer(self, operation: str, payload: Any) -> Any:
        if operation == "table.describe":
            return table("users", COLUMNS)
        with self.lock:
            self.busy += 1
            self.most = max(self.most, self.busy)
        time.sleep(0.005)
        self.go.wait(20)
        with self.lock:
            self.busy -= 1
        if operation == "table.get":
            return {"id": payload["key"], "name": f"n{payload['key']}"}
        if operation == "query.collect":
            return result(COLUMNS, list(range(10_000)), ["name"] * 10_000)
        return 1 if operation == "table.insert_many" else None

    def each_loop(self, program: Any, **options: Any) -> None:
        async def main() -> None:
            async with AsyncDatabase(self.url, "test", mode="olap", **options) as db:
                await program(db)

        for new in loops():
            with self.subTest(loop=new.__module__), asyncio.Runner(loop_factory=new) as runner:
                self.most = 0
                runner.run(main())

    def test_a_thousand_requests_share_connections(self) -> None:
        async def program(db: AsyncDatabase) -> None:
            described = sum(operation == "table.describe" for operation, _ in self.server.seen)
            found = await asyncio.gather(*(db.table(User).get(key) for key in range(1000)))
            self.assertEqual(found, [User(id=key, name=f"n{key}") for key in range(1000)])
            self.assertEqual(sum(operation == "table.describe" for operation, _ in self.server.seen), described + 1)
            self.assertTrue(1 < self.most <= _aio.MAX_CONNECTIONS, self.most)

        self.each_loop(program)

    def test_half_of_the_requests_cancelled(self) -> None:
        async def program(db: AsyncDatabase) -> None:
            users = db.table(User)
            await users.get(0)
            self.go.clear()
            tasks = [asyncio.create_task(users.get(key)) for key in range(400)]
            await asyncio.sleep(0.2)
            started = time.perf_counter()
            for task in tasks[::2]:
                task.cancel()
            await asyncio.wait(tasks[::2])
            self.assertLess(time.perf_counter() - started, 0.5)  # The server hasn't answered any of them.
            self.assertTrue(all(task.cancelled() for task in tasks[::2]))
            self.go.set()
            self.assertEqual([row.id for row in await asyncio.gather(*tasks[1::2]) if row], list(range(1, 400, 2)))
            self.assertEqual(await users.get(7), User(id=7, name="n7"))

        self.each_loop(program)

    def test_a_cancelled_write_says_whether_it_was_sent(self) -> None:
        async def program(db: AsyncDatabase) -> None:
            users = db.table(User)
            await users.get(0)
            self.go.clear()
            before = len(self.server.seen)
            tasks = [asyncio.create_task(users.insert(User(id=key, name="new"))) for key in range(40)]
            await asyncio.sleep(0.2)
            sent = {payload["values"][0][0] for _, payload in self.server.seen[before:]}
            for task in tasks:
                task.cancel()
            for key, task in enumerate(tasks):
                with self.assertRaises(asyncio.CancelledError) as caught:
                    await task
                cause = caught.exception.__cause__
                self.assertEqual(isinstance(cause, UnknownOutcomeError) and cause.request_id is not None, key in sent)
            self.assertEqual(len(sent), _aio.MAX_CONNECTIONS)
            self.go.set()
            await asyncio.sleep(0.2)
            self.assertEqual(len(self.server.seen), before + len(sent))  # The others never arrive.

        self.each_loop(program)

    def test_waiting_for_a_connection_ends_too(self) -> None:
        async def program(db: AsyncDatabase) -> None:
            users = db.table(User)
            await users.get(0)
            self.go.clear()
            before = len(self.server.seen)
            asked = [users.insert(User(id=key, name="new")) for key in range(90)]
            answers = await asyncio.gather(*asked, return_exceptions=True)
            sent = {payload["values"][0][0] for _, payload in self.server.seen[before:]}
            for key, answer in enumerate(answers):
                self.assertIs(type(answer), UnknownOutcomeError if key in sent else TransportError)
                if key not in sent:
                    self.assertRegex(str(answer), "Nothing was sent. All 24 connections were busy for 0.5 seconds.")
            self.assertTrue(24 <= len(sent) <= 48)
            self.go.set()

        self.each_loop(program, timeout=0.5)

    def test_other_tasks_go_on(self) -> None:
        async def longest(ask: Any) -> float:
            worst = 0.0

            async def tick() -> None:
                nonlocal worst
                while True:
                    before = time.perf_counter()
                    await asyncio.sleep(0.001)
                    worst = max(worst, time.perf_counter() - before)

            ticking = asyncio.create_task(tick())
            await asyncio.sleep(0.01)
            await ask()
            await asyncio.sleep(0.01)
            ticking.cancel()
            return worst

        async def program(db: AsyncDatabase) -> None:
            async def ask() -> None:
                self.assertEqual(len(await db.table(User).collect()), 10_000)

            async def ask_blocking() -> None:
                with Database(self.url, "test", mode="olap") as other:
                    self.assertEqual(len(other.table(User).collect()), 10_000)

            slow = threading.Timer(0.4, self.go.set)
            self.go.clear()
            slow.start()
            self.assertLess(await longest(ask), 0.2)
            slow = threading.Timer(0.4, self.go.set)
            self.go.clear()
            slow.start()
            self.assertGreater(await longest(ask_blocking), 0.35)

        self.each_loop(program)

    def test_a_cancelled_stream_is_closed_on_the_server(self) -> None:
        class Slow(StreamFixture):
            def reply(self, path: str, method: str, value: Any) -> Reply:
                if "/batches/" in path:
                    go.wait(20)
                return super().reply(path, method, value)

        async def main() -> None:
            async with AsyncDatabase(f"http://127.0.0.1:{fixture.server.server_port}", "test", mode="olap") as db:
                async def read() -> None:
                    async with db.table(Example).select(Example.id).stream(batch_rows=2) as stream:
                        async for _ in stream:
                            pass

                task = asyncio.create_task(read())
                await asyncio.sleep(0.3)
                task.cancel()
                started = time.perf_counter()
                await asyncio.wait([task])
                self.assertTrue(task.cancelled())
                self.assertLess(time.perf_counter() - started, 0.5)
            self.assertEqual(fixture.stream_calls()[-1][0], "DELETE")

        go = threading.Event()
        fixture = Slow()
        fixture.server.handle_error = lambda *_: None  # type: ignore[method-assign]
        self.addCleanup(fixture.close)
        self.addCleanup(go.set)
        for new in loops():
            with self.subTest(loop=new.__module__), asyncio.Runner(loop_factory=new) as runner:
                fixture.calls.clear()
                runner.run(main())

    def test_one_database_in_several_loops(self) -> None:
        db = AsyncDatabase(self.url, "test", mode="olap")

        async def main() -> list[Any]:
            return await asyncio.gather(*(db.table(User).get(key) for key in range(50)))

        found: list[Any] = []
        threads = [threading.Thread(target=lambda: found.append(asyncio.run(main()))) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        found.append(asyncio.run(main()))
        self.assertEqual(found, [[User(id=key, name=f"n{key}") for key in range(50)]] * 5)
        asyncio.run(db.close())

    def test_what_belongs_to_the_other_class_says_what_to_write(self) -> None:
        db, other = AsyncDatabase(self.url, "test", mode="olap"), Database(self.url, "test", mode="olap")
        with self.assertRaisesRegex(QueryError, "Write async for row in query, or await query.collect"):
            for _ in db.table(User):  # type: ignore[attr-defined]
                pass
        for mine, theirs in ((db.table(User), other.table(User)), (other.table(User), db.table(User))):
            with self.assertRaisesRegex(QueryError, "come from different .*Database objects"):
                mine.union(theirs)  # type: ignore[arg-type]
        self.assertEqual(self.server.seen, [])


if __name__ == "__main__":
    unittest.main()
