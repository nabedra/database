#!/usr/bin/env python3
"""A thousand requests at once through AsyncDatabase, against a real OLAP server and a local store.

    async_database.py --binary server/target/release/nabedra-db --directory NEW [--uvloop] [--reads 10000]

It cancels half of a thousand requests and two hundred writes, and compares every answer with what was written. It says
how long the event loop was held. --reads then times small reads through Database and AsyncDatabase, and --compare
does it for the Database of another commit too. Calling Database inside the loop is the negative control.
"""
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import io
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
NOW = datetime(2026, 12, 24, tzinfo=timezone.utc)
# A busy machine holds everything for some milliseconds. The control holds the loop for the whole request.
HELD_MS = 100


class Held:
    """The longest time for which other tasks of the loop had to wait, in milliseconds."""

    def __enter__(self):
        self.ms = 0.0
        self.task = asyncio.ensure_future(self.watch())
        return self

    async def watch(self):
        while True:
            began = time.perf_counter()
            await asyncio.sleep(0.001)
            self.ms = max(self.ms, (time.perf_counter() - began) * 1000 - 1)

    def __exit__(self, *_):
        self.task.cancel()


async def journey(url, token):
    from nabedra import AsyncDatabase, Column, Database, Model, UnknownOutcomeError, column

    class Order(Model, table="orders", key="id"):
        id: Column[int]
        country: Column[str]
        price: Column[Decimal] = column(digits=12, scale=2)
        at: Column[datetime]

    rows = [Order(id=n, country=("ES", "PT", "FR")[n % 3], price=Decimal(n) / 100, at=NOW) for n in range(10_000)]
    async with AsyncDatabase(url, token, mode="olap", timeout=300) as db:
        orders = await db.create_table(Order)
        limits = {}
        with Held() as limits["inserting 10,000 rows"]:
            assert await orders.insert_many(rows) == 10_000
        with Held() as limits["reading 10,000 rows"]:
            assert sorted(await orders.collect(), key=lambda row: row.id) == rows

        def ask(n):
            return orders.where(Order.id >= n, Order.id < n + 5).order_by(Order.id).collect()

        for many in (500, 1000):
            began = time.perf_counter()
            with Held() as limits[f"{many} requests at once"]:
                assert await asyncio.gather(*(ask(n) for n in range(many))) == [rows[n:n + 5] for n in range(many)]
            print(f"{many} requests at once: all right in {time.perf_counter() - began:.1f} s")

        tasks = [asyncio.create_task(ask(n)) for n in range(1000)]
        await asyncio.sleep(0.2)
        began = time.perf_counter()
        for task in tasks[::2]:
            task.cancel()
        ends = await asyncio.gather(*tasks[::2], return_exceptions=True)
        stopped = time.perf_counter() - began
        assert await asyncio.gather(*tasks[1::2]) == [rows[n:n + 5] for n in range(1, 1000, 2)]
        cancelled = sum(isinstance(end, asyncio.CancelledError) for end in ends)
        assert cancelled + sum(isinstance(end, list) for end in ends) == 500 and cancelled > 300
        assert stopped < 0.2, f"{stopped:.3f} s"
        print(f"half of 1,000 cancelled: {cancelled} stopped in {stopped * 1000:.0f} ms, and the other half is right")

        tasks = [asyncio.create_task(orders.insert(Order(id=20_000 + n, country="FR", price=Decimal(1), at=NOW))) for n in range(200)]
        await asyncio.sleep(0.1)
        for task in tasks:
            task.cancel()
        said = []
        for task in tasks:
            try:
                await task
                said.append("saved")
            except asyncio.CancelledError as error:
                said.append("unknown" if isinstance(error.__cause__, UnknownOutcomeError) else "not sent")
        await asyncio.sleep(5)  # What was sent ends meanwhile.
        there = {row.id - 20_000 for row in await orders.where(Order.id >= 20_000).collect()}
        for n, end in enumerate(said):
            assert end == "unknown" or (end == "saved") == (n in there), f"write {n} was called {end}"
        assert "unknown" in said and "not sent" in said
        print(f"200 writes cancelled: {({end: said.count(end) for end in sorted(set(said))})}, {len(there)} in the table, none reported wrongly")

        def totals(table):
            return table.select(Order.country, total=Order.price.sum()).order_by(Order.country).collect()

        assert totals(Database(url, token, mode="olap").table(Order)) == await totals(orders)
        for what, held in limits.items():
            print(f"the loop was held {held.ms:.1f} ms at most while {what}")
            assert held.ms < HELD_MS
        with Held() as control:
            await asyncio.sleep(0.01)
            blocking = Database(url, token, mode="olap", timeout=300).table(Order)
            for _ in range(20):
                blocking.count()
            await asyncio.sleep(0.01)
        print(f"with Database inside the loop it was held {control.ms:.0f} ms")
        assert control.ms > HELD_MS


def reads(url, token, many, make):
    """Times small reads. It runs in a process of its own, with the ORM of one commit."""
    import nabedra
    from nabedra import Column, Database, Model

    class Item(Model, table="items", key="id"):
        id: Column[int]
        name: Column[str]

    keys, right = [n % 1000 for n in range(many)], [f"item {n % 1000}" for n in range(many)]
    items = Database(url, token, mode="olap", timeout=300).table(Item)
    if make:
        Database(url, token, mode="olap", timeout=300).create_table(Item).insert_many([Item(id=n, name=f"item {n}") for n in range(1000)])

    def timed(what, work):
        began = time.perf_counter()
        assert [row.name for row in work()] == right
        took = time.perf_counter() - began
        print(f"  {what}: {took:.1f} s, {many / took:.0f} a second", flush=True)

    timed("Database, one after another", lambda: [items.get(key) for key in keys])
    with ThreadPoolExecutor(32) as pool:
        timed("Database, 32 threads", lambda: list(pool.map(items.get, keys)))
    if not hasattr(nabedra, "AsyncDatabase"):
        return

    async def together():
        async with nabedra.AsyncDatabase(url, token, mode="olap", timeout=3600) as db:
            return await asyncio.gather(*(db.table(Item).get(key) for key in keys))

    timed("AsyncDatabase, all at once with asyncio", lambda: asyncio.run(together()))
    try:
        import uvloop
    except ImportError:
        return
    timed("AsyncDatabase, all at once with uvloop", lambda: uvloop.run(together()))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--directory", type=Path, required=True, help="a new directory for the store and the logs")
    parser.add_argument("--uvloop", action="store_true", help="run the journey with uvloop too")
    parser.add_argument("--reads", type=int, default=0, help="time this many small reads")
    parser.add_argument("--compare", help="time the reads with the ORM of this commit too")
    parser.add_argument("--only-reads", help=argparse.SUPPRESS)
    parser.add_argument("--make", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.only_reads:
        reads(args.only_reads, os.environ["NABEDRA_TOKEN"], args.reads, args.make)
        return
    sys.path[:0] = [str(HERE), str(ROOT / "server/tests"), str(ROOT / "orm/python/src")]
    from rel_e2e_olap import TOKEN, LocalCluster

    loops = [asyncio.new_event_loop]
    if args.uvloop:
        import uvloop
        loops.append(uvloop.new_event_loop)
    for number, loop in enumerate(loops):
        directory = args.directory / str(number)
        directory.parent.mkdir(parents=True, exist_ok=True)
        server = LocalCluster(args.binary, directory, 1, "8 MiB")
        with closing(server):
            server.start()
            print(f"== {loop.__module__}", flush=True)
            with asyncio.Runner(loop_factory=loop) as runner:
                runner.run(journey(server.url, TOKEN))
            if number or not args.reads:
                continue
            sources = {"this commit": ROOT / "orm/python/src"}
            if args.compare:
                old = args.directory / "old"
                raw = subprocess.run(["git", "archive", args.compare, "orm/python/src"], cwd=ROOT, check=True, capture_output=True).stdout
                with tarfile.open(fileobj=io.BytesIO(raw)) as archive:
                    archive.extractall(old, filter="data")
                sources = {args.compare: old / "orm/python/src", **sources}
            for turn, (name, source) in enumerate(sources.items()):
                print(f"{args.reads} small reads, {name}", flush=True)
                subprocess.run([sys.executable, __file__, "--binary", args.binary, "--directory", args.directory, "--reads", str(args.reads),
                                "--only-reads", server.url, *(["--make"] if not turn else [])],
                               env={**os.environ, "PYTHONPATH": str(source), "NABEDRA_TOKEN": TOKEN}, check=True)


if __name__ == "__main__":
    main()
