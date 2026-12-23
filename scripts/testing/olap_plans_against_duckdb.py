"""Ask a running OLAP server the questions of the plan vectors, or random ones, and compare with DuckDB.

    python scripts/testing/olap_plans_against_duckdb.py vectors --url http://127.0.0.1:8000
    python scripts/testing/olap_plans_against_duckdb.py random --url ... --seed 1 --queries 500

The token comes from NABEDRA_TOKEN. Tables are made with new names, so a server can be used again. Needs duckdb.
"""
from __future__ import annotations

import argparse
import copy
import os
import random
import sys
import time
from collections.abc import Callable, Iterator
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "orm/python/src"), str(ROOT / "orm/python/tests"), str(Path(__file__).parent)]

import plan_queries  # noqa: E402
import plan_vectors  # noqa: E402
from nabedra import Database, Model  # noqa: E402
from nabedra.errors import NabedraError  # noqa: E402
from olap_plans import SQL, difference, kind  # noqa: E402

UTC = timezone.utc
# Totals that may be off by what was allowed, or whose answer depends on the order of equal rows.
ABOUT = {"about": 0.05, "p95": 0.05}


class Peer:
    """The same tables in the server and in DuckDB."""

    def __init__(self, url: str, token: str) -> None:
        self.db = Database(url, token, mode="olap", timeout=600)
        self.duck = duckdb.connect()
        self.duck.execute("SET TimeZone = 'UTC'")
        self.tables: dict[str, tuple[str, list[str]]] = {}

    def make(self, model: type[Model], rows: list[dict[str, Any]]) -> None:
        table = self.db.create_table(model)
        for at in range(0, len(rows), 10_000):
            table.insert_many([model(**row) for row in rows[at:at + 10_000]])
        described = self.db._tables[model.__table__]
        names = [slot.name for slot in described.scope.slots]
        columns = ", ".join(f'"{slot.name}" {kind(slot.type.wire)}' for slot in described.scope.slots)
        self.duck.execute(f'CREATE TABLE "{model.__table__}" ({columns})')
        if rows:
            marks = ", ".join("?" for _ in names)
            values = [[whole(row.get(name)) for name in names] for row in rows]
            self.duck.executemany(f'INSERT INTO "{model.__table__}" VALUES ({marks})', values)
        self.tables[described.id] = (model.__table__, names)

    def right(self, plan: dict[str, Any]) -> list[tuple[Any, ...]]:
        return self.duck.execute(SQL(self.tables).query(copy.deepcopy(plan))).fetchall()


def whole(value: Any) -> Any:
    if isinstance(value, Model):
        return {name: whole(getattr(value, name)) for name in type(value).__annotations__}
    if isinstance(value, datetime):
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def values(query: Any, rows: list[Any]) -> list[tuple[Any, ...]]:
    names = [slot.name for slot in query._scope.slots]
    return [tuple(whole(getattr(row, name)) for name in names) for row in rows]


def ask(peer: Peer, query: Any) -> tuple[str, str]:
    """What happened: equal, both refuse, or how they differ."""
    plan = query._plan()
    try:
        right: Any = peer.right(plan)
    except NotImplementedError as error:
        return "different", f"no translation: {error}"
    except duckdb.Error as error:
        right = error
    try:
        mine: Any = values(query, query.collect())
    except NabedraError as error:
        mine = error
    if isinstance(mine, Exception) or isinstance(right, Exception):
        if isinstance(mine, Exception) and isinstance(right, Exception):
            return "both refuse", str(mine)
        return "different", f"mine {str(mine)[:400] if isinstance(mine, Exception) else len(mine)}\n    right " \
                            f"{str(right)[:600] if isinstance(right, Exception) else len(right)}"
    kinds = [slot.type.wire for slot in query._scope.slots]
    names = [slot.name for slot in query._scope.slots]
    for at, name in enumerate(names):
        if name in ABOUT:
            mine.sort(key=lambda row: str(row[0]))
            right.sort(key=lambda row: str(row[0]))
            for one, other in zip(mine, right):
                if abs(float(one[at]) - float(other[at])) > ABOUT[name] * max(1.0, abs(float(other[at]))):
                    return "different", f"{name}: {one[at]} instead of about {other[at]}"
            mine = [(*row[:at], None, *row[at + 1:]) for row in mine]
            right = [(*row[:at], None, *row[at + 1:]) for row in right]
    count = query.count()
    if count != len(right):
        return "different", f"count() gives {count} instead of {len(right)}"
    found = difference(mine, right, kinds)
    return ("different", found) if found else ("equal", f"{len(right)} rows")


# The questions of the plan vectors

def order_rows(rng: random.Random, count: int) -> list[dict[str, Any]]:
    first = date(2025, 11, 1)
    # One customer has no two orders on a day, so what comes before each one is clear.
    days: dict[str, list[int]] = {}
    made = [{"id": f"o{at:05}", "customer_id": f"c{rng.randrange(60)}", "country": rng.choice(["ES", "PT", "FR", "IT", "Añ"]),
             "price": Decimal(rng.randrange(1, 40_000)) / 100, "quantity": rng.randrange(1, 30),
             "coupon": rng.choice([None, "X", "ES", "free"])}
            for at in range(count)]
    for row in made:
        left = days.setdefault(row["customer_id"], rng.sample(range(200), 200))
        row["at"] = first + timedelta(days=left.pop())
    return made


def visit_rows(rng: random.Random, count: int, numbers: bool) -> list[dict[str, Any]]:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    pages = [str(each) for each in range(40)] if numbers else [
        "/shop/12", "/7/a-b.html", " /shop/x?y=1 ", "/", "a b", "/Añó/33/z", "/blog/2026-01-02", "ONE two", "/12-12"]
    made = []
    for at in range(count):
        started = start + timedelta(microseconds=rng.randrange(10**13))
        made.append({
            "id": at, "started": started, "ended": rng.choice([None, started + timedelta(seconds=rng.randrange(9000))]),
            "page": rng.choice(pages), "seconds": rng.choice([0.0, 0.25, 1.5, rng.random() * 900]),
            "weight": rng.choice([None, rng.random(), 2.0]), "paid": rng.random() < 0.5,
            "tags": rng.sample(["new", "old", "red", "blue"], rng.randrange(4)),
            "address": plan_queries.Address(city=rng.choice(["Madrid", "Porto"]), zip=rng.choice([None, "28001"])),
            "body": rng.choice([b"", b"\x00\xff", b"abc"])})
    return made


def vectors(peer: Peer, seed: int) -> int:
    wrong = 0
    counts: dict[str, int] = {}
    for numbers in (False, True):
        rng = random.Random(seed)
        suffix = f"_{int(time.time() * 1000)}"
        models = [plan_queries.Order, plan_queries.Customer, plan_queries.Visit]
        kept = [model.__table__ for model in models]
        for model, name in zip(models, kept):
            type.__setattr__(model, "__table__", name + suffix)
        try:
            peer.make(plan_queries.Order, order_rows(rng, 400))
            peer.make(plan_queries.Customer, [{"id": f"c{at}", "name": f"n{at % 50}", "country": rng.choice(["ES", "PT", "DE"])}
                                              for at in range(20, 80)])
            peer.make(plan_queries.Visit, visit_rows(rng, 300, numbers))
            for name, make in plan_vectors.functions(plan_queries):
                if name.startswith(("oltp", "read_", "join_files")):
                    continue
                query = make(peer.db)
                cases = [(name, query)]
                result, note = ask(peer, query)
                if result == "both refuse":
                    cases = [(f"{name}, {column}", one) for column, one in one_by_one(query)]
                    for label, one in cases:
                        result, note = ask(peer, one)
                        counts[result] = counts.get(result, 0) + 1
                        if result == "different":
                            wrong += 1
                            print(f"{label}: {note}")
                    continue
                counts[result] = counts.get(result, 0) + 1
                if result == "different":
                    wrong += 1
                    print(f"{name}: {note}")
        finally:
            for model, name in zip(models, kept):
                type.__setattr__(model, "__table__", name)
    print(", ".join(f"{count} {what}" for what, count in sorted(counts.items())))
    return wrong


class OneColumn:
    """The last select of a query with one of its columns."""

    def __init__(self, query: Any, at: int) -> None:
        self.query, self.at = query, at
        self._scope = SimpleNamespace(slots=[query._scope.slots[at]])

    def _plan(self) -> dict[str, Any]:
        plan = copy.deepcopy(self.query._plan())
        last = plan["steps"][-1]
        last["columns"] = [last["columns"][self.at]]
        return plan

    def send(self, operation: str) -> Any:
        return self.query._db._send(operation, {"plan": self._plan()}, lambda data: data)

    def count(self) -> int:
        return int(self.send("query.count"))

    def collect(self) -> list[Any]:
        from nabedra._rows import decoded

        data = self.send("query.collect")
        slot = self._scope.slots[0]
        assert data["next"] is None
        return [SimpleNamespace(**{slot.name: each})
                for each in decoded(slot.type, slot.empty is not None, data["values"][0], slot.type)]


def one_by_one(query: Any) -> Iterator[tuple[str, Any]]:
    for at, slot in enumerate(query._scope.slots):
        yield slot.name, OneColumn(query, at)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("what", choices=["vectors", "random"])
    parser.add_argument("--url", required=True)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--queries", type=int, default=300)
    parser.add_argument("--rows", type=int, default=3000)
    given = parser.parse_args()
    peer = Peer(given.url, os.environ["NABEDRA_TOKEN"])
    checks: dict[str, Callable[[], int]] = {"vectors": lambda: vectors(peer, given.seed)}
    wrong = checks[given.what]()
    print("everything equal" if not wrong else f"{wrong} different")
    sys.exit(bool(wrong))


if __name__ == "__main__":
    main()
