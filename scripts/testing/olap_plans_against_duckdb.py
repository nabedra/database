"""Ask a running OLAP server the questions of the plan vectors, or random ones, and compare with DuckDB.

    python scripts/testing/olap_plans_against_duckdb.py vectors --url http://127.0.0.1:8000
    python scripts/testing/olap_plans_against_duckdb.py random --url ... --seed 1 --queries 500

The token comes from NABEDRA_TOKEN. Tables are made with new names, so a server can be used again. Needs duckdb.
"""
from __future__ import annotations

import argparse
import copy
import json
import math
import os
import random
import re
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
from nabedra import (  # noqa: E402
    Column, Database, Model, buckets, col, column, concat, count, dense_rank, greatest, rank, row_number, when,
)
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
        for at in range(0, len(rows), 2_000):
            table.insert_many([model(**row) for row in rows[at:at + 2_000]])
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


# Random questions

class Thing(Model, table="things", key="id"):
    id: Column[int]
    n: Column[int]
    m: Column[int | None]
    price: Column[Decimal] = column(digits=12, scale=2)
    cost: Column[Decimal | None] = column(digits=9, scale=3)
    weight: Column[float | None]
    name: Column[str]
    note: Column[str | None]
    day: Column[date]
    at: Column[datetime | None]
    on: Column[bool | None]
    tags: Column[list[str]]


def thing_rows(rng: random.Random, count: int) -> list[dict[str, Any]]:
    many = rng.choice([3, 40, max(count, 1)])
    words = ["", "a", "B", "ab", "Ñu", "zeta", "x y", "10", "é"]
    start = datetime(2025, 12, 20, tzinfo=UTC)
    return [{
        "id": at, "n": rng.randrange(many), "m": rng.choice([None, rng.randrange(-many, many)]),
        "price": Decimal(rng.randrange(-5000, 500_000)) / 100,
        "cost": rng.choice([None, Decimal(rng.randrange(1_000_000)) / 1000]),
        "weight": rng.choice([None, math.nan, 0.5, rng.uniform(-100, 100), rng.randrange(20) / 4]),
        "name": rng.choice(words) if rng.random() < 0.7 else f"name {rng.randrange(many)}",
        "note": rng.choice([None, *words]), "day": date(2025, 12, 1) + timedelta(days=rng.randrange(60)),
        "at": rng.choice([None, start + timedelta(microseconds=rng.randrange(4 * 10**12))]), "on": rng.choice([None, True, False]),
        "tags": rng.sample(words, rng.randrange(4))} for at in range(count)]


class Questions:
    """Random queries. Every column gets a new name, so a name is always one column.

    A column whose last digits can differ from DuckDB's has a name that starts with "about", and no later step
    compares it, groups by it or joins with it.
    """

    def __init__(self, rng: random.Random, db: Database, models: list[type[Model]]) -> None:
        self.rng, self.db, self.models, self.made = rng, db, models, 0

    def name(self, about: bool = False) -> str:
        self.made += 1
        return f"{'about' if about else 'c'}{self.made}"

    def of(self, query: Any, kinds: str, about: bool = False) -> list[str]:
        return [slot.name for slot in query._scope.slots
                if slot.type.kind in kinds.split() and (about or not slot.name.startswith("about"))]

    def make(self) -> Any:
        query = self.source()
        for _ in range(self.rng.randrange(1, 6)):
            query = self.step(query, 0)
        if self.rng.random() < 0.4:
            query = self.sorted(query)
        return query

    def source(self) -> Any:
        model = self.rng.choice(self.models)
        query = self.db.table(model)
        names = [slot.name for slot in query._scope.slots if slot.name != "tags"]
        kept = self.rng.sample(names, self.rng.randrange(3, len(names) + 1))
        if self.rng.random() < 0.15:
            query = query.explode(col["tags"])
            kept.append("tags")
        if self.rng.random() < 0.4:
            query = query.where(self.condition(query, 1))
        return query.select(**{self.name(): col[name] for name in kept})

    def step(self, query: Any, depth: int) -> Any:
        steps = [self.where, self.where, self.project, self.group, self.group, self.over, self.limit, self.distinct]
        if depth < 2:
            steps += [self.join, self.join, self.union]
        return self.rng.choice(steps)(query, depth)

    def other(self, depth: int) -> Any:
        query = self.source()
        for _ in range(self.rng.randrange(3)):
            query = self.step(query, depth + 1)
        return query

    def where(self, query: Any, _: int) -> Any:
        return query.where(*(self.condition(query, 2) for _ in range(self.rng.randrange(1, 3))))

    def project(self, query: Any, _: int) -> Any:
        kept = {self.name(slot.name.startswith("about")): col[slot.name] for slot in query._scope.slots if self.rng.random() < 0.7}
        for kind in self.rng.sample(["int", "decimal", "text", "bool", "float", "date"], self.rng.randrange(3)):
            kept[self.name(kind == "float")] = self.value(query, kind, 2)
        if self.rng.random() < 0.2:
            kept[self.name(True)] = self.value(query, "decimal", 1) / self.value(query, "int", 1).null_if(0)
        return query.select(**kept) if kept else query

    def group(self, query: Any, _: int) -> Any:
        slots = [slot.name for slot in query._scope.slots if not slot.name.startswith("about")]
        by = self.rng.sample(slots, min(len(slots), self.rng.randrange(3)))
        made = {self.name(): col[name] for name in by}
        for _ in range(self.rng.randrange(1, 5)):
            made.update([self.total(query)])
        return query.select(**made)

    def total(self, query: Any) -> tuple[str, Any]:
        numbers = self.of(query, "int decimal float", True)
        anything = self.of(query, "int decimal text date timestamp bool")
        exact = self.of(query, "int decimal")
        which = self.rng.randrange(7)
        if which == 0 or not anything:
            return self.name(), count()
        if which == 1:
            return self.name(), col[self.rng.choice(anything)].count_distinct()
        if which == 2:
            return self.name(), getattr(col[self.rng.choice(anything)], self.rng.choice(["min", "max", "count"]))()
        if which == 3 and exact:
            return self.name(), col[self.rng.choice(exact)].sum()
        if which == 4 and numbers:
            return self.name(True), getattr(col[self.rng.choice(numbers)], self.rng.choice(["avg", "sum"]))()
        if which == 5 and exact:
            return self.name(True), col[self.rng.choice(exact)].percentile(self.rng.choice([0.0, 0.25, 0.5, 0.9, 1.0]))
        if which == 6 and (yes := self.of(query, "bool")):
            return self.name(), getattr(col[self.rng.choice(yes)], self.rng.choice(["any", "all"]))()
        return self.name(), count()

    def everything(self, query: Any) -> list[Any]:
        slots = [slot.name for slot in query._scope.slots if slot.type.kind not in ("list", "record")]
        self.rng.shuffle(slots)
        slots.sort(key=lambda name: name.startswith("about"))
        return [self.rng.choice([col[name].asc(), col[name].desc(), col[name].asc(nulls_first=True),
                                 col[name].desc(nulls_first=True)]) for name in slots]

    def over(self, query: Any, _: int) -> Any:
        slots = [slot.name for slot in query._scope.slots if not slot.name.startswith("about")]
        per = [col[name] for name in self.rng.sample(slots, min(len(slots), self.rng.randrange(3)))]
        if self.rng.random() < 0.4 or not slots:
            name, total = self.total(query)
            if self.rng.random() < 0.7 or "percentile" in str(total) or "distinct" in str(total):
                return query.with_columns(**{name: total.over(*per)})
            return query.with_columns(**{name: total.over(*per, order_by=self.everything(query), last=self.rng.randrange(1, 9))})
        order, one = self.everything(query), col[self.rng.choice(slots)]
        made = self.rng.choice([row_number(), rank(), dense_rank(), buckets(3), one.previous(), one.next(2), one.first(), one.last()])
        return query.with_columns(**{self.name(): made.over(*per, order_by=order)})

    def sorted(self, query: Any) -> Any:
        return query.order_by(*self.everything(query))

    def limit(self, query: Any, _: int) -> Any:
        query = self.sorted(query)
        slots = [slot.name for slot in query._scope.slots if not slot.name.startswith("about")]
        per = [col[self.rng.choice(slots)]] if slots and self.rng.random() < 0.4 else []
        return query.limit(self.rng.choice([1, 5, 100, 1000]), skip=self.rng.choice([0, 0, 3]), **({"per": per} if per else {}))

    def distinct(self, query: Any, _: int) -> Any:
        slots = [slot.name for slot in query._scope.slots if not slot.name.startswith("about")]
        if not slots:
            return query
        return query.select(**{self.name(): col[name] for name in self.rng.sample(slots, min(len(slots), 3))}).distinct()

    def join(self, query: Any, depth: int) -> Any:
        other = self.other(depth)
        pairs = [(a, b) for kind in ("int", "text", "date", "decimal", "bool", "timestamp")
                 for a in self.of(query, kind) for b in self.of(other, kind)]
        if not pairs:
            return query
        # Few values on both sides would give more rows than a test needs.
        query, other = self.limit(query, 0).limit(1500), self.limit(other, 0).limit(1500)
        chosen = self.rng.sample(pairs, min(len(pairs), self.rng.choice([1, 1, 2])))
        on = col[chosen[0][0]] == col[chosen[0][1]]
        for a, b in chosen[1:]:
            on = on & self.rng.choice([col[a] == col[b], col[a] < col[b], col[a] != col[b]])
        return query.join(other, on=on, how=self.rng.choice(["inner", "inner", "left", "right", "full", "semi", "anti"]))

    def union(self, query: Any, depth: int) -> Any:
        other, mine, theirs = self.other(depth), {}, {}
        for kind in ("int", "text", "date", "decimal", "bool"):
            a, b = self.of(query, kind), self.of(other, kind)
            if a and b:
                name = self.name()
                mine[name], theirs[name] = col[self.rng.choice(a)], col[self.rng.choice(b)]
        return query.select(**mine).union(other.select(**theirs)) if mine else query

    # Expressions

    def value(self, query: Any, kind: str, depth: int) -> Any:
        rng, known = self.rng, self.of(query, kind)
        if depth == 0 or rng.random() < 0.3:
            if known:
                return col[rng.choice(known)]
            fixed: dict[str, Any] = {"int": 7, "decimal": Decimal("1.50"), "text": "ab", "bool": True, "float": 0.5,
                                     "date": date(2025, 12, 25)}
            always = self.condition(query, 0)
            return when(always, fixed[kind])
        below = lambda one: self.value(query, one, depth - 1)  # noqa: E731
        if kind == "int":
            return rng.choice([
                lambda: below("int") + rng.randrange(-5, 50), lambda: below("int") * 3, lambda: below("int") % 7,
                lambda: below("int") // 4, lambda: below("text").length(), lambda: below("date").month(),
                lambda: below("date").weekday(), lambda: abs(below("int")), lambda: below("date").days_until(date(2026, 1, 1)),
                lambda: when(below("bool"), below("int")).otherwise(0), lambda: below("int").fill_null(-1),
                lambda: below("text").find("a"), lambda: greatest(below("int"), below("int"))])()
        if kind == "decimal":
            return rng.choice([
                lambda: below("decimal") + Decimal("1.25"), lambda: below("decimal") * 2, lambda: -below("decimal"),
                lambda: below("decimal").fill_null(0), lambda: below("decimal").round(1),
                lambda: when(below("bool"), below("decimal")).otherwise(Decimal("0.5")), lambda: below("decimal") - below("int")])()
        if kind == "float":
            return rng.choice([
                lambda: below("int") / 3, lambda: below("float") * 0.5, lambda: below("decimal").to_float(),
                lambda: abs(below("int")).sqrt(), lambda: below("float").fill_null(1.5)])()
        if kind == "text":
            return rng.choice([
                lambda: below("text").upper(), lambda: below("text").lower(), lambda: concat(below("text"), "-", below("text")),
                lambda: below("text").slice(1, 2), lambda: below("text").fill_null("none"), lambda: below("text").replace("a", "o"),
                lambda: below("int").to_text(), lambda: below("date").format("yyyy/MM"), lambda: below("text").trim(),
                lambda: when(below("bool"), "yes").otherwise(below("text")), lambda: below("text").pad_start(5, "*")])()
        if kind == "date":
            return rng.choice([lambda: below("date").trunc("month"), lambda: below("date").add_days(3),
                               lambda: below("date").add_months(1), lambda: below("date").last_day(),
                               lambda: below("date").trunc("week")])()
        return self.condition(query, depth - 1)

    def condition(self, query: Any, depth: int) -> Any:
        rng = self.rng
        if depth > 0 and rng.random() < 0.3:
            a, b = self.condition(query, depth - 1), self.condition(query, depth - 1)
            return rng.choice([a & b, a | b, ~a])
        kinds = [kind for kind in ("int", "decimal", "text", "date", "bool", "timestamp", "float") if self.of(query, kind)]
        if not kinds:
            return count_of(query) >= 0
        kind = rng.choice(kinds)
        one = col[rng.choice(self.of(query, kind))]
        if rng.random() < 0.15:
            return one.is_null() if rng.random() < 0.5 else ~one.is_null()
        if kind == "bool":
            return one
        some = {"int": rng.randrange(-3, 40), "decimal": Decimal(rng.randrange(0, 5000)), "text": rng.choice(["a", "b", "name 1", ""]),
                "date": date(2025, 12, 1) + timedelta(days=rng.randrange(60)),
                "timestamp": datetime(2026, 1, rng.randrange(1, 28), tzinfo=UTC), "float": rng.uniform(-50, 50)}[kind]
        if kind == "text" and rng.random() < 0.3:
            return rng.choice([one.contains("a"), one.starts_with("na"), one.is_in(["a", "B", "zeta"])])
        others = [name for name in self.of(query, kind)]
        with_what = col[rng.choice(others)] if rng.random() < 0.3 else some
        return rng.choice([one == with_what, one != with_what, one < with_what, one <= with_what, one > with_what, one >= with_what,
                           one.same_as(with_what)])


def count_of(query: Any) -> Any:
    """Something about any row, when no other column can be used."""
    return when(col[query._scope.slots[0].name].is_null(), 0).otherwise(1)


def questions(peer: Peer, given: argparse.Namespace) -> int:
    rng = random.Random(given.seed)
    models = []
    for at, rows in enumerate((given.rows, max(given.rows // 20, 1), 0)):
        space = {"__annotations__": Thing.__annotations__, "__module__": __name__,
                 "price": column(digits=12, scale=2), "cost": column(digits=9, scale=3)}
        model = type(Model)(f"Thing{at}", (Model,), space, table=f"things{at}_{int(time.time() * 1000)}", key="id")
        peer.make(model, thing_rows(rng, rows))
        models.append(model)
    wrong, counts, slowest, on_disk = 0, dict[str, int](), 0.0, 0
    for number in range(given.queries):
        seed = given.seed * 1_000_000 + number
        if given.only is not None and seed != given.only:
            continue
        query = Questions(random.Random(seed), peer.db, models).make()
        began = time.time()
        try:
            result, note = ask(peer, query)
        except Exception as error:  # The server is gone or gives something the ORM can't read.
            result, note = "different", f"{type(error).__name__}: {error}"
        slowest = max(slowest, time.time() - began)
        if given.little:
            used = re.search(r"of memory and (.+?) of temporary disk", query.explain())
            on_disk += bool(used and used[1] != "0 bytes")
        counts[result] = counts.get(result, 0) + 1
        if result == "different" or given.only is not None:
            wrong += result == "different"
            print(f"--only {seed}: {result} {note}")
        elif result == "both refuse":
            print(f"--only {seed}: both refuse, {note[:200]}")
        if given.only is not None:
            print(json.dumps(query._plan()))
            print(SQL(peer.tables).query(copy.deepcopy(query._plan())))
            print(query.explain())
    print(", ".join(f"{count} {what}" for what, count in sorted(counts.items())), f"(slowest {slowest:.1f} s)")
    if given.little:
        print(f"{on_disk} used temporary disk")
        wrong += not on_disk
    return wrong


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("what", choices=["vectors", "random"])
    parser.add_argument("--url", required=True)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--queries", type=int, default=300)
    parser.add_argument("--rows", type=int, default=3000)
    parser.add_argument("--little", action="store_true", help="the server has little memory: some questions must use temporary disk")
    parser.add_argument("--only", type=int, help="one question, with its plan, its SQL and its explanation")
    given = parser.parse_args()
    peer = Peer(given.url, os.environ["NABEDRA_TOKEN"])
    checks: dict[str, Callable[[], int]] = {"vectors": lambda: vectors(peer, given.seed),
                                            "random": lambda: questions(peer, given)}
    wrong = checks[given.what]()
    print("everything equal" if not wrong else f"{wrong} different")
    sys.exit(bool(wrong))


if __name__ == "__main__":
    main()
