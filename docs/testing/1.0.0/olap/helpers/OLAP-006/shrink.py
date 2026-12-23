"""Cuts a failing query and its rows down while it fails in the same way."""
from __future__ import annotations

import copy
import time

import pyarrow as pa

import compare
import data
import engines
import queries

SECONDS = 240


class Shrinker:
    def __init__(self, run, dataset, names, duck):
        self.run, self.dataset, self.names, self.duck = run, dataset, names["alone"], duck
        self.data = self.registered = dataset
        self.until = time.monotonic() + SECONDS
        self.made = 0
        self.last = None

    def fails(self, query, verdict):
        """The detail of the failure, or None when the query no longer fails in this way."""
        import check
        ours = engines.ask(self.run.alone.db, self.names, query)
        duck = self.duck.run(query.state.statement(1), query.terminal)
        # Most queries that are tried and don't fail agree with DuckDB, which is quick to ask.
        if not ours.error and not duck.error and verdict in ("wrong_values", "wrong_rows", "wrong_order"):
            flags = check.loose_flags(query)
            agrees = compare.difference(compare.shaped(ours, flags), compare.shaped(duck, flags),
                                        query.state.ordered and query.terminal != "count") is None
            if agrees and not self.duck_agreed:
                return None
        spark = self.spark(query)
        found, detail = check.Judge(self.duck).references(query, ours, duck, spark)
        # Fewer rows can turn different values into another order or number of rows: it is still a difference.
        same = {"wrong_values", "wrong_rows", "wrong_order"}
        if found != verdict and not (found in same and verdict in same):
            return None
        if verdict.startswith("wrong_error") and check.error_class(ours.error) != self.error:
            return None
        self.last = {"ours": ours, "duck": duck, "spark": spark, "detail": detail}
        return detail or True

    def spark(self, query):
        if self.registered is not self.data:
            self.run.spark.register(self.data)
            self.registered = self.data
        return self.run.spark.run(query.state.statement(2), query.terminal)

    def attempt(self, query, steps, verdict):
        if time.monotonic() > self.until:
            return None
        # A select() that has lost its last total would no longer group in the ORM, as it still does in SQL.
        if any(isinstance(s, queries.Project) and s.mode == "group" and not any(queries.is_total(e) for _, e in s.items)
               for s in steps):
            return None
        try:
            made = query.with_steps(steps)
        except (queries.Refused, KeyError, ValueError):
            return None
        return made if self.fails(made, verdict) else None

    def shrink(self, query, verdict):
        import check
        ours = engines.ask(self.run.alone.db, self.names, query)
        self.error = check.error_class(ours.error) if ours.error else None
        self.duck_agreed = False
        duck = self.duck.run(query.state.statement(1), query.terminal)
        if not ours.error and not duck.error:
            flags = check.loose_flags(query)
            self.duck_agreed = compare.difference(
                compare.shaped(ours, flags), compare.shaped(duck, flags), query.state.ordered) is None
        if not self.fails(query, verdict):
            return {"orm": query.orm, "note": "the server alone, warm, doesn't fail; see the whole query"}
        query = self.smaller_query(query, verdict)
        return self.smaller_rows(query, verdict)

    def smaller_query(self, query, verdict):
        if query.terminal != "arrow":
            made = queries.Query(query.dataset, query.number, query.size, query.steps, "arrow", query.risky)
            if self.fails(made, verdict):
                query = made
        changed = True
        while changed and time.monotonic() < self.until:
            changed = False
            for candidate in self.candidates(query.steps):
                made = self.attempt(query, candidate, verdict)
                if made is not None:
                    query, changed = made, True
                    break
        return query

    def candidates(self, steps):
        """Lists of steps that are each a little smaller, the biggest cuts first."""
        for at in range(len(steps) - 1, 0, -1):
            yield steps[:at] + steps[at + 1:]

        def put(at, step):
            return steps[:at] + [step] + steps[at + 1:]

        def less(step, **changes):
            made = copy.copy(step)
            made.__dict__.update(changes)
            return made

        for at, step in enumerate(steps):
            for field in ("items", "conditions", "keys", "per"):
                found = getattr(step, field, None)
                if not found or isinstance(step, queries.Union) and field == "items":
                    continue
                if len(found) > 3:
                    for part in (found[:len(found) // 2], found[len(found) // 2:]):
                        yield put(at, less(step, **{field: part}))
                for i in range(len(found)):
                    if len(found) > 1 or field in ("conditions", "per") and not isinstance(step, queries.Where):
                        yield put(at, less(step, **{field: found[:i] + found[i + 1:]}))
            if isinstance(step, queries.Sort) and step.rows is not None:
                yield put(at, less(step, rows=None, skip=0, per=[]))
                if step.skip:
                    yield put(at, less(step, skip=0))
            if isinstance(step, queries.Source) and step.read:
                yield put(at, queries.Source())
            if isinstance(step, queries.Union):
                for i in range(len(step.items)):
                    name, e = step.items[i]
                    for smaller in self.simpler(e):
                        yield put(at, less(step, items=step.items[:i] + [(name, smaller)] + step.items[i + 1:]))
                continue
            if isinstance(step, queries.Project):
                for i, (name, e) in enumerate(step.items):
                    for smaller in self.simpler(e):
                        yield put(at, less(step, items=step.items[:i] + [(name, smaller)] + step.items[i + 1:]))
            if isinstance(step, queries.Where):
                for i, e in enumerate(step.conditions):
                    for smaller in self.simpler(e):
                        if smaller.t.kind == "bool":
                            yield put(at, queries.Where(step.conditions[:i] + [smaller] + step.conditions[i + 1:]))

    def simpler(self, e):
        """Expressions with one node less."""
        if e.op in ("col", "lit"):
            return
        for kid in e.kids:
            if kid.op != "lit":
                yield kid
        for at, kid in enumerate(e.kids):
            for smaller in self.simpler(kid):
                if smaller.t == kid.t:
                    yield e.with_kids(e.kids[:at] + (smaller,) + e.kids[at + 1:])

    def smaller_rows(self, query, verdict):
        """Halves of the rows, then fewer, on tables of their own."""
        # As Arrow tables: a million rows as Python objects, and their halves, don't fit in a runner.
        rows = dict(self.dataset.tables)
        names, duck = self.names, self.duck
        best = None
        for table in ("fact", "dim", "look"):
            if table != "fact" and not any(table in type(s).__name__.lower() or getattr(s, "side", None) == table
                                           for s in query.steps):
                rows[table] = rows[table].slice(0, 0)
                continue
            keep = list(range(rows[table].num_rows))
            parts = 2
            while len(keep) >= 1 and time.monotonic() < self.until:
                step = max(1, -(-len(keep) // parts))
                for start in range(0, len(keep), step):
                    rest = keep[:start] + keep[start + step:]
                    trial = dict(rows)
                    trial[table] = rows[table].take(pa.array(rest, pa.int64()))
                    found = self.try_rows(query, verdict, trial)
                    if found:
                        keep, parts, best = rest, max(parts - 1, 2), found
                        break
                else:
                    if step == 1:
                        break
                    parts = min(len(keep), parts * 2)
            rows[table] = rows[table].take(pa.array(keep, pa.int64()))
        if best is not None:
            _, self.names, self.duck, self.data = best
        else:
            rows = None
        self.fails(query, verdict)
        small = self.describe(query, rows)
        self.names, self.duck = names, duck
        return small

    def try_rows(self, query, verdict, rows):
        self.made += 1
        tag = f"{self.dataset.number}s{self.run.shrunk}n{self.made}"
        dataset = engines.Dataset(self.dataset.number, self.run.store, self.run.work, (rows["fact"], rows["dim"],
                                  rows["look"]), tag)
        names = dataset.load(self.run.alone.db)
        duck = engines.Duck(dataset)
        before = self.names, self.duck, self.data
        self.names, self.duck, self.data = names, duck, dataset
        try:
            failed = self.fails(query, verdict)
        finally:
            self.names, self.duck, self.data = before
        return (failed, names, duck, dataset) if failed else None
    def describe(self, query, rows):
        used = set()
        for step in query.steps:
            for value in step.__dict__.values():
                for found in _expressions(value):
                    used |= found.names()
        used |= set(query.state.names())
        shown = None
        if rows is not None:
            shown = {name: {k: [compare.shown(x) for x in v] for k, v in table.to_pydict().items()
                            if k in used or name == "fact" and k == "id"}
                     for name, table in rows.items() if 0 < table.num_rows <= 40}
        last = self.last or {}
        answers = {}
        for name in ("ours", "duck", "spark"):
            answer = last.get(name)
            if answer is not None:
                flags = [slot.flags for slot in query.state.slots]
                answers[name] = answer.error or compare.show_rows(
                    compare.shaped(answer, flags if query.terminal != "count" else [frozenset()]), 8)
        return {"orm": query.orm, "duckdb_sql": query.state.statement(1), "spark_sql": query.state.statement(2),
                "rows": shown, "ops": sorted(query.state.ops), "types_of_columns":
                {s.name: repr(s.t) for s in query.state.slots}, "answers": answers, "detail": last.get("detail")}


def _expressions(value):
    from expr import E
    if isinstance(value, E):
        yield value
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _expressions(item)
