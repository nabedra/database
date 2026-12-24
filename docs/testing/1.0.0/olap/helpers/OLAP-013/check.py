#!/usr/bin/env python3
"""OLAP-013, "It has the types analysis needs", observed through both ORMs on a server on this machine.

The bucket is a local S3 in a container. Every value is compared in the neutral form of values.py, which
holds every bit. The machine, the server and the writers are in the zone that TZ names.

    check.py --binary B --localzone L --typescript DIR --out DIR

B is the server, L the same server changed to read a file's timestamp without a zone as local time (the
negative control), DIR a built copy of orm/typescript. run.sh builds them.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import math
import os
import random
import shutil
import subprocess
import sys
import time
import traceback
import types
import uuid
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import values as V  # noqa: E402
from lab import TOKEN, Folder, Server, Store  # noqa: E402

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from nabedra import Column, Database, Model, col, column, count  # noqa: E402
from nabedra.errors import OverloadedError, StorageError  # noqa: E402

SENTENCES = {
    "1": "A round trip through each ORM, Parquet and Arrow is equal",
    "2": "Filter, group, join and sort agree with DuckDB",
    "3": "A file written by Spark, pandas and DuckDB with each type reads equal, and the reverse",
    "4": "A type that is not supported is refused with the column's name before any data is written",
    "control": "A build that reads timestamps in the local time zone fails (3) on a machine set to another zone",
}
# Zoneless timestamps of the files of these variants are what the negative control has to get wrong.
ZONELESS = [("spark", "usual"), ("spark", "ntz"), ("pandas", "naive"), ("duckdb", "naive")]


def say(*parts) -> None:
    print(time.strftime("%H:%M:%S"), *parts, flush=True)


class Result:
    def __init__(self, out: Path) -> None:
        self.out, self.cases, self.notes, self.started = out, [], {}, time.time()

    def see(self, sentence: str, name: str, ok, detail=None) -> bool:
        self.cases.append({"sentence": sentence, "name": name, "ok": None if ok is None else bool(ok),
                           "detail": detail})
        if not ok:
            say(f"[{sentence}]", "note" if ok is None else "NOT ", name,
                "" if detail is None else json.dumps(detail, default=str, ensure_ascii=True)[:700])
        return bool(ok)

    def verdict(self, sentence: str) -> str:
        judged = [c["ok"] for c in self.cases if c["sentence"] == sentence and c["ok"] is not None]
        return "not run" if not judged else "held" if all(judged) else "FAILED"

    def totals(self) -> dict:
        return {key: {"verdict": self.verdict(key),
                      "cases": sum(c["sentence"] == key and c["ok"] is not None for c in self.cases),
                      "failed": sum(c["sentence"] == key and c["ok"] is False for c in self.cases)}
                for key in SENTENCES}

    def save(self) -> None:
        passed: dict = {}
        for c in self.cases:
            if c["ok"]:
                passed.setdefault(c["sentence"], []).append(c["name"])
        data = {"sentences": SENTENCES, "totals": self.totals(), "run": self.notes,
                "failed": [c for c in self.cases if c["ok"] is False],
                "notes": [c for c in self.cases if c["ok"] is None], "passed": passed}
        (self.out / "results.json").write_text(json.dumps(data, default=str, indent=1))


# ---------------------------------------------------------------- types of Arrow and of Python

def arrow_type(kind):
    plain = {"int": pa.int64(), "int32": pa.int32(), "int16": pa.int16(), "int8": pa.int8(), "float": pa.float64(),
             "float32": pa.float32(), "bool": pa.bool_(), "text": pa.string(), "bytes": pa.binary(),
             "date": pa.date32(), "timestamp": pa.timestamp("us", tz="UTC")}
    if kind.kind in plain:
        return plain[kind.kind]
    if kind.kind == "decimal":
        return pa.decimal128(kind.digits, kind.scale)
    if kind.kind == "list":
        return pa.list_(pa.field("element", arrow_type(kind.item)))
    return pa.struct([pa.field(name, arrow_type(inner)) for name, inner in kind.fields])


def type_of_arrow(found) -> V.Type:
    """The type of the contract that holds a column of a file."""
    plain = [(pa.types.is_int8, V.INT8), (pa.types.is_int16, V.INT16), (pa.types.is_int32, V.INT32),
             (pa.types.is_int64, V.INT), (pa.types.is_uint8, V.INT16), (pa.types.is_uint16, V.INT32),
             (pa.types.is_uint32, V.INT), (pa.types.is_float32, V.FLOAT32), (pa.types.is_float64, V.FLOAT),
             (pa.types.is_boolean, V.BOOL), (pa.types.is_string, V.TEXT), (pa.types.is_large_string, V.TEXT),
             (pa.types.is_string_view, V.TEXT), (pa.types.is_binary, V.BYTES), (pa.types.is_large_binary, V.BYTES),
             (pa.types.is_date32, V.DATE), (pa.types.is_timestamp, V.TIMESTAMP)]
    for is_it, kind in plain:
        if is_it(found):
            return kind
    if pa.types.is_uint64(found):
        return V.dec(20, 0)
    if pa.types.is_decimal(found):
        return V.dec(found.precision, found.scale)
    if pa.types.is_dictionary(found):
        return type_of_arrow(found.value_type)
    if pa.types.is_list(found) or pa.types.is_large_list(found) or pa.types.is_fixed_size_list(found):
        return V.list_of(type_of_arrow(found.value_type))
    if pa.types.is_struct(found):
        return V.record(*((field.name, type_of_arrow(field.type)) for field in found))
    raise ValueError(f"no type for {found}")


def arrow_table(data: dict, columns) -> pa.Table:
    arrays = [pa.array(data["k"], pa.int64())]
    arrays += [pa.array(data[name], arrow_type(kind)) for name, kind in columns]
    return pa.Table.from_arrays(arrays, names=["k", *(name for name, _ in columns)])


def microseconds(found):
    """The same type with timestamps in microseconds, which Python can hold."""
    if pa.types.is_timestamp(found):
        return pa.timestamp("us", tz=found.tz)
    if pa.types.is_list(found) or pa.types.is_large_list(found) or pa.types.is_fixed_size_list(found):
        return pa.list_(found.value_field.with_type(microseconds(found.value_type)))
    if pa.types.is_struct(found):
        return pa.struct([field.with_type(microseconds(field.type)) for field in found])
    return found


def from_arrow(table: pa.Table) -> tuple[dict, list]:
    """(neutral table sorted by k, [(name, type)]) of an Arrow table. A timestamp without a zone is UTC."""
    table = table.combine_chunks()
    order = sorted(range(table.num_rows), key=table.column("k").to_pylist().__getitem__)
    made, columns = {}, []
    for name in table.column_names:
        array = table.column(name)
        kind = V.INT if name == "k" else type_of_arrow(array.type)
        wanted = microseconds(array.type)
        if wanted != array.type:
            array = array.cast(wanted)
        found = array.to_pylist()
        if has_timestamp(kind):
            found = [aware(value) for value in found]
        made[name] = [V.neutral(found[at], kind) for at in order]
        if name != "k":
            columns.append((name, kind))
    return made, columns


def has_timestamp(kind) -> bool:
    if kind.kind == "list":
        return has_timestamp(kind.item)
    if kind.kind == "record":
        return any(has_timestamp(inner) for _, inner in kind.fields)
    return kind.kind == "timestamp"


def aware(value):
    if isinstance(value, dt.datetime):
        return value.replace(tzinfo=V.UTC) if value.tzinfo is None else value.astimezone(V.UTC)
    if isinstance(value, list):
        return [aware(item) for item in value]
    if isinstance(value, dict):
        return {name: aware(item) for name, item in value.items()}
    return value


PYTHON = {"int": int, "int32": int, "int16": int, "int8": int, "float": float, "float32": float, "bool": bool,
          "text": str, "bytes": bytes, "date": dt.date, "timestamp": dt.datetime, "decimal": Decimal}
MODELS: dict = {}


def annotation(kind):
    """What a program writes for this type, and the options of column()."""
    options = {}
    if kind.kind == "list":
        inner, _ = annotation(kind.item)
        return list[inner | None], options
    if kind.kind == "record":
        return model_class(None, kind.fields), options
    if kind.kind in ("int32", "int16", "int8", "float32"):
        options["bits"] = int(kind.kind[-2:].lstrip("t"))
    if kind.kind == "decimal":
        options["digits"], options["scale"] = kind.digits, kind.scale
    return PYTHON[kind.kind], options


def model_class(table, columns, required_key=True):
    key = (table, tuple((name, kind.wire) for name, kind in columns))
    if key in MODELS:
        return MODELS[key]
    notes, made = {}, {}
    if table:
        notes["k"] = Column[int]
    for name, kind in columns:
        inner, options = annotation(kind)
        notes[name] = Column[inner | None]
        made[name] = column(default=None, **options)
    fill = lambda space: space.update({"__annotations__": notes, "__module__": __name__, **made})
    cls = types.new_class(f"M{len(MODELS)}", (Model,), {"table": table, "key": "k"} if table else {}, fill)
    MODELS[key] = cls
    return cls


def wire_columns(columns):
    return [["k", "int"], *([name, kind.wire + "?"] for name, kind in columns)]


# Refusals that the reference says to send again: "overloaded" wasn't applied, and a read changes nothing.
RETRIED: dict = {}
READ_REFUSALS = (OverloadedError, StorageError)
# Queued request records are kept for 5 minutes, so a writer may have to wait that long for room.
WRITE_BUDGET_S, READ_BUDGET_S = 900, 120


def patient(work, refusals=READ_REFUSALS, budget=READ_BUDGET_S):
    """`work`, sent again with a growing pause while the server says it can't take it now."""
    started, pause = time.time(), 0.5
    while True:
        try:
            return work()
        except refusals as error:
            key = f"python {type(error).__name__}: {str(error)[:80]}"
            RETRIED[key] = RETRIED.get(key, 0) + 1
            if time.time() - started > budget:
                RETRIED["python gave up: " + key] = RETRIED.get("python gave up: " + key, 0) + 1
                raise
            time.sleep(pause)
            pause = min(pause * 2, 10)


def raw(db, operation, payload):
    """One operation as any client may send it: (True, result) or (False, message)."""
    try:
        done = db.submit(operation, payload).wait(timeout=600)
    except Exception as error:
        return False, f"{type(error).__name__}: {error}"
    if done.state == "succeeded":
        return True, done.result
    return False, json.dumps(done.error, default=str)


def create(db, name, columns):
    ok, found = raw(db, "table.create", {"name": name, "columns": wire_columns(columns), "key": "k",
                                         "format": "parquet"})
    if not ok:
        raise RuntimeError(f"table.create {name}: {found}")
    return db.table(name)


def insert(table, data, columns, make=None, batch=2000):
    names = ["k", *(name for name, _ in columns)]
    series = [data[name] for name in names]
    for start in range(0, len(data["k"]), batch):
        rows = [dict(zip(names, row)) for row in zip(*(one[start:start + batch] for one in series))]
        made = [make(**row) for row in rows] if make else rows
        patient(lambda: table.insert_many(made), (OverloadedError,), WRITE_BUDGET_S)


def of_rows(rows, columns) -> dict:
    rows = sorted(rows, key=lambda row: row.k)
    made = {"k": [str(row.k) for row in rows]}
    for name, kind in columns:
        made[name] = [V.neutral(vars(row)[name], kind) for row in rows]
    return made


def guard(result, sentence, name, work):
    """Runs a step that must not fail; an error is a failed case."""
    try:
        return work()
    except Exception as error:
        result.see(sentence, name, False, {"error": f"{type(error).__name__}: {str(error)[:600]}",
                                           "at": traceback.format_exc(limit=-2)[-600:]})
        return None


def same(result, sentence, name, want, got, columns, extra=None) -> bool:
    wrong = V.compare_columns(want, got, columns)
    detail = {"differences": wrong[:6], "columns_that_differ": len(wrong)} if wrong else None
    return result.see(sentence, name, not wrong, detail if extra is None else {**(detail or {}), **extra})


def types_of(db, path):
    ok, found = raw(db, "files.describe", {"files": path, "format": "parquet"})
    if not ok:
        raise RuntimeError(found)
    return {name: kind for name, kind in found["columns"]}


def bare(wire: str) -> str:
    return wire.replace("?", "")


# ---------------------------------------------------------------- what the sentences share

class World:
    def __init__(self, options, result) -> None:
        self.options, self.result = options, result
        self.out: Path = options.out
        self.folder = Folder()
        self.store = Store(self.folder.path)
        self.server = Server(options.binary, self.store, "database", self.folder.path, "server.log")
        self.db = self.connect(self.server)
        started = time.time()
        self.tables = {}
        for name, columns in (("scalars", V.SCALARS), ("lists", V.LISTS), ("record", V.NESTED[:1]),
                              ("deep", V.NESTED[1:])):
            data = V.make_table(columns, options.rows, name)
            self.tables[name] = (columns, data, V.neutral_table(data, columns), V.edge_count(columns))
        say(f"made the values in {time.time() - started:.0f} s")
        self.wrote: list = []

    @staticmethod
    def connect(server):
        return Database(server.url, TOKEN, mode="olap", timeout=600)

    def subset(self, name, randoms):
        """The boundary rows and the first `randoms` rows after them."""
        columns, data, want, edges = self.tables[name]
        end = edges + randoms
        return columns, {key: value[:end] for key, value in data.items()}, \
            {key: value[:end] for key, value in want.items()}

    def typescript(self, tasks, name):
        job = self.folder.path / f"ts-{name}.json"
        out = self.folder.path / f"ts-{name}.out.json"
        job.write_text(json.dumps({"url": self.server.url, "token": TOKEN, "orm": str(self.options.typescript),
                                   "out": str(out), "tasks": [{"id": at, **task} for at, task in enumerate(tasks)]}))
        done = subprocess.run(["node", "--max-old-space-size=8192", str(HERE / "ts.mjs"), str(job)],
                              capture_output=True, text=True, timeout=3600)
        if done.returncode:
            raise RuntimeError(f"node: {done.returncode}: {done.stderr[-2000:]}")
        answers = json.loads(out.read_text())
        for key, times in answers.pop("retried", {}).items():
            RETRIED["typescript " + key] = RETRIED.get("typescript " + key, 0) + times
        return [answers[str(at)] for at in range(len(tasks))]

    def close(self):
        self.server.kill()
        self.store.close()
        self.folder.close()


# ---------------------------------------------------------------- sentence 1

def arrow_schema_wrong(table: pa.Table, columns) -> list:
    wrong = []
    for name, kind in columns:
        found = table.schema.field(name).type
        try:
            seen = type_of_arrow(found).wire
        except ValueError:
            seen = str(found)
        unsigned = pa.types.is_unsigned_integer(found)
        if seen != kind.wire or unsigned or (pa.types.is_timestamp(found) and (found.unit, found.tz) != ("us", "UTC")):
            wrong.append([name, kind.wire, str(found)])
    return wrong


def sentence_1(w: World) -> None:
    result, db = w.result, w.db
    handles = {}
    for name, (columns, data, want, _) in w.tables.items():
        modelled = name in ("scalars", "record")

        def write(name=name, columns=columns, data=data, modelled=modelled):
            if modelled:
                model = model_class(f"py_{name}", columns)
                table = db.create_table(model)
                insert(table, data, columns, make=model)
                described = db.table(f"py_{name}").describe().columns
                result.see("1", f"python model creates the types of {name}",
                           {n: bare(t) for n, t in described.items()} == {n: bare(t) for n, t in wire_columns(columns)},
                           described)
            else:
                table = create(db, f"py_{name}", columns)
                insert(table, data, columns)
            return table

        started = time.time()
        table = guard(result, "1", f"python writes {name}", write)
        if table is None:
            continue
        handles[name] = table
        say(f"python wrote {name}: {len(data['k'])} rows in {time.time() - started:.0f} s")

        guard(result, "1", f"python reads {name}", lambda: same(
            result, "1", f"python ORM round trip: {name}", want, of_rows(table.collect(), columns), columns,
            {"rows": len(data["k"])}))
        if modelled:
            guard(result, "1", f"python reads {name} without a model", lambda: same(
                result, "1", f"python ORM round trip, no model: {name}", want,
                of_rows(db.table(f"py_{name}").collect(), columns), columns))

        def get(table=table, columns=columns, want=want):
            places = list(range(0, len(want["k"]), max(1, len(want["k"]) // 30))) + list(range(10))
            rows = [table.get(int(want["k"][at])) for at in places]
            expected = {key: [value[at] for at in sorted(set(places))] for key, value in want.items()}
            got = of_rows(list({row.k: row for row in rows}.values()), columns)
            same(result, "1", f"python get() by key: {name}", expected, got, columns, {"rows": len(expected["k"])})

        guard(result, "1", f"python get() {name}", get)

        def arrow(table=table, columns=columns, want=want, name=name):
            found = table.to_arrow()
            wrong = arrow_schema_wrong(found, columns)
            result.see("1", f"arrow types: {name}", not wrong, wrong[:8] or None)
            got, _ = from_arrow(found)
            same(result, "1", f"arrow out: {name}", want, got, columns, {"rows": found.num_rows})
            # Back in: the ORM takes rows, so the rows of the Arrow table are what goes in.
            again = create(db, f"arrow_{name}", columns)
            rows = found.to_pylist()
            for start in range(0, len(rows), 2000):
                again.insert_many(rows[start:start + 2000])
            same(result, "1", f"arrow round trip: {name}", want, of_rows(again.collect(), columns), columns)

        guard(result, "1", f"arrow {name}", arrow)

        def parquet(table=table, columns=columns, want=want, name=name):
            path = f"s3://outside/export/{name}"
            exported = table.export(path)
            result.see("1", f"export writes every row: {name}", exported == len(want["k"]), exported)
            described = types_of(db, path)
            expected = {n: bare(t) for n, t in wire_columns(columns)}
            seen = {n: bare(t) for n, t in described.items()}
            result.see("1", f"parquet keeps the types: {name}", seen == expected,
                       {n: [expected.get(n), seen.get(n)] for n in set(seen) | set(expected)
                        if seen.get(n) != expected.get(n)} or None)
            same(result, "1", f"parquet round trip, db.read: {name}", want,
                 of_rows(db.read(path, format="parquet").collect(), columns), columns)
            again = create(db, f"parquet_{name}", columns)
            loaded = again.load(path, format="parquet")
            same(result, "1", f"parquet round trip, table.load: {name}", want, of_rows(again.collect(), columns),
                 columns, {"loaded": [loaded.files, loaded.rows, loaded.bad_rows]})

        guard(result, "1", f"parquet {name}", parquet)

    typescript_round_trip(w)

    # A restart: the server is killed, and everything it acknowledged is read again.
    w.server.kill()
    w.server.start()
    say("the server was killed and started again")
    for name, (columns, data, want, _) in w.tables.items():
        for prefix in ("py", "ts", "arrow", "parquet"):
            guard(result, "1", f"after restart: {prefix}_{name}", lambda: same(
                result, "1", f"after a kill and restart: {prefix}_{name}", want,
                of_rows(db.table(f"{prefix}_{name}").collect(), columns), columns))


def typescript_round_trip(w: World) -> None:
    result, db = w.result, w.db
    for name, (columns, data, want, _) in w.tables.items():
        def run(name=name, columns=columns, data=data, want=want):
            spec = [[n, kind.spec()] for n, kind in columns]
            source = w.folder.path / f"ts-data-{name}.json"
            with open(source, "w") as file:
                json.dump(want, file)
            read = w.folder.path / f"ts-read-{name}.json"
            cross = w.folder.path / f"ts-cross-{name}.json"
            arrows = w.folder.path / f"ts-arrow-{name}"
            started = time.time()
            answers = w.typescript([
                {"do": "create", "table": f"ts_{name}", "columns": spec, "data": str(source), "batch": 2000},
                {"do": "read", "table": f"ts_{name}", "columns": spec, "out": str(read)},
                {"do": "read", "table": f"py_{name}", "columns": spec, "out": str(cross)},
                {"do": "arrow", "table": f"ts_{name}", "columns": spec, "out": str(arrows)},
            ], name)
            say(f"typescript did {name} in {time.time() - started:.0f} s")
            for at, label in enumerate(("writes", "reads its own", "reads python's", "gives arrow of")):
                if "failed" in answers[at]:
                    result.see("1", f"typescript {label} {name}", False, answers[at]["failed"][:600])

            def check(path, label, sampled=None):
                got = typed(json.loads(Path(path).read_text()), columns)
                expected = want if sampled is None else {k: [v[at] for at in sampled] for k, v in want.items()}
                same(result, "1", f"{label}: {name}", expected, got, columns, {"rows": len(expected["k"])})

            if "rows" in answers[1]:
                check(read, "typescript ORM round trip")
                check(f"{read}.get", "typescript get() by key", answers[1]["sampled"])
            if "rows" in answers[2]:
                check(cross, "typescript reads what python wrote")
            if "bytes" in answers[3]:
                found = pa.ipc.open_stream(arrows.read_bytes()).read_all()
                wrong = arrow_schema_wrong(found, columns)
                result.see("1", f"typescript arrow types: {name}", not wrong, wrong[:8] or None)
                same(result, "1", f"typescript arrow out: {name}", want, from_arrow(found)[0], columns)
            if "inserted" in answers[0]:
                same(result, "1", f"python reads what typescript wrote: {name}", want,
                     of_rows(db.table(f"ts_{name}").collect(), columns), columns)

        guard(result, "1", f"typescript {name}", run)


def typed(found: dict, columns) -> dict:
    """What TypeScript sent, through Python's values, so that both are written one way."""
    made = {"k": found["k"]}
    for name, kind in columns:
        made[name] = [V.neutral(V.from_neutral(value, kind), kind) for value in found[name]]
    return made


# ---------------------------------------------------------------- sentence 2

def plain_zero(value):
    """-0.0 and 0.0 are one value of a group and of a distinct, and either may stand for both."""
    if isinstance(value, list):
        return [plain_zero(item) for item in value]
    return "0000000000000000" if value == "8000000000000000" else value


def sql_value(value, kind, params) -> str:
    k = kind.kind
    if value is None:
        return "NULL"
    if k in V.BITS:
        return f"CAST('{value}' AS {dict(int='BIGINT', int32='INTEGER', int16='SMALLINT', int8='TINYINT')[k]})"
    if k in ("float", "float32"):
        text = "nan" if value != value else "inf" if value == math.inf else "-inf" if value == -math.inf else repr(value)
        return f"CAST('{text}' AS {'DOUBLE' if k == 'float' else 'FLOAT'})"
    if k == "bool":
        return "TRUE" if value else "FALSE"
    if k == "text":
        params.append(value)
        return "CAST(? AS VARCHAR)"
    if k == "bytes":
        return f"from_hex('{value.hex()}')"
    if k == "date":
        return f"CAST('{value.isoformat()}' AS DATE)"
    if k == "timestamp":
        return f"CAST('{V.neutral(value, kind)[:-1].replace('T', ' ')}+00' AS TIMESTAMPTZ)"
    return f"CAST('{V.neutral(value, kind)}' AS DECIMAL({kind.digits},{kind.scale}))"


NEST_Q = [*V.LISTS, *V.NESTED]


def holds_empty(value) -> bool:
    """Whether an item of a list or a field of a record is empty, at any depth."""
    if isinstance(value, list):
        return any(item is None or holds_empty(item) for item in value)
    if isinstance(value, dict):
        return any(item is None or holds_empty(item) for item in value.values())
    return False


def sentence_2(w: World) -> None:
    import duckdb

    result, db = w.result, w.db
    rng = random.Random("q")
    columns = [*V.SCALARS, *(("x_" + name, kind) for name, kind in V.SCALARS), *NEST_Q]
    pools = {}
    for name, kind in [*V.SCALARS, *NEST_Q]:
        found = V.boundaries(kind)
        r = random.Random("pool/" + name)
        found += [V.random_value(kind, r) for _ in range(max(0, 200 - len(found)))]
        if kind.kind in ("text", "bytes"):
            found = [value[:200] for value in found]
        # Long texts inside lists and records are checked by sentence 1; here they only slow both sides.
        pools[name] = json_short(found, kind)
    rows = w.options.q_rows
    data = {"k": list(range(rows))}
    for name, kind in [*V.SCALARS, *NEST_Q]:
        data[name] = [None if rng.random() < 0.1 else rng.choice(pools[name]) for _ in range(rows)]
    for name, kind in V.SCALARS:
        data["x_" + name] = [data[name][at] if rng.random() < 0.3 else None if rng.random() < 0.1
                             else rng.choice(pools[name]) for at in range(rows)]
    dim_rows = 203
    dim = {"k": list(range(dim_rows))}
    for name, kind in columns:
        pool = pools[name.removeprefix("x_")]
        dim[name] = [pool[at % len(pool)] for at in range(200)] + [None, pool[0], pool[1]]

    create(db, "q", columns)
    insert(db.table("q"), data, columns)
    create(db, "dim", columns)
    insert(db.table("dim"), dim, columns)
    Q, D = model_class("q", columns), model_class("dim", columns)
    q, d = db.table(Q), db.table(D)

    duck = duckdb.connect()
    duck.execute("SET TimeZone='UTC'")
    for name, table in (("q", data), ("dim", dim)):
        source = arrow_table(table, columns)
        duck.register("source", source)
        duck.execute(f"CREATE TABLE {name} AS SELECT * FROM source")
        duck.unregister("source")

    counted: dict = {}

    def check(column_name, what, ours, sql, params=(), how="keys", kinds=(), sample=None):
        """One query on both sides."""
        label = f"{what} on {column_name}"
        try:
            found = duck.execute(sql, list(params)).to_arrow_table()
        except Exception as error:
            result.see("2", f"(check) DuckDB can't run: {label}", None, str(error)[:300])
            return
        columns_ = [found.column(at).to_pylist() for at in range(found.num_columns)]
        expected = list(zip(*columns_)) if columns_ else []
        if kinds:
            expected = [tuple(V.neutral(aware(value) if kind and has_timestamp(kind) else value, kind) if kind else value
                              for value, kind in zip(row, kinds)) for row in expected]
        try:
            # After three queries that never got through, the others are not waited for as long.
            budget = 5 if sum(n for key, n in RETRIED.items() if key.startswith("python gave up")) >= 3 \
                else READ_BUDGET_S
            got = [tuple(vars(row).values()) for row in patient(lambda: ours().collect(), budget=budget)]
        except Exception as error:
            result.see("2", label, False, {"refused": f"{type(error).__name__}: {str(error)[:400]}", "sql": sql[:200]})
            counted[what] = counted.get(what, 0) + 1
            return
        if kinds:
            got = [tuple(V.neutral(value, kind) if kind else value for value, kind in zip(row, kinds)) for row in got]
        if how in ("group", "distinct"):
            expected = [tuple(plain_zero(v) if kind else v for v, kind in zip(row, kinds)) for row in expected]
            got = [tuple(plain_zero(v) if kind else v for v, kind in zip(row, kinds)) for row in got]
        if how != "ordered":
            expected, got = sorted(expected, key=repr), sorted(got, key=repr)
        counted[what] = counted.get(what, 0) + 1
        ok = expected == got
        detail = None
        if not ok:
            at = next((i for i, (a, b) in enumerate(zip(expected, got)) if a != b), min(len(expected), len(got)))
            detail = {"duckdb_rows": len(expected), "our_rows": len(got), "first_difference_at": at,
                      "duckdb": V.shown(expected[at:at + 3], 300), "ours": V.shown(got[at:at + 3], 300),
                      "sql": sql[:300], "params": V.shown(list(params))}
            if sample is not None:
                detail["values"] = sample(expected, got, at)
        result.see("2", label, ok, detail)

    def shows(name):
        def sample(expected, got, at):
            keys = [row[0] for row in (expected[at:at + 2] + got[at:at + 2]) if row and isinstance(row[0], int)]
            return {key: V.shown(data[name][key]) for key in keys if key < rows}
        return sample

    def keys(condition):
        return lambda: q.where(condition).select(Q.k)

    spark = Writers(w).spark()
    for name, table in (("q", data), ("dim", dim)):
        path = w.folder.path / f"spark-{name}.parquet"
        pq.write_table(arrow_table(table, columns), path, row_group_size=20_000)
        spark.read.parquet(str(path)).createOrReplaceTempView(name)

    def nested_order(name, op, sql_op):
        """A list or a record against another by order. PLAN.md: where PySpark 4 and DuckDB differ,
        PySpark's holds. So ours has to be PySpark's answer, and may differ from DuckDB's only in rows that
        have an empty item or field somewhere inside."""
        def ours():
            A = getattr(D, name)
            made = q.where(Q.k < 20_000).join(d, on=Q.k % 200 == D.k)
            return made.where(getattr(Q, name) < A if op == "<" else getattr(Q, name) >= A).select(Q.k)

        sql = (f'SELECT q.k FROM q JOIN dim ON q.k % 200 = dim.k '
               f'WHERE q.k < 20000 AND q.{{c}} {sql_op} dim.{{c}}')
        try:
            got = {row.k for row in patient(lambda: ours().collect())}
            by_duck = {row[0] for row in duck.execute(sql.format(c=f'"{name}"')).fetchall()}
            by_spark = {row[0] for row in spark.sql(sql.format(c=f"`{name}`")).collect()}
        except Exception as error:
            result.see("2", f"filter column {op} column on {name}", False,
                       {"refused": f"{type(error).__name__}: {str(error)[:400]}"})
            return
        apart = got ^ by_duck
        unexplained = sorted(k for k in apart if not (holds_empty(data[name][k]) or holds_empty(dim[name][k % 200])))
        detail = {"rows": len(got), "apart_from_duckdb": len(apart), "apart_without_an_empty_inside": unexplained[:5],
                  "apart_from_pyspark": sorted(got ^ by_spark)[:5]}
        result.see("2", f"filter column {op} column on {name}", got == by_spark and not unexplained, detail)
        counted[f"filter column {op} column"] = counted.get(f"filter column {op} column", 0) + 1

    scalar = dict(V.SCALARS)
    for name, kind in [*V.SCALARS, *NEST_Q]:
        C = getattr(Q, name)
        sql_c = f'"{name}"'
        sample = shows(name)
        is_scalar = name in scalar
        # Filters against values written in the query. A list or a record can't be written there.
        if is_scalar:
            X = getattr(Q, "x_" + name)
            literals = [pools[name][0], pools[name][1], pools[name][-1]]
            if kind.kind in ("float", "float32"):
                literals += [0.0, -0.0, math.nan, math.inf]
            if kind.kind == "timestamp":
                literals += [pools[name][2]]
            for value in literals:
                for op, sql_op, make in (("==", "=", lambda v: C == v), ("!=", "<>", lambda v: C != v),
                                         ("<", "<", lambda v: C < v), ("<=", "<=", lambda v: C <= v),
                                         (">", ">", lambda v: C > v), (">=", ">=", lambda v: C >= v)):
                    if kind.kind == "bool" and op not in ("==", "!="):
                        continue
                    params: list = []
                    sql = f"SELECT k FROM q WHERE {sql_c} {sql_op} {sql_value(value, kind, params)}"
                    check(name, f"filter {op}", lambda make=make, value=value: q.where(make(value)).select(Q.k),
                          sql, params, sample=sample)
            if kind.kind != "bool":
                low, high = sorted((pools[name][-2], pools[name][-3]))
                params = []
                sql = (f"SELECT k FROM q WHERE {sql_c} BETWEEN {sql_value(low, kind, params)} "
                       f"AND {sql_value(high, kind, params)}")
                check(name, "filter between", lambda: q.where(C.between(low, high)).select(Q.k), sql, params,
                      sample=sample)
            chosen = [pools[name][0], pools[name][3 % len(pools[name])], pools[name][-1]]
            params = []
            sql = f"SELECT k FROM q WHERE {sql_c} IN ({', '.join(sql_value(v, kind, params) for v in chosen)})"
            check(name, "filter is_in", lambda: q.where(C.is_in(chosen)).select(Q.k), sql, params, sample=sample)
        else:
            X = None
        check(name, "filter is_null", keys(C.is_null()), f"SELECT k FROM q WHERE {sql_c} IS NULL")
        check(name, "filter not is_null", keys(~C.is_null()), f"SELECT k FROM q WHERE {sql_c} IS NOT NULL")
        # One column against another. A list or a record is compared with its value one row further on.
        if is_scalar:
            other, sql_other = X, f'"x_{name}"'
            for op, sql_op, make in (("==", "=", lambda: C == other), ("<", "<", lambda: C < other),
                                     (">=", ">=", lambda: C >= other),
                                     ("same_as", "IS NOT DISTINCT FROM", lambda: C.same_as(other))):
                check(name, f"filter column {op} column", lambda make=make: q.where(make()).select(Q.k),
                      f"SELECT k FROM q WHERE {sql_c} {sql_op} {sql_other}", sample=sample)
        else:
            for op, sql_op in (("<", "<"), (">=", ">=")):
                nested_order(name, op, sql_op)
            for op, sql_op in (("==", "="), ("!=", "<>")):
                def ours(op=op):
                    A = getattr(D, name)
                    on = Q.k % 200 == D.k
                    made = q.where(Q.k < 20_000).join(d, on=on)
                    condition = C == A if op == "==" else C != A
                    return made.where(condition).select(Q.k)

                check(name, f"filter column {op} column", ours,
                      f"SELECT q.k FROM q JOIN dim ON q.k % 200 = dim.k WHERE q.k < 20000 AND q.{sql_c} {sql_op} dim.{sql_c}",
                      sample=sample)
        if kind.kind == "list" and kind.item.kind not in ("list", "record"):
            item = next(v for v in pools[name.removeprefix("l_")] if v is not None) if name.startswith("l_") else 1
            params = []
            sql = f"SELECT k FROM q WHERE list_contains({sql_c}, {sql_value(item, kind.item, params)})"
            check(name, "filter list_contains", lambda: q.where(C.list_contains(item)).select(Q.k), sql, params,
                  sample=sample)
        if kind.kind == "list":
            check(name, "filter list_length", keys(C.list_length() == 2), f"SELECT k FROM q WHERE len({sql_c}) = 2")
        # Groups, with a count and the first key of each.
        check(name, "group", lambda: q.select(C, n=count(), first=Q.k.min()),
              f"SELECT {sql_c}, count(*), min(k) FROM q GROUP BY {sql_c}", how="group", kinds=(kind, None, None))
        check(name, "distinct", lambda: q.select(C).distinct(), f"SELECT DISTINCT {sql_c} FROM q",
              how="distinct", kinds=(kind,))
        if is_scalar and kind.kind != "bool":
            check(name, "group min and max", lambda: q.select(Q.i8, low=C.min(), high=C.max()),
                  f"SELECT i8, min({sql_c}), max({sql_c}) FROM q GROUP BY i8", how="group",
                  kinds=(V.INT8, kind, kind))
        # Sorts. The key breaks every tie, and empty values are last in both directions.
        check(name, "sort ascending", lambda: q.order_by(C, Q.k).select(Q.k),
              f"SELECT k FROM q ORDER BY {sql_c} ASC NULLS LAST, k", how="ordered", sample=sample)
        check(name, "sort descending", lambda: q.order_by(C.desc(), Q.k).select(Q.k),
              f"SELECT k FROM q ORDER BY {sql_c} DESC NULLS LAST, k", how="ordered", sample=sample)
        # Joins on this column.
        small = 300 if kind.kind == "bool" else 3000
        for how, sql_how in (("inner", "JOIN"), ("left", "LEFT JOIN"), ("full", "FULL JOIN")):
            def ours(how=how):
                A = getattr(D, name)
                made = q.where(Q.k < small).join(d, on=C == A, how=how)
                return made.select(left=Q.k, right=D.k)

            check(name, f"{how} join", ours,
                  f'SELECT a.k, b.k FROM (SELECT * FROM q WHERE k < {small}) a {sql_how} dim b ON a.{sql_c} = b.{sql_c}',
                  how="pairs")
        for how, sql_how in (("semi", "EXISTS"), ("anti", "NOT EXISTS")):
            check(name, f"{how} join",
                  lambda how=how: q.join(d.where(D.k < 40), on=C == getattr(D, name), how=how).select(Q.k),
                  f"SELECT k FROM q a WHERE {sql_how} (SELECT 1 FROM dim b WHERE b.k < 40 AND a.{sql_c} = b.{sql_c})",
                  sample=sample)
        say(f"compared {name} with DuckDB")
    w.result.notes["duckdb_queries"] = {"total": sum(counted.values()), "by_kind": counted, "rows": rows}


def json_short(found, kind):
    """The same values with texts and bytes of at most 200."""
    def cut(value, kind):
        if value is None:
            return None
        if kind.kind in ("text", "bytes"):
            return value[:200]
        if kind.kind == "list":
            return [cut(item, kind.item) for item in value]
        if kind.kind == "record":
            return {name: cut(value[name], inner) for name, inner in kind.fields}
        return value

    return [cut(value, kind) for value in found]


# ---------------------------------------------------------------- sentence 3: writers

def stamps(kind, value, change):
    """`value` with every timestamp changed."""
    if value is None:
        return None
    if kind.kind == "timestamp":
        return change(value)
    if kind.kind == "list":
        return [stamps(kind.item, item, change) for item in value]
    if kind.kind == "record":
        return {name: stamps(inner, value[name], change) for name, inner in kind.fields}
    return value


def coarse(columns, data, step):
    """Every timestamp cut to whole milliseconds (step 1000) or seconds (1000000)."""
    change = lambda value: value.replace(microsecond=value.microsecond - value.microsecond % step
                                         if step < 1_000_000 else 0)
    return {"k": data["k"], **{name: [stamps(kind, v, change) for v in data[name]] for name, kind in columns}}


def nanos_range(columns, data):
    """Only the timestamps that 64 bits of nanoseconds hold."""
    low, high = dt.datetime(1678, 1, 1, tzinfo=V.UTC), dt.datetime(2262, 1, 1, tzinfo=V.UTC)
    change = lambda value: value if low <= value < high else None
    return {"k": data["k"], **{name: [stamps(kind, v, change) for v in data[name]] for name, kind in columns}}


def as_arrow(columns, data, unit="us", tz="UTC"):
    table = arrow_table(data, columns)
    if unit == "us" and tz == "UTC":
        return table

    def change(found):
        if pa.types.is_timestamp(found):
            return pa.timestamp(unit, tz=tz)
        if pa.types.is_list(found):
            return pa.list_(found.value_field.with_type(change(found.value_type)))
        if pa.types.is_struct(found):
            return pa.struct([f.with_type(change(f.type)) for f in found])
        return found

    return table.cast(pa.schema([f.with_type(change(f.type)) for f in table.schema]))


class Writers:
    """Writes the tables with each tool and setting into folders, and says what each folder has to give."""

    def __init__(self, w: World) -> None:
        self.w, self.root = w, w.folder.path / "written"
        self.full = {name: (columns, data, want) for name, (columns, data, want, _) in w.tables.items()
                     if name != "record"}
        self.full["record"] = (w.tables["record"][0], w.tables["record"][1], w.tables["record"][2])
        self.small = {name: w.subset(name, w.options.file_rows) for name in w.tables}
        self.big = big_values()
        self._spark = None
        self.sources = {}

    def add(self, writer, variant, table, folder, columns, want, source_is_truth=True, reference="pyarrow"):
        prefix = f"written/{writer}/{variant}/{table}"
        self.w.store.upload(folder, prefix)
        self.w.wrote.append({"writer": writer, "variant": variant, "table": table, "folder": folder,
                             "path": f"s3://outside/{prefix}", "columns": columns, "want": want,
                             "source_is_truth": source_is_truth, "reference": reference})

    # Spark ------------------------------------------------------------------

    def spark(self):
        if self._spark is None:
            from pyspark.sql import SparkSession

            self._spark = (SparkSession.builder.master("local[4]").appName("olap013")
                           .config("spark.driver.memory", "5g").config("spark.ui.enabled", "false")
                           .config("spark.sql.shuffle.partitions", "4")
                           .config("spark.driver.extraJavaOptions", f"-Duser.timezone={os.environ.get('TZ', 'UTC')}")
                           .getOrCreate())
            self._spark.sparkContext.setLogLevel("ERROR")
            self.w.result.notes["spark"] = {"version": self._spark.version,
                                            "zone": self._spark.conf.get("spark.sql.session.timeZone")}
        return self._spark

    def source(self, table, columns, data, zone="UTC", label=""):
        key = (table, zone, label)
        if key not in self.sources:
            path = self.w.folder.path / "sources" / f"{table}-{zone}-{label}.parquet"
            path.parent.mkdir(exist_ok=True)
            pq.write_table(as_arrow(columns, data, tz=zone), path, row_group_size=20_000)
            self.sources[key] = path
        return str(self.sources[key])

    def spark_variants(self):
        base = {"spark.sql.parquet.outputTimestampType": "INT96", "spark.sql.parquet.writeLegacyFormat": "false",
                "spark.sql.parquet.datetimeRebaseModeInWrite": "CORRECTED",
                "spark.sql.parquet.int96RebaseModeInWrite": "CORRECTED"}
        variants = [
            # name, settings of the session, options of the write, tables
            ("usual", {}, {}, "full"),
            ("micros", {"spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS"}, {}, "small"),
            ("millis", {"spark.sql.parquet.outputTimestampType": "TIMESTAMP_MILLIS"}, {}, "small"),
            ("ntz", {}, {}, "small"),
            ("nodict", {}, {"parquet.enable.dictionary": "false"}, "small"),
            ("v2pages", {}, {"parquet.writer.version": "PARQUET_2_0"}, "small"),
            ("largepages", {}, {"parquet.page.size": str(64 << 20), "parquet.block.size": str(256 << 20),
                                "parquet.page.row.count.limit": "1000000"}, "big+small"),
            ("gzip", {}, {"compression": "gzip"}, "small"),
            ("zstd", {}, {"compression": "zstd"}, "small"),
            ("uncompressed", {}, {"compression": "uncompressed"}, "small"),
            ("legacyformat", {"spark.sql.parquet.writeLegacyFormat": "true"}, {}, "small"),
            ("legacycalendar", {"spark.sql.parquet.datetimeRebaseModeInWrite": "LEGACY",
                                "spark.sql.parquet.int96RebaseModeInWrite": "LEGACY"}, {}, "small"),
            ("legacycalendarmicros", {"spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
                                      "spark.sql.parquet.datetimeRebaseModeInWrite": "LEGACY"}, {}, "small"),
        ]
        return base, variants

    def write_spark(self):
        spark = self.spark()
        base, variants = self.spark_variants()
        for variant, settings, options, which in variants:
            for name, value in {**base, **settings}.items():
                spark.conf.set(name, value)
            for table, (columns, data, want) in self.tables_of(which).items():
                zone = None if variant == "ntz" else "UTC"
                source = self.source(table, columns, data, zone, "small" if which != "full" else "full")
                folder = self.root / "spark" / variant / table
                guard(self.w.result, "3", f"(writer) spark {variant} {table}", lambda: (
                    spark.read.parquet(source).coalesce(2).write.mode("overwrite").options(**options)
                    .parquet(str(folder)),
                    self.add("spark", variant, table, folder, columns, want,
                             reference="source" if variant.startswith("legacycalendar") else "pyarrow")))
        # Codecs that the contract doesn't read.
        for codec in ("lz4", "lz4_raw"):
            columns, data, want = self.small["scalars"]
            folder = self.root / "spark" / codec / "scalars"
            spark.read.parquet(self.source("scalars", columns, data, "UTC", "small")).coalesce(1).write.option(
                "compression", codec).parquet(str(folder))
            self.add("spark", codec, "refusedcodec", folder, columns, want)

    def tables_of(self, which):
        if which == "full":
            return self.full
        if which == "small":
            return self.small
        return {**self.small, "big": self.big}

    # pandas -----------------------------------------------------------------

    def frame(self, columns, data, zone="UTC", unit="us"):
        import numpy as np
        import pandas as pd

        made = {"k": pd.array(data["k"], dtype="int64")}
        dtypes = {"int": "Int64", "int32": "Int32", "int16": "Int16", "int8": "Int8"}
        for name, kind in columns:
            found = data[name]
            if kind.kind in dtypes:
                made[name] = pd.array(found, dtype=dtypes[kind.kind])
            elif kind.kind in ("float", "float32"):
                numbers = np.array([0.0 if v is None else v for v in found],
                                   dtype="float64" if kind.kind == "float" else "float32")
                made[name] = pd.arrays.FloatingArray(numbers, np.array([v is None for v in found]))
            elif kind.kind == "bool":
                made[name] = pd.array(found, dtype="boolean")
            elif kind.kind == "text":
                made[name] = pd.array(found, dtype="str")
            elif kind.kind == "timestamp":
                if zone is None:
                    found = [None if v is None else v.replace(tzinfo=None) for v in found]
                made[name] = pd.Series(found, dtype=f"datetime64[{unit}, {zone}]" if zone else f"datetime64[{unit}]")
            else:
                if zone is None:
                    found = [stamps(kind, v, lambda t: t.replace(tzinfo=None)) for v in found]
                made[name] = pd.Series(found, dtype="object")
        return pd.DataFrame(made)

    def write_pandas(self):
        import pandas as pd

        ints = {"int", "int32", "int16", "int8"}
        variants = [
            # name, options of to_parquet, tables, kind of frame
            ("usual", {}, "full", "plain"),
            ("arrowtypes", {}, "full", "arrow"),
            ("nodict", {"use_dictionary": False}, "small", "plain"),
            ("gzip", {"compression": "gzip"}, "small", "plain"),
            ("zstd", {"compression": "zstd"}, "small", "plain"),
            ("uncompressed", {"compression": None}, "small", "plain"),
            ("int96", {"use_deprecated_int96_timestamps": True}, "small", "arrow"),
            ("millis", {"coerce_timestamps": "ms", "allow_truncated_timestamps": True}, "small", "arrow"),
            ("nanos", {"coerce_timestamps": None, "version": "2.6"}, "small", "nanos"),
            ("naive", {}, "small", "naive"),
            ("oldversion", {"version": "1.0"}, "small", "arrow"),
            ("v2pages", {"data_page_version": "2.0"}, "small", "arrow"),
            ("delta", {"use_dictionary": False, "version": "2.6"}, "scalars", "arrow"),
            ("largepages", {"data_page_size": 64 << 20}, "big+small", "plain"),
            ("manygroups", {"row_group_size": 500}, "small", "arrow"),
            ("brotli", {"compression": "brotli"}, "codec", "plain"),
            ("lz4", {"compression": "lz4"}, "codec", "plain"),
        ]
        for variant, options, which, shape in variants:
            if which == "scalars":
                chosen = {"scalars": self.small["scalars"]}
            elif which == "codec":
                chosen = {"refusedcodec": self.small["scalars"]}
            else:
                chosen = self.tables_of(which)
            for table, (columns, data, want) in chosen.items():
                folder = self.root / "pandas" / variant / table
                folder.mkdir(parents=True, exist_ok=True)

                def write(variant=variant, options=options, shape=shape, table=table, columns=columns, data=data,
                          want=want, folder=folder):
                    kept, expected = data, want
                    if shape == "nanos":
                        kept = nanos_range(columns, data)
                        expected = V.neutral_table(kept, columns)
                        frame = as_arrow(columns, kept, unit="ns").to_pandas(types_mapper=pd.ArrowDtype)
                    elif shape == "arrow":
                        frame = as_arrow(columns, kept).to_pandas(types_mapper=pd.ArrowDtype)
                    else:
                        frame = self.frame(columns, kept, zone=None if shape == "naive" else "UTC")
                    more = dict(options)
                    if variant == "delta":
                        encoding = {"k": "DELTA_BINARY_PACKED"}
                        for name, kind in columns:
                            if kind.kind in ints or kind.kind in ("date", "timestamp"):
                                encoding[name] = "DELTA_BINARY_PACKED"
                            elif kind.kind in ("text", "bytes"):
                                encoding[name] = "DELTA_BYTE_ARRAY" if kind.kind == "text" else "DELTA_LENGTH_BYTE_ARRAY"
                            elif kind.kind in ("float", "float32"):
                                encoding[name] = "BYTE_STREAM_SPLIT"
                        more["column_encoding"] = encoding
                    frame.to_parquet(folder / "part.parquet", engine="pyarrow", **more)
                    self.add("pandas", variant, table, folder, columns, expected,
                             source_is_truth=variant not in ("millis",))

                guard(self.w.result, "3", f"(writer) pandas {variant} {table}", write)

    # DuckDB -----------------------------------------------------------------

    def write_duckdb(self):
        import duckdb

        variants = [
            ("usual", "", "full", "tz"),
            ("naive", "", "small", "naive"),
            ("millis", "", "scalars", "TIMESTAMP_MS"),
            ("nanos", "", "scalars", "TIMESTAMP_NS"),
            ("seconds", "", "scalars", "TIMESTAMP_S"),
            ("gzip", ", COMPRESSION gzip", "small", "tz"),
            ("zstd", ", COMPRESSION zstd", "small", "tz"),
            ("uncompressed", ", COMPRESSION uncompressed", "small", "tz"),
            ("v2", ", PARQUET_VERSION V2", "small", "tz"),
            ("v2zstd", ", PARQUET_VERSION V2, COMPRESSION zstd", "small", "tz"),
            ("nodict", ", DICTIONARY_SIZE_LIMIT 1", "small", "tz"),
            ("dictionary", "", "repeated", "tz"),
            ("largepages", ", ROW_GROUP_SIZE 1000000", "big+small", "tz"),
            ("manygroups", ", ROW_GROUP_SIZE 2048", "small", "tz"),
            ("brotli", ", COMPRESSION brotli", "codec", "tz"),
            ("lz4_raw", ", COMPRESSION lz4_raw", "codec", "tz"),
        ]
        duck = duckdb.connect()
        duck.execute("SET TimeZone='UTC'")
        for variant, options, which, shape in variants:
            if which == "scalars":
                chosen = {"scalars": self.small["scalars"]}
            elif which == "codec":
                chosen = {"refusedcodec": self.small["scalars"]}
            elif which == "repeated":
                chosen = {table: repeated(*made) for table, made in self.small.items()}
            else:
                chosen = self.tables_of(which)
            for table, (columns, data, want) in chosen.items():
                folder = self.root / "duckdb" / variant / table
                folder.mkdir(parents=True, exist_ok=True)

                def write(variant=variant, options=options, shape=shape, table=table, columns=columns, data=data,
                          want=want, folder=folder):
                    kept, expected = data, want
                    if shape == "TIMESTAMP_NS":
                        kept = nanos_range(columns, data)
                        expected = V.neutral_table(kept, columns)
                    if shape in ("TIMESTAMP_MS", "TIMESTAMP_S"):
                        kept = coarse(columns, data, 1000 if shape == "TIMESTAMP_MS" else 1_000_000)
                        expected = V.neutral_table(kept, columns)
                    zone = None if shape != "tz" else "UTC"
                    duck.register("source", as_arrow(columns, kept, tz=zone))
                    select = "*"
                    if shape.startswith("TIMESTAMP_"):
                        select = ", ".join(f'CAST("{n}" AS {shape}) AS "{n}"' if k.kind == "timestamp" else f'"{n}"'
                                           for n, k in [("k", V.INT), *columns])
                    duck.execute(f"COPY (SELECT {select} FROM source ORDER BY k) TO '{folder / 'part.parquet'}' "
                                 f"(FORMAT parquet{options})")
                    duck.unregister("source")
                    # pyarrow cannot open DuckDB's version 2 pages, so what they hold is what DuckDB was given.
                    self.add("duckdb", variant, table, folder, columns, expected,
                             reference="source" if variant.startswith("v2") else "pyarrow")

                guard(self.w.result, "3", f"(writer) duckdb {variant} {table}", write)


def repeated(columns, data, want):
    """4,000 rows that take turns among the first 40, the boundary values among them."""
    take = lambda held, key: {"k": [key(at) for at in range(4000)],
                              **{name: [held[name][at % 40] for at in range(4000)] for name, _ in columns}}
    return columns, take(data, int), take(want, str)


def big_values():
    """Pages far larger than usual: a few rows with texts and bytes of megabytes."""
    rng = random.Random("big")
    columns = [("s", V.TEXT), ("y", V.BYTES), ("l_s", V.list_of(V.TEXT))]
    data = {"k": list(range(24))}
    data["s"] = [None if at % 7 == 3 else "".join(rng.choice("abcdefgh ") for _ in range(1000)) * (200 + 90 * at)
                 for at in range(24)]
    data["y"] = [None if at % 5 == 2 else rng.randbytes(1000) * (100 + 80 * at) for at in range(24)]
    data["l_s"] = [None if at % 9 == 4 else ["q" * (10_000 * at), None, ""] for at in range(24)]
    return columns, data, V.neutral_table(data, columns)


# ---------------------------------------------------------------- sentence 3: reading

def facts(folder: Path) -> dict:
    """What the files of a folder are like, so that a variant is what its name says."""
    found = {"files": 0, "codecs": set(), "encodings": set(), "physical_of_timestamps": set(), "rows": 0}
    for path in sorted(folder.rglob("*.parquet")):
        meta = pq.ParquetFile(path).metadata
        found["files"] += 1
        found["rows"] += meta.num_rows
        for at in range(meta.num_row_groups):
            group = meta.row_group(at)
            for c in range(group.num_columns):
                chunk = group.column(c)
                found["codecs"].add(chunk.compression)
                found["encodings"].update(chunk.encodings)
                if chunk.path_in_schema == "t":
                    logical = str(meta.schema.column(c).logical_type)
                    found["physical_of_timestamps"].add(f"{chunk.physical_type} {logical}")
    return {key: sorted(value) if isinstance(value, set) else value for key, value in found.items()}


def parquet_files(folder: Path):
    return [str(path) for path in sorted(folder.rglob("*.parquet"))]


def reference_of(entry) -> tuple[dict, list]:
    """What the files hold, as pyarrow reads them, which knows nothing of our server."""
    tables = [pq.read_table(path, coerce_int96_timestamp_unit="us") for path in parquet_files(entry["folder"])]
    return from_arrow(pa.concat_tables(tables))


def read_case(w: World, db, entry, sentence="3", skip=0):
    """(did it read equal, detail) of one folder of files against one server. `skip` leaves out the rows
    with keys below it."""
    result = w.result
    name = f"{entry['writer']} {entry['variant']}: {entry['table']}"
    columns = entry["columns"]
    if entry["reference"] == "source":
        want, kinds = entry["want"], columns
    else:
        want, kinds = reference_of(entry)
        wrong = V.compare_columns(entry["want"], want, columns)
        if entry["source_is_truth"] and wrong:
            result.see(sentence, f"(writer changed values) {name}", None, wrong[:4])
    described = types_of(db, entry["path"])
    query = db.read(entry["path"], format="parquet")
    if skip:
        query = query.where(col.k >= skip)
        kept = [at for at, key in enumerate(want["k"]) if int(key) >= skip]
        want = {name: [values[at] for at in kept] for name, values in want.items()}
    rows = query.collect()
    got = of_rows(rows, kinds)
    expected_types = {"k": "int", **{n: k.wire.replace("?", "") for n, k in kinds}}
    seen_types = {n: bare(t) for n, t in described.items()}
    differing = V.compare_columns(want, got, kinds)
    types_differ = {n: [expected_types.get(n), seen_types.get(n)] for n in set(expected_types) | set(seen_types)
                    if expected_types.get(n) != seen_types.get(n)}
    detail = {"rows": len(want["k"])}
    if differing:
        detail["differences"] = differing[:5]
        detail["columns_that_differ"] = len(differing)
    if types_differ:
        detail["types_expected_and_read"] = types_differ
    return not differing and not types_differ, detail


def sentence_3(w: World) -> None:
    result, db = w.result, w.db
    writers = Writers(w)
    for write in (writers.write_spark, writers.write_pandas, writers.write_duckdb):
        started = time.time()
        guard(result, "3", f"(writer) {write.__name__}", write)
        say(f"{write.__name__} took {time.time() - started:.0f} s")

    seen = {}
    for entry in w.wrote:
        name = f"{entry['writer']} {entry['variant']}: {entry['table']}"
        guard(result, "3", f"(facts) {name}", lambda: seen.__setitem__(name, facts(entry["folder"])))
        if entry["table"] == "refusedcodec":
            refused_codec(w, entry)
            continue

        def read(entry=entry, name=name):
            ok, detail = read_case(w, db, entry)
            result.see("3", f"reads equal, {name}", ok, detail)
            if entry["variant"] in ("usual", "arrowtypes"):
                want, kinds = reference_of(entry)
                label = f"l_{entry['writer']}_{entry['variant']}_{entry['table']}"
                table = create(db, label, kinds)
                table.load(entry["path"], format="parquet")
                same(result, "3", f"loads equal, {name}", want, of_rows(table.collect(), kinds), kinds)

        guard(result, "3", f"reads equal, {name}", read)
    result.notes["written"] = seen
    reverse(w, writers)


def refused_codec(w: World, entry) -> None:
    """PLAN.md: Parquet files are read with snappy, gzip, zstd or none. Another codec has to be refused clean."""
    name = f"{entry['writer']} {entry['variant']}"
    table = f"codec_{entry['writer']}_{entry['variant']}"
    guard(w.result, "3", f"codec {name}", lambda: create(w.db, table, entry["columns"]))
    message = None
    try:
        w.db.table(table).load(entry["path"], format="parquet")
    except Exception as error:
        message = str(error)
    rows = w.db.table(table).count()
    w.result.see("3", f"codec outside the contract is refused and nothing loaded: {name}",
                 message is not None and rows == 0, {"message": (message or "")[:300], "rows": rows})


def reverse(w: World, writers: Writers) -> None:
    """Our files, as export() writes them, read by Spark, pandas and DuckDB."""
    import duckdb
    import pandas as pd

    result, db = w.result, w.db
    duck = duckdb.connect()
    duck.execute("SET TimeZone='UTC'")
    exports = {}
    big_columns, big_data, big_want = writers.big

    def make_big():
        table = create(db, "py_big", big_columns)
        insert(table, big_data, big_columns, batch=1)
        table.export("s3://outside/export/big")

    guard(result, "3", "export of large values", make_big)
    tables = {name: (columns, want) for name, (columns, _, want, _) in w.tables.items()}
    tables["big"] = (big_columns, big_want)
    for name, (columns, want) in tables.items():
        def fetch(name=name):
            path = f"s3://outside/export/{name}"
            folder = w.folder.path / "exported" / name
            if not w.store.download(f"export/{name}", folder):
                if f"py_{name}" not in {t.name for t in db.tables()}:
                    held = w.tables[name]
                    insert(create(db, f"py_{name}", columns), held[1], columns)
                db.table(f"py_{name}").export(path)
                w.store.download(f"export/{name}", folder)
            exports[name] = folder

        guard(result, "3", f"export {name}", fetch)
        folder = exports.get(name)
        if folder is None:
            continue
        files = parquet_files(folder)
        result.notes.setdefault("exported", {})[name] = facts(folder)

        def by_duckdb(name=name, columns=columns, want=want):
            found = duck.execute("SELECT * FROM read_parquet(?)", [files]).to_arrow_table()
            described = {row[0]: row[1] for row in
                         duck.execute("DESCRIBE SELECT * FROM read_parquet(?)", [files]).fetchall()}
            expected = {"k": "BIGINT", **{n: duck_type(k) for n, k in columns}}
            result.see("3", f"DuckDB sees our types: {name}", described == expected,
                       {n: [expected.get(n), described.get(n)] for n in expected if expected[n] != described.get(n)}
                       or None)
            same(result, "3", f"DuckDB reads our files: {name}", want, from_arrow(found)[0], columns)

        def by_pandas(name=name, columns=columns, want=want):
            frame = pd.concat([pd.read_parquet(path, dtype_backend="pyarrow") for path in files], ignore_index=True)
            found = pa.Table.from_pandas(frame, preserve_index=False)
            same(result, "3", f"pandas reads our files: {name}", want, from_arrow(found)[0], columns)
            wrong = arrow_schema_wrong(found, columns)
            result.see("3", f"pandas sees our types: {name}", not wrong, wrong[:8] or None)
            plain = pd.concat([pd.read_parquet(path) for path in files], ignore_index=True)
            result.see("3", f"(pandas with its default types, {name})", None,
                       {n: str(t) for n, t in list(plain.dtypes.items())[:18]})

        def by_spark(name=name, columns=columns, want=want):
            spark = writers.spark()
            frame = spark.read.parquet(*files)
            described = {f.name: f.dataType.simpleString() for f in frame.schema.fields}
            expected = {"k": "bigint", **{n: spark_type(k) for n, k in columns}}
            result.see("3", f"Spark sees our types: {name}", described == expected,
                       {n: [expected.get(n), described.get(n)] for n in expected if expected[n] != described.get(n)}
                       or None)
            found = frame.toArrow()
            same(result, "3", f"Spark reads our files: {name}", want, from_arrow(found)[0], columns)

        for reader in (by_duckdb, by_pandas, by_spark):
            guard(result, "3", f"{reader.__name__} {name}", reader)


def duck_type(kind) -> str:
    plain = {"int": "BIGINT", "int32": "INTEGER", "int16": "SMALLINT", "int8": "TINYINT", "float": "DOUBLE",
             "float32": "FLOAT", "bool": "BOOLEAN", "text": "VARCHAR", "bytes": "BLOB", "date": "DATE",
             "timestamp": "TIMESTAMP WITH TIME ZONE"}
    if kind.kind in plain:
        return plain[kind.kind]
    if kind.kind == "decimal":
        return f"DECIMAL({kind.digits},{kind.scale})"
    if kind.kind == "list":
        return duck_type(kind.item) + "[]"
    return "STRUCT(" + ", ".join(f"{n} {duck_type(k)}" for n, k in kind.fields) + ")"


def spark_type(kind) -> str:
    plain = {"int": "bigint", "int32": "int", "int16": "smallint", "int8": "tinyint", "float": "double",
             "float32": "float", "bool": "boolean", "text": "string", "bytes": "binary", "date": "date",
             "timestamp": "timestamp"}
    if kind.kind in plain:
        return plain[kind.kind]
    if kind.kind == "decimal":
        return f"decimal({kind.digits},{kind.scale})"
    if kind.kind == "list":
        return f"array<{spark_type(kind.item)}>"
    return "struct<" + ",".join(f"{n}:{spark_type(k)}" for n, k in kind.fields) + ">"


# ---------------------------------------------------------------- the negative control

def control(w: World) -> None:
    result = w.result
    if not w.wrote:
        writers = Writers(w)
        for write in (writers.write_spark, writers.write_pandas, writers.write_duckdb):
            write()
    server = Server(w.options.localzone, w.store, "database2", w.folder.path, "localzone.log")
    try:
        db = w.connect(server)
        chosen = [e for e in w.wrote if e["table"] == "scalars" and (e["writer"], e["variant"]) in
                  [*ZONELESS, ("spark", "micros"), ("pandas", "usual"), ("duckdb", "usual")]]
        failed, passed, seen = [], [], {}
        for entry in chosen:
            name = f"{entry['writer']} {entry['variant']}"
            try:
                # Without the boundary rows: a changed build sends a time past year 9999 for the last of them,
                # which ends the read before any value can be compared.
                ok, detail = read_case(w, db, entry, sentence="control", skip=w.tables["scalars"][3])
            except Exception as error:
                ok, detail = None, {"error": str(error)[:400]}
            (passed if ok else failed).append(name)
            seen[name] = {"equal": ok, **{k: v for k, v in detail.items() if k in ("error", "columns_that_differ")},
                          "first": detail.get("differences", [None])[0]}
        zoneless = [f"{a} {b}" for a, b in ZONELESS]
        result.notes["control"] = seen
        result.see("control", "the changed build reads zoneless timestamps of files wrong, and (3) fails",
                   set(zoneless) <= {name for name in failed if "columns_that_differ" in seen[name]}
                   and set(passed) == {"spark micros", "pandas usual", "duckdb usual"},
                   {"failed": failed, "passed": passed, "cases": seen})
    finally:
        server.kill()


# ----------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--localzone", type=Path, required=True)
    parser.add_argument("--typescript", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=100_000, help="random values of each type")
    parser.add_argument("--q-rows", type=int, default=100_000, help="rows that DuckDB and we query")
    parser.add_argument("--file-rows", type=int, default=5_000, help="random rows of the files with other settings")
    parser.add_argument("--only", default="1,2,3,4,control")
    options = parser.parse_args()
    options.out.mkdir(parents=True, exist_ok=True)
    result = Result(options.out)
    result.notes.update(
        zone={"TZ": os.environ.get("TZ"), "name": time.tzname, "offset_s": -time.timezone},
        server_sha256=hashlib.sha256(options.binary.read_bytes()).hexdigest(),
        localzone_sha256=hashlib.sha256(options.localzone.read_bytes()).hexdigest(),
        sizes={"rows": options.rows, "q_rows": options.q_rows, "file_rows": options.file_rows},
        versions={name: __import__(name).__version__ for name in ("duckdb", "pandas", "pyarrow", "pyspark")})
    say("run", json.dumps(result.notes))
    result.notes["retried"] = RETRIED
    world = World(options, result)
    sys.modules.setdefault("check", sys.modules[__name__])
    from sentence4 import sentence_4

    steps = {"1": sentence_1, "2": sentence_2, "3": sentence_3, "4": sentence_4, "control": control}
    try:
        for key in options.only.split(","):
            started = time.time()
            say(f"---- sentence {key}: {SENTENCES[key]}")
            if not world.server.alive():
                result.see(key, "the server was still running", False, "it had ended; started again")
                world.server.start()
            guard(result, key, f"(check) sentence {key} ran to its end", lambda: steps[key](world))
            say(f"---- sentence {key} took {time.time() - started:.0f} s: {result.totals()[key]}")
            result.save()
    finally:
        result.save()
        for log in ("server.log", "localzone.log"):
            path = world.folder.path / log
            if path.exists():
                (options.out / log).write_text(path.read_text(errors="replace")[-8_000_000:])
        world.close()
    judged = [c for c in result.cases if c["ok"] is not None]
    failures = sum(not c["ok"] for c in judged)
    say(json.dumps(result.totals()))
    print(f"\nRan {len(judged)} tests in {time.time() - result.started:.3f}s\n")
    print(f"FAILED (failures={failures})" if failures else "OK")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
