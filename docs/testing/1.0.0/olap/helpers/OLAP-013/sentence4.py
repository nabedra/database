"""Sentence 4: what there is no type for is refused with the column's name, before anything is written.

Every case uses a column called zz_bad. It holds when something raises, the message has that name, and
nothing was written: no table, no row.
"""
from __future__ import annotations

import datetime as dt
import types
import typing
import uuid
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
from nabedra import Column, Model, column

import values as V
from check import Writers, create, guard, model_class, raw, say

UTC = V.UTC


def judge(result, name, message, written, names=("zz_bad",), extra=None):
    """message is None when nothing was refused."""
    detail = {"message": None if message is None else message[:300], "written": written, **(extra or {})}
    ok = message is not None and any(n in message for n in names) and not written
    return result.see("4", name, ok, detail)


def table_names(db) -> set:
    return {table.name for table in db.tables()}


def attempt(work):
    try:
        work()
    except Exception as error:
        return f"{type(error).__name__}: {error}"
    return None


# ---------------------------------------------------------------- a table

def tables(w) -> None:
    result, db = w.result, w.db
    # "decimal" without digits is decimal(18,4), as PLAN.md says, so it isn't here.
    wires = ["uint8", "uint32", "uint64", "int128", "int64", "float16", "float64", "double", "utf8", "string",
             "decimal(39,0)", "decimal(40,2)", "decimal(5,6)", "decimal(0,0)", "decimal(9,-1)", "time",
             "timestamp_ntz", "timestamptz", "timestamp(9)", "interval", "duration", "uuid", "json", "variant",
             "map(text, int)", "set(int)", "list", "list()", "list(uuid)", "list(map(text,int))", "record",
             "record{}", "record{a: uuid}", "record{a: list(time)}", "int??", ""]
    for at, wire in enumerate(wires):
        name = f"zz_table_{at}"
        ok, found = raw(db, "table.create", {"name": name, "columns": [["k", "int"], ["zz_bad", wire]], "key": "k",
                                             "format": "parquet"})
        judge(result, f"table.create refuses {wire!r}", None if ok else str(found), name in table_names(db))


# ---------------------------------------------------------------- a model

def python_models(w) -> None:
    result, db = w.result, w.db

    def inner_with_uuid():
        class Deep(Model):
            zz_inner: Column[uuid.UUID]

        return Deep

    cases = {
        "dict": (lambda: dict, {}), "dict[str, int]": (lambda: dict[str, int], {}), "UUID": (lambda: uuid.UUID, {}),
        "time": (lambda: dt.time, {}), "timedelta": (lambda: dt.timedelta, {}), "complex": (lambda: complex, {}),
        "set[int]": (lambda: set[int], {}), "tuple[int, str]": (lambda: tuple[int, str], {}),
        "object": (lambda: object, {}), "Any": (lambda: typing.Any, {}), "int | str": (lambda: int | str, {}),
        "bare list": (lambda: list, {}), "list[UUID]": (lambda: list[uuid.UUID], {}),
        "list[dict] | None": (lambda: list[dict] | None, {}), "bytearray": (lambda: bytearray, {}),
        "a model with a UUID field": (inner_with_uuid, {}),
        "decimal of 39 digits": (lambda: Decimal, {"digits": 39, "scale": 0}),
        "decimal of scale above its digits": (lambda: Decimal, {"digits": 5, "scale": 6}),
        "decimal of 0 digits": (lambda: Decimal, {"digits": 0, "scale": 0}),
        "int of 12 bits": (lambda: int, {"bits": 12}), "int of 128 bits": (lambda: int, {"bits": 128}),
        "float of 16 bits": (lambda: float, {"bits": 16}),
    }
    for at, (label, (made_type, options)) in enumerate(cases.items()):
        table = f"zz_model_{at}"

        def declare():
            kind = made_type()
            notes = {"k": Column[int], "zz_bad": Column[kind]}
            extra = {"zz_bad": column(**options)} if options else {}
            cls = types.new_class("Bad", (Model,), {"table": table, "key": "k"},
                                  lambda space: space.update({"__annotations__": notes, "__module__": __name__,
                                                              **extra}))
            db.create_table(cls)

        message = attempt(declare)
        judge(result, f"python model refuses {label}", message, table in table_names(db), ("zz_bad", "zz_inner"))


TS_MODELS = ["decimal39", "decimalScale", "decimal0", "int128", "int24", "float16", "listNothing", "listUndefined",
             "recordNothing", "recordUndefined", "noType", "jsType"]


def typescript_models(w) -> None:
    result, db = w.result, w.db
    answers = w.typescript([{"do": "model", "case": case, "table": f"zz_tsmodel_{case}"} for case in TS_MODELS],
                           "models")
    for case, answer in zip(TS_MODELS, answers):
        if "failed" in answer:
            result.see("4", f"typescript model {case}", False, answer)
            continue
        judge(result, f"typescript model refuses {case}", answer.get("message") if answer["refused"] else None,
              f"zz_tsmodel_{case}" in table_names(db))


# ---------------------------------------------------------------- an insert

SMALL_RECORD = V.record(("a", V.INT8), ("s", V.TEXT))


class Unrelated:
    def __init__(self):
        self.zzz = 1


def insert_types():
    return {
        "text": V.TEXT, "int": V.INT, "int8": V.INT8, "int16": V.INT16, "int32": V.INT32, "float": V.FLOAT,
        "float32": V.FLOAT32, "dec": V.dec(9, 2), "dec38": V.dec(38, 0), "bool": V.BOOL, "date": V.DATE,
        "timestamp": V.TIMESTAMP, "bytes": V.BYTES, "list": V.list_of(V.INT8), "record": SMALL_RECORD,
    }


def python_inserts(w) -> None:
    result, db = w.result, w.db
    some = uuid.UUID(int=7)
    utc = dt.datetime(2026, 1, 1, tzinfo=UTC)
    cases = {
        "text": [some, 5, dt.time(1, 2), b"x", "a\ud800"],
        "int": [some, dt.timedelta(1), 1.5, "7", True, Decimal("1.5"), 2**63, 1 + 2j],
        "int8": [128, -129], "int16": [32768], "int32": [2**31],
        "float": [Decimal("1.5"), "1.0", True, some], "float32": [1e39, -1e39],
        "dec": [1.5, Decimal("NaN"), Decimal("Infinity"), Decimal("10000000.00"), Decimal("1.005"), "1.00", True],
        "dec38": [Decimal(10) ** 38, 10**38],
        "bool": [1, "true"], "date": [utc, "2026-01-01", dt.time(1), 5],
        "timestamp": [dt.datetime(2026, 1, 1), dt.date(2026, 1, 1), dt.time(1), "2026-01-01T00:00:00Z", 5],
        "bytes": ["x", bytearray(b"x"), memoryview(b"x"), 5],
        "list": [{1}, {"a": 1}, [1, "a"], [128], "12", [some]],
        "record": [5, "x", [1, "x"], {"a": "1"}, {"a": 128}, {"s": some}, object(), Unrelated()],
    }
    kinds = insert_types()
    for label, bad in cases.items():
        columns = [("zz_bad", kinds[label])]
        table = create(db, f"zz_py_{label}", columns)
        for at, value in enumerate(bad):
            before = table.count()
            good = {"k": at * 2, "zz_bad": None}
            message = attempt(lambda: table.insert_many([good, {"k": at * 2 + 1, "zz_bad": value}]))
            after = table.count()
            stored = None
            if after != before:
                row = table.get(at * 2 + 1)
                stored = V.shown(None if row is None else row.zz_bad)
            shown = "object()" if type(value) is object else "an object of another class" if isinstance(
                value, Unrelated) else V.shown(value, 60)
            judge(result, f"python insert refuses {shown} into {kinds[label].wire}", message,
                  after != before, extra={"stored": stored})
    # A record with a field that the column doesn't have is another shape than the column's.
    table = db.table("zz_py_record")
    message = attempt(lambda: table.insert({"k": 900, "zz_bad": {"a": 1, "s": "x", "zz_extra": 2}}))
    row = table.get(900)
    result.see("4", "(python insert of a record with a field the column doesn't have)", None,
               {"message": message, "stored": None if row is None else V.shown(row.zz_bad)})


def typescript_inserts(w) -> None:
    result, db = w.result, w.db
    cases = {
        "text": ["number", "bigint", "surrogate", "date", "object", "symbol", "function", "bool"],
        "int": ["fraction", "nan", "string", "object", "bool", "unsafe", "i64over", "map", "set", "date"],
        "int8": ["i8over"], "int16": ["i16over"], "int32": ["i32over"],
        "float": ["string", "date", "object", "bool"], "float32": ["string"],
        "dec": ["digits", "places", "nan", "bool", "object"], "bool": ["number", "string"],
        "date": ["invalidDate", "day", "number", "date"], "timestamp": ["invalidDate", "nanos", "local", "number"],
        "bytes": ["string", "list", "number"], "list": ["set", "map", "object", "string"],
        "record": ["number", "string", "list", "map", "set", "date", "regexp", "function"],
    }
    kinds = insert_types()
    tasks, labels = [], []
    for label, bad in cases.items():
        create(db, f"zz_ts_{label}", [("zz_bad", kinds[label])])
        spec = [["zz_bad", kinds[label].spec()]]
        for case in bad:
            tasks.append({"do": "insert", "case": case, "table": f"zz_ts_{label}", "columns": spec})
            labels.append((label, case, None))
    for label, case, wrap in (("list", "i8over", "list"), ("list", "string", "list"), ("record", "i8over", "record"),
                              ("record", "string", "record")):
        spec = [["zz_bad", kinds[label].spec()]]
        tasks.append({"do": "insert", "case": case, "wrap": wrap, "table": f"zz_ts_{label}", "columns": spec})
        labels.append((label, case, wrap))
    answers = w.typescript(tasks, "inserts")
    for at, ((label, case, wrap), answer) in enumerate(zip(labels, answers)):
        name = f"typescript insert refuses {case}{' inside a ' + wrap if wrap else ''} into {kinds[label].wire}"
        if "failed" in answer:
            result.see("4", name, False, answer)
            continue
        first = 1_000_000 + at * 10
        table = db.table(model_class(f"zz_ts_{label}", [("zz_bad", kinds[label])]))
        found = table.where(table_key(table) >= first, table_key(table) <= first + 1).count()
        judge(result, name, answer.get("message") if answer["refused"] else None, found != 0,
              extra={"stored": answer.get("stored"), "rows_of_the_batch_saved": found})


def table_key(table):
    return table._source.k


def server_inserts(w) -> None:
    """The server checks every type again, whatever a client sends."""
    result, db = w.result, w.db
    cases = {
        "text": [5, True], "int": [1.5, "1", True, 9223372036854775808], "int8": [128], "int16": [32768],
        "int32": [2147483648], "float": ["abc", "1.5", True], "float32": [1e39],
        "dec": [1.5, "10000000.00", "1.005", "NaN", "1e3"], "bool": [1, "true"],
        "date": ["2026-02-30", "0000-01-01", "10000-01-01", 5],
        "timestamp": ["2026-01-01T00:00:00.0000001Z", "2026-01-01T24:00:00Z", 5],
        "bytes": ["!!!", 5], "list": [5, [128], ["a"]], "record": ["x", 5, {"a": 1, "zz": 2}, {"a": 128}],
    }
    kinds = insert_types()
    for label, bad in cases.items():
        table = create(db, f"zz_raw_{label}", [("zz_bad", kinds[label])])
        table_id = table.describe().id
        for at, value in enumerate(bad):
            before = table.count()
            ok, found = raw(db, "table.insert_many", {"table_id": table_id, "columns": ["k", "zz_bad"],
                                                      "values": [[at * 2, at * 2 + 1], [None, value]]})
            judge(result, f"server refuses {value!r} for {kinds[label].wire}", None if ok else str(found),
                  table.count() != before)
    table = db.table("zz_raw_timestamp")
    ok, found = raw(db, "table.insert_many", {"table_id": table.describe().id, "columns": ["k", "zz_bad"],
                                              "values": [[500], ["2026-01-01T00:00:00"]]})
    row = table.get(500)
    result.see("4", "(server, a timestamp text without a zone)", None,
               {"accepted": ok, "stored": None if row is None else str(row.zz_bad), "error": None if ok else found})


# ---------------------------------------------------------------- a file

def parquet_of(folder, name, bad, rows: int, start=0, **options):
    folder.mkdir(parents=True, exist_ok=True)
    table = pa.table({"k": pa.array(range(start, start + rows), pa.int64()),
                      "ok": pa.array(range(rows), pa.int32()), "zz_bad": bad})
    pq.write_table(table, folder / name, **options)


def file_cases() -> dict:
    """label -> (array of 3 values, type of the table's column) for what there is no type for."""
    of = pa.array
    return {
        "pyarrow map": (of([[("a", 1)], [], None], pa.map_(pa.string(), pa.int64())), V.TEXT),
        "pyarrow time32 s": (of([1, 2, None], pa.time32("s")), V.INT),
        "pyarrow time32 ms": (of([1, 2, None], pa.time32("ms")), V.INT),
        "pyarrow time64 us": (of([1, 2, None], pa.time64("us")), V.INT),
        "pyarrow time64 ns": (of([1000, 2000, None], pa.time64("ns")), V.INT),
        "pyarrow duration s": (of([1, 2, None], pa.duration("s")), V.INT),
        "pyarrow duration ms": (of([1, 2, None], pa.duration("ms")), V.INT),
        "pyarrow duration us": (of([1, 2, None], pa.duration("us")), V.INT),
        "pyarrow duration ns": (of([1, 2, None], pa.duration("ns")), V.INT),
        "pyarrow float16": (pa.array([1.5, 2.0, None], pa.float32()).cast(pa.float16()), V.FLOAT),
        "pyarrow decimal256(50,2)": (of([Decimal("1.00"), Decimal("2.00"), None], pa.decimal256(50, 2)), V.dec(38, 2)),
        "pyarrow fixed binary 16": (of([b"a" * 16, b"b" * 16, None], pa.binary(16)), V.BYTES),
        "pyarrow uuid": (pa.ExtensionArray.from_storage(pa.uuid(), of([b"a" * 16, b"b" * 16, None], pa.binary(16))),
                         V.TEXT),
        "pyarrow null": (pa.nulls(3), V.TEXT),
        "pyarrow list of map": (of([[[("a", 1)]], [], None], pa.list_(pa.map_(pa.string(), pa.int64()))), V.TEXT),
        "pyarrow struct with time": (of([{"a": 1}, {"a": 2}, None], pa.struct([("a", pa.time64("us"))])), V.TEXT),
        "pyarrow list of duration": (of([[1], [], None], pa.list_(pa.duration("ms"))), V.list_of(V.INT)),
        "pyarrow struct with duration": (of([{"a": 1}, {"a": 2}, None], pa.struct([("a", pa.duration("s"))])),
                                         V.record(("a", V.INT))),
        "pyarrow nanoseconds that are no microseconds": (of([1, 2000, None], pa.timestamp("ns", tz="UTC")),
                                                         V.TIMESTAMP),
        "pyarrow date of year 10000": (of([2932897, 0, None], pa.date32()), V.DATE),
        "pyarrow date before year 1": (of([-719163, 0, None], pa.date32()), V.DATE),
        "pyarrow timestamp of year 10000": (of([253402300800_000000, 0, None], pa.timestamp("us", tz="UTC")),
                                            V.TIMESTAMP),
    }


DUCK = {
    "duckdb MAP": ("MAP {'a': 1}", V.TEXT), "duckdb TIME": ("TIME '01:02:03'", V.INT),
    "duckdb TIMETZ": ("'01:02:03+02'::TIMETZ", V.INT), "duckdb INTERVAL": ("INTERVAL 1 MONTH", V.TEXT),
    "duckdb UUID": ("'00000000-0000-0000-0000-000000000007'::UUID", V.TEXT),
}
# Written by DuckDB as something else, or holding text: what we read is noted and not judged.
DUCK_NOTED = {
    "duckdb ENUM": "'b'::ENUM ('a','b')", "duckdb JSON": "'{\"a\":1}'::JSON", "duckdb BIT": "'0101'::BIT",
    "duckdb UNION": "union_value(n := 1)", "duckdb HUGEINT": "170141183460469231731687303715884105727::HUGEINT",
    "duckdb UHUGEINT": "1::UHUGEINT", "duckdb TIME_NS": "TIME_NS '01:02:03'",
}
SPARK = {
    "spark map": ("map('a', 1)", V.TEXT), "spark interval day to second": ("INTERVAL '1 02:03:04' DAY TO SECOND", V.INT),
    "spark interval year to month": ("INTERVAL '1-2' YEAR TO MONTH", V.INT),
    "spark variant": ("parse_json('{\"a\":1}')", V.TEXT), "spark time": ("TIME'01:02:03'", V.INT),
}


def file_writers(w, spark_of):
    """Yields (label, folder, type of the table's column, judged)."""
    root = w.folder.path / "refused"
    for label, (array, kind) in file_cases().items():
        folder = root / label.replace(" ", "_")
        parquet_of(folder, "part.parquet", array, 3)
        yield label, folder, kind, True

    import pandas as pd

    frames = {
        "pandas timedelta": (pd.Series([pd.Timedelta("1d"), pd.Timedelta("2s"), None]), V.INT, True),
        "pandas period": (pd.Series(pd.period_range("2026-01-01", periods=3, freq="D")), V.INT, True),
        "pandas interval": (pd.Series(pd.interval_range(0, 3)), V.record(("left", V.INT), ("right", V.INT)), False),
        "pandas categorical": (pd.Series(["a", "b", None], dtype="category"), V.TEXT, False),
    }
    for label, (series, kind, judged) in frames.items():
        folder = root / label.replace(" ", "_")
        folder.mkdir(parents=True)
        pd.DataFrame({"k": [0, 1, 2], "ok": pd.array([0, 1, 2], dtype="int32"), "zz_bad": series}).to_parquet(
            folder / "part.parquet")
        yield label, folder, kind, judged

    import duckdb

    duck = duckdb.connect()
    for label, (expression, kind, judged) in [*((n, (e, k, True)) for n, (e, k) in DUCK.items()),
                                              *((n, (e, V.TEXT, False)) for n, e in DUCK_NOTED.items())]:
        folder = root / label.replace(" ", "_")
        folder.mkdir(parents=True)
        try:
            duck.execute(f"COPY (SELECT i::BIGINT AS k, i::INTEGER AS ok, {expression} AS zz_bad FROM range(3) t(i)) "
                         f"TO '{folder / 'part.parquet'}' (FORMAT parquet)")
        except Exception as error:
            w.result.see("4", f"({label}: DuckDB doesn't write it)", None, str(error)[:200])
            continue
        yield label, folder, kind, judged

    spark = spark_of()
    for label, (expression, kind) in SPARK.items():
        folder = root / label.replace(" ", "_")
        try:
            spark.sql(f"SELECT id AS k, CAST(id AS INT) AS ok, {expression} AS zz_bad FROM range(3)").coalesce(
                1).write.parquet(str(folder))
        except Exception as error:
            w.result.see("4", f"({label}: Spark doesn't write it)", None, str(error)[:200])
            continue
        yield label, folder, kind, True


def files(w) -> None:
    result, db = w.result, w.db
    writers = Writers(w)
    for at, (label, folder, kind, judged) in enumerate(file_writers(w, writers.spark)):
        prefix = f"refused/{at}"
        w.store.upload(folder, prefix)
        path = f"s3://outside/{prefix}"
        columns = [("ok", V.INT32), ("zz_bad", kind)]
        table = create(db, f"zz_file_{at}", columns)

        def shown_rows(query):
            return V.shown([vars(row).get("zz_bad") for row in query.collect()])

        read_rows, loaded_rows = None, None
        try:
            read_rows, read_message = shown_rows(db.read(path, format="parquet")), None
        except Exception as error:
            read_message = f"{type(error).__name__}: {error}"
        load_message = attempt(lambda: table.load(path, format="parquet"))
        written = table.count() != 0
        if written:
            loaded_rows = shown_rows(table)
        if not judged:
            result.see("4", f"({label})", None, {"read": read_rows, "read_error": read_message,
                                                 "loaded": loaded_rows, "load_error": load_message})
            continue
        judge(result, f"db.read refuses {label}", read_message, False, extra={"read_as": read_rows})
        judge(result, f"table.load refuses {label}", load_message, written, extra={"stored": loaded_rows})


def late(w) -> None:
    """The refusal comes before anything is written, also when the trouble is at the end of much that is good."""
    result, db = w.result, w.db
    nanos = pa.array([*(1000 * i for i in range(59_999)), 1], pa.timestamp("ns", tz="UTC"))
    days = pa.array([*range(59_999), 2932897], pa.date32())
    cases = {
        "a map in the third file": (V.INT, pa.array(range(20_000), pa.int64()),
                                    pa.array([[("a", 1)]] * 100, pa.map_(pa.string(), pa.int64()))),
        "nanoseconds in the last of 60000 rows": (V.TIMESTAMP, pa.array(range(0, 20_000_000, 1000),
                                                                        pa.timestamp("ns", tz="UTC")), nanos),
        "a day of year 10000 in the last of 60000 rows": (V.DATE, pa.array(range(20_000), pa.date32()), days),
    }
    for at, (label, (kind, fine, bad)) in enumerate(cases.items()):
        folder = w.folder.path / "late" / str(at)
        parquet_of(folder, "a.parquet", fine, len(fine), 0, row_group_size=1000)
        parquet_of(folder, "b.parquet", fine, len(fine), 100_000, row_group_size=1000)
        parquet_of(folder, "c.parquet", bad, len(bad), 200_000, row_group_size=1000)
        w.store.upload(folder, f"late/{at}")
        path = f"s3://outside/late/{at}"
        table = create(db, f"zz_late_{at}", [("ok", V.INT32), ("zz_bad", kind)])
        message = attempt(lambda: table.load(path, format="parquet"))
        judge(result, f"table.load writes nothing: {label}", message, table.count() != 0)
        name = f"zz_saved_{at}"
        message = attempt(lambda: db.read(path, format="parquet").save(name))
        judge(result, f"save() of files writes nothing: {label}", message, name in table_names(db))


def sentence_4(w) -> None:
    for part in (tables, python_models, typescript_models, python_inserts, typescript_inserts, server_inserts, files,
                 late):
        say(f"sentence 4: {part.__name__}")
        guard(w.result, "4", f"(check) {part.__name__} ran to its end", lambda: part(w))
