#!/usr/bin/env python3.11
"""Every type of an OLAP table, against DuckDB, pandas and Spark.

`journey` starts real API and worker processes on a local store, creates a table with every type,
inserts the values at the edges and random ones, restarts, and reads the same rows back three ways:
from the server, and from its Parquet files with DuckDB and with pandas. It also compares the minimum
and the maximum of every column of every file with the rows it holds.

`foreign` writes files with DuckDB, pandas and Spark, each with the answer the server must give.
`server/tests/foreign_parquet.rs` reads them. The small ones are in `server/tests/data/parquet`:

    olap_types.py foreign --directory server/tests/data/parquet --rows 40

Needs duckdb, pandas and pyarrow, and `foreign` needs pyspark with Java 17. The machine's time zone and
the server's are different on purpose.
"""
import argparse
import base64
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
import math
import os
from pathlib import Path
import random
import re
import sqlite3
import struct
import sys
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import uuid

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

UTC = timezone.utc
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
FIRST = datetime(1, 1, 1, tzinfo=UTC)
FINAL = datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)
LONG = "ñ" * 31 + "a" + "\U0010ffff" * 9 + "z" * 200
NAN = float("nan")
INFINITY = float("inf")


def f32(value):
    return struct.unpack("<f", struct.pack("<f", value))[0]


def number(random_, bits):
    """Of every size, not only the large ones."""
    value = random_.getrandbits(random_.randint(1, bits - 1))
    return value if random_.random() < 0.5 else -value


def text(random_, longest=24):
    alphabet = "abcXYZ 0189-_/\"\\\n\t\0éñ漢字🙂\U0010ffff"
    return "".join(random_.choices(alphabet, k=random_.randint(0, longest)))


def decimals(digits, scale):
    top = Decimal(10**digits - 1).scaleb(-scale) if digits < 28 else Decimal((0, (9,) * digits, -scale))
    step = Decimal((0, (1,), -scale))

    def one(random_):
        value = random_.randrange(10 ** random_.randint(1, digits))
        return Decimal((random_.randint(0, 1) if value else 0, tuple(map(int, str(value))), -scale))
    return (f"decimal({digits},{scale})", pa.decimal128(digits, scale),
            [top, top.copy_negate(), step, step.copy_negate(), Decimal((0, (0,), -scale))], one)


def moment(random_):
    if random_.random() < 0.8:  # near today, where hours change and files usually are
        return datetime(2026, 1, 1, tzinfo=UTC) + timedelta(microseconds=random_.randrange(-10**15, 10**15))
    return FIRST + timedelta(microseconds=random_.randrange((FINAL - FIRST) // timedelta(microseconds=1)))


INTS = pa.list_(pa.field("element", pa.int64()))
TEXTS = pa.list_(pa.field("element", pa.string(), nullable=False))
PLACE = pa.struct([pa.field("city", pa.string(), nullable=False), pa.field("zip", pa.int32()),
                   pa.field("seen", pa.timestamp("us", "UTC"))])
LINE = pa.struct([pa.field("price", pa.decimal128(9, 2), nullable=False),
                  pa.field("tags", TEXTS, nullable=False)])
LINES = pa.list_(pa.field("element", LINE, nullable=False))

# name: contract type, Arrow type, values at the edges, a random one
KINDS = {
    "words": ("text", pa.string(), ["", "a", LONG, LONG + "!", "NaN", "null", "\0", "\U0010ffff" * 40, "é"], text),
    "whole": ("int", pa.int64(), [2**63 - 1, -2**63, 0, -1, 2**53 + 1], lambda r: number(r, 64)),
    "whole32": ("int32", pa.int32(), [2**31 - 1, -2**31, 0], lambda r: number(r, 32)),
    "whole16": ("int16", pa.int16(), [2**15 - 1, -2**15, 0], lambda r: number(r, 16)),
    "whole8": ("int8", pa.int8(), [127, -128, 0], lambda r: number(r, 8)),
    "real": ("float", pa.float64(), [NAN, INFINITY, -INFINITY, -0.0, 0.0, 5e-324, 1.7976931348623157e308, 0.1],
             lambda r: struct.unpack("<d", struct.pack("<q", number(r, 64)))[0] if r.random() < 0.5 else r.gauss(0, 1000)),
    "real32": ("float32", pa.float32(), [NAN, INFINITY, -INFINITY, -0.0, 0.0, f32(1e-45), f32(3.4028235e38), f32(0.1)],
               lambda r: f32(r.gauss(0, 1000))),
    "price": decimals(9, 2),
    "money": decimals(18, 4),
    "exact": decimals(38, 10),
    "yes": ("bool", pa.bool_(), [True, False], lambda r: r.random() < 0.5),
    "day": ("date", pa.date32(), [FIRST.date(), FINAL.date(), date(1970, 1, 1), date(1969, 12, 31), date(1582, 10, 10)],
            lambda r: moment(r).date()),
    "at": ("timestamp", pa.timestamp("us", "UTC"),
           [FIRST, FINAL, EPOCH, EPOCH - timedelta(microseconds=1), datetime(1582, 10, 10, 5, tzinfo=UTC),
            datetime(2026, 3, 29, 1, 30, tzinfo=UTC), datetime(2026, 3, 8, 7, 30, 0, 1, tzinfo=UTC)], moment),
    "raw": ("bytes", pa.binary(), [b"", b"\0", b"\xff" * 80, bytes(range(256))], lambda r: r.randbytes(r.randint(0, 24))),
    "ints": ("list(int?)?", INTS, [[], [None], [2**63 - 1, None, -2**63], list(range(300))],
             lambda r: [None if r.random() < 0.2 else number(r, 64) for _ in range(r.randint(0, 4))]),
    "texts": ("list(text)", TEXTS, [[], [""], ["a", LONG]], lambda r: [text(r, 8) for _ in range(r.randint(0, 3))]),
    "place": ("record{city: text, zip: int32?, seen: timestamp?}", PLACE,
              [{"city": "", "zip": None, "seen": None}, {"city": LONG, "zip": -2**31, "seen": FINAL}],
              lambda r: {"city": text(r, 8), "zip": None if r.random() < 0.3 else number(r, 32),
                         "seen": None if r.random() < 0.3 else moment(r)}),
    "lines": ("list(record{price: decimal(9,2), tags: list(text)})", LINES,
              [[], [{"price": Decimal("-0.01"), "tags": []}], [{"price": Decimal("9999999.99"), "tags": ["x", ""]}] * 3],
              lambda r: [{"price": decimals(9, 2)[3](r), "tags": [text(r, 4) for _ in range(r.randint(0, 2))]}
                         for _ in range(r.randint(0, 2))]),
}
# Only for `journey`. The first two are longer than what a file keeps of a minimum or a maximum, so it has to cut them.
# The last has fields that can't be empty in a record that can: nothing may count or keep a value of an empty one.
CUT = {
    "cut_words": ("text", pa.string(), [LONG], lambda r: r.choice("añ漢") * r.randint(20, 70) + "\U0010ffff" * r.randint(0, 3)
                  + text(r, 4)),
    "cut_raw": ("bytes", pa.binary(), [b"\0" * 100], lambda r: bytes([r.choice((1, 127, 254))]) * r.randint(60, 70)
                + b"\xff" * r.randint(0, 9)),
    "spot": ("record{floor: int16, at: timestamp, tags: list(int)}",
             pa.struct([pa.field("floor", pa.int16(), nullable=False), pa.field("at", pa.timestamp("us", "UTC"), nullable=False),
                        pa.field("tags", pa.list_(pa.field("element", pa.int64(), nullable=False)), nullable=False)]),
             [{"floor": -2**15, "at": FIRST, "tags": [2**63 - 1]}],
             lambda r: {"floor": number(r, 16), "at": moment(r), "tags": [number(r, 64) for _ in range(r.randint(0, 2))]}),
}
# The ones above can be empty in the table. These can't.
FULL = {"full_real": "real", "full_words": "words", "full_exact": "exact", "full_at": "at"}


def fields(kinds=tuple(KINDS), full=tuple(FULL)):
    """(name, contract type, Arrow field, kind)"""
    found = [("id", "int", pa.field("id", pa.int64(), nullable=False), None)]
    for name in kinds:
        ty, arrow, *_ = (KINDS | CUT)[name]
        found.append((name, ty.removesuffix("?") + "?", pa.field(name, arrow), name))
    for name in full:
        ty, arrow, *_ = KINDS[FULL[name]]
        found.append((name, ty, pa.field(name, arrow, nullable=False), FULL[name]))
    return found


def rows(count, columns, seed=20261222):
    """Python values by column. The edges come first, then random ones, a tenth of them empty."""
    random_ = random.Random(seed)
    kinds = KINDS | CUT
    edges = max(len(kinds[kind][2]) for *_, kind in columns if kind)
    values = {}
    for name, ty, _, kind in columns:
        if kind is None:
            values[name] = list(range(-edges, count))
            continue
        _, _, limits, one = kinds[kind]
        empty = ty.endswith("?")
        first = [limits[index] if index < len(limits) else None if empty else limits[0] for index in range(edges)]
        values[name] = first + [None if empty and random_.random() < 0.1 else one(random_) for _ in range(count)]
    return values


def wire(value):
    """What the contract writes in JSON."""
    match value:
        case None | bool() | int() | str():
            return value
        case float():
            if math.isnan(value):
                return "NaN"
            if math.isinf(value):
                return "Infinity" if value > 0 else "-Infinity"
            return value
        case Decimal():
            return f"{value:f}"
        case datetime():
            return value.strftime("%Y").zfill(4) + value.strftime("-%m-%dT%H:%M:%S.%fZ")
        case date():
            return value.isoformat()
        case bytes():
            return base64.b64encode(value).decode()
        case list():
            return [wire(item) for item in value]
        case dict():
            return {name: wire(item) for name, item in value.items()}
    raise TypeError(type(value))


def same_json(got, expected):
    if isinstance(expected, float) and isinstance(got, (int, float)):
        return struct.pack("<d", got) == struct.pack("<d", expected)
    if isinstance(expected, list):
        return isinstance(got, list) and len(got) == len(expected) and all(map(same_json, got, expected))
    if isinstance(expected, dict):
        return isinstance(got, dict) and list(got) == list(expected) and all(
            same_json(got[name], expected[name]) for name in expected)
    return type(got) is type(expected) and got == expected


def bits(column):
    """Floats by their bits, so NaN is equal to NaN and -0.0 isn't 0.0."""
    if isinstance(column, pa.ChunkedArray):
        column = column.combine_chunks()
    if pa.types.is_floating(column.type):
        whole = pa.int64() if column.type == pa.float64() else pa.int32()
        nan = pa.scalar(NAN, column.type)
        return pc.if_else(pc.is_nan(column), nan, column).view(whole)
    return column


def loose(ty):
    """The type with empty values allowed at every level: DuckDB doesn't say where there are none."""
    if pa.types.is_list(ty):
        return pa.list_(pa.field("element", loose(ty.value_type)))
    if pa.types.is_struct(ty):
        return pa.struct([pa.field(field.name, loose(field.type)) for field in ty])
    return ty


def compare(who, got, expected):
    assert got.num_rows == expected.num_rows, (who, got.num_rows, expected.num_rows)
    for field in expected.schema:
        ours, theirs = (bits(table[field.name].cast(loose(field.type))) for table in (expected, got))
        if not ours.equals(theirs):
            at = next(index for index in range(len(ours)) if ours[index] != theirs[index])
            raise AssertionError(f"{who}: {field.name} at {expected['id'][at]}: {theirs[at]!r}, not {ours[at]!r}")
    print(f"{who}: {got.num_rows:,} rows equal in {len(expected.schema)} columns", flush=True)


class Client:
    def __init__(self, url, token):
        self.url, self.token = url + "/v1/operations", token

    def __call__(self, operation, payload):
        body = json.dumps({"request_id": str(uuid.uuid4()), "operation": operation, "payload": payload},
                          ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
        request = Request(self.url, data=body, headers={
            "Authorization": "Bearer " + self.token, "Content-Type": "application/json"})
        for attempt in range(3):
            started = time.monotonic()
            try:
                with urlopen(request, timeout=120) as response:
                    return json.load(response)["data"]
            except HTTPError as error:
                refusal = json.load(error)["error"]
                if refusal["code"] != "outcome_unknown":
                    break
                # The same request again gives its outcome and isn't applied twice.
                print(f"{operation}: {refusal['message']} after {time.monotonic() - started:.1f} s", flush=True)
        raise ValueError(refusal["message"])

    def refused(self, *words, operation, payload):
        try:
            self(operation, payload)
        except ValueError as error:
            missing = [word for word in words if word not in str(error)]
            assert not missing, f"{error}\nlacks {missing}"
            return
        raise AssertionError(f"{operation} should be refused: {payload}")


def data_files(cluster, table, directory):
    """The Parquet files of the table as it is now, by following its index from the head."""
    directory.mkdir()
    space = cluster.namespace
    with closing(sqlite3.connect((cluster.root / "objects.sqlite").as_uri() + "?mode=ro", uri=True)) as store:
        def body(key):
            return store.execute("SELECT body FROM objects WHERE key = ?", (space + key,)).fetchone()[0]
        index = f"tables/{table}/index/"
        first = len(space + index) + 1
        pages = {bytes.fromhex(name) for name, in store.execute(
            "SELECT substr(key, ?) FROM objects WHERE key LIKE ?", (first, space + index + "%"))}
        head = json.loads(body(f"table-control/heads/{table}.json"))["snapshot"]["index"]
        waiting, found = [bytes.fromhex(head["root"])], set()
        while waiting:
            page = body(index + waiting.pop().hex())
            found.update(re.findall(rb"tables/[0-9a-f-]{36}/[0-9a-f-]{36}/\d+\.parquet", page))
            waiting += [name for name in pages if name in page]
        paths = []
        for number_, key in enumerate(sorted(found)):
            paths.append(directory / f"{number_}.parquet")
            paths[-1].write_bytes(body(key.decode()))
    assert len(paths) == head["totals"]["shard_count"] > 0, (len(paths), head)
    return paths


def leaves(array, path=()):
    """The values of each Parquet column of an Arrow array, with the path it has in the file."""
    if pa.types.is_list(array.type):
        yield from leaves(array.flatten(), (*path, "list", "element"))
    elif pa.types.is_struct(array.type):
        for field, child in zip(array.type, array.flatten()):
            yield from leaves(child, (*path, field.name))
    else:
        yield ".".join(path), array


def footer(path):
    """The footer's Thrift as {field: value}, for what pyarrow and DuckDB don't show."""
    data = path.read_bytes()
    at = len(data) - 8 - struct.unpack("<I", data[-8:-4])[0]

    def varint():
        nonlocal at
        value = shift = 0
        while True:
            byte = data[at]
            at += 1
            value |= (byte & 127) << shift
            shift += 7
            if byte < 128:
                return value

    def read(kind, item=False):
        nonlocal at
        if kind in (1, 2):
            if item:
                at += 1
                return data[at - 1] == 1
            return kind == 1
        if kind in (4, 5, 6):
            value = varint()
            return value >> 1 ^ -(value & 1)
        if kind in (3, 7, 8):
            size = {3: 1, 7: 8}.get(kind) or varint()
            at += size
            return data[at - size:at]
        if kind in (9, 10):
            head = data[at]
            at += 1
            size = head >> 4 if head >> 4 < 15 else varint()
            return [read(head & 15, True) for _ in range(size)]
        assert kind == 12, kind
        fields, number_ = {}, 0
        while head := data[at]:
            at += 1
            number_ = number_ + (head >> 4) if head >> 4 else read(6)
            fields[number_] = read(head & 15)
        at += 1
        return fields
    return read(12)


def float_limits(path):
    """{(group, column): (min, max)} of floats. Readers that don't know the order of floats that has
    -0.0 before 0.0, with NaN apart, must ignore these two, and pyarrow and DuckDB do."""
    found = {}
    for group, chunks in enumerate(footer(path)[4]):
        for chunk in chunks[1]:
            column = chunk[3]
            if column[1] in (4, 5) and 12 in column:
                form = "<f" if column[1] == 4 else "<d"
                limits = [column[12].get(field) for field in (6, 5)]
                if None not in limits:
                    found[group, b".".join(column[3]).decode()] = [struct.unpack(form, value)[0] for value in limits]
    return found


def check_statistics(paths):
    """The minimum and the maximum of every column are there and leave no value out."""
    checked = exact = 0
    for path in paths:
        file = pq.ParquetFile(path)
        floats = float_limits(path)
        for group in range(file.num_row_groups):
            metadata = file.metadata.row_group(group)
            chunks = {metadata.column(index).path_in_schema: metadata.column(index)
                      for index in range(metadata.num_columns)}
            table = file.read_row_group(group)
            for name in table.column_names:
                for column, array in leaves(table[name].combine_chunks(), (name,)):
                    values = array.drop_null()
                    floating = pa.types.is_floating(values.type)
                    if floating:
                        values = values.filter(pc.invert(pc.is_nan(values)))
                    if floating:
                        if not len(values):
                            continue
                        assert (group, column) in floats, (path, column, "no statistics")
                        least, most = floats[group, column]
                    else:
                        statistics = chunks[column].statistics
                        if not len(values):
                            assert statistics is None or not statistics.has_min_max, (path, column)
                            continue
                        assert statistics is not None and statistics.has_min_max, (path, column, "no statistics")
                        least, most = statistics.min, statistics.max
                    if pa.types.is_boolean(values.type):
                        low, high = min(values.to_pylist()), max(values.to_pylist())
                    elif pa.types.is_string(values.type):
                        ordered = sorted(value.encode() for value in values.to_pylist())
                        low, high = ordered[0], ordered[-1]
                    elif pa.types.is_binary(values.type):
                        ordered = sorted(values.to_pylist())
                        low, high = ordered[0], ordered[-1]
                    else:
                        found = pc.min_max(values)
                        low, high = found["min"].as_py(), found["max"].as_py()
                    if isinstance(low, bytes):
                        least, most = (value.encode() if isinstance(value, str) else value for value in (least, most))
                        assert len(least) <= 64 and len(most) <= 64 or len(most) == len(high), (path, column)
                        if pa.types.is_string(values.type):
                            least.decode(), most.decode()
                    if floating:  # a zero could be either of the two
                        assert low != 0 or math.copysign(1, least) < 0, (path, column, least)
                        assert high != 0 or math.copysign(1, most) > 0, (path, column, most)
                    if isinstance(low, datetime) and least.tzinfo is None:
                        least, most = least.replace(tzinfo=UTC), most.replace(tzinfo=UTC)
                    assert least <= low and high <= most, (path, column, least, low, high, most)
                    checked += 1
                    exact += (least, most) == (low, high)
    assert exact < checked, "no limit was cut"
    print(f"statistics: {checked:,} columns of {len(paths)} files leave no value out, {exact:,} are exact", flush=True)


def collected(client, plan):
    """The rows of a query, with all its parts."""
    found, ask = [], {"plan": plan}
    while ask:
        part = client("query.collect", ask)
        names = [name for name, _type in part["columns"]]
        found += [dict(zip(names, row)) for row in zip(*part["values"], strict=True)]
        ask = part["next"] and {"next": part["next"]}
    return found


def journey(args):
    os.environ["TZ"] = "Asia/Tokyo"
    time.tzset()
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "orm/python/src"))
    from rel_e2e_olap import TOKEN, LocalCluster, wait_for

    class Elsewhere(LocalCluster):
        def spawn(self, *command, env=None, **options):
            return super().spawn(*command, env={**(env or self.env), "TZ": "America/New_York"}, **options)

        def wait_ready(self):
            """The ORM can't list tables in the new form yet, so ask without it."""
            def ready():
                try:
                    return Client(self.url, TOKEN)("table.list", {}) is not None
                except (OSError, ValueError):
                    return False
            wait_for(ready, "workers did not accept table.list", 45)

    columns = fields((*KINDS, *CUT))
    values = rows(args.rows, columns)
    count = len(values["id"])
    expected = pa.table([pa.array(values[field.name], field.type) for _, _, field, _ in columns],
                        schema=pa.schema([field for _, _, field, _ in columns]))
    cluster = Elsewhere(args.binary, args.directory, 1, "8 MiB")
    try:
        cluster.start()
        client = Client(cluster.url, TOKEN)
        described = [[name, ty] for name, ty, *_ in columns]
        create = {"name": "everything", "columns": described, "key": "id", "format": "parquet"}
        table = client("table.create", create)
        assert {name: table[name] for name in create} == create, table
        names = [name for name, *_ in columns]

        order = list(range(count))
        random.Random(1).shuffle(order)
        started = time.monotonic()
        for start in range(0, count, args.batch):
            chosen = order[start:start + args.batch]
            assert client("table.insert_many", {
                "table_id": table["id"], "columns": names,
                "values": [[wire(values[name][row]) for row in chosen] for name in names],
            }) == len(chosen)
        print(f"inserted {count:,} rows in {time.monotonic() - started:.1f} s, with the JSON made by Python", flush=True)

        one = {name: [wire(values[name][0])] for name in names} | {"id": [count + 1]}
        def wrong(name, value, *words):
            row = one | {name: [value]}
            client.refused(f'"{name}"', *words, operation="table.insert_many", payload={
                "table_id": table["id"], "columns": names, "values": [row[name] for name in names]})
        wrong("full_real", None, "empty")
        wrong("price", "1.005", "1.005")
        wrong("price", "10000000.00", "decimal(9,2)")
        wrong("whole8", 128, "128")
        wrong("day", "2026-02-30", "2026-02-30")
        wrong("at", "2026-02-03T10:00:00", "Z")
        wrong("raw", "%%%", "base64")
        wrong("texts", ["a", None], "empty")
        wrong("place", {"city": "a", "zip": 1, "seen": None, "more": 1}, "more")
        client.refused('"when"', "time", operation="table.create", payload={
            "name": "times", "columns": [["id", "int"], ["when", "time"]], "key": "id", "format": "parquet"})

        cluster.restart()
        assert client("table.describe", {"name": "everything"}) == table
        everything = {"version": 2, "from": {"table": table["id"], "columns": names}, "steps": []}
        counted = client("query.count", {"plan": everything})
        assert counted == count, (counted, count)
        key = ["col", names.index("id")]
        read = 0
        for start in [-len(values["id"]) + args.rows, *random.Random(2).sample(range(0, args.rows, 1000), args.pages)]:
            page = collected(client, everything | {"steps": [
                {"do": "where", "all": [["ge", key, ["int", str(start)]], ["lt", key, ["int", str(start + 1000)]]]},
                {"do": "sort", "by": [["asc", key]]}]})
            first = start - values["id"][0]
            assert len(page) == min(1000, count - first)
            for index, row in enumerate(page, first):
                for name in names:
                    assert same_json(row[name], wire(values[name][index])), (name, index, row[name], values[name][index])
            read += len(page)
        print(f"server: {read:,} rows equal after a restart", flush=True)

        paths = data_files(cluster, table["id"], args.directory / "files")
    finally:
        cluster.close()
    compare_files(paths, args.directory / "files", expected)


def compare_files(paths, directory, expected):
    import duckdb
    import pandas
    check_statistics(paths)
    plain = [column.split(":", 1)[1] for column in pq.read_schema(paths[0]).names]
    compare("pyarrow", pa.concat_tables([pq.read_table(path) for path in paths])
            .rename_columns(plain).sort_by("id"), expected)
    compare("pandas", pa.Table.from_pandas(pandas.concat(
        [pandas.read_parquet(path, dtype_backend="pyarrow") for path in paths]), preserve_index=False)
        .rename_columns(plain).sort_by("id"), expected)
    with duckdb.connect() as duck:
        duck.execute("SET TimeZone = 'Europe/Madrid'")
        source = f"read_parquet('{directory}/*.parquet')"
        quoted = ", ".join(f'"{physical}" AS {name}'
                           for physical, name in zip(pq.read_schema(paths[0]).names, plain))
        view = f"(SELECT {quoted} FROM {source})"
        compare("duckdb", duck.sql(f"SELECT * FROM {view} ORDER BY id").to_arrow_table(), expected)
        # DuckDB skips files and groups by their statistics, so a wrong one loses rows here.
        memory = "expected"
        duck.register(memory, expected)
        conditions = [
            "\"real\" = 'NaN'", "\"real\" > 1e300", "\"real\" = 0", "\"real\" < -1e300", "real32 = 'NaN'", "real32 = 0",
            "full_real >= 'Infinity'", "words = $long", "words >= $long", "full_words > 'é'", "words = ''",
            "price = 9999999.99", "price < -9999999", "exact > 1e27", "exact = 0.0000000001", "full_exact < 0",
            "\"at\" < '1600-01-01 00:00:00+00'", "\"at\" = '1970-01-01 00:00:00+00'", "full_at > '9000-01-01 00:00:00+00'", "\"day\" = '1582-10-10'",
            "\"day\" < '1970-01-01'", "whole = 9223372036854775807", "whole8 = -128", "raw = '\\xFF'::BLOB", "yes",
            "place.city = $long", "len(ints) = 300", "cut_words > '漢漢'", "cut_words < 'b'", "cut_raw > '\\xFE'::BLOB",
        ]
        for condition in conditions:
            ids = [duck.execute(f"SELECT id FROM {place} WHERE {condition} ORDER BY id",
                                {"long": LONG} if "$long" in condition else {}).fetchall()
                   for place in (view, memory)]
            assert ids[0] == ids[1], (condition, len(ids[0]), len(ids[1]))
        print(f"duckdb: {len(conditions)} conditions find the same rows with the files' statistics", flush=True)


def contract(field):
    """The contract's type of a field, as pyarrow reads the file."""
    ty = field.type
    if pa.types.is_list(ty):
        text = f"list({contract(ty.value_field)})"
    elif pa.types.is_struct(ty):
        text = f"record{{{', '.join(f'{child.name}: {contract(child)}' for child in ty)}}}"
    elif pa.types.is_decimal(ty):
        text = f"decimal({ty.precision},{ty.scale})"
    elif pa.types.is_timestamp(ty):
        text = "timestamp"
    else:
        text = {"string": "text", "large_string": "text", "int64": "int", "double": "float", "float": "float32",
                "date32[day]": "date", "binary": "bytes", "large_binary": "bytes"}.get(str(ty), str(ty))
    return text + "?" * field.nullable


def answer(path, columns, values):
    # Who writes a file decides which columns can be empty, so ask the file.
    found = pq.ParquetFile(path.with_suffix(".parquet")).schema_arrow
    path.write_text(json.dumps({
        "columns": [[field.name, contract(field)] for field in found],
        "values": [[wire(value) for value in values[name]] for name, *_ in columns],
        "next": None}, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")


def foreign(args):
    os.environ["TZ"] = "Asia/Tokyo"
    time.tzset()
    import duckdb
    import pandas
    args.directory.mkdir(parents=True, exist_ok=True)
    directory = args.directory.resolve()
    columns = fields(full=())
    values = rows(args.rows, columns)
    table = pa.table([pa.array(values[name], field.type) for name, _, field, _ in columns],
                     schema=pa.schema([field for *_, field, _ in columns]))

    with duckdb.connect() as duck:
        duck.execute("SET TimeZone = 'America/New_York'")
        duck.register("source", table)
        duck.execute(f"COPY (SELECT * FROM source ORDER BY id) TO '{directory}/duckdb.parquet' (FORMAT parquet)")
        answer(directory / "duckdb.json", columns, values)
        for codec in ("gzip", "zstd"):
            duck.execute(f"COPY (SELECT * FROM source ORDER BY id) TO '{directory}/duckdb_{codec}.parquet' "
                         f"(FORMAT parquet, COMPRESSION {codec})")
            answer(directory / f"duckdb_{codec}.json", columns, values)
        # Its second version keeps the steps from a value to the next, in 64 bits. Between 32-bit values that are
        # further apart than 2**31 they don't fit in the column, and the parquet crate alone refuses them.
        duck.execute(f"COPY (SELECT * FROM source ORDER BY id) TO '{directory}/duckdb_v2.parquet' "
                     "(FORMAT parquet, COMPRESSION uncompressed, PARQUET_VERSION v2)")
        answer(directory / "duckdb_v2.json", columns, values)
        unsigned = [("a", "int16"), ("b", "int32"), ("c", "int"), ("d", "decimal(20,0)"), ("naive", "timestamp")]
        duck.execute(f"""COPY (SELECT 255::UTINYINT a, 65535::USMALLINT b, 4294967295::UINTEGER c,
            18446744073709551615::UBIGINT d, TIMESTAMP '2026-03-29 02:30:00.000001' naive)
            TO '{directory}/duckdb_unsigned.parquet' (FORMAT parquet)""")
        (directory / "duckdb_unsigned.json").write_text(json.dumps({
            "columns": unsigned, "values": [[255], [65535], [4294967295], ["18446744073709551615"],
                                            ["2026-03-29T02:30:00.000001Z"]], "next": None}))
        for name, sql in {
            "time": "TIME '10:00:00'", "uuid": "uuid()", "interval": "INTERVAL 1 DAY", "map": "MAP {'a': 1}",
            "nanoseconds": "'2026-01-01 00:00:00.000000001'::TIMESTAMP_NS",
        }.items():
            duck.execute(f"COPY (SELECT 1 id, {sql} AS odd) TO '{directory}/refused_{name}.parquet' (FORMAT parquet)")
        duck.execute(f"COPY (SELECT 1 id, 2 odd) TO '{directory}/refused_brotli.parquet' (FORMAT parquet, COMPRESSION brotli)")

    frame = table.to_pandas(types_mapper=pandas.ArrowDtype)
    frame.to_parquet(directory / "pandas.parquet", index=False)
    pq.write_table(table, directory / "pyarrow_v2.parquet", data_page_version="2.0", version="2.6",
                   compression="snappy", row_group_size=max(1, args.rows // 3))
    answer(directory / "pandas.json", columns, values)
    answer(directory / "pyarrow_v2.json", columns, values)
    # As pandas kept its times for years, in nanoseconds, and with its own types.
    whens = [datetime(2026, 1, 1, 10, tzinfo=UTC), None, datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)]
    pandas.DataFrame({"at": pandas.Series(whens).astype("datetime64[ns, UTC]"), "n": [1.5, None, -0.0],
                      "s": ["a", None, "é"]}).to_parquet(directory / "pandas_nanoseconds.parquet", index=False)
    (directory / "pandas_nanoseconds.json").write_text(json.dumps({
        "columns": [["at", "timestamp?"], ["n", "float?"], ["s", "text?"]],
        "values": [[wire(when) for when in whens], [1.5, None, -0.0], ["a", None, "é"]], "next": None}))
    # Parquet has these as integers, and only the metadata of Arrow, pandas or Spark says what they are.
    pq.write_table(pa.table({"id": [1], "odd": pa.array([1], pa.duration("s"))}), directory / "refused_duration.parquet")
    pq.write_table(pa.table({"id": [1], "odd": pa.array([[1]], pa.list_(pa.duration("ns")))}),
                   directory / "refused_durations.parquet")
    pandas.DataFrame({"id": [1], "odd": pandas.period_range("2026-01-01", periods=1, freq="D")}).to_parquet(
        directory / "refused_period.parquet", index=False)
    if args.without_spark:
        return
    spark_files(directory, table, columns, values)


def spark_files(directory, table, columns, values):
    import shutil
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col
    spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "America/New_York")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        data = spark.createDataFrame(table).orderBy("id").coalesce(1)
        settings = {
            "spark": {},
            "spark_micros": {"spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
                             "spark.sql.parquet.compression.codec": "uncompressed"},
            "spark_legacy": {"spark.sql.parquet.writeLegacyFormat": "true"},
        }
        for name, options in settings.items():
            for key, value in options.items():
                spark.conf.set(key, value)
            target = directory / f"{name}.parts"
            data.write.mode("overwrite").parquet(str(target))
            [part] = target.glob("part-*.parquet")
            shutil.move(part, directory / f"{name}.parquet")
            shutil.rmtree(target)
            for key in options:
                spark.conf.unset(key)
            answer(directory / f"{name}.json", columns, values)
        naive = data.select("id", col("at").cast("timestamp_ntz").alias("at"))
        assert naive.count() == table.num_rows

        def one(name, rows, **options):
            """One file, written with these settings of Spark."""
            for key, value in options.items():
                spark.conf.set(f"spark.sql.{key.replace('__', '.')}", value)
            target = directory / f"{name}.parts"
            rows.coalesce(1).write.mode("overwrite").parquet(str(target))
            [part] = target.glob("part-*.parquet")
            shutil.move(part, directory / f"{name}.parquet")
            shutil.rmtree(target)

        one("refused_spark_interval", spark.sql("SELECT 1 id, named_struct('wait', INTERVAL '1-2' YEAR TO MONTH) odd"))
        # The calendar that Spark had before version 3, around the day it changed, in dates and in both kinds of
        # times. In a place whose clocks weren't those of UTC, a time that old can't be known exactly.
        old = {"parquet__datetimeRebaseModeInWrite": "LEGACY", "parquet__int96RebaseModeInWrite": "LEGACY"}
        days = ["0001-01-01", "0004-02-29", "1000-01-01", "1500-03-01", "1582-10-04", "1582-10-15", "1899-12-31",
                "1970-01-01", "2026-12-22", "9999-12-31"]
        source = ", ".join(f"({at}, DATE'{day}', TIMESTAMP'{day} 23:59:59.999999Z')" for at, day in enumerate(days))
        for kind in ("INT96", "TIMESTAMP_MICROS", "TIMESTAMP_MILLIS"):
            spark.conf.set("spark.sql.session.timeZone", "UTC")
            rows = spark.sql("SELECT id, day, at, array(day, NULL) days, named_struct('at', at) held "
                             f"FROM VALUES {source} AS t(id, day, at)")
            name = f"spark_old_calendar_{kind.lower()}"
            one(name, rows, parquet__outputTimestampType=kind, **old)
            digits = ".999Z" if kind == "TIMESTAMP_MILLIS" else ".999999Z"
            times = [f"{day}T23:59:59{digits}".replace(".999Z", ".999000Z") for day in days]
            (directory / f"{name}.json").write_text(json.dumps({
                "columns": [["id", "int32"], ["day", "date"], ["at", "timestamp"], ["days", "list(date?)"],
                            ["held", "record{at: timestamp}"]],
                "values": [list(range(len(days))), days, times, [[day, None] for day in days], [{"at": at} for at in times]],
                "next": None}))
            one(f"refused_old_{kind.lower()}", spark.sql("SELECT 1 id, TIMESTAMP'1850-01-01 00:00:00Z' odd"),
                session__timeZone="Europe/Madrid", parquet__outputTimestampType=kind, **old)
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    trip = commands.add_parser("journey")
    trip.add_argument("--binary", type=Path, required=True)
    trip.add_argument("--directory", type=Path, required=True, help="a new directory for the store and the files")
    trip.add_argument("--rows", type=int, default=100_000)
    trip.add_argument("--batch", type=int, default=5_000)
    trip.add_argument("--pages", type=int, default=10, help="pages of 1,000 rows to read back from the server")
    files = commands.add_parser("foreign")
    files.add_argument("--directory", type=Path, required=True)
    files.add_argument("--rows", type=int, default=40)
    files.add_argument("--without-spark", action="store_true")
    args = parser.parse_args()
    {"journey": journey, "foreign": foreign}[args.command](args)


if __name__ == "__main__":
    main()
