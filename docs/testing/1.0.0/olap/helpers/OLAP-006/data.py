"""The data sets of OLAP-006: what a column can hold, and 200 sets of 0 to 1,000,000 rows.

Every set has a table of facts and two small tables to join it with. Values are a function of the seed
and the number of the set alone, so any case can be made again.
"""
from __future__ import annotations

import math
import random
import struct
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, getcontext

import pyarrow as pa

from nabedra import Column, Model, column

getcontext().prec = 120
SEED = 6
SETS = 200
# How many sets have each size: (smallest, largest, sets).
SIZES = ((0, 0, 8), (1, 10, 12), (11, 1_000, 92), (1_001, 20_000, 60), (20_001, 200_000, 20),
         (200_001, 999_999, 4), (1_000_000, 1_000_000, 4))
assert sum(sets for _, _, sets in SIZES) == SETS


class T:
    """A type of a column or of a calculation."""

    __slots__ = ("bits", "fields", "item", "kind", "p", "s")

    def __init__(self, kind, bits=64, p=0, s=0, item=None, fields=()):
        self.kind, self.bits, self.p, self.s, self.item, self.fields = kind, bits, p, s, item, fields

    @property
    def name(self):
        if self.kind == "int":
            return f"int{self.bits}"
        if self.kind == "float":
            return f"float{self.bits}"
        return self.kind

    def __repr__(self):
        if self.kind == "dec":
            return f"dec({self.p},{self.s})"
        if self.kind == "list":
            return f"list({self.item!r})"
        return self.name

    def __eq__(self, other):
        return isinstance(other, T) and repr(self) == repr(other)

    def __hash__(self):
        return hash(repr(self))


I64, I32, I16, I8 = T("int"), T("int", 32), T("int", 16), T("int", 8)
F64, F32 = T("float"), T("float", 32)
TEXT, BOOL, DATE, TS, BYTES = T("text"), T("bool"), T("date"), T("ts"), T("bytes")


def DEC(p, s):
    return T("dec", p=p, s=s)


def LIST(item):
    return T("list", item=item)


REC = T("rec", fields=(("p", TEXT), ("q", I64)))


class Col:
    """A column of a table: its type, and the largest absolute value that its numbers have."""

    def __init__(self, name, t, nullable=True, bound=None):
        self.name, self.t, self.nullable, self.bound = name, t, nullable, bound


FACT = [
    Col("id", I64, False, 10**7), Col("k", I64, True, 60), Col("sk", TEXT), Col("a", I64, False, 1000),
    Col("b", I32, True, 100), Col("c", I16, True, 150), Col("e", I8, True, 9), Col("w", I32, True, 2**31),
    Col("x", I64, True, 2**63), Col("f", F64, True, math.inf), Col("g", F64, True, 1000.0),
    Col("h", F32, True, math.inf), Col("m", DEC(12, 2), True, Decimal("10000000000")),
    Col("n", DEC(7, 4), True, Decimal("1000")), Col("big", DEC(38, 10), True, Decimal(10)**28),
    Col("s", TEXT), Col("num", TEXT), Col("dt", TEXT), Col("z", BOOL), Col("day", DATE), Col("dayx", DATE),
    Col("at", TS), Col("atx", TS), Col("raw", BYTES), Col("tags", LIST(TEXT)), Col("nums", LIST(I64)),
    Col("rec", REC),
]
DIM = [
    Col("did", I64, False, 10**6), Col("dk", I64, True, 60), Col("dsk", TEXT), Col("label", TEXT, False),
    Col("dval", DEC(12, 2), True, Decimal("100")), Col("dday", DATE),
]
LOOK = [Col("k", I64, False, 60), Col("name", TEXT)]
# Columns whose values are moderate, so that arithmetic on them doesn't leave its type.
TAME = frozenset(("id", "k", "a", "b", "c", "e", "g", "m", "n", "day", "at", "dval", "dday", "did", "dk"))


class Rec(Model):
    p: Column[str | None]
    q: Column[int]


def models(tag):
    """The three tables of one set, with names of their own."""

    class Fact(Model, table=f"fact_{tag}", key="id"):
        id: Column[int]
        k: Column[int | None]
        sk: Column[str | None]
        a: Column[int]
        b: Column[int | None] = column(bits=32)
        c: Column[int | None] = column(bits=16)
        e: Column[int | None] = column(bits=8)
        w: Column[int | None] = column(bits=32)
        x: Column[int | None]
        f: Column[float | None]
        g: Column[float | None]
        h: Column[float | None] = column(bits=32)
        m: Column[Decimal | None] = column(digits=12, scale=2)
        n: Column[Decimal | None] = column(digits=7, scale=4)
        big: Column[Decimal | None] = column(digits=38, scale=10)
        s: Column[str | None]
        num: Column[str | None]
        dt: Column[str | None]
        z: Column[bool | None]
        day: Column[date | None]
        dayx: Column[date | None]
        at: Column[datetime | None]
        atx: Column[datetime | None]
        raw: Column[bytes | None]
        tags: Column[list[str | None] | None]
        nums: Column[list[int | None] | None]
        rec: Column[Rec | None]

    class Dim(Model, table=f"dim_{tag}", key="did"):
        did: Column[int]
        dk: Column[int | None]
        dsk: Column[str | None]
        label: Column[str]
        dval: Column[Decimal | None] = column(digits=12, scale=2)
        dday: Column[date | None]

    class Look(Model, table=f"look_{tag}", key="k"):
        k: Column[int]
        name: Column[str | None]

    return Fact, Dim, Look


def arrow_type(t):
    if t.kind == "int":
        return {64: pa.int64(), 32: pa.int32(), 16: pa.int16(), 8: pa.int8()}[t.bits]
    if t.kind == "float":
        return pa.float64() if t.bits == 64 else pa.float32()
    if t.kind == "dec":
        return pa.decimal128(t.p, t.s)
    if t.kind == "list":
        return pa.list_(arrow_type(t.item))
    if t.kind == "rec":
        # The model's q can't be empty, and a file has to say the same.
        return pa.struct([pa.field(name, arrow_type(kind), nullable=name != "q") for name, kind in t.fields])
    return {"text": pa.string(), "bool": pa.bool_(), "date": pa.date32(), "ts": pa.timestamp("us", tz="UTC"),
            "bytes": pa.binary()}[t.kind]


TEXTS = [
    "", " ", "  pad  ", "abc", "ABC", "Abc", "abcabc", "Hello World", "hello-42 world-7", "éàü ÉÀ", "straße", "İstanbul",
    "ǅ ǈ", "ﬁle", "ΟΔΟΣ οδός", "١٢٣", "a\tb", "a\nb", "x\n", "x\r\n", "o'brien", "back\\slash", "%_", "NULL", "null",
    "🎉🎊 party", "e\u0301clair", "a" * 70, "foo,bar,,baz", ",", "a.c", "abc123def", "2026-01-02", "-12", "Ａｂｃ",
    "mIxEd cAsE wOrDs", "tab\tand space", "word_one two-three", "  ", "\u00a0nbsp\u00a0", "Z", "a", "z", "~",
    "\uffff", "\U00010000",
]
WORDS = ["ana", "rui", "eva", "Bob", "carol", "ES", "PT", "FR", "de", "x1", "y2", "Zed", "aa", "Aa", "é"]
NUMS = [
    "0", "1", "-1", "12", "007", " 12 ", "+5", "1e3", "-2.5", "3.999", "100000", "2147483648", "9223372036854775807",
    "9223372036854775808", "NaN", "Infinity", "-inf", "abc", "", "12abc", "2f", "0x1p3", "true", "false", "TRUE",
    "yes", "no", "t", "f", "y", "n", "12.5", "-0", ".5", "5.", "1_000", "١٢", "99999999999999999999999999.5",
]
DATES = [
    "2026-12-22", "1999-02-28", "2000-02-29", "0001-01-01", "9999-12-31", "2026-1-2", " 2026-01-02 ", "2026-02-30",
    "22/12/2026", "31/01/1999", "bad", "", "2026-12-22 10:11:12", "2026-12-22T10:11:12Z", "20261222", "2026-12",
]
FIRST = date(1, 1, 1)
LAST = date(9999, 12, 31)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
FAR_DATES = [FIRST, LAST, date(1582, 10, 4), date(1582, 10, 15), date(1899, 12, 31), date(1969, 12, 31),
             date(2000, 2, 29), date(2100, 2, 28)]
FAR_TIMES = [datetime(1, 1, 1, tzinfo=timezone.utc), datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc),
             datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc), datetime(1582, 10, 4, 12, tzinfo=timezone.utc),
             datetime(2026, 3, 29, 1, 0, 0, tzinfo=timezone.utc), datetime(1900, 1, 1, 0, 0, 1, tzinfo=timezone.utc)]
INTS = {bits: [-(2 ** (bits - 1)), 2 ** (bits - 1) - 1, -(2 ** (bits - 1)) + 1, 0, 1, -1] for bits in (8, 16, 32, 64)}
FLOATS = [math.nan, math.inf, -math.inf, -0.0, 0.0, 1e308, -1e308, 5e-324, 1e16, -1e16, 1.0, 0.1, 2.5, -2.5,
          2.675, 9007199254740993.0, 1e-7, 1e22, 123456789.125]
FLOATS32 = [math.nan, math.inf, -math.inf, -0.0, 0.0, 3.4028234663852886e38, -3.4028234663852886e38, 1.5, 0.25,
            struct.unpack("f", struct.pack("f", 0.1))[0], 16777216.0, -2.5]


def single(value):
    """The float32 nearest to a value."""
    return struct.unpack("f", struct.pack("f", value))[0]


def word(rng):
    return rng.choice(TEXTS) if rng.random() < 0.4 else \
        rng.choice(WORDS) if rng.random() < 0.6 else \
        "".join(rng.choice("abcdeABC xyz-_0123é") for _ in range(rng.randint(1, 12)))


def size_of(dataset):
    """The number of rows of set `dataset`. The classes are spread over the numbers."""
    place = (dataset * 77 + 13) % SETS
    for least, most, sets in SIZES:
        if place < sets:
            if least == most:
                return least
            rng = random.Random(f"{SEED}-size-{dataset}")
            return int(round(math.exp(rng.uniform(math.log(least), math.log(most)))))
        place -= sets
    raise AssertionError(dataset)


def _column(rng, n, make, empty, extremes=(), rare=0.04):
    draw = rng.random
    if extremes:
        pick = len(extremes)
        return [None if (p := draw()) < empty else extremes[int(draw() * pick)] if p < empty + rare else make()
                for _ in range(n)]
    return [None if draw() < empty else make() for _ in range(n)]


def wide(dataset):
    """Whether the set has decimals of 38 digits."""
    return dataset % 10 == 0


def facts(dataset, n=None):
    """The rows of the table of facts, by column."""
    rng = random.Random(f"{SEED}-fact-{dataset}")
    n = size_of(dataset) if n is None else n
    empty = rng.choice([0.0, 0.03, 0.1, 0.1, 0.3])
    rare = rng.choice([0.0, 0.02, 0.05, 0.2])
    if n > 50_000:
        rare = min(rare, 0.02)
    randint, draw, choice, uniform = rng.randint, rng.random, rng.choice, rng.uniform
    skew = 7
    pool = [word(rng) for _ in range(200)]
    tame_day = date(1995, 1, 1).toordinal()

    def money(digits, scale, size):
        return Decimal(randint(-size, size)).scaleb(-scale)

    def stamp():
        return EPOCH + timedelta(seconds=randint(788_918_400, 1_900_000_000), microseconds=choice((0, 0, 1, 500_000, 999_999)))

    # PySpark 4.3 can't negate a decimal of more than 34 digits, so most sets stop there and each tenth goes to 38.
    big_most = Decimal(10) ** (28 if wide(dataset) else 24) - Decimal("1e-10")
    words = [word(rng) for _ in range(30)]
    columns = {
        "id": list(range(n)),
        "k": _column(rng, n, lambda: skew if draw() < 0.5 else randint(0, 40), empty),
        "sk": _column(rng, n, lambda: "hot" if draw() < 0.5 else pool[int(draw() * 20)], empty),
        "a": [randint(-1000, 1000) for _ in range(n)],
        "b": _column(rng, n, lambda: randint(-100, 100), empty),
        "c": _column(rng, n, lambda: randint(-150, 150), empty),
        "e": _column(rng, n, lambda: randint(-9, 9), empty),
        "w": _column(rng, n, lambda: randint(-(2**31), 2**31 - 1), empty, INTS[32], rare),
        "x": _column(rng, n, lambda: randint(-(2**63), 2**63 - 1), empty, INTS[64] + [2**53 + 1, -(2**53) - 1], rare),
        "f": _column(rng, n, lambda: uniform(-1e6, 1e6), empty, FLOATS, rare * 2),
        "g": _column(rng, n, lambda: randint(-1000, 1000) / choice((1, 2, 4, 8, 10, 3)), empty),
        "h": _column(rng, n, lambda: single(randint(-10_000, 10_000) / choice((1, 4, 16, 10))), empty, FLOATS32, rare),
        "m": _column(rng, n, lambda: money(12, 2, 10**6), empty,
                     [Decimal("9999999999.99"), Decimal("-9999999999.99"), Decimal("0.00"), Decimal("0.01"),
                      Decimal("-0.01"), Decimal("0.05")], rare),
        "n": _column(rng, n, lambda: money(7, 4, 10**6), empty,
                     [Decimal("999.9999"), Decimal("-999.9999"), Decimal("0.0000"), Decimal("0.0001"),
                      Decimal("0.5000"), Decimal("-2.5000")], rare),
        "big": _column(rng, n, lambda: money(38, 10, 10 ** rng.choice((12, 16, 22))), empty,
                       [big_most, -big_most, Decimal("1e-10"), Decimal(0).scaleb(-10)], rare),
        "s": _column(rng, n, lambda: pool[int(draw() * 200)], empty, TEXTS, 0.15),
        "num": _column(rng, n, lambda: str(randint(-999, 999)) if draw() < 0.7 else choice(NUMS), empty),
        "dt": _column(rng, n, lambda: str(date.fromordinal(tame_day + randint(0, 20_000))) if draw() < 0.7
                      else choice(DATES), empty),
        "z": _column(rng, n, lambda: draw() < 0.5, empty),
        "day": _column(rng, n, lambda: date.fromordinal(tame_day + randint(0, 20_000)), empty,
                       [date(2000, 2, 29), date(2024, 12, 31), date(2025, 1, 1), date(2026, 1, 31), date(2026, 2, 28),
                        date(2021, 1, 3)], rare),
        "dayx": _column(rng, n, lambda: date.fromordinal(randint(1, 3_652_059)), empty, FAR_DATES, rare * 3),
        "at": _column(rng, n, stamp, empty,
                      [datetime(2000, 2, 29, 23, 59, 59, 999999, tzinfo=timezone.utc),
                       datetime(2026, 1, 31, tzinfo=timezone.utc), datetime(2026, 3, 29, 1, 30, tzinfo=timezone.utc),
                       datetime(2024, 12, 31, 12, 0, 0, 1, tzinfo=timezone.utc)], rare),
        "atx": _column(rng, n, lambda: EPOCH + timedelta(seconds=randint(-62_135_596_800, 253_402_300_799)), empty,
                       FAR_TIMES, rare * 3),
        "raw": _column(rng, n, lambda: words[int(draw() * 30)].encode(), empty,
                       [b"", b"\x00", b"\xff\xfe", b"\x00\x01\x02", bytes(range(40))], rare * 2),
        "tags": _column(rng, n, lambda: [choice((None, *words[:8])) if draw() < 0.9 else None
                                         for _ in range(choice((0, 1, 1, 2, 3)))], empty),
        "nums": _column(rng, n, lambda: [None if draw() < 0.1 else randint(-20, 20)
                                         for _ in range(choice((0, 1, 1, 2, 3)))], empty),
        "rec": _column(rng, n, lambda: {"p": None if draw() < 0.2 else words[int(draw() * 30)], "q": randint(-50, 50)},
                       empty),
    }
    return columns


def dims(dataset, n=None):
    """The rows of the two small tables."""
    rng = random.Random(f"{SEED}-dim-{dataset}")
    n = size_of(dataset) if n is None else n
    m = 0 if n == 0 and rng.random() < 0.5 else rng.choice([0, 1, 5, 12, 30, 45, 60])
    pool = [word(rng) for _ in range(20)]
    keys = []
    for at in range(m):
        # A few rows have the key that half of the facts have.
        keys.append(None if rng.random() < 0.1 else 7 if at in (0, 1) else rng.randint(0, 45))
    dim = {
        "did": list(range(m)),
        "dk": keys,
        "dsk": [None if rng.random() < 0.1 else "hot" if at == 0 else rng.choice(pool) for at in range(m)],
        "label": [rng.choice(WORDS) for _ in range(m)],
        "dval": [None if rng.random() < 0.1 else Decimal(rng.randint(-9999, 9999)).scaleb(-2) for _ in range(m)],
        "dday": [None if rng.random() < 0.1 else date(2000, 1, 1) + timedelta(days=rng.randint(0, 12_000))
                 for _ in range(m)],
    }
    chosen = sorted(rng.sample(range(0, 46), rng.choice([0, 1, 8, 20, 46])))
    look = {"k": chosen, "name": [None if rng.random() < 0.1 else rng.choice(pool) for _ in chosen]}
    return dim, look


def table(columns, spec):
    """An Arrow table of the columns, in the types of spec."""
    return pa.table({c.name: pa.array(columns[c.name], arrow_type(c.t)) for c in spec},
                    schema=pa.schema([pa.field(c.name, arrow_type(c.t), nullable=c.nullable) for c in spec]))
