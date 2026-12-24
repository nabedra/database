"""The types of the contract, their values, and one exact form to compare them in.

A value is compared as its "neutral" form, which holds every bit and can be written as JSON: a float is the
16 hex digits of its bits, a decimal is plain digits with exactly the scale of its type, a timestamp is text in
UTC with microseconds, bytes are base64. Every NaN is one NaN, because the wire has one word for it.
"""
from __future__ import annotations

import base64
import datetime as dt
import decimal
import math
import random
import struct
from decimal import Decimal

decimal.getcontext().prec = 200
UTC = dt.timezone.utc
EPOCH = dt.datetime(1970, 1, 1, tzinfo=UTC)
MICRO = dt.timedelta(microseconds=1)
BITS = {"int": 64, "int32": 32, "int16": 16, "int8": 8}


class Type:
    __slots__ = ("kind", "digits", "scale", "item", "fields")

    def __init__(self, kind, digits=0, scale=0, item=None, fields=()):
        self.kind, self.digits, self.scale, self.item, self.fields = kind, digits, scale, item, tuple(fields)

    @property
    def wire(self) -> str:
        """As the server writes it. Every item and field can be empty here."""
        if self.kind == "decimal":
            return f"decimal({self.digits},{self.scale})"
        if self.kind == "list":
            return f"list({self.item.wire}?)"
        if self.kind == "record":
            return "record{" + ", ".join(f"{name}: {kind.wire}?" for name, kind in self.fields) + "}"
        return self.kind

    def spec(self):
        """For the TypeScript side."""
        if self.kind == "decimal":
            return {"decimal": [self.digits, self.scale]}
        if self.kind == "list":
            return {"list": self.item.spec()}
        if self.kind == "record":
            return {"record": [[name, kind.spec()] for name, kind in self.fields]}
        return self.kind

    def __repr__(self) -> str:
        return self.wire


TEXT, BOOL, DATE, TIMESTAMP, BYTES = Type("text"), Type("bool"), Type("date"), Type("timestamp"), Type("bytes")
INT, INT32, INT16, INT8 = Type("int"), Type("int32"), Type("int16"), Type("int8")
FLOAT, FLOAT32 = Type("float"), Type("float32")


def dec(digits, scale):
    return Type("decimal", digits, scale)


def list_of(item):
    return Type("list", item=item)


def record(*fields):
    return Type("record", fields=fields)


# Every scalar type, with the column name it has in the tables of the check.
SCALARS = [
    ("i64", INT), ("i32", INT32), ("i16", INT16), ("i8", INT8), ("f64", FLOAT), ("f32", FLOAT32), ("b", BOOL),
    ("s", TEXT), ("y", BYTES), ("d", DATE), ("t", TIMESTAMP), ("m38_0", dec(38, 0)), ("m38_38", dec(38, 38)),
    ("m38_10", dec(38, 10)), ("m18_4", dec(18, 4)), ("m9_2", dec(9, 2)),
]
LISTS = [("l_" + name, list_of(kind)) for name, kind in SCALARS]
NESTED = [
    ("r", record(*SCALARS)),
    ("ll", list_of(list_of(INT8))),
    ("lr", list_of(record(("a", INT8), ("m", dec(38, 10))))),
    ("rr", record(("l", list_of(FLOAT32)), ("r", record(("t", TIMESTAMP), ("x", list_of(record(("f", FLOAT), ("s", TEXT)))))))),
]


def f32(value: float) -> float:
    return struct.unpack("<f", struct.pack("<f", value))[0]


def boundaries(kind: Type) -> list:
    if kind.kind in BITS:
        bits = BITS[kind.kind]
        low, high = -(2 ** (bits - 1)), 2 ** (bits - 1) - 1
        found = [low, high, 0, 1, -1, low + 1, high - 1]
        if bits == 64:
            found += [2**53 - 1, 2**53, 2**53 + 1, -(2**53) - 1, 2**31, -(2**31) - 1, 9007199254740993]
        return found
    if kind.kind == "float":
        return [0.0, -0.0, math.inf, -math.inf, math.nan, 1.7976931348623157e308, -1.7976931348623157e308,
                2.2250738585072014e-308, 5e-324, -5e-324, 1.0, -1.0, 0.1, 1 / 3, 2.0**53, 2.0**53 + 2, 2.0**63,
                1e21, 1e-7, 123456789012345678.0, 100.0, 4503599627370495.5]
    if kind.kind == "float32":
        return [0.0, -0.0, math.inf, -math.inf, math.nan, f32(3.4028234663852886e38), -f32(3.4028234663852886e38),
                f32(1.1754943508222875e-38), f32(1.401298464324817e-45), -f32(1.401298464324817e-45), 1.0, -1.0,
                f32(0.1), f32(1 / 3), 16777216.0, f32(1e21), f32(1e-7), 2.0**63]
    if kind.kind == "bool":
        return [True, False]
    if kind.kind == "text":
        return ["", " ", "a", "A", "Z", "\u00fc", "\u00e9", "e\u0301", "\u65e5\u672c\u8a9e", "\U0001f600", "\x00", "a\x00b",
                "\n\r\t", "\"\\'", "null", "NaN", "\u2028", "\ufeff", "\uffff", "\U0010ffff", "x" * 100_000]
    if kind.kind == "bytes":
        return [b"", b"\x00", bytes(range(256)), b"\xff" * 32, b"\x00" * 65_536, b"\x00\x01", b"a"]
    if kind.kind == "date":
        return [dt.date(1, 1, 1), dt.date(9999, 12, 31), dt.date(1970, 1, 1), dt.date(1969, 12, 31),
                dt.date(1582, 10, 4), dt.date(1582, 10, 10), dt.date(1582, 10, 15), dt.date(1900, 2, 28),
                dt.date(2000, 2, 29), dt.date(2038, 1, 19)]
    if kind.kind == "timestamp":
        def at(*parts):
            return dt.datetime(*parts, tzinfo=UTC)
        return [at(1, 1, 1), at(9999, 12, 31, 23, 59, 59, 999999), EPOCH, EPOCH - MICRO, EPOCH + MICRO,
                at(1677, 9, 21, 0, 12, 43, 145224), at(2262, 4, 11, 23, 47, 16, 854775), at(1582, 10, 4, 12, 0),
                at(1900, 1, 1), at(2026, 3, 29, 1, 0), at(1986, 1, 1, 0, 0), at(2038, 1, 19, 3, 14, 7, 999999)]
    if kind.kind == "decimal":
        top = 10**kind.digits - 1
        found = [top, -top, 0, 1, -1, 10 ** (kind.digits - 1)]
        found += [v for v in (2**63 - 1, 2**63, -(2**63) - 1, 2**64, 2**96, 10**18, 10**19) if abs(v) <= top]
        return [scaled(v, kind.scale) for v in found]
    if kind.kind == "list":
        items = boundaries(kind.item)
        return [[], [None], list(items), [None, items[0], None], [items[1 % len(items)]]]
    names = [name for name, _ in kind.fields]
    every = [boundaries(k) for _, k in kind.fields]
    rows = [{name: None for name in names}]
    for at in range(max(len(e) for e in every)):
        rows.append({name: values[at % len(values)] for name, values in zip(names, every)})
    return rows


def scaled(value: int, scale: int) -> Decimal:
    return Decimal(value).scaleb(-scale)


def random_value(kind: Type, rng: random.Random):
    k = kind.kind
    if k in BITS:
        bits = BITS[k]
        if rng.random() < 0.7:
            return rng.getrandbits(bits) - 2 ** (bits - 1)
        return rng.randint(-100, 100)
    if k == "float":
        if rng.random() < 0.7:
            value = struct.unpack("<d", rng.getrandbits(64).to_bytes(8, "little"))[0]
            return math.nan if value != value else value
        return rng.uniform(-1e6, 1e6) if rng.random() < 0.5 else float(rng.randint(-1000, 1000))
    if k == "float32":
        if rng.random() < 0.7:
            value = struct.unpack("<f", rng.getrandbits(32).to_bytes(4, "little"))[0]
            return math.nan if value != value else value
        return f32(rng.uniform(-1e6, 1e6))
    if k == "bool":
        return rng.random() < 0.5
    if k == "text":
        length = rng.randint(0, 12) if rng.random() < 0.999 else rng.randint(100, 2000)
        made = []
        for _ in range(length):
            pick = rng.random()
            if pick < 0.7:
                made.append(chr(rng.randint(32, 126)))
            elif pick < 0.75:
                made.append(chr(rng.randint(0, 31)))
            else:
                code = rng.randint(128, 0x10FFFF)
                made.append(chr(code if not 0xD800 <= code <= 0xDFFF else code - 0x800))
        return "".join(made)
    if k == "bytes":
        return rng.randbytes(rng.randint(0, 16))
    if k == "date":
        return dt.date.fromordinal(rng.randint(1, 3652059)) if rng.random() < 0.7 else dt.date.fromordinal(
            rng.randint(719163, 755688))
    if k == "timestamp":
        if rng.random() < 0.5:
            return EPOCH + dt.timedelta(microseconds=rng.randint(-62135596800_000_000, 253402300799_999_999))
        return EPOCH + dt.timedelta(microseconds=rng.randint(0, 3_155_760_000_000_000))
    if k == "decimal":
        digits = rng.randint(1, kind.digits)
        value = rng.randrange(10**digits)
        return scaled(-value if rng.random() < 0.5 else value, kind.scale)
    if k == "list":
        length = rng.choices((0, 1, 2, 3, 4), (2, 3, 3, 1, 1))[0]
        return [None if rng.random() < 0.1 else random_value(kind.item, rng) for _ in range(length)]
    return {name: None if rng.random() < 0.1 else random_value(inner, rng) for name, inner in kind.fields}


def column_values(kind: Type, randoms: int, nulls: int, edge_rows: int, seed: str) -> list:
    """The boundaries first, then `randoms` random values with `nulls` empty ones among them."""
    rng = random.Random(seed)
    edges = boundaries(kind)
    head = [edges[at % len(edges)] for at in range(edge_rows)]
    rest = [random_value(kind, rng) for _ in range(randoms)] + [None] * nulls
    rng.shuffle(rest)
    return head + rest


def edge_count(columns) -> int:
    return max(len(boundaries(kind)) for _, kind in columns)


def make_table(columns, randoms: int, seed: str) -> dict:
    """{"k": [...], name: [...]} with every column the same length."""
    edges = edge_count(columns)
    nulls = randoms // 10
    data = {"k": list(range(edges + randoms + nulls))}
    for name, kind in columns:
        data[name] = column_values(kind, randoms, nulls, edges, f"{seed}/{name}")
    return data


# ---------------------------------------------------------------- the neutral form

class Unlike(str):
    """A value that is not of its type. It equals nothing that was expected."""


def neutral(value, kind: Type):
    if value is None:
        return None
    k = kind.kind
    if k in BITS:
        if type(value) is not int:
            return Unlike(f"!{type(value).__name__}:{value!r}"[:80])
        return str(value)
    if k in ("float", "float32"):
        if type(value) is not float:
            return Unlike(f"!{type(value).__name__}:{value!r}"[:80])
        if value != value:
            return "7ff8000000000000"
        return struct.pack(">d", value).hex()
    if k == "bool":
        return value if type(value) is bool else Unlike(f"!{value!r}"[:80])
    if k == "text":
        return value if isinstance(value, str) else Unlike(f"!{type(value).__name__}:{value!r}"[:80])
    if k == "bytes":
        if not isinstance(value, bytes):
            return Unlike(f"!{type(value).__name__}"[:80])
        return base64.b64encode(value).decode()
    if k == "date":
        if not isinstance(value, dt.date) or isinstance(value, dt.datetime):
            return Unlike(f"!{type(value).__name__}:{value!r}"[:80])
        return f"{value.year:04d}-{value.month:02d}-{value.day:02d}"
    if k == "timestamp":
        if not isinstance(value, dt.datetime) or value.tzinfo is None:
            return Unlike(f"!{type(value).__name__}:{value!r}"[:80])
        micros = (value - EPOCH) // MICRO
        return stamp(micros)
    if k == "decimal":
        if not isinstance(value, Decimal):
            return Unlike(f"!{type(value).__name__}:{value!r}"[:80])
        whole = value.scaleb(kind.scale)
        if whole != whole.to_integral_value():
            return Unlike(f"!more digits:{value}")
        number = int(whole)
        digits = str(abs(number)).rjust(kind.scale + 1, "0")
        sign = "-" if number < 0 else ""
        return f"{sign}{digits[:-kind.scale]}.{digits[-kind.scale:]}" if kind.scale else sign + digits
    if k == "list":
        if not isinstance(value, (list, tuple)):
            return Unlike(f"!{type(value).__name__}"[:80])
        return [neutral(item, kind.item) for item in value]
    fields = value if isinstance(value, dict) else getattr(value, "__dict__", None)
    if fields is None or set(fields) != {name for name, _ in kind.fields}:
        return Unlike(f"!{type(value).__name__}:{value!r}"[:120])
    return [neutral(fields[name], inner) for name, inner in kind.fields]


def stamp(micros: int) -> str:
    moment = EPOCH + dt.timedelta(microseconds=micros)
    return (f"{moment.year:04d}-{moment.month:02d}-{moment.day:02d}T{moment.hour:02d}:{moment.minute:02d}:"
            f"{moment.second:02d}.{moment.microsecond:06d}Z")


def from_neutral(value, kind: Type):
    """A value of Python again, for what TypeScript sent back."""
    if value is None:
        return None
    if isinstance(value, str) and value.startswith("!") and kind.kind != "text":
        return Unlike(value)
    k = kind.kind
    if k in BITS:
        return int(value)
    if k in ("float", "float32"):
        return struct.unpack(">d", bytes.fromhex(value))[0]
    if k in ("bool", "text"):
        return value
    if k == "bytes":
        return base64.b64decode(value)
    if k == "date":
        return dt.date.fromisoformat(value)
    if k == "timestamp":
        return dt.datetime.fromisoformat(value)
    if k == "decimal":
        return Decimal(value)
    if k == "list":
        return [from_neutral(item, kind.item) for item in value]
    return {name: from_neutral(item, inner) for (name, inner), item in zip(kind.fields, value)}


def shown(value, limit=120) -> str:
    text = repr(value)
    return text if len(text) <= limit else text[: limit - 20] + "…" + text[-15:]


def compare_columns(expected: dict, got: dict, columns, limit=3) -> list:
    """Where two tables in neutral form differ: [] when they don't."""
    wrong = []
    for name in ["k", *(name for name, _ in columns)]:
        a, b = expected[name], got.get(name)
        if b is None:
            wrong.append({"column": name, "differs": "the column is missing"})
            continue
        if len(a) != len(b):
            wrong.append({"column": name, "differs": f"{len(a)} rows expected, {len(b)} got"})
            continue
        if a == b:
            continue
        places = [at for at, (x, y) in enumerate(zip(a, b)) if x != y]
        wrong.append({"column": name, "rows_that_differ": len(places), "first": [
            {"row": at, "expected": shown(a[at]), "got": shown(b[at])} for at in places[:limit]]})
    return wrong


def neutral_table(data: dict, columns) -> dict:
    made = {"k": [str(k) for k in data["k"]]}
    for name, kind in columns:
        made[name] = [neutral(value, kind) for value in data[name]]
    return made
