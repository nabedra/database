"""Expressions, each written three ways: with the Python ORM, as SQL for DuckDB and as SQL for PySpark.

The SQL says what the documentation of the function says (PLAN.md, functions.json and the reference of
the ORM) with the PySpark function that functions.json names. It is not made from the ORM's plan. Where
DuckDB means something else by its own function, the DuckDB text spells out what PySpark does.

A function takes its arguments from the columns of the step, from other functions, or as values, and the
one that is picked is the one that the query has seen least next to what it already has.
"""
from __future__ import annotations

import math
import random
from datetime import date, datetime, timezone
from decimal import Decimal

from data import BOOL, BYTES, DATE, DEC, F32, F64, I16, I32, I64, I8, LIST, TEXT, TS, T

NUM = ("int", "float", "dec")
ORDERED = ("int", "float", "dec", "text", "date", "ts", "bool", "bytes")
SCALAR = ORDERED + ("list", "rec")


class E:
    """An expression. write is (orm, duck, spark), each a function of the texts of the parts."""

    __slots__ = ("bound", "exact", "flags", "kids", "literal", "op", "t", "write")

    def __init__(self, op, t, kids, orm, duck, spark, *, bound=None, flags=frozenset(), literal=False, exact=None):
        self.op, self.t, self.kids, self.write = op, t, tuple(kids), (orm, duck, spark)
        self.bound, self.flags, self.literal, self.exact = bound, frozenset(flags), literal, exact

    def text(self, dialect):
        return self.write[dialect]([kid.text(dialect) for kid in self.kids])

    @property
    def orm(self):
        return self.text(0)

    @property
    def duck(self):
        return self.text(1)

    @property
    def spark(self):
        return self.text(2)

    def walk(self):
        yield self
        for kid in self.kids:
            yield from kid.walk()

    def ops(self):
        return {node.op for node in self.walk() if node.op not in ("col", "lit")}

    def types(self):
        return {node.t.name for node in self.walk() if node.t is not None}

    def names(self):
        """The columns that it reads."""
        return {node.write[1]([]).strip('"') for node in self.walk() if node.op == "col"}

    def with_kids(self, kids):
        return E(self.op, self.t, kids, *self.write, bound=self.bound, flags=self.flags, literal=self.literal,
                 exact=self.exact)


def column(name, t, orm, bound=None, flags=()):
    return E("col", t, (), lambda a: orm, lambda a: f'"{name}"', lambda a: f"`{name}`", bound=bound, flags=flags)


# Values

def duck_type(t):
    if t.kind == "int":
        return {64: "BIGINT", 32: "INTEGER", 16: "SMALLINT", 8: "TINYINT"}[t.bits]
    if t.kind == "float":
        return "DOUBLE" if t.bits == 64 else "FLOAT"
    if t.kind == "dec":
        return f"DECIMAL({t.p},{t.s})"
    if t.kind == "list":
        return duck_type(t.item) + "[]"
    return {"text": "VARCHAR", "bool": "BOOLEAN", "date": "DATE", "ts": "TIMESTAMP", "bytes": "BLOB"}[t.kind]


def spark_type(t):
    if t.kind == "int":
        return {64: "BIGINT", 32: "INT", 16: "SMALLINT", 8: "TINYINT"}[t.bits]
    if t.kind == "text":
        return "STRING"
    if t.kind == "bytes":
        return "BINARY"
    if t.kind == "list":
        return f"ARRAY<{spark_type(t.item)}>"
    if t.kind == "ts":
        return "TIMESTAMP"
    return duck_type(t)


def duck_text(value):
    return "'" + value.replace("'", "''") + "'"


def spark_text(value):
    return "'" + (value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r")
                  .replace("\t", "\\t")) + "'"


def digits_of(value):
    """The type that PLAN.md gives a decimal value: the digits that it is written with."""
    whole, _, fraction = f"{value:f}".lstrip("-").partition(".")
    return DEC(max(len(whole.lstrip("0")) + len(fraction), len(fraction), 1), len(fraction))


def lit(value, t):
    """A value of type t, as it is written in each of the three."""
    kind = t.kind
    bound = None
    if kind == "int":
        orm = str(value) if value >= 0 else f"({value})"
        duck = f"CAST('{value}' AS {duck_type(t)})"
        spark = f"CAST('{value}' AS {spark_type(t)})"
        bound = abs(value)
    elif kind == "float":
        name = "nan" if value != value else "inf" if value == math.inf else "-inf" if value == -math.inf else None
        orm = f'float("{name}")' if name else repr(float(value)) if value >= 0 and math.copysign(1, value) > 0 \
            else f"({float(value)!r})"
        said = {"nan": "NaN", "inf": "Infinity", "-inf": "-Infinity", None: repr(float(value))}[name]
        duck = f"CAST('{said}' AS {duck_type(t)})"
        spark = f"CAST('{said}' AS {spark_type(t)})"
        bound = math.inf if name else abs(value)
    elif kind == "dec":
        orm = f'Decimal("{value:f}")'
        own = digits_of(value)
        duck = f"CAST('{value:f}' AS DECIMAL({own.p},{own.s}))"
        spark = f"CAST('{value:f}' AS DECIMAL({own.p},{own.s}))"
        t = own
        bound = abs(value)
    elif kind == "text":
        orm, duck, spark = repr(value), duck_text(value), spark_text(value)
    elif kind == "bool":
        orm, duck = str(value), str(value).upper()
        spark = duck
    elif kind == "date":
        orm = f"date({value.year}, {value.month}, {value.day})"
        duck = spark = f"DATE '{value.isoformat()}'"
    elif kind == "ts":
        orm = (f"datetime({value.year}, {value.month}, {value.day}, {value.hour}, {value.minute}, {value.second}, "
               f"{value.microsecond}, tzinfo=timezone.utc)")
        said = value.strftime("%Y-%m-%d %H:%M:%S.%f").rjust(26, "0")
        duck = spark = f"TIMESTAMP '{said}'"
    elif kind == "bytes":
        orm = repr(value)
        duck = f"unhex('{value.hex()}')"
        spark = f"X'{value.hex()}'"
    else:
        raise AssertionError(t)
    return E("lit", t, (), lambda a: orm, lambda a: duck, lambda a: spark, bound=bound, literal=True)


def limit_of(t):
    return 2 ** (t.bits - 1)


def as_decimal(t):
    return t if t.kind == "dec" else DEC({64: 20, 32: 10, 16: 5, 8: 3}[t.bits], 0)


def fitted(p, s):
    if p > 38:
        s = max(38 - (p - s), min(s, 6))
        p = 38
    return DEC(p, s)


def widest(a, b):
    if a == b:
        return a
    kinds = {a.kind, b.kind}
    if kinds == {"int"}:
        return a if a.bits > b.bits else b
    if kinds == {"float"} or kinds == {"int", "float"}:
        return F64
    if kinds == {"dec"} or kinds == {"int", "dec"}:
        x, y = as_decimal(a), as_decimal(b)
        s = max(x.s, y.s)
        return fitted(max(x.p - x.s, y.p - y.s) + s, s)
    assert a.kind == b.kind, (a, b)
    return a


def arithmetic(fn, a, b):
    """PLAN.md, "Results of functions"."""
    if a.kind == b.kind == "int":
        return F64 if fn == "div" else a if a.bits >= b.bits else b
    if "float" in (a.kind, b.kind):
        return a if a == b else F64
    x, y = as_decimal(a), as_decimal(b)
    wa, wb, s = x.p - x.s, y.p - y.s, max(x.s, y.s)
    if fn == "mul":
        return fitted(x.p + y.p + 1, x.s + y.s)
    if fn == "div":
        s = max(6, x.s + y.p + 1)
        return fitted(wa + y.s + s, s)
    if fn == "mod":
        return fitted(min(wa, wb) + s, s)
    return fitted(max(wa, wb) + s + 1, s)


class Pick:
    """What has been written, to choose what has not."""

    def __init__(self):
        self.count = {}
        self.pair = {}

    def weight(self, op, have):
        total = 0.02 / (1 + self.count.get(op, 0)) ** 2
        for other in have:
            if other != op:
                key = (op, other) if op < other else (other, op)
                total += 1 / (1 + self.pair.get(key, 0)) ** 3
        if not have:
            total += 1 / (1 + self.count.get(op, 0)) ** 2
        return total + 1e-12

    def choose(self, rng, ops, have):
        ops = list(ops)
        return rng.choices(ops, [self.weight(op, have) for op in ops])[0]

    def saw(self, ops):
        ops = sorted(ops)
        for at, op in enumerate(ops):
            self.count[op] = self.count.get(op, 0) + 1
            for other in ops[at + 1:]:
                self.pair[op, other] = self.pair.get((op, other), 0) + 1


TEXTS_FOR_VALUES = ["", " ", "a", "A", "abc", "ABC", "hot", "ES", "é", "ß", "-", ",", "a.c", "%", "_", "\\", "'", "null",
                    "x\n", "١", "Z", "o'", "foo", "bar", "hello", "Hello World", "12", "2026-01-02", "🎉"]
PATTERNS = [("a+", 0), ("^[a-z]+", 0), (r"\d+", 0), (r"(\w+)-(\d+)", 2), ("[A-Z]{2}", 0), (r"\s+", 0), ("a.c", 0),
            ("x$", 0), (r"\bwo", 0), (r"(\d)(\d)", 2), ("(a|b)c?", 1), (r"^\w+$", 0), (r"[^,]*", 0), (r"(\s)\S", 1),
            ("é|e", 0), (r"\.", 0), ("^.{3}$", 0)]
REPLACEMENTS = ["", "-", "X", "$1", "[$1]", "é", " "]


def java(pattern):
    """A documented difference: "$" is the very end of the text, which Java writes as \\z."""
    return pattern[:-1] + "\\z" if pattern.endswith("$") and not pattern.endswith("\\$") else pattern
DATE_PATTERNS = ["yyyy-MM-dd", "dd/MM/yyyy", "yyyy", "MM", "dd", "yyyy-MM-dd HH:mm:ss", "MMM", "MMMM d, yyyy", "EEE",
                 "EEEE", "HH:mm", "yy", "DDD", "d/M/yyyy"]
STRFTIME = [("yyyy", "%Y"), ("MMMM", "%B"), ("MMM", "%b"), ("MM", "%m"), ("EEEE", "%A"), ("EEE", "%a"), ("DDD", "%j"),
            ("dd", "%d"), ("HH", "%H"), ("mm", "%M"), ("ss", "%S"), ("yy", "%y"), ("d", "%-d"), ("M", "%-m")]
ZONES = ["UTC", "Europe/Madrid", "America/New_York", "Asia/Kolkata", "Australia/Lord_Howe", "Asia/Kathmandu",
         "Pacific/Auckland", "Africa/Cairo", "America/Sao_Paulo", "+05:30"]


def strftime(pattern):
    out, at = "", 0
    while at < len(pattern):
        for java, c in STRFTIME:
            if pattern.startswith(java, at):
                out, at = out + c, at + len(java)
                break
        else:
            out, at = out + pattern[at], at + 1
    return out


class Gen:
    """Builds expressions over the columns of one step."""

    def __init__(self, rng: random.Random, pick: Pick, slots, have, risky=False, key=None):
        self.rng, self.pick, self.slots, self.have, self.risky, self.key = rng, pick, slots, have, risky, key
        self.leaf = None                  # what gives the parts of a calculation over totals

    # Parts

    def columns(self, kinds, accept=None, flags=()):
        return [slot for slot in self.slots if slot.t.kind in kinds and slot.flags <= frozenset(flags)
                and (accept is None or accept(slot))]

    def col(self, kinds, accept=None, flags=()):
        if self.leaf is not None:
            for _ in range(8):
                made = self.leaf(kinds)
                if made is not None and made.t.kind in kinds and (accept is None or accept(made)) \
                        and made.flags <= frozenset(flags):
                    return made
            return None
        found = self.columns(kinds, accept, flags)
        return self.rng.choice(found).expr() if found else None

    def arg(self, kinds, depth=0, accept=None, p=0.3, flags=()):
        """An argument of one of these kinds: a column, or a function of columns."""
        kinds = (kinds,) if isinstance(kinds, str) else kinds
        if depth < 2 and self.rng.random() < p:
            made = self.nested(kinds, depth + 1, accept)
            if made is not None:
                return made
        found = self.col(kinds, accept, flags)
        if found is None and depth < 2:
            found = self.nested(kinds, depth + 1, accept)
        return found

    def nested(self, kinds, depth, accept=None):
        makers = [fn for fn, (out, _) in SCALARS.items() if not out.isdisjoint(kinds)]
        for _ in range(4):
            fn = self.pick.choose(self.rng, makers, self.have)
            made = self.make(fn, kinds, depth)
            if made is not None and made.t.kind in kinds and not made.flags and (accept is None or accept(made)):
                return made
        return None

    def make(self, fn, kinds=None, depth=0):
        made = SCALARS[fn][1](self, kinds or SCALAR, depth)
        if made is not None:
            self.have |= made.ops()
        return made

    def any_scalar(self, depth=0, kinds=SCALAR):
        makers = [fn for fn, (out, _) in SCALARS.items() if not out.isdisjoint(kinds)]
        for _ in range(12):
            fn = self.pick.choose(self.rng, makers, self.have)
            made = self.make(fn, kinds, depth)
            if made is not None:
                return made
        return None

    def condition(self, depth=0):
        made = self.arg("bool", depth, p=0.95)
        return made

    # Values

    def value(self, t, near=None):
        """A value of type t. With near, an int or a decimal of about the size of the column."""
        rng = self.rng
        kind = t.kind
        if kind == "int":
            top = limit_of(t)
            if rng.random() < 0.1 and near is None:
                return lit(rng.choice([top - 1, -top, 0]), t)
            return lit(rng.choice([0, 1, 2, -1, 7, 10, rng.randint(-100, 100), rng.randint(-9, 9)]), t)
        if kind == "float":
            if rng.random() < 0.12:
                return lit(rng.choice([math.nan, math.inf, -math.inf, -0.0, 1e308, 5e-324]), t)
            return lit(rng.choice([0.0, 0.5, 1.5, -2.5, 10.0, 100.0, 0.1, rng.randint(-1000, 1000) / 4]), t)
        if kind == "dec":
            scale = min(rng.choice([0, 1, 2, 2, 4]), max(t.s, 0))
            return lit(Decimal(rng.choice([0, 1, -1, 5, 25, 100, rng.randint(-9999, 9999)])).scaleb(-scale), t)
        if kind == "text":
            return lit(rng.choice(TEXTS_FOR_VALUES), t)
        if kind == "bool":
            return lit(rng.random() < 0.5, t)
        if kind == "date":
            return lit(rng.choice([date(2000, 2, 29), date(2026, 1, 31), date(1970, 1, 1), date(1, 1, 1),
                                   date(9999, 12, 31), date.fromordinal(rng.randint(728_000, 750_000))]), t)
        if kind == "ts":
            return lit(rng.choice([datetime(2000, 2, 29, 23, 59, 59, 999999, tzinfo=timezone.utc),
                                   datetime(1970, 1, 1, tzinfo=timezone.utc),
                                   datetime.fromtimestamp(rng.randint(788_918_400, 1_900_000_000), timezone.utc)]), t)
        if kind == "bytes":
            return lit(rng.choice([b"", b"\x00", b"abc", b"ana", b"\xff"]), t)
        return None


class Slot:
    """A column of a step."""

    __slots__ = ("bound", "flags", "name", "ref", "t")

    def __init__(self, name, t, ref=None, bound=None, flags=()):
        self.name, self.t, self.bound, self.flags = name, t, bound, frozenset(flags)
        self.ref = ref or f"col.{name}"

    def expr(self):
        return column(self.name, self.t, self.ref, self.bound, self.flags)


# Functions of a row

SCALARS = {}


def scalar(name, *out):
    def add(build):
        SCALARS[name] = (frozenset(out), build)
        return build
    return add


def bound_of(e):
    if e.bound is not None:
        # An int or a decimal that came from a float: in one kind of number with the others.
        if isinstance(e.bound, float) and e.t.kind in ("int", "dec"):
            return Decimal(e.bound)
        return e.bound
    if e.t.kind == "int":
        return limit_of(e.t)
    if e.t.kind == "dec":
        return Decimal(10) ** (e.t.p - e.t.s)
    return math.inf


def fits(t, bound):
    """Whether every value up to bound fits in type t."""
    if t.kind == "int":
        return bound < limit_of(t)
    if t.kind == "dec":
        return bound < Decimal(10) ** (t.p - t.s)
    return True


def other_number(g, a, depth, ops=("int", "float", "dec"), accept=None):
    """A second number that may meet a: a column of a kind that mixes with it, or a value of its type."""
    kinds = {"int": ("int", "float", "dec"), "float": ("float", "int"), "dec": ("dec", "int")}[a.t.kind]
    kinds = tuple(k for k in kinds if k in ops)
    if g.rng.random() < 0.3:
        return g.value(a.t, near=True)
    if g.rng.random() < 0.7 and a.t.kind in kinds:
        kinds = (a.t.kind,)
    return g.arg(kinds, depth, accept)


def small_decimal(e):
    return e.t.kind != "dec" or e.t.p <= 18


def binary(fn, sign, duck, spark, t, a, b, bound):
    return E(fn, t, (a, b), lambda x: f"({x[0]} {sign} {x[1]})", duck, spark, bound=bound)


def _sum_or_product(fn, sign):
    def build(g, kinds, depth):
        if fn == "mul":
            a = g.arg(NUM, depth, small_decimal)
        else:
            a = g.arg(NUM, depth)
        if a is None:
            return None
        b = other_number(g, a, depth, accept=small_decimal if fn == "mul" else None)
        if b is None:
            return None
        if g.rng.random() < 0.15 and not a.literal and not b.literal:
            a, b = b, a
        t = arithmetic(fn, a.t, b.t)
        if t.kind not in kinds:
            return None
        bound = None
        if t.kind in ("int", "dec"):
            bound = bound_of(a) * bound_of(b) if fn == "mul" else bound_of(a) + bound_of(b)
            if not fits(t, bound) and not g.risky:
                return None
        return binary(fn, sign, lambda x: f"({x[0]} {sign} {x[1]})", lambda x: f"({x[0]} {sign} {x[1]})", t, a, b, bound)
    scalar(fn, *NUM)(build)


_sum_or_product("add", "+")
_sum_or_product("sub", "-")
_sum_or_product("mul", "*")


def nonzero(g, a, depth, kinds):
    """A divisor that is not zero: a value, a column with null_if(0), or anything in a risky query."""
    for _ in range(3):
        choice = g.rng.random()
        if choice < 0.35:
            made = g.value(a.t if a.t.kind in kinds else I64, near=True)
            if made.bound != 0:
                return made
            continue
        b = g.arg(kinds, depth, small_decimal)
        if b is None:
            continue
        if g.risky and g.rng.random() < 0.5:
            return b
        zero = lit(Decimal(0), DEC(1, 0)) if b.t.kind == "dec" else lit(0 if b.t.kind == "int" else 0.0, b.t)
        g.have.add("null_if")
        return null_if_of(b, zero)
    return None


@scalar("div", "float", "dec")
def _div(g, kinds, depth):
    a = g.arg(NUM, depth, small_decimal)
    if a is None:
        return None
    b = nonzero(g, a, depth, {"int": NUM, "float": ("float", "int"), "dec": ("dec", "int")}[a.t.kind])
    if b is None:
        return None
    t = arithmetic("div", a.t, b.t)
    if t.kind not in kinds:
        return None
    bound = None
    if t.kind == "dec":
        least = Decimal(1) if b.t.kind == "int" else Decimal(1).scaleb(-b.t.s)
        bound = bound_of(a) / least
        if not fits(t, bound) and not g.risky:
            return None
    # PySpark divides two floats of 32 bits in 64. PLAN.md lists that here it gives a float32.
    narrow = "CAST(({} / {}) AS FLOAT)" if t == F32 else "({} / {})"
    return binary("div", "/", lambda x: f"({x[0]} / {x[1]})", lambda x: narrow.format(*x), t, a, b, bound)


@scalar("floordiv", "int")
def _floordiv(g, kinds, depth):
    a = g.arg("int", depth)
    if a is None:
        return None
    b = nonzero(g, a, depth, ("int",))
    if b is None:
        return None
    t = arithmetic("floordiv", a.t, b.t)
    bound = bound_of(a)
    if bound >= limit_of(t) and not g.risky:
        return None
    # PySpark's div, which cuts towards zero.
    return binary("floordiv", "//", lambda x: f"CAST(({x[0]} // {x[1]}) AS {duck_type(t)})",
                  lambda x: f"CAST(({x[0]} div {x[1]}) AS {spark_type(t)})", t, a, b, bound)


@scalar("mod", *NUM)
def _mod(g, kinds, depth):
    a = g.arg(NUM, depth, small_decimal)
    if a is None:
        return None
    b = nonzero(g, a, depth, {"int": NUM, "float": ("float", "int"), "dec": ("dec", "int")}[a.t.kind])
    if b is None:
        return None
    t = arithmetic("mod", a.t, b.t)
    if t.kind not in kinds:
        return None
    bound = min(bound_of(a), bound_of(b)) if t.kind != "float" else None
    return binary("mod", "%", lambda x: f"({x[0]} % {x[1]})", lambda x: f"({x[0]} % {x[1]})", t, a, b, bound)


@scalar("neg", *NUM)
def _neg(g, kinds, depth):
    a = g.arg(tuple(k for k in NUM if k in kinds), depth)
    if a is None or a.t.kind == "int" and bound_of(a) >= limit_of(a.t) and not g.risky:
        return None
    return E("neg", a.t, (a,), lambda x: f"(-{x[0]})", lambda x: f"(-({x[0]}))", lambda x: f"(-({x[0]}))", bound=a.bound)


@scalar("abs", *NUM)
def _abs(g, kinds, depth):
    a = g.arg(tuple(k for k in NUM if k in kinds), depth)
    if a is None or a.t.kind == "int" and bound_of(a) >= limit_of(a.t) and not g.risky:
        return None
    return E("abs", a.t, (a,), lambda x: f"{x[0]}.abs()", lambda x: f"abs({x[0]})", lambda x: f"abs({x[0]})",
             bound=a.bound)


@scalar("round", *NUM)
def _round(g, kinds, depth):
    a = g.arg(tuple(k for k in NUM if k in kinds), depth)
    if a is None:
        return None
    d = g.rng.choice([0, 0, 1, 2, 4, -1, -2, 6])
    t, bound = a.t, a.bound
    if a.t.kind == "int":
        d = g.rng.choice([0, -1, -2, 2])
        bound = bound_of(a) + (10 ** -d if d < 0 else 0)
        if not fits(t, bound) and not g.risky:
            return None
    elif a.t.kind == "dec":
        d = max(min(d, a.t.s + 1), -2)
        if d < a.t.s:
            t = fitted(a.t.p - a.t.s + 1 + max(d, 0), max(d, 0))
        bound = bound_of(a) + (10 ** -d if d < 0 else 1)
    said = "" if d == 0 and g.rng.random() < 0.5 else str(d)
    return E("round", t, (a,), lambda x: f"{x[0]}.round({said})",
             lambda x: f"round({x[0]}, {d})", lambda x: f"round({x[0]}, {d})", bound=bound)


def _whole(fn, duck, spark):
    def build(g, kinds, depth):
        # A float with no int, such as NaN, is refused here and not by the references: a documented difference.
        a = g.arg(NUM, depth, lambda e: bound_of(e) < 9e15 if e.t.kind == "float" else
                  e.t.kind != "dec" or bound_of(e) < Decimal("9e17"))
        if a is None:
            return None
        bound = bound_of(a) + 1 if fn != "sign" else 1
        return E(fn, I64, (a,), lambda x: f"{x[0]}.{fn}()", lambda x: f"CAST({duck}({x[0]}) AS BIGINT)",
                 lambda x: f"CAST({spark}({x[0]}) AS BIGINT)", bound=bound)
    scalar(fn, "int")(build)


_whole("floor", "floor", "floor")
_whole("ceil", "ceil", "ceil")
_whole("sign", "sign", "sign")


def _maths(fn, duck, spark, inexact):
    def build(g, kinds, depth):
        a = g.arg(NUM, depth)
        if a is None:
            return None
        method = {"ln": "ln", "log10": "log10", "log2": "log2"}.get(fn, fn)
        return E(fn, F64, (a,), lambda x: f"{x[0]}.{method}()", lambda x: duck.format(f"CAST({x[0]} AS DOUBLE)"),
                 lambda x: f"{spark}({x[0]})", flags=("inexact",) if inexact else ())
    scalar(fn, "float")(build)


# DuckDB refuses what PySpark answers with NaN or with nothing, so its text says PySpark's answer.
_maths("sqrt", "CASE WHEN {0} < 0 THEN CAST('NaN' AS DOUBLE) ELSE sqrt({0}) END", "sqrt", False)
_maths("exp", "exp({0})", "exp", True)
_maths("ln", "CASE WHEN {0} <= 0 THEN NULL ELSE ln({0}) END", "ln", True)
_maths("log10", "CASE WHEN {0} <= 0 THEN NULL ELSE log10({0}) END", "log10", True)
_maths("log2", "CASE WHEN {0} <= 0 THEN NULL ELSE log2({0}) END", "log2", True)
_maths("sin", "CASE WHEN isinf({0}) THEN CAST('NaN' AS DOUBLE) ELSE sin({0}) END", "sin", True)
_maths("cos", "CASE WHEN isinf({0}) THEN CAST('NaN' AS DOUBLE) ELSE cos({0}) END", "cos", True)
_maths("tan", "CASE WHEN isinf({0}) THEN CAST('NaN' AS DOUBLE) ELSE tan({0}) END", "tan", True)


@scalar("pow", "float")
def _pow(g, kinds, depth):
    a = g.arg(NUM, depth)
    if a is None:
        return None
    b = g.value(F64) if g.rng.random() < 0.5 and a.t.kind == "float" else \
        lit(g.rng.choice([2, 3, 0, -1]), I64) if g.rng.random() < 0.5 else g.arg(NUM, depth)
    if b is None:
        return None
    if a.t.kind == "dec" and b.t.kind == "float" or a.t.kind == "float" and b.t.kind == "dec":
        return None
    write = "{0} ** {1}" if g.rng.random() < 0.5 else "{0}.pow({1})"
    return E("pow", F64, (a, b), lambda x: "(" + write.format(x[0], x[1]) + ")",
             lambda x: f"pow(CAST({x[0]} AS DOUBLE), CAST({x[1]} AS DOUBLE))", lambda x: f"pow({x[0]}, {x[1]})",
             flags=("inexact",))


@scalar("atan2", "float")
def _atan2(g, kinds, depth):
    a = g.arg(NUM, depth)
    if a is None:
        return None
    b = other_number(g, a, depth)
    if b is None:
        return None
    return E("atan2", F64, (a, b), lambda x: f"{x[0]}.atan2({x[1]})",
             lambda x: f"atan2(CAST({x[0]} AS DOUBLE), CAST({x[1]} AS DOUBLE))", lambda x: f"atan2({x[0]}, {x[1]})",
             flags=("inexact",))


# Comparisons

def pair(g, depth, kinds=ORDERED, accept=None):
    """Two things that may be compared."""
    a = g.arg(kinds, depth, accept)
    if a is None:
        return None
    for _ in range(3):
        if g.rng.random() < 0.45:
            b = g.value(a.t)
        elif a.t.kind in NUM:
            b = other_number(g, a, depth, accept=accept)
        else:
            b = g.arg(a.t.kind, depth, accept)
        if b is not None:
            return a, b
    return None


def _comparison(fn, sign, duck_sign, spark_sign, weight_kinds=ORDERED):
    def build(g, kinds, depth):
        if fn in ("eq", "ne", "same_as") and g.rng.random() < 0.06:
            a = g.col(("list", "rec"))
            if a is None:
                return None
            b = g.col((a.t.kind,), lambda s: s.t == a.t)
            found = None if b is None else (a, b)
        else:
            found = pair(g, depth, weight_kinds)
        if found is None:
            return None
        a, b = found
        if fn == "same_as":
            return E(fn, BOOL, (a, b), lambda x: f"{x[0]}.same_as({x[1]})",
                     lambda x: f"({x[0]} IS NOT DISTINCT FROM {x[1]})", lambda x: f"({x[0]} <=> {x[1]})")
        return E(fn, BOOL, (a, b), lambda x: f"({x[0]} {sign} {x[1]})", lambda x: f"({x[0]} {duck_sign} {x[1]})",
                 lambda x: f"({x[0]} {spark_sign} {x[1]})")
    scalar(fn, "bool")(build)


_comparison("eq", "==", "=", "=")
_comparison("ne", "!=", "<>", "<>")
_comparison("lt", "<", "<", "<")
_comparison("le", "<=", "<=", "<=")
_comparison("gt", ">", ">", ">")
_comparison("ge", ">=", ">=", ">=")
_comparison("same_as", "", "", "")


@scalar("between", "bool")
def _between(g, kinds, depth):
    a = g.arg(tuple(k for k in ORDERED if k != "bool"), depth)
    if a is None:
        return None
    low = g.value(a.t)
    high = g.value(a.t) if g.rng.random() < 0.7 else g.arg(a.t.kind, depth, lambda e: e.t == a.t)
    if high is None:
        return None
    return E("between", BOOL, (a, low, high), lambda x: f"{x[0]}.between({x[1]}, {x[2]})",
             lambda x: f"({x[0]} BETWEEN {x[1]} AND {x[2]})", lambda x: f"({x[0]} BETWEEN {x[1]} AND {x[2]})")


@scalar("is_in", "bool")
def _is_in(g, kinds, depth):
    a = g.arg(ORDERED, depth)
    if a is None:
        return None
    values = [g.value(a.t) for _ in range(g.rng.choice([1, 2, 3, 5]))]
    return E("is_in", BOOL, (a, *values), lambda x: f"{x[0]}.is_in([{', '.join(x[1:])}])",
             lambda x: f"({x[0]} IN ({', '.join(x[1:])}))", lambda x: f"({x[0]} IN ({', '.join(x[1:])}))")


@scalar("is_null", "bool")
def _is_null(g, kinds, depth):
    a = g.arg(SCALAR, depth)
    if a is None:
        return None
    return E("is_null", BOOL, (a,), lambda x: f"{x[0]}.is_null()", lambda x: f"({x[0]} IS NULL)",
             lambda x: f"({x[0]} IS NULL)")


def _extreme(fn):
    def build(g, kinds, depth):
        wanted = tuple(k for k in ORDERED if k in kinds)
        found = pair(g, depth, wanted)
        if found is None:
            return None
        a, b = found
        parts = [a, b]
        if g.rng.random() < 0.3:
            third = g.value(a.t) if a.t.kind not in NUM else other_number(g, a, depth)
            if third is not None:
                parts.append(third)
        t = parts[0].t
        for part in parts[1:]:
            if t.kind in NUM and {t.kind, part.t.kind} == {"float", "dec"}:
                return None
            t = widest(t, part.t)
        if t.kind not in kinds:
            return None
        bounds = [bound_of(p) for p in parts] if t.kind in ("int", "dec") else None
        return E(fn, t, parts, lambda x: f"{fn}({', '.join(x)})", lambda x: f"{fn}({', '.join(x)})",
                 lambda x: f"{fn}({', '.join(x)})", bound=max(bounds) if bounds else None)
    scalar(fn, *ORDERED)(build)


_extreme("greatest")
_extreme("least")


# Conditions

def _join_of(fn, sign, word):
    def build(g, kinds, depth):
        a, b = g.condition(depth), g.condition(depth)
        if a is None or b is None:
            return None
        return E(fn, BOOL, (a, b), lambda x: f"({x[0]} {sign} {x[1]})", lambda x: f"({x[0]} {word} {x[1]})",
                 lambda x: f"({x[0]} {word} {x[1]})")
    scalar(fn, "bool")(build)


_join_of("and", "&", "AND")
_join_of("or", "|", "OR")


@scalar("not", "bool")
def _not(g, kinds, depth):
    a = g.condition(depth)
    if a is None:
        return None
    return E("not", BOOL, (a,), lambda x: f"(~{x[0]})", lambda x: f"(NOT {x[0]})", lambda x: f"(NOT {x[0]})")


def alike(g, first, depth):
    """Another value of the type of first, for when() and fill_null()."""
    if g.rng.random() < 0.5 and first.t.kind not in ("list", "rec"):
        return g.value(first.t, near=True)
    if first.t.kind in NUM:
        return other_number(g, first, depth)
    return g.arg(first.t.kind, depth, lambda e: e.t == first.t)


@scalar("when", *SCALAR)
def _when(g, kinds, depth):
    wanted = tuple(k for k in SCALAR if k in kinds)
    first = g.arg(wanted, depth)
    if first is None:
        return None
    values = [first]
    for _ in range(g.rng.choice([0, 0, 1])):
        more = alike(g, first, depth)
        if more is not None:
            values.append(more)
    conditions = [g.condition(depth) for _ in values]
    other = alike(g, first, depth) if g.rng.random() < 0.6 else None
    if any(c is None for c in conditions):
        return None
    every = values + ([other] if other is not None else [])
    t = every[0].t
    for part in every[1:]:
        if {t.kind, part.t.kind} == {"float", "dec"}:
            return None
        t = widest(t, part.t)
    if t.kind not in kinds:
        return None
    parts = [p for pair_ in zip(conditions, values) for p in pair_] + ([other] if other is not None else [])
    cases, more = len(values), other is not None

    def orm(x):
        text = f"when({x[0]}, {x[1]})"
        for at in range(1, cases):
            text += f".when({x[2 * at]}, {x[2 * at + 1]})"
        return text + (f".otherwise({x[-1]})" if more else "")

    def sql(x):
        text = "CASE " + " ".join(f"WHEN {x[2 * at]} THEN {x[2 * at + 1]}" for at in range(cases))
        return text + (f" ELSE {x[-1]}" if more else "") + " END"

    bound = max(bound_of(p) for p in every) if t.kind in ("int", "dec") else None
    return E("when", t, parts, orm, sql, sql, bound=bound)


@scalar("fill_null", *SCALAR)
def _fill_null(g, kinds, depth):
    wanted = tuple(k for k in SCALAR if k in kinds)
    a = g.arg(wanted, depth)
    if a is None:
        return None
    b = alike(g, a, depth)
    if b is None or {a.t.kind, b.t.kind} == {"float", "dec"}:
        return None
    t = widest(a.t, b.t)
    if t.kind not in kinds:
        return None
    bound = max(bound_of(a), bound_of(b)) if t.kind in ("int", "dec") else None
    return E("fill_null", t, (a, b), lambda x: f"{x[0]}.fill_null({x[1]})", lambda x: f"coalesce({x[0]}, {x[1]})",
             lambda x: f"coalesce({x[0]}, {x[1]})", bound=bound)


def null_if_of(a, b):
    return E("null_if", a.t, (a, b), lambda x: f"{x[0]}.null_if({x[1]})", lambda x: f"nullif({x[0]}, {x[1]})",
             lambda x: f"nullif({x[0]}, {x[1]})", bound=a.bound)


@scalar("null_if", *ORDERED)
def _null_if(g, kinds, depth):
    found = pair(g, depth, tuple(k for k in ORDERED if k in kinds))
    if found is None:
        return None
    a, b = found
    if widest(a.t, b.t).kind != a.t.kind:
        return None
    return null_if_of(a, b)


# Text

def _text_to_text(fn, duck, spark):
    def build(g, kinds, depth):
        a = g.arg("text", depth)
        if a is None:
            return None
        return E(fn, TEXT, (a,), lambda x: f"{x[0]}.{fn}()", lambda x: duck.format(x[0]), lambda x: spark.format(x[0]))
    scalar(fn, "text")(build)


_text_to_text("lower", "lower({0})", "lower({0})")
_text_to_text("upper", "upper({0})", "upper({0})")
# DuckDB has no initcap. PySpark's cuts at spaces.
_text_to_text("title", "array_to_string(list_transform(string_split({0}, ' '), lambda w: upper(w[1:1]) || lower(w[2:])), ' ')",
              "initcap({0})")
_text_to_text("trim", "trim({0}, ' ')", "trim({0})")
_text_to_text("trim_start", "ltrim({0}, ' ')", "ltrim({0})")
_text_to_text("trim_end", "rtrim({0}, ' ')", "rtrim({0})")
_text_to_text("reverse", "reverse({0})", "reverse({0})")
_text_to_text("sha256", "sha256({0})", "sha2({0}, 256)")


@scalar("length", "int")
def _length(g, kinds, depth):
    a = g.arg("text", depth)
    if a is None:
        return None
    return E("length", I64, (a,), lambda x: f"{x[0]}.length()", lambda x: f"length({x[0]})",
             lambda x: f"CAST(length({x[0]}) AS BIGINT)", bound=10_000)


def text_or_value(g, depth, values=TEXTS_FOR_VALUES, p=0.7):
    if g.rng.random() < p:
        return lit(g.rng.choice(values), TEXT)
    return g.arg("text", depth)


def _two_texts(fn, duck, spark, t):
    def build(g, kinds, depth):
        a = g.arg("text", depth)
        if a is None:
            return None
        b = text_or_value(g, depth)
        if b is None:
            return None
        return E(fn, t, (a, b), lambda x: f"{x[0]}.{fn}({x[1]})", lambda x: duck.format(*x), lambda x: spark.format(*x),
                 bound=10_000 if t == I64 else None)
    scalar(fn, t.kind)(build)


_two_texts("contains", "contains({0}, {1})", "contains({0}, {1})", BOOL)
_two_texts("starts_with", "starts_with({0}, {1})", "startswith({0}, {1})", BOOL)
_two_texts("ends_with", "ends_with({0}, {1})", "endswith({0}, {1})", BOOL)
_two_texts("find", "(instr({0}, {1}) - 1)", "CAST(locate({1}, {0}) - 1 AS BIGINT)", I64)


@scalar("matches", "bool")
def _matches(g, kinds, depth):
    a = g.arg("text", depth)
    if a is None:
        return None
    pattern, _ = g.rng.choice(PATTERNS)
    return E("matches", BOOL, (a,), lambda x: f"{x[0]}.matches({pattern!r})",
             lambda x: f"regexp_matches({x[0]}, {duck_text(pattern)})", lambda x: f"({x[0]} RLIKE {spark_text(java(pattern))})")


@scalar("extract", "text")
def _extract(g, kinds, depth):
    a = g.arg("text", depth)
    if a is None:
        return None
    pattern, groups = g.rng.choice(PATTERNS)
    group = g.rng.choice([None, None, 0, min(groups, 1), groups])
    shown = f"{pattern!r}" if group is None else f"{pattern!r}, group={group}"
    # Without a group: the first one, or all of the match when the pattern has none. Empty without a match,
    # where PySpark gives an empty text: a documented difference.
    n = group if group is not None else 1 if groups else 0
    return E("extract", TEXT, (a,), lambda x: f"{x[0]}.extract({shown})",
             lambda x: (f"CASE WHEN regexp_matches({x[0]}, {duck_text(pattern)}) THEN "
                        f"regexp_extract({x[0]}, {duck_text(pattern)}, {n}) END"),
             lambda x: (f"CASE WHEN {x[0]} RLIKE {spark_text(java(pattern))} THEN "
                        f"regexp_extract({x[0]}, {spark_text(java(pattern))}, {n}) END"))


@scalar("replace", "text")
def _replace(g, kinds, depth):
    a = g.arg("text", depth)
    b = text_or_value(g, depth)
    c = text_or_value(g, depth)
    if a is None or b is None or c is None:
        return None
    return E("replace", TEXT, (a, b, c), lambda x: f"{x[0]}.replace({x[1]}, {x[2]})",
             lambda x: f"replace({x[0]}, {x[1]}, {x[2]})", lambda x: f"replace({x[0]}, {x[1]}, {x[2]})")


@scalar("replace_matches", "text")
def _replace_matches(g, kinds, depth):
    a = g.arg("text", depth)
    if a is None:
        return None
    pattern, groups = g.rng.choice(PATTERNS)
    new = g.rng.choice([r for r in REPLACEMENTS if groups or "$" not in r])
    return E("replace_matches", TEXT, (a,), lambda x: f"{x[0]}.replace_matches({pattern!r}, {new!r})",
             lambda x: f"regexp_replace({x[0]}, {duck_text(pattern)}, {duck_text(new.replace('$1', chr(92) + '1'))}, 'g')",
             lambda x: f"regexp_replace({x[0]}, {spark_text(java(pattern))}, {spark_text(new)})")


def whole(g, depth, least, most, p=0.7):
    """An int between least and most as a value, or a column of small ints."""
    if g.rng.random() < p:
        return lit(g.rng.randint(least, most), I64)
    return g.col(("int",), lambda s: s.bound is not None and s.bound <= 150)


@scalar("slice", "text")
def _slice(g, kinds, depth):
    a = g.arg("text", depth)
    start = whole(g, depth, 0, 8, 0.85)
    if a is None or start is None:
        return None
    # "Counted from 0 as in Python": a start from 0 is one more for PySpark, and one that is negative, which
    # only a column can be, counts from the end in both.
    if g.rng.random() < 0.35:
        def sql(x):
            return f"CASE WHEN {x[1]} >= 0 THEN substring({x[0]}, CAST({x[1]} + 1 AS INT)) " \
                   f"ELSE substring({x[0]}, CAST({x[1]} AS INT)) END"

        def duck(x):
            return f"substring({x[0]}, CASE WHEN {x[1]} >= 0 THEN {x[1]} + 1 ELSE {x[1]} END)"

        return E("slice", TEXT, (a, start), lambda x: f"{x[0]}.slice({x[1]})", duck, sql)
    length = whole(g, depth, 0, 6, 0.85)
    if length is None:
        return None

    def sql(x):
        return f"CASE WHEN {x[1]} >= 0 THEN substring({x[0]}, CAST({x[1]} + 1 AS INT), CAST({x[2]} AS INT)) " \
               f"ELSE substring({x[0]}, CAST({x[1]} AS INT), CAST({x[2]} AS INT)) END"

    def duck(x):
        return f"substring({x[0]}, CASE WHEN {x[1]} >= 0 THEN {x[1]} + 1 ELSE {x[1]} END, {x[2]})"

    return E("slice", TEXT, (a, start, length), lambda x: f"{x[0]}.slice({x[1]}, {x[2]})", duck, sql)


@scalar("split", "list")
def _split(g, kinds, depth):
    a = g.arg("text", depth)
    if a is None:
        return None
    sep = g.rng.choice([",", " ", "-", "a", ".", "ab", "|", "é", "\\", "*"])
    pattern = "".join("\\" + c if c in ".^$*+?()[]{}|\\" else c for c in sep)
    by = lit(sep, TEXT)
    return E("split", LIST(TEXT), (a, by), lambda x: f"{x[0]}.split({x[1]})", lambda x: f"string_split({x[0]}, {x[1]})",
             lambda x: f"split({x[0]}, {spark_text(java(pattern))}, -1)")


@scalar("concat", "text")
def _concat(g, kinds, depth):
    parts = [g.arg("text", depth)]
    for _ in range(g.rng.choice([1, 1, 2])):
        parts.append(text_or_value(g, depth, p=0.45))
    if any(p is None for p in parts):
        return None
    if g.rng.random() < 0.15:
        parts.reverse()
    return E("concat", TEXT, parts, lambda x: f"concat({', '.join(x)})", lambda x: "(" + " || ".join(x) + ")",
             lambda x: f"concat({', '.join(x)})")


def _pad(fn, sql):
    def build(g, kinds, depth):
        a = g.arg("text", depth)
        n = whole(g, depth, 0, 12, 0.85)
        if a is None or n is None:
            return None
        if g.rng.random() < 0.4:
            return E(fn, TEXT, (a, n), lambda x: f"{x[0]}.{fn}({x[1]})",
                     lambda x: f"{sql}({x[0]}, CAST({x[1]} AS INTEGER), ' ')",
                     lambda x: f"{sql}({x[0]}, CAST({x[1]} AS INT), ' ')")
        fill = text_or_value(g, depth, ["*", "0", "ab", "é", "", " ", "-="], 0.8)
        if fill is None:
            return None
        # DuckDB refuses to pad with nothing, where PySpark only cuts.
        return E(fn, TEXT, (a, n, fill), lambda x: f"{x[0]}.{fn}({x[1]}, {x[2]})",
                 lambda x: f"CASE WHEN {x[2]} = '' THEN left({x[0]}, greatest(CAST({x[1]} AS INTEGER), 0)) "
                           f"ELSE {sql}({x[0]}, CAST({x[1]} AS INTEGER), {x[2]}) END",
                 lambda x: f"{sql}({x[0]}, CAST({x[1]} AS INT), {x[2]})")
    scalar(fn, "text")(build)


_pad("pad_start", "lpad")
_pad("pad_end", "rpad")


@scalar("repeat", "text")
def _repeat(g, kinds, depth):
    a = g.arg("text", depth)
    n = lit(g.rng.choice([0, 1, 2, 3, -1]), I64) if g.rng.random() < 0.8 else \
        g.col(("int",), lambda s: s.bound is not None and s.bound <= 9)
    if a is None or n is None:
        return None
    return E("repeat", TEXT, (a, n), lambda x: f"{x[0]}.repeat({x[1]})", lambda x: f"repeat({x[0]}, {x[1]})",
             lambda x: f"repeat({x[0]}, CAST({x[1]} AS INT))")


# Dates and timestamps

MOMENT = ("date", "ts")


def tame(e):
    return e.bound == "tame"


@scalar("trunc", "date")
def _trunc(g, kinds, depth):
    a = g.arg(MOMENT, depth)
    if a is None:
        return None
    unit = g.rng.choice(["year", "quarter", "month", "week", "day"])
    spark = (lambda x: f"CAST({x[0]} AS DATE)") if unit == "day" else (lambda x: f"trunc({x[0]}, '{unit}')")
    return E("trunc", DATE, (a,), lambda x: f'{x[0]}.trunc("{unit}")',
             lambda x: f"CAST(date_trunc('{unit}', {x[0]}) AS DATE)", spark, bound=a.bound)


@scalar("trunc_time", "ts")
def _trunc_time(g, kinds, depth):
    a = g.arg("ts", depth)
    if a is None:
        return None
    unit = g.rng.choice(["hour", "minute", "second"])
    return E("trunc_time", TS, (a,), lambda x: f'{x[0]}.trunc_time("{unit}")',
             lambda x: f"date_trunc('{unit}', {x[0]})", lambda x: f"date_trunc('{unit}', {x[0]})", bound=a.bound)


def _part(fn, duck, spark, kinds_in=MOMENT):
    def build(g, kinds, depth):
        a = g.arg(kinds_in, depth)
        if a is None:
            return None
        return E(fn, I64, (a,), lambda x: f"{x[0]}.{fn}()", lambda x: duck.format(x[0]),
                 lambda x: f"CAST({spark.format(x[0])} AS BIGINT)", bound=10_000)
    scalar(fn, "int")(build)


_part("year", "year({0})", "year({0})")
_part("quarter", "quarter({0})", "quarter({0})")
_part("month", "month({0})", "month({0})")
_part("week", "week({0})", "weekofyear({0})")
_part("day", "day({0})", "dayofmonth({0})")
# functions.json: "Monday is 1". PySpark's weekday() gives 0 for Monday.
_part("weekday", "isodow({0})", "weekday({0}) + 1")
_part("day_of_year", "dayofyear({0})", "dayofyear({0})")
_part("hour", "hour({0})", "hour({0})", ("ts",))
_part("minute", "minute({0})", "minute({0})", ("ts",))
_part("second", "second({0})", "second({0})", ("ts",))


def _move(fn, unit, sizes, kinds_in):
    def build(g, kinds, depth):
        a = g.arg(tuple(k for k in kinds_in if k in kinds), depth, lambda e: tame(e) or g.risky)
        if a is None:
            return None
        n = lit(g.rng.choice(sizes), I64) if g.rng.random() < 0.6 else \
            g.col(("int",), lambda s: s.bound is not None and s.bound <= 1000)
        if n is None:
            return None
        is_date = a.t.kind == "date"
        if fn == "add_days":
            duck = (lambda x: f"CAST({x[0]} + to_days(CAST({x[1]} AS INTEGER)) AS DATE)") if is_date else \
                (lambda x: f"({x[0]} + to_days(CAST({x[1]} AS INTEGER)))")
            spark = (lambda x: f"date_add({x[0]}, CAST({x[1]} AS INT))") if is_date else \
                (lambda x: f"timestampadd(DAY, {x[1]}, {x[0]})")
        elif fn == "add_months":
            duck = (lambda x: f"CAST({x[0]} + to_months(CAST({x[1]} AS INTEGER)) AS DATE)") if is_date else \
                (lambda x: f"({x[0]} + to_months(CAST({x[1]} AS INTEGER)))")
            spark = (lambda x: f"add_months({x[0]}, CAST({x[1]} AS INT))") if is_date else \
                (lambda x: f"timestampadd(MONTH, {x[1]}, {x[0]})")
        else:
            duck = lambda x: f"({x[0]} + to_seconds({x[1]}))"
            spark = lambda x: f"timestampadd(SECOND, {x[1]}, {x[0]})"
        write = f"{{0}}.{fn}({{1}})"
        return E(fn, a.t, (a, n), lambda x: write.format(x[0], x[1]), duck, spark, bound="moved")
    scalar(fn, *kinds_in)(build)


_move("add_days", "day", [0, 1, -1, 30, 365, 1000, -40000], MOMENT)
_move("add_months", "month", [0, 1, -1, 12, 25, -30, 600], MOMENT)
_move("add_seconds", "second", [0, 1, -1, 59, 3600, 86400, -100_000], ("ts",))


def _until(fn, duck, spark, kinds_in=MOMENT):
    def build(g, kinds, depth):
        a = g.arg(kinds_in, depth)
        if a is None:
            return None
        b = g.value(a.t) if g.rng.random() < 0.25 else g.arg(kinds_in if fn != "seconds_until" else "ts", depth)
        if b is None:
            return None
        return E(fn, I64, (a, b), lambda x: f"{x[0]}.{fn}({x[1]})", lambda x: duck.format(*x),
                 lambda x: spark.format(*x), bound=10**12)
    scalar(fn, "int")(build)


_until("days_until", "date_diff('day', CAST({0} AS DATE), CAST({1} AS DATE))", "CAST(datediff({1}, {0}) AS BIGINT)")
# "Whole months": the whole part of PySpark's months_between.
_until("months_until", "datesub('month', {0}, {1})", "CAST(months_between({1}, {0}) AS BIGINT)")
_until("seconds_until", "datesub('second', {0}, {1})", "timestampdiff(SECOND, {0}, {1})", ("ts",))


@scalar("last_day", "date")
def _last_day(g, kinds, depth):
    a = g.arg(MOMENT, depth)
    if a is None:
        return None
    return E("last_day", DATE, (a,), lambda x: f"{x[0]}.last_day()", lambda x: f"last_day({x[0]})",
             lambda x: f"last_day({x[0]})", bound=a.bound)


@scalar("format", "text")
def _format(g, kinds, depth):
    a = g.arg(MOMENT, depth)
    if a is None:
        return None
    pattern = g.rng.choice(DATE_PATTERNS)
    return E("format", TEXT, (a,), lambda x: f"{x[0]}.format({pattern!r})",
             lambda x: f"strftime({x[0]}, '{strftime(pattern)}')", lambda x: f"date_format({x[0]}, '{pattern}')")


@scalar("in_zone", "ts")
def _in_zone(g, kinds, depth):
    a = g.arg("ts", depth, lambda e: tame(e))
    if a is None:
        return None
    zone = g.rng.choice(ZONES)
    duck_zone = zone if not zone.startswith("+") else "Asia/Kolkata"
    return E("in_zone", TS, (a,), lambda x: f'{x[0]}.in_zone("{zone}")',
             lambda x: f"timezone('{duck_zone}', timezone('UTC', {x[0]}))",
             lambda x: f"from_utc_timestamp({x[0]}, '{zone}')", bound="tame")


# Other types

def made_text(g, a):
    g.have.add("to_text")
    return E("to_text", TEXT, (a,), lambda x: f"{x[0]}.to_text()", lambda x: f"CAST({x[0]} AS VARCHAR)",
             lambda x: f"CAST({x[0]} AS STRING)")


@scalar("to_text", "text")
def _to_text(g, kinds, depth):
    a = g.arg(SCALAR, depth)
    if a is None:
        return None
    flags = ()
    if a.t.kind == "float" or a.t == LIST(F64):
        flags = ("floattext",)          # "the shortest digits": a documented difference in how, not in which value
    return E("to_text", TEXT, (a,), lambda x: f"{x[0]}.to_text()", lambda x: f"CAST({x[0]} AS VARCHAR)",
             lambda x: f"CAST({x[0]} AS STRING)", flags=flags)


def said(errors, extra=()):
    parts = [*extra, *(['errors="null"'] if errors else [])]
    return ", ".join(parts)


def text_source(g, depth, numbers):
    """A text to convert: any with errors="null", and one that is sure to convert without it."""
    errors = g.rng.random() < 0.7
    if errors or g.risky:
        a = g.arg("text", depth)
    else:
        source = g.arg(numbers, depth)
        a = None if source is None else made_text(g, source)
    return a, errors


@scalar("to_int", "int")
def _to_int(g, kinds, depth):
    choice = g.rng.random()
    errors = g.rng.random() < 0.25
    if choice < 0.35:
        a, errors = text_source(g, depth, ("int",))
    else:
        a = g.arg(("int", "float", "dec", "bool", "ts"), depth,
                  lambda e: errors or g.risky or e.t.kind not in ("float", "dec") or bound_of(e) < 9e15)
    if a is None:
        return None
    bound = bound_of(a) if a.t.kind in ("int", "dec", "float") else 10**12 if a.t.kind == "ts" else 2**63
    cast = "try_cast" if errors else "CAST"
    if a.t.kind == "float":
        # DuckDB rounds where PySpark cuts.
        duck = lambda x: f"{cast}(trunc({x[0]}) AS BIGINT)"
    elif a.t.kind == "dec":
        duck = lambda x: f"{cast}(trunc({x[0]}) AS BIGINT)"
    elif a.t.kind == "ts":
        duck = lambda x: f"CAST(floor(epoch_us({x[0]}) / 1000000) AS BIGINT)"
    else:
        duck = lambda x: f"{cast}({x[0]} AS BIGINT)"
    return E("to_int", I64, (a,), lambda x: f"{x[0]}.to_int({said(errors)})", duck,
             lambda x: f"{cast}({x[0]} AS BIGINT)", bound=bound)


@scalar("to_float", "float")
def _to_float(g, kinds, depth):
    errors = g.rng.random() < 0.25
    if g.rng.random() < 0.45:
        a, errors = text_source(g, depth, ("int", "dec"))
    else:
        a = g.arg(("int", "float", "dec", "bool"), depth)
    if a is None:
        return None
    cast = "try_cast" if errors else "CAST"
    if a.t.kind == "text":
        # to_float refuses 2f and 0x1p3, which PySpark takes: a documented difference.
        source = "nullif(nullif({0}, '2f'), '0x1p3')"
    else:
        source = "{0}"
    bound = bound_of(a) if a.t.kind in ("int", "dec", "float") else math.inf
    return E("to_float", F64, (a,), lambda x: f"{x[0]}.to_float({said(errors)})",
             lambda x: f"{cast}({source.format(x[0])} AS DOUBLE)", lambda x: f"{cast}({source.format(x[0])} AS DOUBLE)",
             bound=float(bound) if bound != math.inf else math.inf)


@scalar("to_decimal", "dec")
def _to_decimal(g, kinds, depth):
    p = g.rng.choice([5, 10, 12, 18, 25, 38])
    s = g.rng.choice([0, 2, 2, 4, min(10, p)])
    s = min(s, p)
    errors = g.rng.random() < 0.3
    most = Decimal(10) ** (p - s) - 1
    if g.rng.random() < 0.35:
        a = g.arg("text", depth)
        errors = errors or not g.risky
    else:
        a = g.arg(("int", "float", "dec", "bool"), depth,
                  lambda e: errors or g.risky or e.t.kind == "bool" and most >= 1 or bound_of(e) < most)
    if a is None:
        return None
    cast = "try_cast" if errors else "CAST"
    written = (str(p), str(s))
    return E("to_decimal", DEC(p, s), (a,), lambda x: f"{x[0]}.to_decimal({said(errors, written)})",
             lambda x: f"{cast}({x[0]} AS DECIMAL({p},{s}))", lambda x: f"{cast}({x[0]} AS DECIMAL({p},{s}))",
             bound=most if errors else min(most, Decimal(str(bound_of(a))) + 1) if a.t.kind in NUM and
             bound_of(a) != math.inf else most)


@scalar("to_bool", "bool")
def _to_bool(g, kinds, depth):
    errors = g.rng.random() < 0.3
    if g.rng.random() < 0.35:
        a = g.arg("text", depth)
        errors = errors or not g.risky
    else:
        a = g.arg(("int", "bool", "float", "dec"), depth)
    if a is None:
        return None
    cast = "try_cast" if errors else "CAST"
    return E("to_bool", BOOL, (a,), lambda x: f"{x[0]}.to_bool({said(errors)})", lambda x: f"{cast}({x[0]} AS BOOLEAN)",
             lambda x: f"{cast}({x[0]} AS BOOLEAN)")


def _to_moment(fn, t, duck_name):
    def build(g, kinds, depth):
        errors = g.rng.random() < 0.3
        pattern = None
        choice = g.rng.random()
        if choice < 0.45:
            a = g.arg("text", depth)
            errors = errors or not g.risky
            if g.rng.random() < 0.35:
                pattern = g.rng.choice(["yyyy-MM-dd", "dd/MM/yyyy", "yyyyMMdd"] if t == DATE else
                                       ["yyyy-MM-dd HH:mm:ss", "dd/MM/yyyy", "yyyy-MM-dd"])
        elif fn == "to_date":
            a = g.arg("ts", depth)
        elif choice < 0.7:
            a = g.arg("int", depth, lambda e: bound_of(e) <= 2**31 or g.risky)
        else:
            a = g.arg("date", depth)
        if a is None:
            return None
        parts = [f"{pattern!r}"] if pattern else []
        cast = "try_cast" if errors else "CAST"
        kind = a.t.kind
        if pattern:
            spark_name = "try_to_timestamp" if errors else "to_timestamp"
            spark = lambda x: f"CAST({spark_name}({x[0]}, '{pattern}') AS {spark_type(t)})"
            duck = lambda x: (f"CAST({'try_strptime' if errors else 'strptime'}({x[0]}, '{strftime(pattern)}') "
                              f"AS {duck_type(t)})")
        elif kind == "int":
            spark = lambda x: f"timestamp_seconds({x[0]})"
            duck = lambda x: f"timezone('UTC', to_timestamp({x[0]}))"
        else:
            spark = lambda x: f"{cast}({x[0]} AS {spark_type(t)})"
            duck = lambda x: f"{cast}({x[0]} AS {duck_type(t)})"
        bound = "tame" if kind == "int" else a.bound if kind in MOMENT else None
        return E(fn, t, (a,), lambda x: f"{x[0]}.{fn}({said(errors, parts)})", duck, spark, bound=bound)
    scalar(fn, t.kind)(build)


_to_moment("to_date", DATE, "date")
_to_moment("to_timestamp", TS, "timestamp")


# Lists and records

@scalar("list_length", "int")
def _list_length(g, kinds, depth):
    a = g.arg("list", depth, flags=("unordered",))
    if a is None:
        return None
    return E("list_length", I64, (a,), lambda x: f"{x[0]}.list_length()", lambda x: f"len({x[0]})",
             lambda x: f"CAST(size({x[0]}) AS BIGINT)", bound=10**7)


@scalar("list_contains", "bool")
def _list_contains(g, kinds, depth):
    a = g.arg("list", depth, flags=("unordered",))
    if a is None or a.t.item.kind in ("list", "rec"):
        return None
    item = a.t.item
    # A value of the ORM is an int or a float of 64 bits, which a list of smaller ones refuses.
    narrow = item.kind in ("int", "float") and item.bits != 64
    b = lit(g.rng.choice(["ana", "rui", "a", "Bob", "", "zzz"]), TEXT) if item == TEXT and g.rng.random() < 0.7 else \
        g.value(item, near=True) if g.rng.random() < 0.7 and not narrow else g.arg(item.kind, depth, lambda e: e.t == item)
    if b is None or b.t.kind != item.kind:
        return None
    return E("list_contains", BOOL, (a, b), lambda x: f"{x[0]}.list_contains({x[1]})",
             lambda x: f"list_contains({x[0]}, {x[1]})", lambda x: f"array_contains({x[0]}, {x[1]})")


@scalar("list_get", "int", "text", "float", "dec", "date", "ts", "bool", "bytes")
def _list_get(g, kinds, depth):
    a = g.arg("list", depth)
    if a is None or a.t.item.kind not in kinds:
        return None
    at = whole(g, depth, 0, 3, 0.8)
    if at is None:
        return None
    item = a.t.item
    return E("list_get", item, (a, at), lambda x: f"{x[0]}.list_get({x[1]})",
             lambda x: f"CASE WHEN {x[1]} >= 0 THEN ({x[0]})[{x[1]} + 1] END",
             lambda x: f"get({x[0]}, CAST({x[1]} AS INT))", bound=20 if item.kind == "int" else None)


@scalar("field", "text", "int")
def _field(g, kinds, depth):
    a = g.arg("rec", depth)
    if a is None:
        return None
    name, t = g.rng.choice([f for f in a.t.fields if f[1].kind in kinds] or [(None, None)])
    if name is None:
        return None
    write = f'{{0}}.field("{name}")' if g.rng.random() < 0.5 else f"{{0}}.field(Rec.{name})"
    return E("field", t, (a,), lambda x: write.format(x[0]), lambda x: f"({x[0]})['{name}']",
             lambda x: f"({x[0]}).{name}", bound=50 if t.kind == "int" else None)
