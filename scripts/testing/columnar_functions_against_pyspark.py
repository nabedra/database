"""Compares every function of `server/columnar` with its namesake in PySpark 4.

Each case is one expression over about 1,000 random rows with empty values and extremes. The example
`functions_compare` of the crate evaluates it, and PySpark in ANSI mode evaluates the same in SQL. Values
must be equal, floats within 1 part in 10^12, and a row that fails must fail in both. What differs on
purpose is a case with a `note`: its SQL says what the function gives instead, or `differs` says which
rows may differ, and the note is printed.

    python3 -m venv venv && venv/bin/pip install pyspark==4.3.0 pyarrow numpy     # needs Java 17
    cargo build --release -p nabedra-columnar --example functions_compare          # in server/
    venv/bin/python scripts/testing/columnar_functions_against_pyspark.py server/target/release/examples/functions_compare

`--control` turns the empty numbers of our side into 0. The comparison must then fail.
`--only text` runs the cases whose name contains `text`. `--seed` changes the rows.
"""

import argparse
import concurrent.futures
import datetime
import decimal
import json
import math
import operator
import pathlib
import random
import subprocess
import sys
import tempfile

import pyarrow as pa
import pyarrow.ipc

ROOT = pathlib.Path(__file__).resolve().parents[2]
D = decimal.Decimal
decimal.getcontext().prec = 120
DAY = 86_400_000_000
FIRST_DAY = -719_162  # 0001-01-01
LAST_DAY = 2_932_896  # 9999-12-31

# ---------------------------------------------------------------------------------------------- rows


def rows(seed: int, count: int) -> pa.Table:
    rng = random.Random(seed)

    def column(kind, make, extremes=(), empty=0.08):
        values = []
        for _ in range(count):
            chance = rng.random()
            if chance < empty:
                values.append(None)
            elif extremes and chance < empty + 0.12:
                values.append(rng.choice(extremes))
            else:
                values.append(make())
        return pa.array(values, kind)

    def ints(bits):
        top = 2 ** (bits - 1)
        return [0, 1, -1, 2, 10, top - 1, -top, top - 2, -top + 1]

    def number(bits):
        size = rng.choice([3, bits // 2, bits // 2, bits - 1])
        return rng.randint(-(2**size), 2**size - 1)

    def decimals(digits, scale):
        most = D(10**digits - 1).scaleb(-scale)
        least = D(1).scaleb(-scale)
        extremes = [D(0), most, -most, least, -least, D(5) * least, D(10) ** (digits - scale - 1)]

        def make():
            size = rng.choice([digits, digits // 2, 2])
            value = D(rng.randint(-(10**size) + 1, 10**size - 1)).scaleb(-scale)
            # Halves are where rounding goes wrong.
            if scale and rng.random() < 0.2:
                value = value.quantize(D(1).scaleb(-(scale // 2))) + D(5).scaleb(-(scale // 2) - 1)
            return value if abs(value) <= most else least

        return column(pa.decimal128(digits, scale), make, extremes)

    floats = [0.0, -0.0, 1.0, -1.0, math.nan, math.inf, -math.inf, 5e-324, 1.7976931348623157e308, 2.0**63, -(2.0**63), 1.5e19, 0.1, 2.5, -2.5, 1e22, 9.007199254740993e15]

    def real():
        kind = rng.random()
        if kind < 0.3:
            return rng.uniform(-100, 100)
        if kind < 0.6:
            return round(rng.uniform(-1000, 1000), rng.randint(0, 6))
        if kind < 0.7:
            return rng.randint(-1000, 1000) + 0.5
        return rng.uniform(-1, 1) * 10 ** rng.randint(-30, 30)

    letters = "abcxyz ABC"
    strange = ["ñ", "é", "ß", "İ", "ı", "Σ", "ς", "ﬁ", "ǆ", "日", "本", "😀", "e\u0301", "\u00a0", "\t", "\n", "-", ".", "%", "$", "\\", "ŉ", "ა", "ᾳ", "K", "'"]

    def word():
        size = rng.choice([0, 1, 2, 3, 5, 8, 13, 40])
        pool = letters if rng.random() < 0.5 else [*letters, *strange]
        return "".join(rng.choice(pool) for _ in range(size))

    def foreign():
        ranges = [(0xC0, 0x24F), (0x370, 0x3FF), (0x400, 0x52F), (0x531, 0x587), (0x10A0, 0x10FF), (0x13A0, 0x13FD), (0x1C90, 0x1CBF), (0x1E00, 0x1EFF), (0x1F00, 0x1FFF), (0x2160, 0x217F), (0x24B6, 0x24E9), (0xA640, 0xA69B), (0xFB00, 0xFB17), (0xFF21, 0xFF5A), (0x10400, 0x1044F)]
        words = []
        for _ in range(rng.randint(1, 3)):
            chars = (chr(rng.randint(*rng.choice(ranges))) for _ in range(rng.randint(1, 4)))
            words.append("".join(char for char in chars if char.isprintable()))
        return " ".join(words)

    def short():
        return "".join(rng.choice("abA ñ") for _ in range(rng.choice([0, 1, 1, 2])))

    def number_text():
        kind = rng.randrange(9)
        if kind < 2:
            text = str(number(64))
        elif kind < 4:
            text = str(round(rng.uniform(-1e6, 1e6), rng.randint(0, 9)))
        elif kind == 4:
            text = f"{rng.uniform(-10, 10):.{rng.randint(0, 20)}e}"
        elif kind == 5:
            text = f"{number(100)}.{rng.randrange(10**12)}"
        elif kind == 6:
            text = rng.choice([".5", "5.", "+7", "-.25", "+1.50", "007", "1e3", "1E-3", "12e+2", "-0", "0.0"])
        else:
            text = rng.choice(["", " ", "abc", "1,5", "--1", "1 2", "0x10", "NaN", "inf", "-Infinity", "+inf", "1e", "e5", ".", "+", "9223372036854775808", "-9223372036854775809", "1e400", "1_000", "nan", "Infinity", "1.5d", "2f", "3D", "0x1p3", "1.5e3f", "+NaN", "-nan", "1e-400", "1e99999999999"])
        return text if rng.random() < 0.8 else rng.choice([f" {text}", f"{text} ", f"\t{text}\n"])

    def day():
        return rng.choice([rng.randint(FIRST_DAY, LAST_DAY), rng.randint(-10_000, 30_000), rng.randint(-10_000, 30_000)])

    def moment():
        micros = rng.choice([0, 0, rng.randrange(1_000_000), rng.randrange(1000) * 1000])
        return day() * DAY + rng.randrange(86_400) * 1_000_000 + micros

    def foreign_number():
        """A number in the digits of another script, or in two of them."""
        zeros = [chr(at) for at in range(0x660, 0xFFFF) if chr(at).isdecimal() and int(chr(at)) == 0]
        zero = rng.choice(zeros)
        return "".join(chr(ord(zero) + int(char)) if char in "0123456789" and rng.random() < 0.9 else char for char in number_text())

    def date_text():
        kind = rng.randrange(8)
        date = datetime.date.fromordinal(rng.randint(1, 3_652_059))
        if kind < 4:
            text = f"{date.year:04}-{date.month:02}-{date.day:02}"
        elif kind == 4:
            text = f"{date.year:04}-{date.month}-{date.day}"
        elif kind == 5:
            text = f"{date.year:04}-{date.month:02}"
        else:
            text = rng.choice(["2026", "", "2026-02-29", "2024-02-29", "2026-13-01", "26-01-01", "2026-1-1x", "2026-01-01 zzz", "2026-01-01T", "20260101", "+2026-01-01", "-0044-03-15", "+12026-01-01", "2026-00-10", "2026/01/01", "epoch", "2026-1-", "12026-01-01"])
        return text if rng.random() < 0.9 else f" {text} "

    def moment_text():
        date = datetime.date.fromordinal(rng.randint(1, 3_652_059))
        hour, minute, second = rng.randrange(24), rng.randrange(60), rng.randrange(60)
        text = f"{date.year:04}-{date.month:02}-{date.day:02}{rng.choice(' T')}"
        kind = rng.randrange(8)
        if kind == 0:
            text += f"{hour}:{minute}:{second}"
        elif kind == 1:
            text += f"{hour:02}:{minute:02}"
        elif kind == 2:
            return rng.choice(["2026-01-01 25:00:00", "2026-01-01 10", "2026-01-01 10:", "2026-01-01", "2026-01", "2026", "", "x", "2026-01-01 10:00:60", "2026-01-01 24:00:00", "2026-01-01 10:00:00 Nowhere/City", "2026-01-01 10:00:00.", "2026-01-01 10:00:00.1.2", "2026-01-01 1:2:3Z", "2026-02-30 10:00:00", "2026-01-01 10:00Z", "2026-01-01 10:00:00+25:00", "2026-01-01  10:00:00"])
        else:
            text += f"{hour:02}:{minute:02}:{second:02}"
            if rng.random() < 0.6:
                text += f".{rng.randrange(10 ** 9):0{9}}"[: rng.randint(2, 10)]
            if rng.random() < 0.6:
                text += rng.choice(["Z", "+02:00", "-03:30", " Europe/Madrid", " America/New_York", "UTC", " GMT+1", "+5", "-11:00", "+0530", " Asia/Kolkata", "+1:30", "+01:5"])
        return text

    def bool_text():
        return rng.choice(["t", "true", "Y", "yes", "1", "f", "FALSE", "n", "no", "0", " true ", "maybe", "", "2", "truee", "on"])

    def pattern_text():
        date = datetime.date.fromordinal(rng.randint(700_000, 760_000))
        return rng.choice([f"{date.day:02}/{date.month:02}/{date.year}", f"{date.day}/{date.month}/{date.year}", "31/02/2026", "1/1/26", "x", "01/01/2026 ", "", "10/12/02026", "05/06/+12026"])

    def compact_text():
        date = datetime.date.fromordinal(rng.randint(1, 3_652_059))
        time = f"{rng.randrange(26):02}{rng.randrange(61):02}{rng.randrange(60):02}"
        return f"{date.year:04}{date.month:02}{date.day:02}" + (time if rng.random() < 0.9 else "")

    def long_text():
        moment = datetime.datetime(1970, 1, 1) + datetime.timedelta(seconds=rng.randrange(4_000_000_000))
        text = moment.strftime(rng.choice(["%b %d, %Y %I:%M %p", "%b %d, %Y %H:%M %p"]))
        text = rng.choice([text, text.lower(), text.upper()])
        return text + rng.choice(["", "", " +02:00", " Z", " -11:30", "Z", " +2"])

    def gmt_text():
        return "2026-05-01 " + rng.choice(["GMT", "GMT+8", "GMT+08:00", "GMT-3:30", "GMT-03:30", "UTC", "UTC+01:00", "Z", "+01:00", "+0100", "+01", "-1", "+1:00", "+01:00:30", "Europe/Madrid", "gmt", "z", "PST", "+18:30", "+00:00", "GMT0", "GMT+18", "", "europe/madrid", "Etc/GMT+1", "UTC+1", "UT", "+010030"])

    def binary():
        return bytes(rng.randrange(256) for _ in range(rng.choice([0, 1, 2, 5])))

    def items(make, empty=0.1):
        return lambda: [None if rng.random() < empty else make() for _ in range(rng.choice([0, 1, 2, 3, 6]))]

    def small():
        return rng.randint(-3, 6)

    utc = pa.timestamp("us", "UTC")
    record = pa.struct([("n", pa.int64()), ("t", pa.string()), ("f", pa.float64())])

    def one_record():
        return {"n": rng.choice([None, small()]), "t": rng.choice([None, short()]), "f": rng.choice([None, 1.5, math.nan])}

    dates = [FIRST_DAY, LAST_DAY, 0, -1, 19_782, 19_783, 11_016]  # with 2024-02-29 and 2000-02-29
    moments = [0, -1, 1, FIRST_DAY * DAY, (LAST_DAY + 1) * DAY - 1, 1_711_846_800_000_000, 1_729_990_800_000_000]
    columns = {"id": pa.array(range(count), pa.int64())}
    for bits in (64, 32, 16, 8):
        for name in "ab":
            columns[f"i{bits}{name}"] = column(getattr(pa, f"int{bits}")(), lambda: number(bits), ints(bits))
    columns["n"] = column(pa.int64(), small, [0])
    columns["m"] = column(pa.int32(), lambda: rng.randint(-30, 30), [0, 1000, -1000, 100_000])
    columns["far"] = column(pa.int64(), lambda: rng.randint(-(10**9), 10**9), [0, 10**11, -(10**11)])
    for name in "ab":
        columns[f"f64{name}"] = column(pa.float64(), real, floats)
        columns[f"f32{name}"] = column(pa.float32(), lambda: rng.choice([rng.uniform(-100, 100), rng.randint(-100, 100) / 4]), [0.0, -0.0, math.nan, math.inf, -math.inf, 0.1, 3.4e38, 1e-45, 16777216.0])
        columns[f"d10{name}"] = decimals(10, 2)
        columns[f"d20{name}"] = decimals(20, 5)
        columns[f"d38{name}"] = decimals(38, 10)
        columns[f"w38{name}"] = decimals(38, 0 if name == "a" else 38)
        columns[f"bool{name}"] = column(pa.bool_(), lambda: rng.random() < 0.5, empty=0.3)
        columns[f"t{name}"] = column(pa.string(), word, ["", " ", "  a  ", "a.b.c"])
        columns[f"s{name}"] = column(pa.string(), short, ["", "a"])
        columns[f"date{name}"] = column(pa.date32(), day, dates)
        columns[f"ts{name}"] = column(utc, moment, moments)
        columns[f"bytes{name}"] = column(pa.binary(), binary)
        columns[f"li{name}"] = column(pa.list_(pa.int64()), items(small))
        columns[f"rec{name}"] = column(record, one_record)
    columns["d5"] = decimals(5, 3)
    columns["angle"] = column(pa.float64(), lambda: rng.uniform(-50, 50), [0.0, math.pi, 1e6, math.nan, math.inf])
    columns["lt"] = column(pa.list_(pa.string()), items(short))
    columns["lf"] = column(pa.list_(pa.float64()), items(lambda: rng.choice([1.5, 0.0, math.nan])))
    columns["number"] = column(pa.string(), number_text)
    columns["digits"] = column(pa.string(), foreign_number)
    columns["datet"] = column(pa.string(), date_text)
    columns["tst"] = column(pa.string(), moment_text)
    columns["boolt"] = column(pa.string(), bool_text)
    columns["dmy"] = column(pa.string(), pattern_text)
    columns["compact"] = column(pa.string(), compact_text)
    columns["long"] = column(pa.string(), long_text)
    columns["foreign"] = column(pa.string(), foreign)
    columns["gmt"] = column(pa.string(), gmt_text)
    columns["utf8"] = column(pa.binary(), lambda: word().encode())
    columns["farday"] = column(pa.date32(), lambda: rng.randint(-3_000_000, 5_000_000))
    columns["farts"] = column(utc, lambda: rng.randint(-3_000_000, 5_000_000) * DAY + rng.randrange(DAY))
    return pa.table(columns)


# --------------------------------------------------------------------------------------------- cases


class Case:
    def __init__(self, name, plan, sql, note=None, differs=None, types=True):
        self.name = name
        self.plan = plan
        self.sql = sql
        self.note = note
        self.differs = differs  # (row, ours, theirs, our error, their error) -> may differ
        self.types = types


class Columns:
    def __init__(self, names):
        self.names = names

    def __getattr__(self, name):
        return ["col", self.names.index(name)]


def round_half_up(value: D) -> D:
    return value.quantize(D(1), rounding=decimal.ROUND_HALF_UP)


def within(low, high):
    return None if low is None or high is None else low <= high


def both(a, b):
    """And, when either can be empty."""
    return False if a is False or b is False else None if a is None or b is None else True


def cases(c) -> list[Case]:
    out = []

    def add(name, plan, sql, **options):
        out.append(Case(name, plan, sql, **options))

    num = ["i64", "i32", "i16", "i8", "f64", "f32", "d10", "d20", "d38"]
    integer = lambda value: ["int", str(value)]
    text = lambda value: ["text", value]
    dec = lambda value: ["decimal", value]

    # Arithmetic of each type with itself and with others.
    pairs = [(kind, kind) for kind in num]
    pairs += [("i64", "i32"), ("i8", "i64"), ("i64", "f64"), ("i32", "f32"), ("f32", "f64"), ("d10", "i64"), ("i32", "d10"), ("d10", "d20"), ("d20", "d38"), ("d10", "f64"), ("w38", "d38"), ("d38", "w38"), ("w38", "d10")]
    symbols = {"add": "+", "sub": "-", "mul": "*", "div": "/", "mod": "%"}
    for name, symbol in symbols.items():
        for left, right in pairs:
            a, b = getattr(c, f"{left}a"), getattr(c, f"{right}b")
            options = {}
            if name == "mod" and "38" in left + right:
                options = dict(
                    note="`mod` of decimals: PySpark refuses a remainder whose quotient has over 39 digits. Here it is calculated.",
                    differs=lambda row, ours, theirs, our_error, their_error, x=f"{left}a", y=f"{right}b": their_error and ours == row[x] % row[y],
                )
            sql = f"{left}a {symbol} {right}b"
            if name == "div" and left == right == "f32":
                options = dict(note="`div` of two 32-bit floats gives one of 32 bits. PySpark gives one of 64.")
                sql = f"cast({sql} as float)"
            add(f"{name} {left} {right}", [name, a, b], sql, **options)
    add("add w38b w38b", ["add", c.w38b, c.w38b], "w38b + w38b")
    add("mul w38b w38b", ["mul", c.w38b, c.w38b], "w38b * w38b")
    add("div w38a w38b", ["div", c.w38a, c.w38b], "w38a / w38b")
    add("div w38b w38a", ["div", c.w38b, c.w38a], "w38b / w38a")
    add("div d5 d10", ["div", c.d5, c.d10b], "d5 / d10b")
    add("mul literal int", ["mul", c.d10a, integer(3)], "d10a * 3")
    # Quotients a little under a half in the last digit, by less than PySpark's 38 digits show.
    for divisor in (10**38 - 63, 3 * 10**37 + 1, 7 * 10**36 + 9):
        dividend = (divisor - 1) // 2 * pow(10**6, -1, divisor) % divisor
        add(f"div nearly a half {divisor}", ["div", dec(str(dividend)), dec(str(divisor))], f"cast('{dividend}' as decimal({len(str(dividend))},0)) / cast('{divisor}' as decimal({len(str(divisor))},0))")
    add("sub literal int", ["sub", integer(100), c.d10a], "100 - d10a")
    add("div literal decimal", ["div", c.d10a, dec("1.21")], "d10a / 1.21BD")
    add("div decimal by i64", ["div", c.d20a, c.i64b], "d20a / i64b")
    for left, right in [("i64", "i64"), ("i32", "i8"), ("i8", "i8")]:
        # Here the answer has the size of the larger of the two, which has no opposite of its smallest number.
        options = {} if left == "i64" else dict(
            note="`floordiv` keeps the size of its ints and refuses the one answer that doesn't fit. PySpark gives a 64-bit int.",
            differs=lambda row, ours, theirs, our_error, their_error, size=int(left[1:]): our_error and theirs == 1 << (size - 1),
        )
        add(f"floordiv {left} {right}", ["floordiv", getattr(c, f"{left}a"), getattr(c, f"{right}b")], f"{left}a div {right}b", **options)
    long_decimal = lambda row, ours, *_: abs(ours) == abs(row["d38a"]) and len(ours.as_tuple().digits) > 34
    for kind in num:
        a = getattr(c, f"{kind}a")
        options = dict(note="`neg` and `abs` of a decimal keep every digit. PySpark rounds to 34 digits.", differs=long_decimal) if kind == "d38" else {}
        add(f"neg {kind}", ["neg", a], f"negative({kind}a)", **options)
        add(f"abs {kind}", ["abs", a], f"abs({kind}a)", **options)
        whole = "`floor` and `ceil` give an `int`, also for a decimal, and refuse a float that doesn't fit one."
        outside = lambda row, ours, theirs, our_error, their_error, column=f"{kind}a": our_error and (math.isnan(row[column]) or abs(row[column]) >= 2**63)
        for name in ("floor", "ceil"):
            options = dict(note=whole, differs=outside) if kind[0] == "f" else dict(note=whole) if kind[0] == "d" else {}
            sql = f"cast({name}({kind}a) as bigint)"
            add(f"{name} {kind}", [name, a], sql, **options)
        nan = lambda row, ours, theirs, our_error, their_error: our_error and theirs != theirs
        options = dict(note="`sign` gives an `int`, so a float that is not a number is refused.", differs=nan) if kind[0] == "f" else {}
        add(f"sign {kind}", ["sign", a], f"signum({kind}a)", types=False, **options)
        for digits in (None, 0, 1, 2, 7, -1, -3):
            if digits is None:
                add(f"round {kind}", ["round", a], f"round({kind}a)")
            else:
                add(f"round {kind} {digits}", ["round", a, digits], f"round({kind}a, {digits})")
    add("round d5 -9", ["round", c.d5, -9], "round(d5, -9)")
    add("round w38a -1", ["round", c.w38a, -1], "round(w38a, -1)")
    for name in ("sqrt", "exp", "ln", "log10", "log2"):
        for kind in ("f64a", "f32a", "i32a", "d10a", "d38a"):
            add(f"{name} {kind}", [name, getattr(c, kind)], f"{name}({kind})")
    for name in ("sin", "cos", "tan"):
        add(f"{name} angle", [name, c.angle], f"{name}(angle)")
        add(f"{name} f64", [name, c.f64a], f"{name}(f64a)")
        add(f"{name} i32", [name, c.i32a], f"{name}(i32a)")
    add("pow f64", ["pow", c.f64a, c.n], "pow(f64a, n)")
    add("pow f64 f64", ["pow", c.f64a, c.f64b], "pow(f64a, f64b)")
    add("pow d10 f32", ["pow", c.d10a, c.f32b], "pow(d10a, f32b)")
    add("atan2", ["atan2", c.f64a, c.f64b], "atan2(f64a, f64b)")
    add("atan2 int", ["atan2", c.n, c.i8a], "atan2(n, i8a)")

    # Comparisons.
    tests = {"eq": "=", "ne": "!=", "lt": "<", "le": "<=", "gt": ">", "ge": ">="}
    kinds = ["i64", "i32", "i16", "i8", "f64", "f32", "d10", "d38", "bool", "s", "t", "bytes", "date", "ts", "li", "rec"]
    wide = "Decimals compare exactly. PySpark rounds them first when they have no type of 38 digits in common."
    for name, symbol in tests.items():
        for kind in kinds:
            add(f"{name} {kind}", [name, getattr(c, f"{kind}a"), getattr(c, f"{kind}b")], f"{kind}a {symbol} {kind}b")
        for left, right in [("n", "i8a"), ("i32a", "f32b"), ("i64a", "d10b"), ("f64a", "d10b"), ("d10a", "d20b"), ("datea", "tsb"), ("f32a", "f64b")]:
            add(f"{name} {left} {right}", [name, getattr(c, left), getattr(c, right)], f"{left} {symbol} {right}")
        exact = lambda row, ours, *_, test=getattr(operator, name): ours == test(row["w38a"], row["w38b"])
        add(f"{name} w38 w38", [name, c.w38a, c.w38b], f"w38a {symbol} w38b", note=wide, differs=exact)
        exact = lambda row, ours, *_, test=getattr(operator, name): ours == test(round_half_up(row["d38a"]), row["d38a"])
        add(f"{name} rounded", [name, ["round", c.d38a], c.d38a], f"round(d38a) {symbol} d38a", note=wide, differs=exact)
        add(f"{name} text constant", [name, c.sa, text("a")], f"sa {symbol} 'a'")
        add(f"{name} int constant", [name, c.i8a, integer(1000)], f"i8a {symbol} 1000")
        add(f"{name} decimal constant", [name, c.d10a, dec("0.050")], f"d10a {symbol} 0.050BD")
        add(f"{name} float constant", [name, c.i64a, ["float", 2.5]], f"i64a {symbol} 2.5D")
        add(f"{name} empty constant", [name, c.i64a, ["null", "int"]], f"i64a {symbol} cast(null as bigint)")
    for kind in kinds:
        a, b = getattr(c, f"{kind}a"), getattr(c, f"{kind}b")
        add(f"same_as {kind}", ["same_as", a, b], f"{kind}a <=> {kind}b")
        add(f"is_null {kind}", ["is_null", a], f"{kind}a is null")
        add(f"greatest {kind}", ["greatest", a, b, a], f"greatest({kind}a, {kind}b, {kind}a)")
        add(f"least {kind}", ["least", a, b], f"least({kind}a, {kind}b)")
        add(f"between {kind}", ["between", a, b, a], f"{kind}a between {kind}b and {kind}a")
        add(f"fill_null {kind}", ["fill_null", a, b], f"coalesce({kind}a, {kind}b)")
        add(f"null_if {kind}", ["null_if", a, b], f"nullif({kind}a, {kind}b)")
        add(f"when {kind}", ["when", c.boola, a, c.boolb, b], f"case when boola then {kind}a when boolb then {kind}b end")
        add(f"when else {kind}", ["when", c.boola, a, b], f"case when boola then {kind}a else {kind}b end")
    add("same_as constant", ["same_as", c.i64a, ["null", "int"]], "i64a <=> null")
    add("greatest mixed", ["greatest", c.i32a, c.f64a, c.d10a], "greatest(i32a, f64a, d10a)")
    add("greatest decimals", ["greatest", c.d10a, c.d20b, c.i32a], "greatest(d10a, d20b, i32a)")
    add("least wide decimals", ["least", c.d38a, c.w38a], "least(d38a, w38a)")
    add("between constants", ["between", c.n, integer(0), integer(3)], "n between 0 and 3")
    add("between empty", ["between", c.n, integer(0), ["null", "int"]], "n between 0 and null")
    add("between dates", ["between", c.tsa, ["date", 0], ["date", 20_000]], "tsa between date'1970-01-01' and date_add(date'1970-01-01', 20000)")
    # These rounded in silence.
    add("between w38", ["between", c.w38b, c.w38a, c.d38a], "w38b between w38a and d38a", note=wide,
        differs=lambda row, ours, *_: ours == both(within(row["w38a"], row["w38b"]), within(row["w38b"], row["d38a"])))
    add("is_in w38", ["is_in", c.w38b, dec("0"), dec("98765432109876543210")], "w38b in (0BD, 98765432109876543210BD)", note=wide,
        differs=lambda row, ours, *_: ours == (row["w38b"] == 0))
    add("null_if w38", ["null_if", c.w38a, c.w38b], "nullif(w38a, w38b)", note=wide,
        differs=lambda row, ours, *_: ours == (None if row["w38a"] == row["w38b"] else row["w38a"]))
    add("is_in ints", ["is_in", c.n, integer(1), integer(5), integer(-2)], "n in (1, 5, -2)")
    add("is_in small ints", ["is_in", c.i8a, integer(1), integer(-128)], "i8a in (1, -128)")
    add("is_in texts", ["is_in", c.sa, text("a"), text("ñ"), text("")], "sa in ('a', 'ñ', '')")
    add("is_in empty", ["is_in", c.n, integer(1), ["null", "int"]], "n in (1, null)")
    add("is_in floats", ["is_in", c.f64a, ["float", 0.0], ["float", "NaN"], ["float", 2.5]], "f64a in (0.0D, double('NaN'), 2.5D)")
    add("is_in decimals", ["is_in", c.d10a, dec("0.01"), integer(0)], "d10a in (0.01BD, 0)")
    add("is_in dates", ["is_in", c.datea, ["date", 0], ["date", -1]], "datea in (date'1970-01-01', date'1969-12-31')")

    # Logic, and branches that would fail in rows that don't take them.
    add("and", ["and", c.boola, c.boolb], "boola and boolb")
    add("or", ["or", c.boola, c.boolb], "boola or boolb")
    add("not", ["not", c.boola], "not boola")
    add("and constant", ["and", c.boola, ["null", "bool"]], "boola and null")
    add("or constant", ["or", ["null", "bool"], c.boola], "null or boola")
    ratio = ["div", c.i64a, c.n]
    add("when guards", ["when", ["ne", c.n, integer(0)], ratio], "case when n != 0 then i64a / n end")
    add("when guards the rest", ["when", ["eq", c.n, integer(0)], ["float", 0.0], ratio], "case when n = 0 then 0D else i64a / n end")
    add("when guards conditions", ["when", ["eq", c.n, integer(0)], integer(1), ["gt", ratio, integer(1)], integer(2), integer(3)], "case when n = 0 then 1L when i64a / n > 1 then 2L else 3L end")
    add("and guards", ["and", ["ne", c.n, integer(0)], ["gt", ratio, integer(1)]], "n != 0 and i64a / n > 1")
    add("or guards", ["or", ["eq", c.n, integer(0)], ["gt", ratio, integer(1)]], "n = 0 or i64a / n > 1")
    add("fill_null guards", ["fill_null", ["null_if", c.n, integer(0)], ["to_int", c.number]], "coalesce(nullif(n, 0L), cast(number as bigint))")
    add("null_if zero", ["div", c.i64a, ["null_if", c.n, integer(0)]], "i64a / nullif(n, 0)")
    add("null_if other type", ["null_if", c.i32a, c.f64a], "nullif(i32a, f64a)")
    add("when nested", ["when", ["is_null", c.n], integer(-1), ["when", ["eq", c.n, integer(0)], integer(0), ["floordiv", integer(100), c.n]]], "case when n is null then -1L else case when n = 0 then 0L else 100 div n end end")
    add("when constants", ["when", c.boola, integer(1), integer(0)], "case when boola then 1L else 0L end")
    add("when texts", ["when", c.boola, text("yes"), c.ta], "case when boola then 'yes' else ta end")
    add("when mixed", ["when", c.boola, c.i32a, c.d10a], "case when boola then i32a else d10a end")
    add("fill_null constant", ["fill_null", c.i32a, integer(0)], "coalesce(i32a, 0)")
    add("fill_null decimal", ["fill_null", c.d10a, integer(0)], "coalesce(d10a, 0BD)")
    add("fill_null text", ["fill_null", c.ta, text("none")], "coalesce(ta, 'none')")

    # Text.
    for name, sql in {"lower": "lower", "upper": "upper", "title": "initcap", "trim": "trim", "trim_start": "ltrim", "trim_end": "rtrim", "length": "length", "reverse": "reverse"}.items():
        for column in ("ta", "sa", "tst", "foreign"):
            add(f"{name} {column}", [name, getattr(c, column)], f"{sql}({column})")
    add("sha256", ["sha256", c.ta], "sha2(ta, 256)")
    for name, sql in {"contains": "contains", "starts_with": "startswith", "ends_with": "endswith"}.items():
        add(f"{name} columns", [name, c.ta, c.sb], f"{sql}(ta, sb)")
        add(f"{name} constant", [name, c.ta, text("a")], f"{sql}(ta, 'a')")
    add("find columns", ["find", c.ta, c.sb], "locate(sb, ta) - 1")
    add("find constant", ["find", c.ta, text("ñ")], "locate('ñ', ta) - 1")
    add("replace columns", ["replace", c.ta, c.sa, c.sb], "replace(ta, sa, sb)")
    add("replace constant", ["replace", c.ta, text("a"), text("--")], "replace(ta, 'a', '--')")
    add("slice rest", ["slice", c.ta, c.n], "substring(ta, if(n >= 0, n + 1, n))")
    add("slice columns", ["slice", c.ta, c.n, c.i8a], "substring(ta, if(n >= 0, n + 1, n), i8a)")
    add("slice constant", ["slice", c.ta, integer(1), integer(3)], "substring(ta, 2, 3)")
    literal_split = "`split` cuts at a text, not at a regular expression."
    add("split columns", ["split", c.ta, c.sb], r"split(ta, if(sb = '', '', concat('\\Q', sb, '\\E')))", note=literal_split)
    add("split constant", ["split", c.ta, text(".")], "split(ta, '[.]')", note=literal_split)
    add("concat", ["concat", c.ta, c.sb, text("-"), c.sa], "concat(ta, sb, '-', sa)")
    for name, sql in {"pad_start": "lpad", "pad_end": "rpad"}.items():
        add(f"{name} columns", [name, c.ta, c.m, c.sb], f"{sql}(ta, m, sb)")
        add(f"{name} default", [name, c.sa, integer(5)], f"{sql}(sa, 5)")
    add("repeat", ["repeat", c.ta, c.n], "repeat(ta, cast(n as int))")

    patterns = [
        "a", "^a", "[a-c]+", r"\d+", r"\w+", r"\s", "a|b", "(a)(b)?", "(?i)abc", "(?i)[x-z]+", ".", "^.*c", "x*", r"[^a-z\s]+", r"\S+$",
        r"(\w)(\w)", r"\p{L}+", r"\p{Upper}", r"\p{IsLatin}+", r"[\w&&[^abc]]", r"\bA", r"\x61", r"\u00f1", r"\Qa.b\E", "[.]", "[]a]", "a{2,3}?", "(?s)a.b", "(?m)^[a-c]", r"\t", r"[\u00e0-\u00ff]", r"\P{Alnum}", "(?:ab)+", "(?<first>[a-z])[A-Z]", "[[:alpha:]]", "é|日|😀", r"\h", r"[^\W]", "",
    ]
    empty_match = "`extract` gives an empty value where nothing matches. PySpark gives the text ''."
    end_line = "`$` in a pattern is the very end of a text. In Java it also stands before a last line break."
    before_break = lambda row, *_: "\n" in (row["ta"] or "")[-1:]
    for pattern in patterns:
        quoted = "r'" + pattern + "'"
        options = dict(note=end_line, differs=before_break) if pattern.endswith("$") else {}
        add(f"matches {pattern}", ["matches", c.ta, pattern], f"rlike(ta, {quoted})", **options)
        groups = 2 if "(a)(b)" in pattern or r"(\w)(\w)" in pattern else 1 if "<first>" in pattern else 0
        for group in range(groups + 1):
            sql = f"regexp_extract(ta, {quoted}, {group})"
            missing = f"if(rlike(ta, {quoted}), {sql}, null)"
            if pattern == "(a)(b)?" and group == 2:
                missing = f"nullif({missing}, '')"
            add(f"extract {pattern} {group}", ["extract", c.ta, pattern, group], missing, note=empty_match, differs=before_break if options else None)
        replacement = "<$1>" if groups else "<$0>"
        if pattern in ("x*", ""):
            options = dict(note="A pattern that matches nothing matches between characters. In Java also inside one above U+FFFF, which breaks it.", differs=lambda row, *_: any(ord(char) > 0xFFFF for char in row["ta"]))
        add(f"replace_matches {pattern}", ["replace_matches", c.ta, pattern, text(replacement)], f"regexp_replace(ta, {quoted}, '{replacement}')", **options)
    add("extract default", ["extract", c.ta, r"([a-z])([A-Z])"], "if(rlike(ta, r'([a-z])([A-Z])'), regexp_extract(ta, r'([a-z])([A-Z])', 1), null)", note=empty_match)
    add("replace_matches escapes", ["replace_matches", c.ta, "(a)(b)?", text(r"\$$1$12\\")], r"regexp_replace(ta, '(a)(b)?', r'\$$1$12\\')")
    add("replace_matches column", ["replace_matches", c.ta, "[ab]", c.sb], "regexp_replace(ta, '[ab]', sb)")

    # Dates.
    for column in ("datea", "tsa", "farday", "farts"):
        value = getattr(c, column)
        for unit in ("year", "quarter", "month", "week"):
            add(f"trunc {unit} {column}", ["trunc", value, unit], f"trunc({column}, '{unit}')")
        add(f"trunc day {column}", ["trunc", value, "day"], f"cast({column} as date)")
        for name, sql in {"year": "year", "quarter": "quarter", "month": "month", "week": "weekofyear", "day": "day", "day_of_year": "dayofyear", "last_day": "last_day"}.items():
            add(f"{name} {column}", [name, value], f"{sql}({column})")
        add(f"weekday {column}", ["weekday", value], f"weekday({column}) + 1")
        for pattern in ["yyyy-MM-dd", "dd/MM/yy", "d MMM y", "EEEE, d MMMM yyyy", "EEE", "D", "DDD", "QQQ yyyy", "QQQQ", "q", "Q", "G yyyy", "GGGG y", "F", "yyyyyy", "yyy", "'day' d 'o''clock'", "''", "LLL LLLL L", "yyyy[-MM[-dd]]", "HH:mm:ss.SSS", "h a", "hh:mm a", "K k", "H:m:s", "SSSSSSSSS", "S", "XXX", "x xx xxx", "Z ZZZZ ZZZZZ", "O OOOO", "z", "zzzz", "X", "dd·MM", "KK kk", "DD"]:
            add(f"format {pattern} {column}", ["format", value, pattern], "date_format({}, '{}')".format(column, pattern.replace("'", "\\'")))
    for unit in ("hour", "minute", "second"):
        for column in ("tsa", "farts"):
            add(f"trunc_time {unit} {column}", ["trunc_time", getattr(c, column), unit], f"date_trunc('{unit}', {column})")
            add(f"{unit} {column}", [unit, getattr(c, column)], f"{unit}({column})")
    add("add_days date", ["add_days", c.datea, c.m], "date_add(datea, m)")
    add("add_days timestamp", ["add_days", c.tsa, c.m], "timestampadd(DAY, m, tsa)", note="`add_days` and `add_months` of a timestamp keep the time. PySpark gives the date.")
    add("add_months date", ["add_months", c.datea, c.m], "add_months(datea, m)")
    add("add_months timestamp", ["add_months", c.tsa, c.m], "timestampadd(MONTH, m, tsa)")
    add("add_seconds", ["add_seconds", c.tsa, c.far], "timestampadd(SECOND, far, tsa)")
    for left, right in [("datea", "dateb"), ("tsa", "tsb"), ("datea", "tsb")]:
        a, b = getattr(c, left), getattr(c, right)
        add(f"days_until {left} {right}", ["days_until", a, b], f"datediff({right}, {left})")
        add(f"months_until {left} {right}", ["months_until", a, b], f"cast(months_between({right}, {left}) as bigint)")
    add("days_until farday", ["days_until", c.farday, c.datea], "datediff(datea, farday)")
    add("months_until near", ["months_until", c.datea, ["add_days", c.datea, c.m]], "cast(months_between(date_add(datea, m), datea) as bigint)")
    add("seconds_until", ["seconds_until", c.tsa, c.tsb], "timestampdiff(SECOND, tsa, tsb)")
    old_zones = "`in_zone` knows the rules of the time zone database of 2024a. PySpark has those of its Java."
    for zone in ["Europe/Madrid", "America/New_York", "Asia/Kolkata", "Australia/Lord_Howe", "America/Sao_Paulo", "Asia/Tokyo", "Africa/Cairo", "+05:30", "-3", "UTC", "GMT+2", "Pacific/Apia", "Europe/Dublin"]:
        add(f"in_zone {zone}", ["in_zone", c.tsa, zone], f"from_utc_timestamp(tsa, '{zone}')")
    # Paraguay stopped changing its clocks in October 2024, after 2024a.
    add("in_zone America/Asuncion", ["in_zone", c.tsa, "America/Asuncion"], "from_utc_timestamp(tsa, 'America/Asuncion')", note=old_zones, differs=lambda row, *_: row["tsa"] > 1_728_000_000_000_000)
    add("in_zone far", ["in_zone", c.farts, "Europe/Madrid"], "from_utc_timestamp(farts, 'Europe/Madrid')")

    # Conversions.
    java = "`to_text` of a float writes the shortest digits that read back the same. Java 17 sometimes writes one more."
    longer = lambda row, ours, theirs, *_: ours is not None and theirs is not None and "E" in theirs + "E" and float_texts_equal(ours, theirs)
    for column in ["i64a", "i32a", "i8a", "d10a", "d38a", "w38b", "boola", "datea", "tsa", "ta", "utf8", "lia", "lt", "farday", "farts"]:
        add(f"to_text {column}", ["to_text", getattr(c, column)], f"cast({column} as string)")
    # PySpark keeps bytes that are no text until it hands them over, and only then writes them as this.
    add("to_text bytesa", ["to_text", c.bytesa], "decode(bytesa, 'UTF-8')")
    for column in ["f64a", "f32a", "lf", "reca"]:
        add(f"to_text {column}", ["to_text", getattr(c, column)], f"cast({column} as string)", note=java, differs=longer)
    saturates = "A float of exactly 2^63 is refused as an `int`. PySpark makes it 2^63 - 1."
    for column in ["i64a", "i32a", "i8a", "f64a", "f32a", "d10a", "d38a", "boola", "tsa", "number", "digits"]:
        options = dict(note=saturates, differs=lambda row, ours, theirs, *_: theirs == 2**63 - 1) if column[0] == "f" else {}
        add(f"to_int {column}", ["to_int", getattr(c, column)], f"cast({column} as bigint)", **options)
        add(f"to_int null {column}", ["to_int", getattr(c, column), "null"], f"try_cast({column} as bigint)", **options)
    for column in ["i64a", "i32a", "f64a", "f32a", "d10a", "d38a", "w38a", "w38b", "boola", "tsa", "number", "digits"]:
        options = dict(note="`to_float` refuses the texts that only Java takes for a number: `2f`, `2d` and `0x1p3`.", differs=lambda row, ours, *_, at=column: ours is None and row[at].strip().lower()[-1:] in ("d", "f", "3")) if column in ("number", "digits") else {}
        add(f"to_float {column}", ["to_float", getattr(c, column)], f"cast({column} as double)", **options)
        add(f"to_float null {column}", ["to_float", getattr(c, column), "null"], f"try_cast({column} as double)", **options)
    no_digits = "`to_decimal` refuses a float that is infinite or not a number, where PySpark gives an empty value. It reads the digits that `to_text` writes."
    for column in ["i64a", "i8a", "f64a", "f32a", "d10a", "d38a", "w38b", "boola", "tsa", "number", "digits"]:
        options = {}
        if column[0] == "f":
            options = dict(note=no_digits, differs=lambda row, ours, theirs, our_error, their_error: our_error and theirs is None or ours is not None and theirs is not None and float(ours) == float(theirs))
        for digits, scale in [(10, 2), (38, 10), (38, 0), (5, 5), (20, 1)]:
            add(f"to_decimal {digits} {scale} {column}", ["to_decimal", getattr(c, column), digits, scale], f"cast({column} as decimal({digits},{scale}))", **options)
            add(f"to_decimal null {digits} {scale} {column}", ["to_decimal", getattr(c, column), digits, scale, "null"], f"try_cast({column} as decimal({digits},{scale}))", **options)
    for column in ["i64a", "i8a", "f64a", "d10a", "boola", "boolt"]:
        add(f"to_bool {column}", ["to_bool", getattr(c, column)], f"cast({column} as boolean)")
        add(f"to_bool null {column}", ["to_bool", getattr(c, column), "null"], f"try_cast({column} as boolean)")
    for column in ["datet", "tst", "tsa", "farts"]:
        add(f"to_date {column}", ["to_date", getattr(c, column)], f"cast({column} as date)")
        add(f"to_date null {column}", ["to_date", getattr(c, column), None, "null"], f"try_cast({column} as date)")
    for column in ["datet", "tst", "datea", "far"]:
        add(f"to_timestamp {column}", ["to_timestamp", getattr(c, column)], f"cast({column} as timestamp)")
        add(f"to_timestamp null {column}", ["to_timestamp", getattr(c, column), None, "null"], f"try_cast({column} as timestamp)")
    for column, patterns in {
        "dmy": ["dd/MM/yyyy", "d/M/yyyy", "d/M/yy", "d/M/y", "dd/MM/yyyy[ ]"],
        "compact": ["yyyyMMddHHmmss", "yyyyMMdd[HHmmss]", "yyyyMMddkkmmss", "yyyyDDDHHmmss"],
        "long": ["MMM dd, yyyy hh:mm a", "MMM d, y h:m a[ XXX]", "MMM dd, yyyy HH:mm a[ x][X]"],
        "tst": ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm:ss.SSS", "yyyy-MM-dd'T'HH:mm:ss[.SSSSSSSSS][XXX]", "yyyy-MM-dd HH:mm:ss VV", "yyyy-MM-dd HH:mm:ss.SSSSSSVV", "yyyy-MM-dd HH:mm:ss O"],
        "gmt": ["yyyy-MM-dd O", "yyyy-MM-dd OOOO", "yyyy-MM-dd VV", "yyyy-MM-dd ZZZZ", "yyyy-MM-dd ZZZ", "yyyy-MM-dd ZZZZZ", "yyyy-MM-dd xxx", "yyyy-MM-dd xxxx", "yyyy-MM-dd XX", "yyyy-MM-dd X", "yyyy-MM-dd XXXX", "yyyy-MM-dd[ O]"],
        "datet": ["yyyy-MM-dd", "y-M-d", "yyyy-MM", "yyyy"],
    }.items():
        for pattern in patterns:
            quoted = pattern.replace("'", "\\'")
            value = getattr(c, column)
            add(f"to_timestamp {column} {pattern}", ["to_timestamp", value, pattern], f"to_timestamp({column}, '{quoted}')")
            add(f"to_timestamp null {column} {pattern}", ["to_timestamp", value, pattern, "null"], f"try_to_timestamp({column}, '{quoted}')")
            add(f"to_date {column} {pattern}", ["to_date", value, pattern], f"to_date({column}, '{quoted}')")

    # Lists and records.
    for column in ("lia", "lt", "lf"):
        add(f"list_length {column}", ["list_length", getattr(c, column)], f"size({column})")
        add(f"list_get {column}", ["list_get", getattr(c, column), c.n], f"get({column}, cast(n as int))")
    add("list_contains", ["list_contains", c.lia, c.n], "array_contains(lia, n)")
    add("list_contains constant", ["list_contains", c.lia, integer(2)], "array_contains(lia, 2L)")
    add("list_contains text", ["list_contains", c.lt, c.sa], "array_contains(lt, sa)")
    add("list_contains float", ["list_contains", c.lf, ["float", "NaN"]], "array_contains(lf, double('NaN'))")
    add("list_contains wider", ["list_contains", c.lia, c.f64a], "array_contains(lia, f64a)")
    for name in ("n", "t", "f"):
        add(f"field {name}", ["field", c.reca, name], f"reca.{name}")
    return out


REFUSED = [
    # What the user asked for, and what the message has to name.
    (lambda c: ["mul", c.d10a, c.ta], ["mul", "ta", "text", "numbers"]),
    (lambda c: ["eq", c.datea, ["text", "2026-01-01"]], ["eq", "datea", "date", "2026-01-01"]),
    (lambda c: ["and", c.boola, c.n], ["and", "n is int", "bool"]),
    (lambda c: ["lower", c.i64a], ["lower", "i64a", "text"]),
    (lambda c: ["lower", c.ta, c.ta], ["lower", "2 arguments"]),
    (lambda c: ["trunc", c.datea, "decade"], ["trunc", "decade", "quarter"]),
    (lambda c: ["format", c.datea, "yyyy-ww"], ["format", "letter w"]),
    (lambda c: ["to_date", c.datet, "EEE d"], ["to_date", "letter E"]),
    (lambda c: ["matches", c.ta, "(a)\\1"], ["matches", "reference to a group"]),
    (lambda c: ["matches", c.ta, "a(?=b)"], ["matches", "look ahead"]),
    (lambda c: ["matches", c.ta, "(a"], ["matches", "(a"]),
    (lambda c: ["in_zone", c.tsa, "Europe/Atlantis"], ["in_zone", "Europe/Atlantis"]),
    (lambda c: ["field", c.reca, "x"], ["reca", "'x'", "n, t, f"]),
    (lambda c: ["to_int", c.datea], ["to_int", "datea", "date"]),
    (lambda c: ["to_int", c.number, "zero"], ["to_int", "zero"]),
    (lambda c: ["when", c.boola, c.ta, c.n], ["when", "ta is text", "n is int"]),
    (lambda c: ["is_in", c.n, c.i64a], ["is_in", "i64a"]),
    (lambda c: ["to_decimal", c.number, 39, 2], ["to_decimal", "39"]),
    (lambda c: ["sum", c.n], ["sum"]),
    (lambda c: ["col", 999], ["999"]),
]

# ---------------------------------------------------------------------------------------- comparison


def float_texts_equal(ours: str, theirs: str) -> bool:
    """Whether two texts differ only in how many digits of the same float they write."""
    split = lambda text: text.replace("[", " ").replace("]", " ").replace("{", " ").replace("}", " ").replace(",", " ").split()
    a, b = split(ours), split(theirs)

    def equal(x, y):
        if x == y:
            return True
        try:
            return float(x) == float(y) or math.isclose(float(x), float(y), rel_tol=1e-7) and len(x) < len(y)
        except ValueError:
            return False

    return len(a) == len(b) and all(map(equal, a, b))


def plain(column) -> list:
    if pa.types.is_timestamp(column.type):
        column = column.cast(pa.int64())
    elif pa.types.is_date(column.type):
        column = column.cast(pa.int32())
    return column.to_pylist()


def kind(data_type: pa.DataType) -> str:
    if pa.types.is_integer(data_type):
        return "int"
    if pa.types.is_list(data_type):
        return f"list({kind(data_type.value_type)})"
    if pa.types.is_struct(data_type):
        return "record"
    if pa.types.is_large_string(data_type):
        return "string"
    if pa.types.is_timestamp(data_type):
        return "timestamp"
    return str(data_type)


def equal(ours, theirs) -> bool:
    if isinstance(ours, float) and isinstance(theirs, (float, int)):
        if math.isnan(ours) or math.isnan(theirs):
            return math.isnan(ours) and math.isnan(theirs)
        return ours == theirs or math.isclose(ours, theirs, rel_tol=1e-12)
    if isinstance(ours, dict) and isinstance(theirs, dict):
        return ours.keys() == theirs.keys() and all(equal(ours[key], theirs[key]) for key in ours)
    if isinstance(ours, list) and isinstance(theirs, list):
        return len(ours) == len(theirs) and all(map(equal, ours, theirs))
    return (ours is None) == (theirs is None) and ours == theirs


class Spark:
    def __init__(self, table: pa.Table, workers: int):
        from pyspark.sql import SparkSession

        self.session = (
            SparkSession.builder.master(f"local[{workers}]")
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.memory", "3g")
            .config("spark.sql.shuffle.partitions", "1")
            # `decode` shows bytes that aren't text as `collect` does, instead of refusing them.
            .config("spark.sql.legacy.codingErrorAction", "true")
            # A calculation shared by two results would run outside of what catches its error.
            .config("spark.sql.subexpressionElimination.enabled", "false")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .getOrCreate()
        )
        self.session.sparkContext.setLogLevel("OFF")
        self.rows = self.session.createDataFrame(table).coalesce(1).cache()
        self.rows.count()

    def evaluate(self, sqls: list[str]) -> pa.Table:
        """The columns `r0`, `r1`... with a record of each result, or nothing where it fails."""
        from pyspark.sql import Column, functions as F

        # PySpark catches the error of a row with this expression inside `try_add` and others like it.
        jvm = self.session.sparkContext._jvm
        utils = jvm.org.apache.spark.sql.classic.ExpressionUtils
        columns = []
        for number, sql in enumerate(sqls):
            inner = utils.expression(F.struct(F.expr(sql).alias("value"))._jc)
            caught = jvm.org.apache.spark.sql.catalyst.expressions.TryEval(inner)
            columns.append(Column(utils.column(caught)).alias(f"r{number}"))
        return self.rows.select(*columns).toArrow()


def is_documented(case: Case, *answers) -> bool:
    try:
        return bool(case.differs(*answers))
    except TypeError:
        # Empty where the note expects a value, so it's another difference.
        return False


def compare(case: Case, given: list[dict], ours, errors, theirs) -> tuple[list[str], int]:
    """The differences that nobody documented, and how many are documented."""
    differences, documented = [], 0
    theirs = theirs.combine_chunks()
    failed = [not valid for valid in theirs.is_valid().to_pylist()]
    theirs = theirs.field(0)
    if case.types and kind(ours.type) != kind(theirs.type):
        differences.append(f"type {ours.type} instead of {theirs.type}")
    for row, (mine, their_value, error) in enumerate(zip(plain(ours), plain(theirs), errors)):
        if error and failed[row] or not error and not failed[row] and equal(mine, their_value):
            continue
        if case.differs and is_documented(case, given[row], mine, their_value, error, failed[row]):
            documented += 1
            continue
        used = {name: value for name, value in given[row].items() if name in case.sql}
        shown = "an error" if failed[row] else repr(their_value)
        differences.append(f"row {row} {used}: {error or repr(mine)} instead of {shown}")
    return differences, documented


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("binary")
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--only", default="")
    parser.add_argument("--control", action="store_true")
    parser.add_argument("--show", type=int, default=4, help="how many differences of a case to print")
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()

    table = rows(args.seed, args.rows)
    columns = Columns(table.column_names)
    chosen = [case for case in cases(columns) if args.only in case.name]
    if len({case.name for case in chosen}) != len(chosen):
        raise SystemExit("two cases have one name")

    listed = json.loads((ROOT / "orm/contract/olap/functions.json").read_text())
    groups = ["math", "compare", "logic", "empty values", "text", "dates", "convert", "lists and records"]
    wanted = [name for group in groups for name, *_ in listed[group]]
    known = subprocess.run([args.binary, "--names"], capture_output=True, text=True, check=True).stdout.split()
    if sorted(wanted) != sorted(known):
        raise SystemExit(f"functions.json and the crate differ: {set(wanted) ^ set(known)}")
    tried = {case.plan[0] for case in chosen}
    if not args.only and set(wanted) - tried:
        raise SystemExit(f"no case for {set(wanted) - tried}")

    with tempfile.TemporaryDirectory() as folder:
        folder = pathlib.Path(folder)
        with pa.ipc.new_file(folder / "rows.arrow", table.schema) as writer:
            writer.write_table(table.combine_chunks())
        refused = [plan(columns) for plan, _ in REFUSED]
        (folder / "cases.json").write_text(json.dumps([case.plan for case in chosen] + refused))
        command = [args.binary, folder / "rows.arrow", folder / "cases.json", folder / "ours.arrow"]
        if args.control:
            command.append("--nulls-as-zero")
        run = subprocess.run(command, capture_output=True, text=True)
        if run.returncode:
            raise SystemExit(run.stderr)
        ours = pa.ipc.open_file(folder / "ours.arrow").read_all()
    answers = run.stdout.splitlines()

    failures = 0
    for (_, words), answer in zip(REFUSED, answers[len(chosen) :]):
        print(f"  {answer}")
        if not answer.startswith("refused") or not all(word in answer for word in words):
            print(f"FAIL: the message doesn't name {words}")
            failures += 1

    spark = Spark(table, args.workers)
    given = [dict(zip(table.column_names, row)) for row in zip(*[plain(table[name]) for name in table.column_names])]
    ready = []
    for number, case in enumerate(chosen):
        if answers[number].startswith("refused"):
            print(f"FAIL {case.name}: {answers[number]}")
            failures += 1
        else:
            ready.append(number)
    errors = {number: ours[f"{number} error"].to_pylist() for number in ready}

    def evaluate(part):
        """The answers of PySpark for some cases, or for each by itself when it refuses one."""
        try:
            result = spark.evaluate([chosen[number].sql for number in part])
            return [(number, result[f"r{i}"]) for i, number in enumerate(part)]
        except Exception as error:
            if len(part) == 1:
                return [(part[0], str(error)[:400])]
            return [answer for number in part for answer in evaluate([number])]

    total = documented = 0
    notes: dict[str, int] = {}
    parts = [ready[start : start + 12] for start in range(0, len(ready), 12)]
    with concurrent.futures.ThreadPoolExecutor(args.workers) as pool:
        for number, theirs in (answer for part in pool.map(evaluate, parts) for answer in part):
            case = chosen[number]
            if isinstance(theirs, str):
                differences, allowed = [f"PySpark refuses it: {theirs}"], 0
            else:
                differences, allowed = compare(case, given, ours[f"{number}"], errors[number], theirs)
            total += len(given)
            documented += allowed
            if case.note:
                notes[case.note] = notes.get(case.note, 0) + allowed
            if differences:
                failures += 1
                print(f"FAIL {case.name}: {len(differences)} differences, {case.sql}")
                for difference in differences[: args.show]:
                    print(f"    {difference[:600]}")
    failed_rows = sum(sum(error is not None for error in errors[number]) for number in ready)
    print(f"{len(tried)} functions, {len(chosen)} cases, {total} results, {failed_rows} of them errors")
    for note, count in notes.items():
        print(f"documented ({count} rows): {note}")
    print("PASS" if not failures else f"FAIL: {failures} cases")
    return bool(failures)


if __name__ == "__main__":
    sys.exit(main())
