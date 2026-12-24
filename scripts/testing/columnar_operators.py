"""Compares the operators of server/columnar with DuckDB, and times both.

    cargo build --release --manifest-path server/Cargo.toml -p nabedra-columnar --example operators
    python scripts/testing/columnar_operators.py compare --seeds 200 --jobs 6
    python scripts/testing/columnar_operators.py time

The Python that runs it needs DuckDB 2.0.1. Each seed makes a table with empty values, extremes,
ties and skewed keys, and runs random totals, windows, sorts, limits, joins and the rest:

- with enough memory, with none, so that everything goes through files, and with a little. The rows
  come in another order and in batches of another size each time, and the result must have the same
  bytes. The order of a join follows its input, so there the rows must be the same.
- totals also from states of 1, 2 and 3 parts, which must give the same bytes as in one place.
- totals and joins also in 3 parts divided by key, which must give the same rows.
- with little disk, which must be an error that says how much was needed, or the same bytes when it
  was enough. No file may be left.
- against DuckDB. Floats may differ by 1 part in 10^12 of what was added up, because DuckDB rounds
  on the way. On small tables they must be the exact value rounded once, computed with fractions.

Where the rules of orm/contract/olap/PLAN.md differ from DuckDB, the rules win, and the query for
DuckDB below is written to follow them:

- a sum of integers that needs more than 64 bits is an error. DuckDB gives 128 bits.
- a sum of floats too large for a float is an error. DuckDB gives infinity.
- `avg` of decimals is a decimal with 4 more decimals. DuckDB gives a float.
- `count_distinct` of several columns leaves out rows with an empty one, as PySpark. DuckDB counts them.
- `to_list` leaves out empty values and is never empty itself, as PySpark. DuckDB does neither.
- `min_by` and `max_by` can give an empty value, as PySpark. DuckDB passes over it.
- `correlation` is empty when a column never changes, as PySpark. DuckDB gives NaN.
- rows that are equal in an order are ordered by all their columns. In DuckDB they come in any order.
"""

import argparse
import collections
import math
import multiprocessing
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[2]
BINARY = ROOT / "server/target/release/examples/operators"
COLUMNS = [
    "id", "k", "word", "long", "i8", "i16", "n", "big", "x", "odd", "f32", "d9", "d38", "b", "day",
    "moment", "bin", "items", "rec",
]
AT = {name: place for place, name in enumerate(COLUMNS)}
NUMBERS = ["i8", "i16", "n", "x", "f32", "d9", "d38"]
FLOATS = {"x", "odd", "f32"}
DECIMALS = {"d9": 2, "d38": 4}


def table(rows, rng):
    keys = rng.choice([1, 3, 40, 1000, 100000])
    skew = rng.choice([0, 0.5, 0.9])
    empty = rng.choice([0, 0.05, 0.3])
    span = rng.choice([100, 10**6])

    def maybe(value):
        return f"CASE WHEN random() < {empty} THEN NULL ELSE {value} END"

    return f"""
        SELECT i::BIGINT AS id,
          ({maybe(f"CASE WHEN random() < {skew} THEN 7 ELSE (random() * {keys})::INTEGER - 5 END")})::INTEGER AS k,
          {maybe(f"CASE WHEN random() < 0.05 THEN '' WHEN random() < 0.05 THEN 'a' || chr(0) WHEN random() < 0.05 THEN 'a' ELSE 'w' || (random() * {keys})::INTEGER END")} AS word,
          {maybe(f"'the same beginning of a long text ' || (random() * {keys})::INTEGER || repeat('é', (random() * 9)::INTEGER)")} AS long,
          ({maybe("random() * 250 - 125")})::TINYINT AS i8,
          ({maybe("random() * 60000 - 30000")})::SMALLINT AS i16,
          ({maybe(f"random() * {span} - {span // 2}")})::BIGINT AS n,
          {maybe("CASE (random() * 5)::INTEGER WHEN 0 THEN 9223372036854775807 WHEN 1 THEN -9223372036854775807 - 1 WHEN 2 THEN 0 ELSE (random() * 9e18)::BIGINT END")} AS big,
          {maybe("CASE WHEN random() < 0.02 THEN '-0.0'::DOUBLE ELSE (random() - 0.3) * 10 ** (random() * 6)::INTEGER END")} AS x,
          {maybe("CASE (random() * 12)::INTEGER WHEN 0 THEN 'nan'::DOUBLE WHEN 1 THEN 'inf'::DOUBLE WHEN 2 THEN '-inf'::DOUBLE WHEN 3 THEN 5e-324 WHEN 4 THEN 1.7e308 WHEN 5 THEN -1.7e308 WHEN 6 THEN '-0.0'::DOUBLE WHEN 7 THEN 0.0 ELSE random() END")} AS odd,
          ({maybe("random() * 1000")})::FLOAT AS f32,
          ({maybe("random() * 1e6 - 3e5")})::DECIMAL(9, 2) AS d9,
          ({maybe("(random() * 1e18)::BIGINT::DECIMAL(38, 4) * (random() * 1e6)::INTEGER")})::DECIMAL(38, 4) AS d38,
          {maybe("random() < 0.5")} AS b,
          {maybe("DATE '2026-01-01' + (random() * 400)::INTEGER")} AS day,
          {maybe("TIMESTAMP '2026-01-01' + to_seconds((random() * 5000)::INTEGER)")} AS moment,
          {maybe("encode('b' || (random() * 50)::INTEGER)")} AS bin,
          {maybe("list_transform(range((random() * 4)::INTEGER), lambda e: CASE WHEN e = 2 THEN NULL ELSE (id + e) % 5 END)")}::INTEGER[] AS items,
          {maybe("{'a': (random() * 3)::INTEGER, 'b': CASE WHEN random() < 0.3 THEN NULL ELSE 'r' || (random() * 3)::INTEGER END}")} AS rec
        FROM (SELECT i, i AS id FROM range({rows}) r(i))"""


class Total:
    """One total: how the operator is told, what DuckDB is asked, and how they are compared."""

    def __init__(self, ours, sql, scale=None, about=None, exact=None, last=""):
        self.ours, self.sql, self.scale, self.about = ours, sql, scale, about
        self.exact, self.last = exact, last


def total(rng, over=False):
    """`over` is for a window with an order, whose text is added by the caller as {over}."""
    name = rng.choice([
        "count_rows", "count", "count_distinct", "count_distinct", "sum", "sum", "avg", "avg", "min", "max",
        "percentile", "stddev", "variance", "correlation", "any", "all", "min_by", "max_by", "to_list",
        "count_distinct_about", "percentile_about",
    ])
    number = rng.choice(NUMBERS)
    any_column = rng.choice(COLUMNS)
    ordered = rng.choice(["k", "word", "long", "i8", "n", "big", "x", "odd", "f32", "d9", "d38", "b", "day", "moment", "bin"])
    w = "{over}"
    column = AT[number]
    scale = f"sum(abs({number}::DOUBLE)){w}"
    if name == "count_rows":
        return Total(name, f"count(*){w}")
    if name == "count":
        return Total(f"count:{AT[any_column]}", f"count({any_column}){w}")
    if name in ("count_distinct", "count_distinct_about"):
        several = [] if over else rng.sample(["k", "word", "b", "x"], rng.choice([0, 0, 2, 3]))
        if several:
            fields = ", ".join(f"'{c}': {c}" for c in several)
            there = " AND ".join(f"{c} IS NOT NULL" for c in several)
            sql = f"count(DISTINCT {{{{{fields}}}}}) FILTER ({there})"
            ours = "count_distinct:" + ",".join(str(AT[c]) for c in several)
        else:
            sql, ours = f"count(DISTINCT {ordered}){w}", f"count_distinct:{AT[ordered]}"
        if name.endswith("about") and not over:
            error = rng.choice([0.01, 0.02, 0.05])
            return Total(f"{ours}@{error}", sql, about=error)
        return Total(ours, sql)
    if name == "sum":
        if number in FLOATS:
            return Total(f"sum:{column}", f"sum({number}::DOUBLE){w}", scale, exact=("sum", number))
        return Total(f"sum:{column}", f"sum({number}){w}")
    if name == "avg":
        if number in DECIMALS:
            # Ours is rounded to its last decimal, which is 1e-6 or less.
            return Total(f"avg:{column}", f"avg({number}::DOUBLE){w}", f"(max(abs({number}::DOUBLE)){w} + 1e6)", exact=("avg", number))
        return Total(f"avg:{column}", f"avg({number}::DOUBLE){w}", f"max(abs({number}::DOUBLE)){w}", exact=("avg", number))
    if name in ("min", "max"):
        return Total(f"{name}:{AT[ordered]}", f"{name}({ordered}){w}")
    if name in ("percentile", "percentile_about"):
        place = rng.choice([0, 0.25, 0.5, 0.9, 0.99, 1])
        cast = "::DOUBLE" if number == "f32" else ""
        sql, wide = f"quantile_cont({number}{cast}, {place}){w}", f"max(abs({number}::DOUBLE)){w}"
        if name.endswith("about") and not over:
            error = rng.choice([0.002, 0.01, 0.05])
            return Total(f"percentile:{column}@{place}@{error}", sql, about=error)
        # DuckDB takes decimals through a float to find what is between two of them.
        return Total(f"percentile:{column}@{place}", sql, f"({wide} + 1e10)" if number == "d9" else wide)
    if name in ("stddev", "variance"):
        function = {"stddev": "stddev_samp", "variance": "var_samp"}[name]
        wide = f"max(abs({number}::DOUBLE)){w}"
        # DuckDB takes away one large number from another.
        return Total(f"{name}:{column}", f"{function}({number}::DOUBLE){w}", f"1e4 * (1 + {wide}) ** 2", exact=(name, number))
    if name == "correlation":
        other = rng.choice(["n", "x", "d9"])
        sql = f"corr({number}::DOUBLE, {other}::DOUBLE){w}"
        return Total(f"correlation:{column},{AT[other]}", f"CASE WHEN isnan({sql}) THEN NULL ELSE {sql} END", "1e6", exact=("correlation", number, other))
    if name in ("any", "all"):
        return Total(f"{name}:{AT['b']}", f"{'bool_or' if name == 'any' else 'bool_and'}(b){w}")
    if name in ("min_by", "max_by"):
        by = "id" if over else rng.choice(["k", "word", "x", "day"])
        if over:
            sql = f"arg_{name[:3]}_null({ordered}, id){w}"
        else:
            way = "ASC" if name == "min_by" else "DESC"
            sql = f"(list({ordered} ORDER BY {by} {way}, {ordered} ASC NULLS LAST) FILTER ({by} IS NOT NULL))[1]"
        return Total(f"{name}:{AT[ordered]},{AT[by]}", sql)
    order = "" if over else f" ORDER BY {any_column}"
    return Total(f"to_list:{AT[any_column]}", f"coalesce(list({any_column}{order}) FILTER ({any_column} IS NOT NULL){w}, [])")


def differs(ours, theirs, scale):
    if scale is None:
        return f"{ours} IS DISTINCT FROM {theirs}"
    a, b = f"({ours})::DOUBLE", f"({theirs})::DOUBLE"
    close = f"({a} IS NOT DISTINCT FROM {b} OR abs({a} - {b}) <= 1e-12 * {scale})"
    return f"NOT coalesce({close}, false)"


class Case:
    def __init__(self, what, ours, check, same_bytes=True, shuffled=True, files=None):
        self.what, self.ours, self.check = what, ours, check
        self.same_bytes, self.shuffled = same_bytes, shuffled
        self.files = files or ["t"]
        self.expects_error = None


def count(db, sql):
    return db.execute(sql).fetchone()[0]


def same_rows(db, mine, theirs):
    """Rows of two queries with the same columns, each as many times."""
    names = [column[0] for column in db.execute(f"SELECT * FROM ({theirs}) LIMIT 0").description]
    columns = ", ".join(f"c{at}" for at in range(len(names)))
    both = f"SELECT *, 1 FROM ({mine}) UNION ALL SELECT *, -1 FROM ({theirs})"
    return count(db, f"SELECT count(*) FROM (SELECT 1 FROM ({both}) u({columns}, side) GROUP BY {columns} HAVING sum(side) != 0)")


def by_id(db, out, reference, checks):
    """Rows of a result against a query, matched by id. `checks` are the conditions of a difference."""
    wrong = " OR ".join(["r.id IS NULL", "d.id IS NULL", *checks])
    return count(db, f"SELECT count(*) FROM '{out}' r FULL JOIN ({reference}) d ON r.id = d.id WHERE {wrong}")


def make_total(rng, small):
    keys = rng.sample(["k", "word", "long", "b", "x", "odd", "day", "moment", "d9", "d38", "items", "rec", "i8"], rng.choice([0, 1, 1, 1, 2, 3]))
    totals = [total(rng) for _ in range(rng.choice([1, 1, 2, 4]))]
    ours = f"total keys={','.join(str(AT[k]) for k in keys)} do={';'.join(t.ours for t in totals)}"
    group = f" GROUP BY {', '.join(keys)}" if keys else ""
    columns = [f"{key} AS g{at}" for at, key in enumerate(keys)]
    for at, one in enumerate(totals):
        columns.append(f"{one.sql.format(over='')} AS v{at}")
        columns.append(f"{(one.scale or '0').format(over='')} AS s{at}")
    order = f"row_number() OVER (ORDER BY {', '.join(k + ' NULLS LAST' for k in keys) or '1'}) - 1"
    names = [f"r.{key}" for key in keys]

    def check(db, out):
        db.execute(f"CREATE OR REPLACE TEMP TABLE theirs AS SELECT {', '.join(columns)}, {order} AS place FROM t{group}")
        on = [f"{name} IS NOT DISTINCT FROM d.g{at}" for at, name in enumerate(names)]
        on.append("r.file_row_number = d.place")
        wrong = ["r.file_row_number IS NULL", "d.place IS NULL"]
        for at, one in enumerate(totals):
            if one.about is None:
                wrong.append(differs(f"r.f{at}", f"d.v{at}", f"d.s{at}" if one.scale else None))
        bad = count(db, f"SELECT count(*) FROM read_parquet('{out}', file_row_number=true) r FULL JOIN theirs d ON {' AND '.join(on)} WHERE {' OR '.join(wrong)}")
        for at, one in enumerate(totals):
            if one.about is not None:
                rows = db.execute(f"SELECT r.f{at}::DOUBLE, d.v{at}::DOUBLE FROM read_parquet('{out}', file_row_number=true) r JOIN theirs d ON r.file_row_number = d.place").fetchall()
                for mine, exact in rows:
                    STATS["about"] += 1
                    if (mine is None) != (exact is None) or mine is not None and abs(mine - exact) > one.about * abs(exact) + 1e-9:
                        # Decimals are rounded to their scale.
                        if exact is None or mine is None or abs(mine - exact) > one.about * abs(exact) + 0.01:
                            STATS["about_outside"] += 1
        if small:
            bad += exact_check(db, out, keys, totals)
        return bad

    case = Case("total", ours, check)
    case.names = [t.ours.split(":")[0] + ("~" if t.about else "") for t in totals]
    return case


def round_root(value):
    """The float closest to the square root of a fraction."""
    if value == 0:
        return 0.0
    shift = max(0, 140 - value.numerator.bit_length() + value.denominator.bit_length())
    shift += shift % 2
    whole, rest = divmod(value.numerator << shift, value.denominator)
    root = math.isqrt(whole)
    # An odd last bit far below the float's last one stands for all that was cut.
    return float(Fraction(2 * root + (1 if rest or root * root != whole else 0), 2) / (1 << (shift // 2)))


def exact_check(db, out, keys, totals):
    """The exact value rounded once, for each group."""
    wanted = [(at, one) for at, one in enumerate(totals) if one.exact]
    if not wanted:
        return 0
    used = sorted({c for _, one in wanted for c in one.exact[1:]})
    lists = ", ".join(f"list({c} ORDER BY id)" for c in used)
    order = ", ".join(k + " NULLS LAST" for k in keys) or "1"
    group = f"GROUP BY {', '.join(keys)}" if keys else ""
    source = f"SELECT {lists} FROM t {group} ORDER BY {order}"
    if keys:
        source = f"SELECT {lists} FROM t GROUP BY {', '.join(keys)} ORDER BY {order}"
    groups = db.execute(source).fetchall()
    results = db.execute(f"SELECT {', '.join(f'f{at}' for at, _ in wanted)} FROM read_parquet('{out}', file_row_number=true) ORDER BY file_row_number").fetchall()
    bad = abs(len(groups) - len(results))
    for values, result in zip(groups, results):
        columns = dict(zip(used, [v or [] for v in values]))
        for (_, one), got in zip(wanted, result):
            name, *of = one.exact
            rows = [tuple(Fraction(v) for v in row) for row in zip(*(columns[c] for c in of)) if None not in row]
            expected = None
            size = len(rows)
            first = [row[0] for row in rows]
            if name == "sum" and size:
                expected = float(sum(first))
            elif name == "avg" and size:
                expected = float(sum(first) / size)
                if of[0] in DECIMALS:
                    places = DECIMALS[of[0]] + 4
                    scaled = abs(sum(first) / size) * 10**places
                    whole = int(scaled + Fraction(1, 2))
                    expected = Decimal(whole if sum(first) >= 0 else -whole).scaleb(-places, None) if whole < 10**28 else got
            elif name in ("variance", "stddev") and size > 1:
                mean = sum(first) / size
                variance = sum((v - mean) ** 2 for v in first) / (size - 1)
                expected = float(variance) if name == "variance" else round_root(variance)
            elif name == "correlation" and size > 1:
                second = [row[1] for row in rows]
                a, b = sum(first) / size, sum(second) / size
                both = sum((x - a) * (y - b) for x, y in rows)
                below = sum((x - a) ** 2 for x in first) * sum((y - b) ** 2 for y in second)
                if below:
                    expected = math.copysign(round_root(both * both / below), both)
            STATS["exact"] += 1
            if got != expected:
                bad += 1
                print(f"  exact {one.ours}: {got!r} instead of {expected!r}", flush=True)
    return bad


def make_overflow(rng, _):
    """Sums that may not fit: an error if and only if one of them doesn't."""
    keys = rng.choice([[], ["k"], ["word"]])
    group = f" GROUP BY {', '.join(keys)}" if keys else ""
    column = rng.choice(["big", "odd"])
    if column == "big":
        problem = f"SELECT coalesce(bool_or(s NOT BETWEEN -9223372036854775808 AND 9223372036854775807), false) FROM (SELECT sum(big) s FROM t{group})"
    else:
        # The finite values that decide are far larger than the others.
        problem = f"SELECT coalesce(bool_or(NOT odd_one AND abs(s) >= 2), false) FROM (SELECT bool_or(isnan(odd) OR isinf(odd)) odd_one, count(*) FILTER (odd = 1.7e308) - count(*) FILTER (odd = -1.7e308) s FROM t{group})"
    case = Case("overflow", f"total keys={','.join(str(AT[k]) for k in keys)} do=count_rows;sum:{AT[column]}", None)

    def check(db, out):
        if column == "odd":
            return 0
        on = " AND ".join([f"r.{k} IS NOT DISTINCT FROM d.{k}" for k in keys] or ["true"])
        return count(db, f"SELECT count(*) FROM '{out}' r FULL JOIN (SELECT {', '.join([*keys, 'sum(big) s'])} FROM t{group}) d ON {on} WHERE r.f1 IS DISTINCT FROM d.s")

    case.check = check
    case.expects_error = (problem, "'f1': the result of sum does not fit its type")
    return case


def make_sort(rng, _):
    by = rng.sample([c for c in COLUMNS if c != "id"], rng.choice([1, 1, 2, 3]))
    ways = [(c, rng.choice(["a", "d"]), rng.choice(["", "", "f"])) for c in by]
    ours = "sort by=" + ",".join(f"{AT[c]}{way}{first}" for c, way, first in ways)
    order = ", ".join(f"{c} {'ASC' if way == 'a' else 'DESC'} NULLS {'FIRST' if first else 'LAST'}" for c, way, first in ways)
    limit = rng.choice([None, None, 0, 1, 100, 20000])
    skip = rng.choice([None, 0, 5, 1000])
    if limit is not None:
        ours += f" limit={limit}"
    if skip is not None:
        ours += f" skip={skip}"

    def check(db, out):
        last = 10**12 if limit is None else limit
        reference = f"SELECT * FROM (SELECT *, row_number() OVER (ORDER BY {order}, id) - 1 AS place FROM t) WHERE place < {last} AND place >= {skip or 0}"
        checks = [f"r.file_row_number + {skip or 0} IS DISTINCT FROM d.place"] + [f"r.{c} IS DISTINCT FROM d.{c}" for c in COLUMNS]
        return count(db, f"SELECT count(*) FROM read_parquet('{out}', file_row_number=true) r FULL JOIN ({reference}) d ON r.id = d.id WHERE r.id IS NULL OR d.id IS NULL OR {' OR '.join(checks)}")

    return Case("sort", ours, check)


def make_limit_per(rng, _):
    per = rng.sample(["k", "word", "b", "day", "x"], rng.choice([1, 2]))
    by, rows, skip = rng.choice(["n", "x", "moment", "long"]), rng.choice([1, 3, 50]), rng.choice([0, 0, 2])
    ours = f"limit_per per={','.join(str(AT[c]) for c in per)} by={AT[by]}d rows={rows} skip={skip}"

    def check(db, out):
        reference = f"""SELECT id, row_number() OVER (ORDER BY {by} DESC NULLS LAST, id) AS place FROM
            (SELECT *, row_number() OVER (PARTITION BY {', '.join(per)} ORDER BY {by} DESC NULLS LAST, id) AS turn FROM t)
            WHERE turn > {skip} AND turn <= {skip + rows}"""
        return count(db, f"SELECT count(*) FROM read_parquet('{out}', file_row_number=true) r FULL JOIN ({reference}) d ON r.id = d.id WHERE r.id IS NULL OR d.id IS NULL OR r.file_row_number + 1 != d.place")

    return Case("limit_per", ours, check)


def make_window(rng, _):
    keys = rng.sample(["k", "word", "long", "b", "x", "day"], rng.choice([0, 1, 1, 2]))
    per = f"PARTITION BY {', '.join(keys)}" if keys else ""
    seconds = rng.random() < 0.35
    by = "moment" if seconds and rng.random() < 0.7 else "day" if seconds else rng.choice(["k", "word", "n", "x", "moment", "d9", "i8", "long", "id"])
    way, first = rng.choice(["a", "d"]), rng.choice(["", "", "f"])
    order = f"{by} {'ASC' if way == 'a' else 'DESC'} NULLS {'FIRST' if first else 'LAST'}"
    whole = rng.random() < 0.3
    ours, wanted, names = [], [], []
    for _ in range(rng.choice([1, 2, 3])):
        if whole:
            one = total(rng)
            while one.about is not None or "ORDER BY" in one.sql or "DISTINCT {{" in one.sql:
                one = total(rng)
            ours.append(f"total.{one.ours}")
            wanted.append((one.sql.format(over=f" OVER ({per})"), (one.scale or "0").format(over=f" OVER ({per})") if one.scale else None))
            names.append("whole." + one.ours.split(":")[0])
            continue
        column = rng.choice(["k", "word", "long", "x", "d9", "moment", "items", "rec", "b"])
        kind = rng.choice(["row_number", "rank", "dense_rank", "buckets", "previous", "next", "first", "last", "total", "total", "total", "total", "total"])
        sure, ties = f" OVER ({per} ORDER BY {order}, id)", f" OVER ({per} ORDER BY {order})"
        frame = rng.choice(["", "rows", "seconds" if seconds else "rows"])
        last = ""
        if frame == "rows":
            size = rng.choice([1, 2, 7, 300, 20000])
            last = f"|rows.{size}"
            running = f" OVER ({per} ORDER BY {order}, id ROWS BETWEEN {size - 1} PRECEDING AND CURRENT ROW)"
        elif frame == "seconds":
            size = rng.choice([0, 60, 3600]) if by == "moment" else rng.choice([0, 86400, 86400 * 30])
            last = f"|seconds.{size}"
            running = f" OVER ({per} ORDER BY {order} RANGE BETWEEN INTERVAL {size} SECONDS PRECEDING AND CURRENT ROW)"
        else:
            running = ties
        names.append(kind + (("." + frame) if frame and kind in ("first", "last", "total") else ""))
        if kind == "row_number":
            ours.append(kind), wanted.append((f"row_number(){sure}", None))
        elif kind in ("rank", "dense_rank"):
            ours.append(kind), wanted.append((f"{kind}(){ties}", None))
        elif kind == "buckets":
            size = rng.choice([1, 3, 10, 5000])
            ours.append(f"buckets:{size}"), wanted.append((f"ntile({size}){sure}", None))
        elif kind in ("previous", "next"):
            away, function = rng.choice([0, 1, 1, 5, 9000]), {"previous": "lag", "next": "lead"}[kind]
            if rng.random() < 0.4 and column in ("k", "word", "long"):
                default = {"k": "k", "word": "long", "long": "word"}[column]
                ours.append(f"{kind}:{AT[column]},{away},{AT[default]}")
                wanted.append((f"{function}({column}, {away}, {default}){sure}", None))
            else:
                ours.append(f"{kind}:{AT[column]},{away}"), wanted.append((f"{function}({column}, {away}){sure}", None))
        elif kind in ("first", "last"):
            ours.append(f"{kind}:{AT[column]}{last}")
            if frame == "rows":
                wanted.append((f"{kind}_value({column}){running}", None))
            else:
                # In a frame of time or of equal rows DuckDB doesn't say which of the equal ones is first.
                rank = f"r_{len(ours)}"
                pick = "min" if kind == "first" else "max"
                wanted.append((f"(SELECT u.{column} FROM t u WHERE u.id = {rank}.id)", None, rank, f"arg_{pick}(id, place){running}"))
        else:
            one = total(rng, over=True)
            while "stddev" in one.ours or "variance" in one.ours or "correlation" in one.ours:
                one = total(rng, over=True)
            if one.ours.startswith("to_list") and (frame != "rows" or size > 300):
                one = Total(f"sum:{AT['n']}", "sum(n){over}")
            names[-1] += "." + one.ours.split(":")[0]
            ours.append(f"total.{one.ours}{last}")
            wanted.append((one.sql.format(over=running), one.scale.format(over=running) if one.scale else None))
    text = f"window keys={','.join(str(AT[k]) for k in keys)}"
    if not whole:
        text += f" by={AT[by]}{way}{first}"
    text += " do=" + ";".join(ours)

    def check(db, out):
        columns = []
        for at, (sql, scale, *rest) in enumerate(wanted):
            if rest:
                columns.append(f"{rest[1]} AS v{at}, 0 AS s{at}")
            else:
                columns.append(f"{sql} AS v{at}, {scale or 0} AS s{at}")
        placed = f"(SELECT *, row_number() OVER ({per} ORDER BY {order}, id) AS place FROM t)" if not whole else "t"
        db.execute(f"CREATE OR REPLACE TEMP TABLE theirs AS SELECT id, {', '.join(columns)} FROM {placed}")
        bad = 0
        for at, (sql, scale, *rest) in enumerate(wanted):
            if rest:
                column = sql.split("u.")[1].split(" ")[0]
                bad += count(db, f"SELECT count(*) FROM '{out}' r FULL JOIN (SELECT a.id, u.{column} AS v FROM theirs a LEFT JOIN t u ON u.id = a.v{at}) d ON r.id = d.id WHERE r.id IS NULL OR d.id IS NULL OR r.f{at} IS DISTINCT FROM d.v")
            else:
                bad += by_id(db, out, "SELECT * FROM theirs", [differs(f"r.f{at}", f"d.v{at}", f"d.s{at}" if scale else None)])
        return bad

    case = Case("window", text, check)
    case.names = names
    return case


def make_join(rng, _):
    how = rng.choice(["inner", "left", "right", "full", "semi", "anti"])
    on = rng.choice([["k"], ["k"], ["word"], ["long"], ["k", "word"], ["x"], []])
    condition = rng.random() < 0.4 or not on
    left, right = (rng.choice([("a", "b"), ("b", "a")])) if on else ("a_few", "b_few")
    width = 6
    places = {"k": 1, "word": 2, "long": 3, "x": 4}
    ours = f"join on={','.join(f'{places[c]}-{places[c]}' for c in on)} how={how}"
    terms = [f"l.{c} = r.{c}" for c in on]
    if condition:
        ours += f" if=less:5,{width + 5}"
        terms.append("l.n < r.n")
    joined = {"inner": "JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL JOIN", "semi": "SEMI JOIN", "anti": "ANTI JOIN"}[how]
    names = ["id", "k", "word", "long", "x", "n"]
    columns = [f"l.{c}" for c in names] + ([f"r.{c}" for c in names] if how not in ("semi", "anti") else [])

    def check(db, out):
        reference = f"SELECT {', '.join(f'{c} AS c{at}' for at, c in enumerate(columns))} FROM {left} l {joined} {right} r ON {' AND '.join(terms)}"
        return same_rows(db, f"FROM '{out}'", reference)

    case = Case("join", ours, check, same_bytes=False, files=[left, right])
    case.names = [how + ("" if on else ".no_keys") + (".if" if condition else "")]
    return case


def make_distinct(rng, _):
    columns = rng.choice([["k"], ["word", "b"], ["x"], ["odd"], ["k", "long"], ["items"], ["rec", "i8"]])
    file = "d_" + "_".join(columns)

    def check(db, out):
        reference = f"SELECT {', '.join(columns)}, row_number() OVER (ORDER BY {', '.join(c + ' NULLS LAST' for c in columns)}) - 1 AS place FROM (SELECT DISTINCT {', '.join(columns)} FROM t)"
        wrong = " OR ".join(["r.file_row_number IS NULL", "d.place IS NULL"] + [f"r.{c} IS DISTINCT FROM d.{c}" for c in columns])
        return count(db, f"SELECT count(*) FROM read_parquet('{out}', file_row_number=true) r FULL JOIN ({reference}) d ON r.file_row_number = d.place WHERE {wrong}")

    case = Case("distinct", "distinct", check, files=[file])
    case.columns = columns
    return case


def make_rest(rng, _):
    if rng.random() < 0.5:
        def check(db, out):
            return same_rows(db, f"FROM '{out}'", "FROM a UNION ALL FROM b")

        return Case("union", "union", check, same_bytes=False, files=["a", "b"])

    def check(db, out):
        return same_rows(db, f"FROM '{out}'", "SELECT * REPLACE (unnest(items) AS items) FROM t")

    return Case("explode", f"explode column={AT['items']}", check, same_bytes=False)


STATS = collections.Counter()
MAKERS = [make_total] * 8 + [make_window] * 6 + [make_join] * 5 + [make_sort] * 3 + [make_limit_per, make_distinct, make_rest, make_overflow]


def run_lines(lines, folder):
    path = Path(folder) / "lines"
    path.write_text("\n".join(lines) + "\n")
    done = subprocess.run([BINARY, path], capture_output=True, text=True, timeout=900)
    answers = done.stdout.splitlines()
    if done.returncode or len(answers) != len(lines):
        print(f"  the operators stopped at: {lines[len(answers)] if len(answers) < len(lines) else ''}\n{done.stderr[-2000:]}", flush=True)
        answers += ["error stopped"] * (len(lines) - len(answers))
    return answers


def seed(job):
    number, cases, plant = job
    STATS.clear()
    rng = random.Random(number)
    rows = rng.choice([0, 1, 50, 3000, 3000, 30000, 100000])
    folder = tempfile.mkdtemp(prefix="columnar-")
    failures = []
    try:
        temporary = Path(folder) / "temporary"
        temporary.mkdir()
        db = duckdb.connect(config={"threads": 1, "memory_limit": "2GB", "temp_directory": f"{folder}/duckdb"})
        db.execute("SET enable_progress_bar = false")
        db.execute(f"SELECT setseed({number % 1000 / 1000})")
        db.execute(f"CREATE TABLE t AS {table(rows, rng)}")
        side = "SELECT id, k, word, long, x, n FROM t"
        db.execute(f"CREATE TABLE a AS {side} LIMIT 40000")
        # Each row of b meets at most as many as the most common key has.
        common = count(db, "SELECT max(n) FROM (SELECT count(*) n FROM a GROUP BY k UNION ALL SELECT count(*) FROM a GROUP BY word)")
        most = min(20000, 1_000_000 // (common or 1))
        db.execute(f"CREATE TABLE b AS SELECT * FROM ({side}) WHERE id % 3 != 1 ORDER BY hash(id) LIMIT {most}")
        db.execute("CREATE TABLE a_few AS FROM a LIMIT 900")
        db.execute("CREATE TABLE b_few AS FROM b LIMIT 300")
        made = [rng.choice(MAKERS)(rng, rows <= 3000) for _ in range(cases)]
        written = set()
        lines, plan = [], []

        def file(name, shuffled, columns=None):
            path = f"{folder}/{name}{'_shuffled' if shuffled else ''}.parquet"
            if path not in written:
                source = f"SELECT {', '.join(columns)} FROM t" if columns else f"SELECT * FROM {name}"
                key = "id" if columns else f"{name}.id"
                order = f" ORDER BY hash({key} + {number})" if shuffled else ""
                if plant and not columns and name in ("t", "a"):
                    source += " WHERE id != 0"
                if name in ("b", "b_few"):
                    source = source.replace("*", ", ".join(f"{c} AS r_{c}" for c in ["id", "k", "word", "long", "x", "n"]), 1)
                db.execute(f"COPY ({source}{order}) TO '{path}' (COMPRESSION uncompressed)")
                written.add(path)
            return path

        for at, case in enumerate(made):
            variants = [("", False), (" memory=0", True), (f" memory={rng.choice([300_000, 3_000_000, 20_000_000])}", True)]
            if case.what in ("total", "overflow"):
                variants += [(" parts=1", False), (" parts=2", True), (f" parts=3 memory={rng.choice([0, 2_000_000])}", False)]
            if case.what == "total" and "keys= " not in case.ours or case.what == "join" and "on= " not in case.ours:
                variants.append((f" divide=3 memory={rng.choice([0, 10**9])}", False))
            variants.append((f" memory=0 disk={rng.choice([1000, 100_000])}", False))
            for turn, (options, shuffled) in enumerate(variants):
                shuffled = shuffled and case.what not in ("union", "explode")
                columns = getattr(case, "columns", None)
                paths = [file(name, shuffled, columns) for name in case.files]
                line = f"{case.ours} in={paths[0]}" + (f" with={paths[1]}" if len(paths) > 1 else "")
                line += f" out={folder}/out_{at}_{turn}.parquet dir={temporary} batch={rng.choice([100, 1000, 8192, 8192, 50000])}{options}"
                lines.append(line)
                plan.append((at, turn, options))
        begin = time.time()
        answers = run_lines(lines, folder)
        STATS["seconds of the operators"] += round(time.time() - begin)
        if any(temporary.iterdir()):
            failures.append(("files were left", "", ""))
        first = {}
        for (at, turn, options), line, answer in zip(plan, lines, answers):
            case = made[at]
            out = f"{folder}/out_{at}_{turn}.parquet"
            parts = answer.split()
            STATS["runs"] += 1
            STATS[f"operator {case.what}"] += turn == 0
            for name in getattr(case, "names", []) if turn == 0 else []:
                STATS[f"{case.what} {name}"] += 1
            if "disk=" in options and (short := re.fullmatch(r"error needs (\d+) bytes of temporary disk and has \d+", answer)):
                STATS["disk limits"] += 1
                if int(short[1]) <= int(options.split("disk=")[1]):
                    failures.append(("it needed less than it had", line, answer))
                continue
            if case.expects_error:
                problem, message = case.expects_error
                if count(db, problem):
                    STATS["overflows"] += 1
                    if answer != f"error {message}":
                        failures.append(("no overflow", line, answer))
                    continue
            if parts[0] != "ok":
                failures.append(("error", line, answer))
                continue
            STATS["through files"] += int(parts[3]) > 0
            if "divide=" in options:
                STATS["divided"] += 1
                if bad := same_rows(db, f"FROM '{out}'", f"FROM '{folder}/out_{at}_0.parquet'"):
                    failures.append((f"{bad} rows differ when divided", line, answer))
                continue
            if case.same_bytes and turn > 0 and at in first:
                if parts[1] != first[at]:
                    failures.append(("other bytes", line, answer))
                continue
            first.setdefault(at, parts[1])
            begin = time.time()
            try:
                bad = case.check(db, out)
            except duckdb.Error as error:
                failures.append(("reference", line, str(error)[:600]))
                continue
            STATS["against DuckDB"] += 1
            if time.time() - begin > 20:
                print(f"seed {number}: DuckDB took {time.time() - begin:.0f} s for {case.ours}", flush=True)
            if bad:
                failures.append((f"{bad} rows differ", line, answer))
    finally:
        if failures and os.environ.get("KEEP"):
            print(f"  kept {folder}", flush=True)
        else:
            shutil.rmtree(folder, ignore_errors=True)
    return number, rows, failures, dict(STATS)


def compare(options):
    begin = time.time()
    jobs = [(number, options.cases, options.plant) for number in range(options.first, options.first + options.seeds)]
    stats, failed = collections.Counter(), 0
    with multiprocessing.Pool(options.jobs) as pool:
        for number, rows, failures, counted in pool.imap_unordered(seed, jobs):
            stats.update(counted)
            failed += len(failures)
            for what, line, answer in failures[:4]:
                print(f"seed {number}, {rows} rows: {what}\n  {line}\n  {answer}", flush=True)
    for name, times in sorted(stats.items()):
        print(f"{times:8} {name}")
    print(f"{options.seeds} seeds, {failed} failures, {time.time() - begin:.0f} s")
    # Approximate values may be outside their error once in 100.
    outside = stats["about_outside"] > 0.01 * max(100, stats["about"])
    return 1 if failed or outside else 0


# DuckDB leaves the columns of a join where they are until something reads them, so its join adds
# them up. The operators always make the rows.
TIMED = {
    "total": ("total keys=0 do=sum:1;count_rows", "SELECT k, sum(v), count(*) FROM filtered GROUP BY k"),
    "join": ("join on=0-0 how=inner", "SELECT sum(k), sum(v), sum(k2), sum(w) FROM large JOIN small ON large.k = small.k2"),
    "sort": ("sort by=0a", "SELECT * FROM sorted ORDER BY k"),
    "rank": ("window keys=0 by=1a do=rank", "SELECT *, rank() OVER (PARTITION BY g ORDER BY v) FROM ranked"),
}


def timed(options):
    folder = Path(options.folder or tempfile.mkdtemp(prefix="columnar-time-"))
    db = duckdb.connect(config={"threads": 1})
    db.execute("SELECT setseed(0.5)")
    db.execute("CREATE TABLE filtered AS SELECT (random() * 1e6)::BIGINT AS k, random() * 1000 AS v FROM range(10000000)")
    db.execute("CREATE TABLE large AS SELECT (random() * 1e6)::BIGINT AS k, random() AS v FROM range(10000000)")
    db.execute("CREATE TABLE small AS SELECT i::BIGINT AS k2, random() AS w FROM range(1000000) r(i) ORDER BY hash(i)")
    db.execute("CREATE TABLE sorted AS SELECT (random() * 9e18)::BIGINT AS k, random() AS v FROM range(10000000)")
    db.execute("CREATE TABLE ranked AS SELECT (random() * 1e5)::BIGINT AS g, random() AS v FROM range(10000000)")
    files = {"total": ["filtered"], "join": ["large", "small"], "sort": ["sorted"], "rank": ["ranked"]}
    for names in files.values():
        for name in names:
            db.execute(f"COPY {name} TO '{folder}/{name}.parquet' (COMPRESSION uncompressed)")
    slow = False
    for name in options.only or TIMED:
        ours, sql = TIMED[name]
        paths = [f"{folder}/{file}.parquet" for file in files[name]]
        line = f"{ours} in={paths[0]}" + (f" with={paths[1]}" if len(paths) > 1 else "") + " repeat=1"
        ours_took, theirs = [], []
        # One after the other, so that a busy moment of the machine is not only in one of them.
        for _ in range(3):
            begin = time.perf_counter()
            # It runs the whole query and throws the rows away, as the operators do here.
            db.execute(f"EXPLAIN ANALYZE {sql}").fetchall()
            theirs.append(time.perf_counter() - begin)
            ours_took.append(float(run_lines([line], folder)[0].split()[4]))
        mine, reference = sorted(ours_took)[1], sorted(theirs)[1]
        slow |= mine > 3 * reference
        print(f"{name:6} {mine:.2f} s, DuckDB {reference:.2f} s, {mine / reference:.2f} times", flush=True)
    if not options.folder:
        shutil.rmtree(folder)
    return 1 if slow else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ways = parser.add_subparsers(dest="way", required=True)
    one = ways.add_parser("compare")
    one.add_argument("--seeds", type=int, default=100)
    one.add_argument("--first", type=int, default=1)
    one.add_argument("--cases", type=int, default=25)
    one.add_argument("--jobs", type=int, default=4)
    one.add_argument("--plant", action="store_true", help="take a row from the operators: it must fail")
    two = ways.add_parser("time")
    two.add_argument("--only", action="append", choices=list(TIMED))
    two.add_argument("--folder", help="where to leave the tables")
    options = parser.parse_args()
    sys.exit(compare(options) if options.way == "compare" else timed(options))


if __name__ == "__main__":
    main()
