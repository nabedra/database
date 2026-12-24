"""Totals, ranks and the rows that they look at, written three ways.

A total is written with a place for its window, so that the same text is a total of a group and a total
over other rows. exact is how the references give the values that a float total is worked out from, to
work it out again without rounding when the two references don't agree with us.
"""
from __future__ import annotations

from decimal import Decimal

from data import BOOL, F64, I64, LIST, DEC, T
from expr import E, NUM, ORDERED, SCALAR, bound_of, fitted, lit, spark_text

TOTALS = ("count_rows", "count", "count_distinct", "sum", "avg", "min", "max", "percentile", "stddev", "variance",
          "correlation", "any", "all", "min_by", "max_by", "to_list")
RANKS = ("row_number", "rank", "dense_rank", "buckets", "previous", "next", "first", "last")
# Those whose answer depends on the order of rows that are equal in the order of the window.
TIES = frozenset(("row_number", "buckets", "previous", "next", "first", "last"))


class Total:
    """One total before its window. duck and spark take the texts of the parts and of the window."""

    def __init__(self, op, t, kids, orm, duck, spark, *, bound=None, flags=(), error=None, exact=None):
        self.op, self.t, self.kids, self.orm, self.duck, self.spark = op, t, tuple(kids), orm, duck, spark
        self.bound, self.flags, self.error, self.exact = bound, frozenset(flags), error, exact

    def alone(self):
        """As a total of a group."""
        return E(self.op, self.t, self.kids, self.orm, lambda x: self.duck(x, ""), lambda x: self.spark(x, ""),
                 bound=self.bound, flags=self.flags, exact=self._exact(""))

    def _exact(self, window):
        if self.exact is None:
            return None
        how, listed = self.exact
        kids = self.kids
        return how, lambda x: listed(x, window), kids


def _plain(name):
    return lambda x, o: f"{name}({', '.join(x)}){o}"


def make(fn, g, rows, window=False):
    """The total fn over the columns of g, or None. rows is about how many rows it adds."""
    rng = g.rng
    if fn == "count_rows":
        return Total(fn, I64, (), lambda x: "count()", lambda x, o: f"count(*){o}", lambda x, o: f"count(*){o}",
                     bound=rows)
    if fn == "count":
        a = g.arg(SCALAR, flags=("unordered",))
        if a is None:
            return None
        return Total(fn, I64, (a,), lambda x: f"{x[0]}.count()", _plain("count"), _plain("count"), bound=rows)
    if fn == "count_distinct":
        parts = [g.arg(ORDERED if rng.random() < 0.9 else SCALAR)]
        if rng.random() < 0.3:
            parts.append(g.arg(ORDERED))
        if any(p is None for p in parts):
            return None
        error = rng.choice([0.01, 0.05]) if rng.random() < 0.08 and not window else None
        more = ([f"error={error}"] if error else [])

        def orm(x):
            return f"{x[0]}.count_distinct({', '.join(x[1:] + more)})"

        def whole(x, make):
            # PySpark counts the rows where none of them is empty.
            nulls = " OR ".join(f"{p} IS NULL" for p in x)
            return f"CASE WHEN {nulls} THEN NULL ELSE {make}({', '.join(x)}) END"

        def duck(x, o):
            return f"count(DISTINCT {x[0] if len(x) == 1 else whole(x, 'row')}){o}"

        def spark(x, o):
            if not o:
                return f"count(DISTINCT {', '.join(x)})"
            # PySpark has no distinct count over a window, so its set of the values is measured.
            if len(x) == 1:
                return f"CAST(size(collect_set({x[0]}){o}) AS BIGINT)"
            # array_distinct compares every record with every other, once for every row. Over a whole group
            # that does not end for some thousand rows, and collect_set, which hashes, gives the same count.
            if "ORDER BY" not in o:
                return f"CAST(size(collect_set({whole(x, 'struct')}){o}) AS BIGINT)"
            return f"CAST(size(array_distinct(collect_list({whole(x, 'struct')}){o})) AS BIGINT)"

        return Total(fn, I64, parts, orm, duck, spark, bound=rows, flags=("approx",) if error else (), error=error)
    if fn in ("sum", "avg"):
        a = g.arg(NUM, p=0.2)
        if a is None:
            return None
        t = a.t
        bound = None
        if a.t.kind == "int":
            bound = bound_of(a) * max(rows, 1)
            if fn == "sum" and bound >= 2**62 and not g.risky:
                return None
        if a.t.kind == "dec":
            bound = bound_of(a) * max(rows, 1)
            if bound >= Decimal(10) ** (38 - a.t.s) and not g.risky:
                return None
        if fn == "sum":
            t = I64 if a.t.kind == "int" else DEC(38, a.t.s) if a.t.kind == "dec" else F64
        elif a.t.kind == "dec":
            t = fitted(min(a.t.p + 4, 38), min(a.t.s + 4, 38))
            bound = bound_of(a)
        else:
            t = F64
            bound = None
        flags = ("floatagg",) if t == F64 else ()
        return Total(fn, t, (a,), lambda x: f"{x[0]}.{fn}()", _plain(fn), _plain(fn), bound=bound, flags=flags,
                     exact=(fn, lambda x, o: f"list({x[0]}){o}") if flags else None)
    if fn in ("min", "max"):
        a = g.arg(ORDERED if rng.random() < 0.92 else SCALAR, p=0.2)
        if a is None:
            return None
        return Total(fn, a.t, (a,), lambda x: f"{x[0]}.{fn}()", _plain(fn), _plain(fn), bound=a.bound)
    if fn == "percentile":
        a = g.arg(NUM, p=0.2, accept=lambda e: e.t.kind != "dec" or e.t.p <= 18)
        if a is None:
            return None
        part = rng.choice([0.0, 0.25, 0.5, 0.5, 0.75, 0.9, 0.99, 1.0, 0.333])
        error = rng.choice([0.01, 0.05]) if rng.random() < 0.1 and not window else None
        t = fitted(min(a.t.p + 4, 38), min(a.t.s + 4, 38)) if a.t.kind == "dec" else F64
        said = f"{part}" + (f", error={error}" if error else "")
        return Total(fn, t, (a,), lambda x: f"{x[0]}.percentile({said})",
                     lambda x, o: f"quantile_cont({x[0]}, {part}){o}", lambda x, o: f"percentile({x[0]}, {part}){o}",
                     flags=("approx",) if error else ("inexact",), error=error, bound=a.bound,
                     exact=("percentile", lambda x, o: f"list({x[0]}){o}") if error else None)
    if fn in ("stddev", "variance", "correlation"):
        parts = [g.arg(NUM, p=0.2)]
        if fn == "correlation":
            parts.append(g.arg(NUM, p=0.2))
        if any(p is None for p in parts):
            return None
        name = {"stddev": "stddev_samp", "variance": "var_samp", "correlation": "corr"}[fn]

        def cast(x):
            return [f"CAST({p} AS DOUBLE)" for p in x]

        def listed(x, o):
            return f"list({x[0]}){o}" if len(x) == 1 else f"list(row({x[0]}, {x[1]})){o}"

        return Total(fn, F64, parts, lambda x: f"{x[0]}.{fn}({', '.join(x[1:])})",
                     lambda x, o: f"{name}({', '.join(cast(x))}){o}", lambda x, o: f"{name}({', '.join(x)}){o}",
                     flags=("floatagg",), exact=(fn, listed))
    if fn in ("any", "all"):
        a = g.condition()
        if a is None:
            return None
        name = {"any": "bool_or", "all": "bool_and"}[fn]
        return Total(fn, BOOL, (a,), lambda x: f"{x[0]}.{fn}()", _plain(name), _plain(name))
    if fn in ("min_by", "max_by"):
        a = g.arg(SCALAR, p=0.2)
        if a is None:
            return None
        # The other column has to say which row, so it is the key, or the value itself.
        by = g.key() if g.key is not None else None
        if by is None:
            by = a if a.t.kind in ORDERED else None
        if by is None:
            return None
        duck = "arg_min_null" if fn == "min_by" else "arg_max_null"
        return Total(fn, a.t, (a, by), lambda x: f"{x[0]}.{fn}({x[1]})",
                     lambda x, o: f"{duck}({x[0]}, {x[1]}) FILTER (WHERE {x[1]} IS NOT NULL){o}",
                     lambda x, o: f"{fn}({x[0]}, {x[1]}){o}", bound=a.bound)
    if fn == "to_list":
        a = g.arg(tuple(k for k in ORDERED), p=0.2)
        if a is None:
            return None
        return Total(fn, LIST(a.t), (a,), lambda x: f"{x[0]}.to_list()",
                     lambda x, o: f"coalesce(list({x[0]}) FILTER (WHERE {x[0]} IS NOT NULL){o}, [])",
                     lambda x, o: f"collect_list({x[0]}){o}", flags=("unordered",))
    raise AssertionError(fn)


def rank(fn, g, rows):
    """A function that only exists over other rows."""
    rng = g.rng
    if fn in ("row_number", "rank", "dense_rank"):
        # PySpark numbers rows with 32 bits, and an int of the ORM has 64.
        return Total(fn, I64, (), lambda x: f"{fn}()", lambda x, o: f"{fn}(){o}",
                     lambda x, o: f"CAST({fn}(){o} AS BIGINT)", bound=rows)
    if fn == "buckets":
        n = rng.choice([1, 2, 3, 4, 10, 1000])
        return Total(fn, I64, (), lambda x: f"buckets({n})", lambda x, o: f"ntile({n}){o}",
                     lambda x, o: f"CAST(ntile({n}){o} AS BIGINT)", bound=n)
    a = g.arg(SCALAR, p=0.15)
    if a is None:
        return None
    if fn in ("previous", "next"):
        offset = rng.choice([1, 1, 1, 2, 5])
        default = None
        # A value in the ORM is an int or a float of 64 bits, and a default has the type of the column.
        if rng.random() < 0.3 and a.t.kind not in ("list", "rec") and (a.t.kind not in ("int", "float")
                                                                       or a.t.bits == 64):
            default = g.value(a.t, near=True)
            if default.t.kind != a.t.kind or a.t.kind == "dec" and (
                    default.t.s > a.t.s or default.t.p - default.t.s > a.t.p - a.t.s):
                default = None
        name = {"previous": "lag", "next": "lead"}[fn]
        said = ([str(offset)] if offset != 1 or rng.random() < 0.3 else [])
        if default is not None:
            said.append(f"default={default.orm}")
        kids = (a,) + ((default,) if default is not None else ())
        write = (lambda x, o: f"{name}({x[0]}, {offset}, {x[1]}){o}") if default is not None \
            else (lambda x, o: f"{name}({x[0]}, {offset}){o}")
        return Total(fn, a.t, kids, lambda x: f"{x[0]}.{fn}({', '.join(said)})", write, write, bound=a.bound)
    return Total(fn, a.t, (a,), lambda x: f"{x[0]}.{fn}()", lambda x, o: f"{fn}_value({x[0]}){o}",
                 lambda x, o: f"{fn}({x[0]}){o}", bound=a.bound)


def over(total, per, order, last):
    """The total over the rows with the same per, in the order of order.

    order is a list of (expression, descending, nulls first). last is None, ("rows", n) or ("seconds", n).
    """
    count, pers = len(total.kids), len(per)
    kids = (*total.kids, *per, *(e for e, _, _ in order))

    def orm(x):
        parts = x[count:count + pers]
        keys = []
        for text, (_, desc, first) in zip(x[count + pers:], order, strict=True):
            if desc:
                text += ".desc(nulls_first=True)" if first else ".desc()"
            elif first:
                text += ".asc(nulls_first=True)"
            keys.append(text)
        args = list(parts)
        if keys:
            args.append(f"order_by=[{', '.join(keys)}]")
        if last:
            unit, n = last
            args.append(f"last={n}" if unit == "rows" else f"last=timedelta(seconds={n})")
        return f"{total.orm(x[:count])}.over({', '.join(args)})"

    def window(x, spark):
        clauses = []
        if pers:
            clauses.append("PARTITION BY " + ", ".join(x[count:count + pers]))
        if order:
            clauses.append("ORDER BY " + ", ".join(
                f"{text} {'DESC' if desc else 'ASC'} NULLS {'FIRST' if first else 'LAST'}"
                for text, (_, desc, first) in zip(x[count + pers:], order, strict=True)))
        if last:
            unit, n = last
            if unit == "rows":
                clauses.append(f"ROWS BETWEEN {n - 1} PRECEDING AND CURRENT ROW")
            else:
                dated = order[0][0].t.kind == "date"
                if dated:
                    span = f"INTERVAL '{n // 86400}' DAY"
                elif spark:
                    span = f"INTERVAL '{n}' SECOND"
                else:
                    span = f"INTERVAL {n} SECOND"
                clauses.append(f"RANGE BETWEEN {span} PRECEDING AND CURRENT ROW")
        return " OVER (" + " ".join(clauses) + ")"

    def duck(x):
        return total.duck(x[:count], window(x, False))

    def spark(x):
        return total.spark(x[:count], window(x, True))

    exact = None
    if total.exact is not None:
        how, listed = total.exact
        exact = how, lambda x: listed(x[:count], window(x, False)), kids
    return E(total.op, total.t, kids, orm, duck, spark, bound=total.bound, flags=total.flags, exact=exact)
