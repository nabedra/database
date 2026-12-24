"""A plan of orm/contract/olap/PLAN.md as SQL of DuckDB, to compare the answers of the OLAP server with it.

Every step is a subquery with the columns c0, c1, ... and, after a sort, `place`. Numbers are compared as
numbers and texts as texts. What DuckDB does in another way than the contract says is written here in full,
such as the scale of a division.
"""
from __future__ import annotations

import base64
import json
import math
import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

RANKS = {"row_number", "rank", "dense_rank", "buckets", "previous", "next", "first", "last"}
TOTALS = {"count_rows", "count", "count_distinct", "sum", "avg", "min", "max", "percentile", "stddev", "variance",
          "correlation", "any", "all", "min_by", "max_by", "to_list"}
KINDS = {"text": "VARCHAR", "int": "BIGINT", "int32": "INTEGER", "int16": "SMALLINT", "int8": "TINYINT", "float": "DOUBLE",
         "float32": "FLOAT", "bool": "BOOLEAN", "date": "DATE", "timestamp": "TIMESTAMP", "bytes": "BLOB"}
DATES = {"yyyy": "%Y", "MM": "%m", "dd": "%d", "HH": "%H", "mm": "%M", "ss": "%S"}


def text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def split(inner: str) -> list[str]:
    parts, depth, start = [], 0, 0
    for at, each in enumerate(inner):
        depth += (each in "({") - (each in ")}")
        if each == "," and depth == 0:
            parts.append(inner[start:at].strip())
            start = at + 1
    return [*parts, inner[start:].strip()]


def kind(wire: str) -> str:
    """The type of DuckDB for one of the contract."""
    wire = wire.removesuffix("?")
    if wire.startswith("decimal"):
        return wire.upper()
    if wire.startswith("list("):
        return kind(wire[5:-1]) + "[]"
    if wire.startswith("record{"):
        fields = (each.split(":", 1) for each in split(wire[7:-1]))
        return "STRUCT(" + ", ".join(f'"{name.strip()}" {kind(each.strip())}' for name, each in fields) + ")"
    return KINDS[wire]


def pattern(java: str) -> str:
    return re.sub("yyyy|MM|dd|HH|mm|ss", lambda found: DATES[found[0]], java)


@dataclass
class Rows:
    sql: str
    columns: int
    placed: bool = False


class SQL:
    """`tables` gives the name of the table for each id."""

    def __init__(self, tables: dict[str, str]) -> None:
        self.tables = tables
        self.windowed = False

    def query(self, plan: dict[str, Any]) -> str:
        rows = self.rows(plan)
        picked = ", ".join(f"c{at}" for at in range(rows.columns))
        return f"SELECT {picked} FROM ({rows.sql})" + (" ORDER BY place" if rows.placed else "")

    def rows(self, plan: dict[str, Any]) -> Rows:
        name, columns = self.tables[plan["from"]["table"]], plan["from"]["columns"]
        picked = ", ".join(f'"{each}" AS c{at}' for at, each in enumerate(columns))
        rows = Rows(f'SELECT {picked} FROM "{name}"', len(columns))
        for step in plan["steps"]:
            rows = getattr(self, "do_" + step["do"])(rows, step)
        return rows

    # Steps

    def do_where(self, rows: Rows, step: dict[str, Any]) -> Rows:
        test = " AND ".join(f"({self.value(each)})" for each in step["all"])
        return Rows(f"SELECT * FROM ({rows.sql}) WHERE {test}", rows.columns, rows.placed)

    def do_select(self, rows: Rows, step: dict[str, Any]) -> Rows:
        columns = [each[1] for each in step["columns"]]
        made = [f"{self.value(each)} AS c{at}" for at, each in enumerate(columns)]
        if any(self.has_total(each) for each in columns):
            groups = [self.value(each) for each in columns if not self.has_total(each) and '"col"' in json.dumps(each)]
            by = f" GROUP BY {', '.join(f'({each})' for each in groups)}" if groups else ""
            return Rows(f"SELECT {', '.join(made)} FROM ({rows.sql}){by}", len(columns))
        place = [*made, "place"] if rows.placed else made
        return Rows(f"SELECT {', '.join(place)} FROM ({rows.sql})", len(columns), rows.placed)

    def do_join(self, rows: Rows, step: dict[str, Any]) -> Rows:
        right = self.rows(step["with"])
        shifted = ", ".join(f"c{at} AS c{at + rows.columns}" for at in range(right.columns))
        how, on = step["how"], self.value(step["on"])
        left_sql = f"(SELECT {', '.join(f'c{at}' for at in range(rows.columns))} FROM ({rows.sql}))"
        right_sql = f"(SELECT {shifted} FROM ({right.sql}))"
        if how in ("semi", "anti"):
            word = "EXISTS" if how == "semi" else "NOT EXISTS"
            return Rows(f"SELECT * FROM {left_sql} a WHERE {word} (SELECT 1 FROM {right_sql} b WHERE {on})", rows.columns)
        return Rows(f"SELECT * FROM {left_sql} a {how.upper()} JOIN {right_sql} b ON {on}", rows.columns + right.columns)

    def order(self, by: list[Any]) -> str:
        return ", ".join(f"{self.value(each[1])} {each[0].upper()} NULLS {'FIRST' if len(each) > 2 else 'LAST'}" for each in by)

    def do_sort(self, rows: Rows, step: dict[str, Any]) -> Rows:
        after = ", place" if rows.placed else ""
        columns = ", ".join(f"c{at}" for at in range(rows.columns))
        return Rows(f"SELECT {columns}, row_number() OVER (ORDER BY {self.order(step['by'])}{after}) AS place FROM ({rows.sql})",
                    rows.columns, True)

    def do_limit(self, rows: Rows, step: dict[str, Any]) -> Rows:
        skip, order = step.get("skip", 0), " ORDER BY place" if rows.placed else ""
        if per := step.get("per"):
            by = ", ".join(f"({self.value(each)})" for each in per)
            number = f"row_number() OVER (PARTITION BY {by}{order})"
            return Rows(f"SELECT * FROM ({rows.sql}) QUALIFY {number} > {skip} AND {number} <= {skip + step['rows']}",
                        rows.columns, rows.placed)
        return Rows(f"SELECT * FROM ({rows.sql}){order} LIMIT {step['rows']} OFFSET {skip}", rows.columns, rows.placed)

    def do_distinct(self, rows: Rows, step: dict[str, Any]) -> Rows:
        return Rows(f"SELECT DISTINCT {', '.join(f'c{at}' for at in range(rows.columns))} FROM ({rows.sql})", rows.columns)

    def do_union(self, rows: Rows, step: dict[str, Any]) -> Rows:
        other = self.rows(step["with"])
        columns = ", ".join(f"c{at}" for at in range(rows.columns))
        return Rows(f"SELECT {columns} FROM ({rows.sql}) UNION ALL SELECT {columns} FROM ({other.sql})", rows.columns)

    def do_explode(self, rows: Rows, step: dict[str, Any]) -> Rows:
        at = step["column"]
        columns = ", ".join(f"unnest(c{each}) AS c{each}" if each == at else f"c{each}" for each in range(rows.columns))
        return Rows(f"SELECT {columns} FROM ({rows.sql})", rows.columns)

    # Expressions

    def has_total(self, node: Any) -> bool:
        if not isinstance(node, list) or not node or node[0] in ("over", "text", "bytes"):
            return False
        return node[0] in TOTALS or any(self.has_total(each) for each in node[1:])

    def value(self, node: list[Any]) -> str:
        name, *rest = node
        if made := getattr(self, "of_" + name, None):
            return made(*rest)
        return self.function(name, rest)

    def of_col(self, at: int) -> str:
        return f"c{at}"

    def of_text(self, value: str) -> str:
        return text(value)

    def of_int(self, value: str) -> str:
        return f"CAST({value} AS BIGINT)"

    def of_float(self, value: float | str) -> str:
        return f"CAST('{value}' AS DOUBLE)"

    def of_decimal(self, value: str) -> str:
        whole, _, part = value.lstrip("-").partition(".")
        digits = len(whole.lstrip("0")) + len(part)
        return f"CAST('{value}' AS DECIMAL({max(digits, 1)},{len(part)}))"

    def of_bool(self, value: bool) -> str:
        return str(value).upper()

    def of_date(self, value: str) -> str:
        return f"DATE '{value}'"

    def of_timestamp(self, value: str) -> str:
        return f"TIMESTAMP '{value.rstrip('Z').replace('T', ' ')}'"

    def of_bytes(self, value: str) -> str:
        return f"from_base64('{value}')"

    def of_null(self, wire: str) -> str:
        return f"CAST(NULL AS {kind(wire)})"

    def of_over(self, total: list[Any], window: dict[str, Any]) -> str:
        parts = []
        if per := window.get("per"):
            parts.append("PARTITION BY " + ", ".join(self.value(each) for each in per))
        if order := window.get("order"):
            parts.append("ORDER BY " + self.order(order))
        if last := window.get("last"):
            parts.append(f"ROWS BETWEEN {last['rows'] - 1} PRECEDING AND CURRENT ROW" if "rows" in last else
                         f"RANGE BETWEEN INTERVAL {last['seconds']} SECOND PRECEDING AND CURRENT ROW")
        self.windowed = True
        made = f"{self.value(total)} OVER ({' '.join(parts)})"
        self.windowed = False
        return made

    def of_when(self, *parts: list[Any]) -> str:
        made = [self.value(each) for each in parts]
        cases = "".join(f" WHEN {made[at]} THEN {made[at + 1]}" for at in range(0, len(made) - 1, 2))
        return f"CASE{cases}{f' ELSE {made[-1]}' if len(made) % 2 else ''} END"

    def of_is_in(self, one: list[Any], *others: list[Any]) -> str:
        return f"({self.value(one)} IN ({', '.join(self.value(each) for each in others)}))"

    def function(self, name: str, rest: list[Any]) -> str:
        options = rest.pop() if rest and isinstance(rest[-1], dict) else {}
        a = [self.value(each) if isinstance(each, list) else each for each in rest]
        signs = {"add": "+", "sub": "-", "mul": "*", "eq": "=", "ne": "<>", "lt": "<", "le": "<=", "gt": ">", "ge": ">=",
                 "and": "AND", "or": "OR", "same_as": "IS NOT DISTINCT FROM", "mod": "%"}
        if name in signs:
            return f"({a[0]} {signs[name]} {a[1]})"
        same = {"lower", "upper", "trim", "length", "contains", "starts_with", "ends_with", "abs", "sqrt", "pow", "exp", "sin",
                "cos", "tan", "atan2", "greatest", "least", "replace", "concat", "repeat", "reverse", "sha256", "year", "quarter",
                "month", "week", "day", "hour", "minute", "last_day", "count", "sum", "avg", "min", "max",
                "row_number", "rank", "dense_rank"}
        if name == "list_contains":
            # Nobody knows when no item is the value and one is empty, as in PySpark. DuckDB says that it isn't there.
            return f"CASE WHEN {a[1]} IS NULL THEN NULL WHEN list_contains({a[0]}, {a[1]}) THEN true WHEN list_count({a[0]}) = len({a[0]}) THEN false END"
        if name in same:
            called = {"concat": "concat"}.get(name, name)
            if name == "concat":
                return "(" + " || ".join(a) + ")"
            return f"{called}({', '.join(a)})"
        safe = "TRY_CAST" if options.get("errors") == "null" else "CAST"
        match name, a:
            case "div", [x, y]:
                return f"(CAST({x} AS DOUBLE) / {y})"
            case "floordiv", [x, y]:
                return f"({x} // {y})"
            case "neg", [x]:
                return f"(-{x})"
            case "not", [x]:
                return f"(NOT {x})"
            case "round", [x]:
                return f"round({x}, {options.get('digits', 0)})"
            case ("floor" | "ceil" | "sign") as same_name, [x]:
                return f"CAST({same_name}({x}) AS BIGINT)"
            case ("ln" | "log10" | "log2") as same_name, [x]:
                return f"CASE WHEN {x} > 0 THEN {same_name}({x}) END"
            case "between", [x, low, high]:
                return f"({x} BETWEEN {low} AND {high})"
            case "is_null", [x]:
                return f"({x} IS NULL)"
            case "fill_null", [x, y]:
                return f"coalesce({x}, {y})"
            case "null_if", [x, y]:
                return f"nullif({x}, {y})"
            case "title", [x]:
                return (f"array_to_string(list_transform(string_split({x}, ' '), lambda w: upper(w[1]) || lower(w[2:])), ' ')")
            case "trim_start", [x]:
                return f"ltrim({x})"
            case "trim_end", [x]:
                return f"rtrim({x})"
            case "find", [x, y]:
                return f"(instr({x}, {y}) - 1)"
            case "matches", [x, y]:
                return f"regexp_matches({x}, {text(y)})"
            case "extract", [x, y]:
                group = options.get("group", 1 if re.compile(y).groups else 0)
                return f"CASE WHEN regexp_matches({x}, {text(y)}) THEN regexp_extract({x}, {text(y)}, {group}) END"
            case "replace_matches", [x, y, new]:
                return f"regexp_replace({x}, {text(y)}, {text(new)}, 'g')"
            case "slice", [x, start, *size]:
                return f"substring({x}, {start} + 1{''.join(', ' + each for each in size)})"
            case "split", [x, y]:
                return f"string_split({x}, {y})"
            case ("pad_start" | "pad_end"), [x, size, *fill]:
                return f"{'lpad' if name == 'pad_start' else 'rpad'}({x}, CAST({size} AS INTEGER), {fill[0] if fill else text(' ')})"
            case "trunc", [x, unit]:
                return f"CAST(date_trunc({text(unit)}, {x}) AS DATE)"
            case "trunc_time", [x, unit]:
                return f"date_trunc({text(unit)}, {x})"
            case "weekday", [x]:
                return f"isodow({x})"
            case "day_of_year", [x]:
                return f"dayofyear({x})"
            case "second", [x]:
                return f"second({x})"
            case "add_days", [x, y]:
                return self.keeps(rest[0], f"({x} + to_days(CAST({y} AS INTEGER)))")
            case "add_months", [x, y]:
                return self.keeps(rest[0], f"({x} + to_months(CAST({y} AS INTEGER)))")
            case "add_seconds", [x, y]:
                return f"({x} + to_seconds({y}))"
            case "days_until", [x, y]:
                return f"date_diff('day', {x}, {y})"
            case "months_until", [x, y]:
                return f"date_sub('month', {x}, {y})"
            case "seconds_until", [x, y]:
                return f"date_sub('second', {x}, {y})"
            case "format", [x, y]:
                return f"strftime({x}, {text(pattern(y))})"
            case "in_zone", [x, zone]:
                return f"(({x} AT TIME ZONE 'UTC') AT TIME ZONE {text(zone)})"
            case "to_text", [x]:
                return f"CAST({x} AS VARCHAR)"
            case "to_int", [x]:
                return f"{safe}({x} AS BIGINT)"
            case "to_float", [x]:
                return f"{safe}({x} AS DOUBLE)"
            case "to_decimal", [x, digits, scale]:
                return f"{safe}({x} AS DECIMAL({digits},{scale}))"
            case "to_bool", [x]:
                return f"{safe}({x} AS BOOLEAN)"
            case ("to_date" | "to_timestamp") as to, [x]:
                made = "DATE" if to == "to_date" else "TIMESTAMP"
                if form := options.get("pattern"):
                    return f"CAST({'try_' if safe == 'TRY_CAST' else ''}strptime({x}, {text(pattern(form))}) AS {made})"
                if to == "to_timestamp":  # An int is the seconds since 1970.
                    return f"{self.moment(rest[0], x, safe)}"
                return f"{safe}({x} AS {made})"
            case "list_length", [x]:
                return f"len({x})"
            case "list_get", [x, y]:
                return f"{x}[{y} + 1]"
            case "field", [x, field]:
                return f"struct_extract({x}, {text(field)})"
            case "count_rows", []:
                return "count(*)"
            case "count_distinct", [x]:
                return f"count(DISTINCT {x})"
            case "count_distinct", several:
                whole = " AND ".join(f"{each} IS NOT NULL" for each in several)
                return f"count(DISTINCT CASE WHEN {whole} THEN row({', '.join(several)}) END)"
            case "percentile", [x, part]:
                # Between an infinity and another number is what PySpark works out, low + (high - low) * part. DuckDB's own
                # answer is right when both are finite.
                usual = f"quantile_cont(CAST({x} AS DOUBLE), {part})"
                if self.windowed:
                    return usual
                at = f"((len(l.all) - 1) * {part})"
                low, high = (f"l.all[CAST({which}({at}) AS BIGINT) + 1]" for which in ("floor", "ceil"))
                return (f"list_transform([{{'all': list(CAST({x} AS DOUBLE) ORDER BY {x}) FILTER ({x} IS NOT NULL), 'usual': {usual}}}], "
                        f"lambda l: CASE WHEN isfinite({low}) AND isfinite({high}) OR {low} = {high} OR {at} = floor({at}) "
                        f"THEN l.usual ELSE {low} + ({high} - {low}) * ({at} - floor({at})) END)[1]")
            case "stddev", [x]:
                return f"stddev_samp({x})"
            case "variance", [x]:
                return f"var_samp({x})"
            case "correlation", [x, y]:
                # Empty when a column never changes, as in PySpark. DuckDB gives NaN.
                still = " OR ".join(f"isfinite(min({one}) FILTER ({other} IS NOT NULL)) AND min({one}) FILTER ({other} IS NOT NULL) "
                                    f"= max({one}) FILTER ({other} IS NOT NULL)" for one, other in ((x, y), (y, x)))
                return f"CASE WHEN NOT ({still}) THEN corr({x}, {y}) END"
            case "any", [x]:
                return f"bool_or({x})"
            case "all", [x]:
                return f"bool_and({x})"
            case ("min_by" | "max_by") as by, [x, y]:
                return f"arg_{by[:3]}_null({x}, {y})"
            case "to_list", [x]:
                return f"coalesce(list({x}) FILTER ({x} IS NOT NULL), [])"
            case "buckets", [x]:
                return f"ntile({x})"
            case ("previous" | "next"), [x]:
                default = f", {self.value(options['default'])}" if "default" in options else ""
                return f"{'lag' if name == 'previous' else 'lead'}({x}, {options.get('offset', 1)}{default})"
            case "first", [x]:
                return f"first_value({x})"
            case "last", [x]:
                return f"last_value({x})"
        raise NotImplementedError(f"{name} {rest}")

    def keeps(self, _: list[Any], made: str) -> str:
        """A date plus some days is a timestamp in DuckDB. They compare the same."""
        return made

    def moment(self, node: list[Any], made: str, safe: str) -> str:
        return f"(CASE WHEN typeof({made}) = 'BIGINT' THEN make_timestamp({safe}({made} AS BIGINT) * 1000000) ELSE {safe}({made} AS TIMESTAMP) END)" \
            if node[0] == "int" or node[0] == "col" else f"{safe}({made} AS TIMESTAMP)"


# Comparing answers

def plain(value: Any) -> Any:
    """The same form for a value of the server and one of DuckDB."""
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo is None else value.astimezone(timezone.utc).replace(tzinfo=None)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, list | tuple):
        return sorted((plain(each) for each in value), key=order_of)
    if isinstance(value, dict):
        return {name: plain(each) for name, each in value.items()}
    if hasattr(value, "__table__") or hasattr(value, "_fields") or hasattr(value, "keys"):
        return {name: plain(each) for name, each in dict(value).items()}
    return value


def order_of(value: Any, digits: int = 6) -> tuple[Any, ...]:
    if value is None:
        return (0,)
    if isinstance(value, bool):
        return (1, value)
    if isinstance(value, int | float | Decimal):
        number = float(value)
        return (3,) if math.isnan(number) else (2, float(f"{number:.{digits}g}"))
    return (4, json.dumps(value, default=str, sort_keys=True))


def close(mine: Any, right: Any, scale: int = 9) -> bool:
    """Whether they are the same, but for the last digits of a float or of the scale of a decimal."""
    if isinstance(mine, bool) or isinstance(right, bool) or mine is None or right is None:
        return mine is right or mine == right
    if isinstance(mine, int | float | Decimal) and isinstance(right, int | float | Decimal):
        if isinstance(mine, int | Decimal) and isinstance(right, int | Decimal):
            return abs(Decimal(mine) - Decimal(right)) <= Decimal(10) ** -scale
        one, other = float(mine), float(right)
        if math.isnan(one) or math.isnan(other):
            return math.isnan(one) and math.isnan(other)
        return math.isclose(one, other, rel_tol=1e-9, abs_tol=max(10.0 ** -scale, 1e-9))
    if isinstance(mine, list) and isinstance(right, list):
        return len(mine) == len(right) and all(close(a, b, scale) for a, b in zip(mine, right))
    if isinstance(mine, dict) and isinstance(right, dict):
        return mine.keys() == right.keys() and all(close(each, right[name], scale) for name, each in mine.items())
    return type(mine) is type(right) and mine == right


def scale_of(wire: str) -> int:
    found = re.match(r"decimal\(\d+,\s*(\d+)\)", wire)
    return int(found[1]) if found else 9


def difference(mine: list[tuple[Any, ...]], right: list[tuple[Any, ...]], kinds: list[str],
               ordered: bool = False) -> str | None:
    """Says how two answers differ, or None. Without an order, the rows can come in any."""
    if len(mine) != len(right):
        return f"{len(mine)} rows instead of {len(right)}"
    mine, right = [tuple(map(plain, row)) for row in mine], [tuple(map(plain, row)) for row in right]
    if not ordered:
        # The last digits of a calculated float can differ, so they only decide between rows that are
        # the same without them, such as two stored values that are very close.
        key = lambda row: (tuple(map(order_of, row)), tuple(order_of(each, 17) for each in row))  # noqa: E731
        mine, right = sorted(mine, key=key), sorted(right, key=key)
    scales = [scale_of(each) for each in kinds]
    for at, (one, other) in enumerate(zip(mine, right)):
        for column, (a, b) in enumerate(zip(one, other)):
            if not close(a, b, scales[column]):
                return f"row {at}, column {column} ({kinds[column]}): {a!r} instead of {b!r}\n    mine  {one}\n    right {other}"
    return None
