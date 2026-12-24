"""Rows to and from the wire, one column at a time."""
from __future__ import annotations

import base64
from math import isfinite
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal
from functools import lru_cache
import gc
from itertools import repeat
import re
from typing import TYPE_CHECKING, Any, cast

from ._functions import suggest
from ._types import PHRASES, WHOLE_TEXT, Type, half_text, parse, shown, timestamp_text
from .errors import NabedraError, ProtocolError, ValidationError
from .models import Model, Row

if TYPE_CHECKING:
    import pandas
    import polars
    import pyarrow

    from ._plan import Slot
    from .query import _Steps

_DIGITS = re.compile(r"0|[1-9][0-9]*")
_LIMITS = {bits: (-(2 ** (bits - 1)), 2 ** (bits - 1) - 1) for bits in (64, 32, 16, 8)}
# How many rows of a column are turned before other work can go on. It takes up to about 4 ms.
_TURN_ROWS = 1000


# Sending

def encoded(name: str, kind: Type, empty: bool, values: Sequence[object], before: int = 0) -> list[object]:
    """One column as JSON values, or a part of it with this many rows before. An error names the column and the row."""
    present = values
    if None in values if kind.kind in ("text", "int", "bool") else any(value is None for value in values):
        if not empty:
            raise ValidationError(f'"{name}" can\'t be empty in row {_place(values, None, before)}. Give it a value, or write '
                                  f"{name}: Column[... | None] in the model.")
        present = [value for value in values if value is not None]
    family = kind.kind
    seen = set(map(type, present))
    plain: list[object]
    if family in ("text", "bool"):
        _only(name, kind, seen, str if family == "text" else bool, present, before)
        half = half_text(cast("list[str]", present)) if family == "text" else None
        if half is not None:
            raise ValidationError(f'"{name}" has a text with half a character in it in row {_place(values, half, before)}, which '
                                  f"can't be saved. {WHOLE_TEXT}")
        return list(values)
    if family == "int":
        _only(name, kind, seen, int, present, before)
        low, high = _LIMITS[kind.bits]
        if present and not (low <= min(present) and max(present) <= high):  # type: ignore[type-var]
            raise ValidationError(f'"{name}" has a number that doesn\'t fit in {kind.bits} bits.')
        return list(values)
    if family == "float":
        if seen <= {float, int}:
            numbers = cast("list[float]", present)
            plain = [value if value - value == 0 else _odd_float(value) for value in numbers]
            return _spread(values, plain)
        _only(name, kind, seen, float, present, before)
    convert = _ENCODERS.get(family)
    if convert is None:
        plain = [_nested(name, kind, value) for value in present]
    else:
        python, make = convert
        if family == "decimal" and int in seen:
            present = [Decimal(value) if type(value) is int else value for value in present]
            seen = set(map(type, present))
        _only(name, kind, seen, python, present, before)
        plain = [make(name, kind, value) for value in present]
    return _spread(values, plain)


def _spread(values: Sequence[object], plain: list[object]) -> list[object]:
    if len(plain) == len(values):
        return plain
    rest = iter(plain)
    return [None if value is None else next(rest) for value in values]


def _place(values: Sequence[object], wrong: object, before: int) -> int:
    return next(at for at, value in enumerate(values, before + 1) if value is wrong)


def _only(name: str, kind: Type, seen: set[type], wanted: type, values: Sequence[object], before: int) -> None:
    if seen <= {wanted} or all(issubclass(each, wanted) and each is not bool and not (wanted is date and
                                                                                     issubclass(each, datetime))
                               for each in seen):
        return
    odd = next(value for value in values if type(value) is not wanted)
    value = shown(odd) if isinstance(odd, str | int | float | Decimal | date) else type(odd).__name__
    raise ValidationError(f'"{name}" is {PHRASES[kind.kind]}, and row {_place(values, odd, before)} has {value} '
                          f"({type(odd).__name__}). Give it a {wanted.__name__}.")


def _odd_float(value: float) -> str:
    return "NaN" if value != value else "Infinity" if value > 0 else "-Infinity"


def _decimal(name: str, kind: Type, value: Decimal) -> str:
    text = f"{value:f}"
    if not value.is_finite():
        raise ValidationError(f'"{name}" is a decimal, which can\'t hold {text}.')
    whole, _, fraction = text.lstrip("-").partition(".")
    if len(fraction.rstrip("0")) > kind.scale or len(whole.lstrip("0")) > kind.digits - kind.scale:
        raise ValidationError(f'"{name}" is {kind.wire}, and {text} doesn\'t fit. Round it, or write '
                              f"{name}: Column[Decimal] = column(digits=..., scale=...) before you create the table.")
    return text


def _timestamp(name: str, kind: Type, value: datetime) -> str:
    if value.tzinfo is None:
        raise ValidationError(f'"{name}" has {value.isoformat()} without a time zone, so it could be several moments. '
                              "Write datetime(..., tzinfo=timezone.utc).")
    return timestamp_text(value)


_ENCODERS: dict[str, tuple[type, Callable[[str, Type, Any], object]]] = {
    "decimal": (Decimal, _decimal),
    "date": (date, lambda name, kind, value: value.isoformat()),
    "timestamp": (datetime, _timestamp),
    "bytes": (bytes, lambda name, kind, value: base64.b64encode(value).decode("ascii")),
}


def _nested(name: str, kind: Type, value: object) -> object:
    if kind.kind == "list" and kind.item is not None:
        if not isinstance(value, list | tuple):
            raise ValidationError(f'"{name}" is a list, and one row has {type(value).__name__}. Give it a list.')
        return encoded(f"an item of {name}", kind.item[0], kind.item[1], value)
    # Any other object also has its own fields in __dict__, but nobody said that they are those of the record.
    fields = value if isinstance(value, Mapping) else value.__dict__ if isinstance(value, Model | Row) else None
    if fields is None:
        raise ValidationError(f'"{name}" is a record, and one row has {type(value).__name__}. Give it a model or a dict.')
    known = [field for field, _, _ in kind.fields]
    if not fields.keys() <= set(known):
        odd = next(field for field in fields if field not in known)
        raise ValidationError(f'"{name}" has no field "{odd}". {suggest(str(odd), known, "It has")}')
    return {field: encoded(f"{name}.{field}", inner, empty, (fields.get(field),))[0]
            for field, inner, empty in kind.fields}


def columns_of(rows: Iterable[object], shape: type[object],
               slots: Sequence[Slot]) -> Generator[None, None, tuple[list[str], list[list[object]]]]:
    """Turn models, rows or dicts into wire columns. It yields where other work can go on."""
    names = [slot.name for slot in slots]
    known = frozenset(names)
    kept: list[Mapping[str, object]] = []
    for at, row in enumerate(rows, 1):
        if at % _TURN_ROWS == 0:
            yield
        fields = row if isinstance(row, Mapping) else row.__dict__ if isinstance(row, Model | Row) else None
        if fields is None or issubclass(shape, Model) and not isinstance(row, shape):
            wanted = f"{shape.__name__}(...)" if issubclass(shape, Model) else "a dict"
            raise ValidationError(f"insert takes {wanted}, not {type(row).__name__}.")
        if not fields.keys() <= known:
            odd = next(name for name in fields if name not in known)
            raise ValidationError(f'The table has no column "{odd}". It has: {", ".join(names)}.')
        kept.append(fields)
    present = [slot for slot in slots if slot.empty is None or any(slot.name in fields for fields in kept)]
    values = []
    for slot in present:
        column: list[object] = []
        for at in range(0, len(kept), _TURN_ROWS):
            yield
            part = [fields.get(slot.name) for fields in kept[at:at + _TURN_ROWS]]
            column += encoded(slot.name, slot.type, slot.empty is not None, part, at)
        values.append(column)
    return [slot.name for slot in present], values


# Receiving

def _bad(what: str) -> ProtocolError:
    return ProtocolError(f"The server sent {what}")


def decoded(kind: Type, empty: bool, values: object, like: Type | None = None) -> list[Any]:
    """One column of JSON values as Python values, checked. like has the models of its records."""
    if type(values) is not list:
        raise _bad("a column that is not a list")
    family = kind.kind
    holes = None in values
    if holes and not empty:
        raise _bad("an empty value in a column that can't have one")
    present = [value for value in values if value is not None] if holes else values
    seen = set(map(type, present))
    made: list[Any]
    try:
        if family == "int":
            low, high = _LIMITS[kind.bits]
            if not seen <= {int} or present and not (low <= min(present) and max(present) <= high):
                raise ValueError
            return values
        if family == "text" or family == "bool":
            if not seen <= {str if family == "text" else bool}:
                raise ValueError
            return values
        if family == "float":
            if not seen <= {float, int, str} or not {value for value in present if type(value) is str} <= {
                    "NaN", "Infinity", "-Infinity"}:
                raise ValueError
            # The odd ones come as text, so a number that isn't finite was too large.
            if not all(map(isfinite, present if str not in seen else [each for each in present if type(each) is not str])):
                raise ValueError
            made = present if seen <= {float} else list(map(float, present))
        elif family in ("list", "record"):
            made = _decoded_nested(kind, present, like)
        else:
            if not seen <= {str}:
                raise ValueError
            made = list(map(_DECODERS[family], present))
    except (ValueError, ArithmeticError):
        raise _bad(f"a value that is not {kind.wire}") from None
    if holes:
        rest = iter(made)
        made = [None if value is None else next(rest) for value in values]
    return made


def _exact_decimal(text: str) -> Decimal:
    value = Decimal(text)
    if not value.is_finite():
        raise ValueError
    return value


def _moment(text: str) -> datetime:
    value = datetime.fromisoformat(text)
    if value.tzinfo is None:
        raise ValueError
    return value


_DECODERS: dict[str, Callable[[str], object]] = {
    "decimal": _exact_decimal, "date": date.fromisoformat, "timestamp": _moment,
    "bytes": lambda text: base64.b64decode(text, validate=True),
}


def _decoded_nested(kind: Type, values: list[Any], like: Type | None) -> list[Any]:
    if kind.item is not None:
        if any(type(value) is not list for value in values):
            raise ValueError
        flat = decoded(kind.item[0], kind.item[1], [item for value in values for item in value],
                       like.item[0] if like is not None and like.item is not None else None)
        made, at = [], 0
        for value in values:
            made.append(flat[at:at + len(value)])
            at += len(value)
        return made
    names = [name for name, _, _ in kind.fields]
    if any(type(value) is not dict or value.keys() - names for value in values):
        raise ValueError
    inner = {name: each for name, each, _ in like.fields} if like is not None else {}
    parts = [decoded(each, empty, [value.get(name) for value in values], inner.get(name))
             for name, each, empty in kind.fields]
    model = like.model if like is not None else None
    if model is None or list(model.__columns__) != names:
        return [dict(zip(names, row, strict=True)) for row in zip(*parts, strict=True)]
    return objects(model, names, parts, len(values))


@lru_cache(maxsize=256)
def _maker(names: tuple[str, ...]) -> Callable[..., list[Any]]:
    """A function that makes the objects of one shape. Written out for its columns, it takes a third of the time."""
    each = ", ".join(f"v{at}" for at in range(len(names)))
    fields = ", ".join(f"{name!r}: v{at}" for at, name in enumerate(names))
    code = (f"def make(kind, columns, new, put):\n made = []\n add = made.append\n"
            f" for {each}, in zip(*columns, strict=True):\n"
            f"  row = new(kind)\n  put(row, {{{fields}}})\n  add(row)\n return made\n")
    space: dict[str, Any] = {}
    exec(code, space)  # noqa: S102 - the names are quoted with repr()
    return space["make"]  # type: ignore[no-any-return]


def objects(kind: type[object], names: Sequence[str], columns: Sequence[list[Any]], count: int) -> list[Any]:
    if not names:
        return [kind.__new__(kind) for _ in repeat(None, count)]
    put = kind.__dict__.get("__dict__") or _holder(kind)
    make = _maker(tuple(names))
    # New rows are never garbage, and looking for it among them takes longer than making them.
    collecting = gc.isenabled()
    gc.disable()
    try:
        return make(kind, columns, object.__new__, put.__set__)
    finally:
        if collecting:
            gc.enable()


def _holder(kind: type[object]) -> Any:
    for base in kind.__mro__:
        found = base.__dict__.get("__dict__")
        if found is not None:
            return found
    raise TypeError(kind)


def page_columns(data: object, slots: Sequence[Slot], *,
                 last: bool = False) -> Generator[None, None, tuple[list[list[Any]], int, str | None]]:
    """Check one part of a result against the plan and decode its columns. It yields where other work can go on."""
    if type(data) is not dict or data.keys() != ({"columns", "values"} if last else {"columns", "values", "next"}):
        raise _bad("a result without its columns")
    heads, values, after = data["columns"], data["values"], data.get("next")
    if (type(heads) is not list or type(values) is not list or len(heads) != len(slots) or len(values) != len(slots)
            or after is not None and (type(after) is not str or not after)):
        raise _bad("a result with other columns")
    made = []
    for head, column, slot in zip(heads, values, slots, strict=True):
        if type(head) is not list or len(head) != 2 or head[0] != slot.name:
            raise _bad(f'a result without "{slot.name}"')
        try:
            kind, empty = parse(head[1])
        except (ValueError, TypeError):
            raise _bad(f'an unknown type for "{slot.name}"') from None
        if kind.kind != slot.type.kind:
            raise _bad(f'"{slot.name}" as {kind.wire} instead of {slot.type.wire}')
        if type(column) is not list or len(column) <= _TURN_ROWS:
            made.append(decoded(kind, empty, column, slot.type))
        else:
            made.append([])
            for at in range(0, len(column), _TURN_ROWS):
                made[-1] += decoded(kind, empty, column[at:at + _TURN_ROWS], slot.type)
                yield
        yield
    counts = {len(column) for column in made}
    if len(counts) != 1:
        raise _bad("columns of different lengths")
    for column, slot in zip(made, slots, strict=True):
        if slot.empty is None and None in column:
            raise _bad(f'an empty "{slot.name}", which can\'t be empty')
    return made, counts.pop(), after


def page_decoder(slots: Sequence[Slot],
                 shape: type[object]) -> Callable[[object], Generator[None, None, tuple[list[Any], str | None]]]:
    names = [slot.name for slot in slots]

    def decode(data: object) -> Generator[None, None, tuple[list[Any], str | None]]:
        columns, count, after = yield from page_columns(data, slots)
        return objects(shape, names, columns, count), after

    return decode


def decode_count(data: object) -> int:
    if type(data) is int and 0 <= data < 2**64:
        return data
    if type(data) is str and _DIGITS.fullmatch(data):
        return int(data) if len(data) <= 20 else int(Decimal(data))
    raise _bad("a count that is not a whole number")


def decode_text(data: object) -> str:
    if type(data) is not str:
        raise _bad("a plan that is not text")
    return data


def decode_saved(data: object) -> int:
    if type(data) is not dict or data.keys() != {"rows"}:
        raise _bad("an answer without the number of rows")
    return decode_count(data["rows"])


# Showing and other libraries

def table_text(names: list[str], rows: Sequence[object], more: bool) -> str:
    cells = [[_cell(value) for value in row.__dict__.values()] for row in rows]
    numbers = [bool(rows) and all(isinstance(row.__dict__[name], int | float | Decimal | None) for row in rows)
               for name in names]
    widths = [max(map(len, column)) for column in zip(names, *cells, strict=True)]
    lines = [[name.ljust(width) for name, width in zip(names, widths, strict=True)], ["-" * width for width in widths]]
    lines += [[cell.rjust(width) if number else cell.ljust(width)
               for cell, width, number in zip(row, widths, numbers, strict=True)] for row in cells]
    text = "\n".join("  ".join(line).rstrip() for line in lines)
    return text + ("\n(more rows)" if more else "" if rows else "\n(no rows)")


def _cell(value: object) -> str:
    text = "" if value is None else str(value)
    text = "".join(sign if sign.isprintable() else repr(sign)[1:-1] for sign in text)
    return text if len(text) <= 40 else text[:39] + "…"


def _missing(name: str, method: str) -> NabedraError:
    return NabedraError(f"{method}() needs {name}, which isn't installed. Run: pip install {name}", code="missing_package")


async def _library(query: _Steps[Any], name: str, method: str) -> Any:
    try:
        return await query._db._transport._load(name)
    except ImportError:
        raise _missing(name, method) from None


async def to_arrow(query: _Steps[Any]) -> pyarrow.Table:
    pyarrow = await _library(query, "pyarrow", "to_arrow")

    def part(data: object) -> object:
        if not isinstance(data, tuple):
            raise ProtocolError("The server sent JSON instead of Arrow data")
        return data

    found, parts = [], query._parts(part, format="arrow")
    while (raw := await parts.next()) is not None:
        found.append(raw)
    tables = []
    try:
        for raw in found:
            with pyarrow.ipc.open_stream(raw) as reader:
                tables.append(reader.read_all())
    except (pyarrow.ArrowException, OSError, ValueError):
        raise ProtocolError("The server sent Arrow data that can't be read") from None
    if any(table.column_names != list(query._scope.named) for table in tables):
        raise ProtocolError("The server sent Arrow data with other columns")
    return pyarrow.concat_tables(tables)


async def _all_columns(query: _Steps[Any]) -> tuple[list[str], list[list[Any]]]:
    """Every column of the answer, without making an object for each row."""
    slots = query._scope.slots

    def decode(data: object) -> Generator[None, None, tuple[list[list[Any]], str | None]]:
        columns, _, after = yield from page_columns(data, slots)
        return columns, after

    whole: list[list[Any]] = [[] for _ in slots]
    parts = query._parts(decode)
    while (columns := await parts.next()) is not None:
        for column, part in zip(whole, columns, strict=True):
            column += part
    return [slot.name for slot in slots], whole


async def to_pandas(query: _Steps[Any]) -> pandas.DataFrame:
    pandas = await _library(query, "pandas", "to_pandas")
    names, columns = await _all_columns(query)
    return await query._db._transport._finish(_pandas_frame(pandas, query._scope.slots, names, columns))


def _pandas_frame(pandas: Any, slots: Sequence[Slot], names: list[str], columns: list[list[Any]]) -> Generator[None, None, Any]:
    kinds = {"int": "Int64", "bool": "boolean", "float": "float64"}
    made = {}
    for at, (slot, column) in enumerate(zip(slots, columns, strict=True)):
        yield
        family = slot.type.kind
        if family in ("int", "bool") and None not in column:
            made[at] = pandas.Series(column, dtype="int64" if family == "int" else "bool")
        elif family in kinds:
            made[at] = pandas.Series(column, dtype=kinds[family])
        elif family in ("date", "timestamp"):
            made[at] = pandas.Series(pandas.to_datetime(pandas.Series(column, dtype="object"), utc=family == "timestamp"))
        else:
            made[at] = pandas.Series(column, dtype="object")
    frame = pandas.DataFrame(made)
    frame.columns = names
    return frame


async def to_polars(query: _Steps[Any]) -> polars.DataFrame:
    polars = await _library(query, "polars", "to_polars")
    _, columns = await _all_columns(query)

    def frame() -> Generator[None, None, Any]:
        made = []
        for slot, column in zip(query._scope.slots, columns, strict=True):
            yield
            made.append(polars.Series(slot.name, column, dtype=_polars_type(polars, slot.type, column)))
        return polars.DataFrame(made)

    return await query._db._transport._finish(frame())


def _polars_type(polars: Any, kind: Type, values: Sequence[Any] = ()) -> Any:
    if kind.kind == "decimal":
        # A model can say fewer digits than the table has, and Polars would round the values.
        return polars.Decimal(38, max((-value.as_tuple().exponent for value in values if value is not None),
                                      default=0) if values else kind.scale)
    if kind.kind == "list" and kind.item is not None:
        return polars.List(_polars_type(polars, kind.item[0]))
    if kind.kind == "record":
        return polars.Struct({name: _polars_type(polars, each) for name, each, _ in kind.fields})
    return {"text": polars.String, "int": polars.Int64, "float": polars.Float64, "bool": polars.Boolean,
            "date": polars.Date, "timestamp": polars.Datetime("us", "UTC"), "bytes": polars.Binary}[kind.kind]
