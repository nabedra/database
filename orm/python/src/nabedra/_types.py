"""Column types: how Python writes them, how the wire writes them and how they combine."""
from __future__ import annotations

import base64
from collections.abc import Iterable
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
import math
from types import UnionType
from typing import Any, Union, get_args, get_origin

from .errors import QueryError

MAX_DIGITS = 38
DEFAULT_DECIMAL = (18, 4)
INT_BITS = {"int": 64, "int32": 32, "int16": 16, "int8": 8}
_INT_DIGITS = {64: 20, 32: 10, 16: 5, 8: 3}
PHRASES = {
    "text": "text", "int": "an int", "float": "a float", "decimal": "a decimal", "bool": "a bool", "date": "a date",
    "timestamp": "a timestamp", "bytes": "bytes", "list": "a list", "record": "a record",
}
NUMBERS = frozenset(("int", "float", "decimal"))
MOMENTS = frozenset(("date", "timestamp"))


class Type:
    """One type, without whether it can be empty. Equal types have the same wire name."""

    __slots__ = ("bits", "digits", "fields", "item", "kind", "model", "scale", "wire")

    def __init__(self, kind: str, wire: str | None = None, *, bits: int = 64, digits: int = 0, scale: int = 0,
                 item: tuple[Type, bool] | None = None,
                 fields: tuple[tuple[str, Type, bool], ...] = (), model: type[Any] | None = None) -> None:
        self.kind = kind
        self.wire = kind if wire is None else wire
        self.bits = bits
        self.digits = digits
        self.scale = scale
        self.item = item
        self.fields = fields
        self.model = model                # the class of a record, when a model says it

    def sized(self, bits: object) -> Type | None:
        """This kind of number with another size, or None when there is no such one."""
        return next((kind for kind in _PLAIN.values() if kind.kind == self.kind in ("int", "float") and kind.bits == bits), None)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Type) and self.wire == other.wire

    def __hash__(self) -> int:
        return hash(self.wire)

    def __repr__(self) -> str:
        return self.wire


TEXT, INT, FLOAT, BOOL = Type("text"), Type("int"), Type("float"), Type("bool")
DATE, TIMESTAMP, BYTES = Type("date"), Type("timestamp"), Type("bytes")
_PLAIN = {kind.wire: kind for kind in (TEXT, INT, FLOAT, BOOL, DATE, TIMESTAMP, BYTES)}
_PLAIN.update({name: Type("int", name, bits=bits) for name, bits in INT_BITS.items() if bits != 64})
_PLAIN["float32"] = Type("float", "float32", bits=32)
_PYTHON: dict[object, Type] = {
    str: TEXT, int: INT, float: FLOAT, bool: BOOL, date: DATE, datetime: TIMESTAMP, bytes: BYTES,
}


def nullable(wire: str, empty: object) -> str:
    return wire + "?" if empty else wire


def decimal_type(digits: int, scale: int) -> Type:
    return Type("decimal", f"decimal({digits},{scale})", digits=digits, scale=scale)


def fitted(digits: int, scale: int) -> Type:
    """The decimal for a calculation. Past 38 digits the scale gives way first, down to 6."""
    if digits > MAX_DIGITS:
        scale = max(MAX_DIGITS - (digits - scale), min(scale, 6))
        digits = MAX_DIGITS
    return decimal_type(digits, scale)


def list_type(item: Type, empty: bool = False) -> Type:
    return Type("list", f"list({nullable(item.wire, empty)})", item=(item, empty))


def record_type(fields: tuple[tuple[str, Type, bool], ...], model: type[Any] | None = None) -> Type:
    inner = ", ".join(f"{name}: {nullable(kind.wire, empty)}" for name, kind, empty in fields)
    return Type("record", f"record{{{inner}}}", fields=fields, model=model)


def _split(text: str) -> list[str]:
    """Split at the commas that aren't inside brackets."""
    parts, depth, start = [], 0, 0
    for at, sign in enumerate(text):
        if sign in "({":
            depth += 1
        elif sign in ")}":
            depth -= 1
        elif sign == "," and depth == 0:
            parts.append(text[start:at])
            start = at + 1
    return [*parts, text[start:]] if text.strip() else []


_parsed: dict[str, tuple[Type, bool]] = {name: (kind, False) for name, kind in _PLAIN.items()}


def parse(wire: object) -> tuple[Type, bool]:
    """Read a wire type such as "list(decimal(12,2))?". Raises ValueError."""
    if type(wire) is not str:
        raise ValueError("A type must be text")
    known = _parsed.get(wire)
    if known is None:
        known = _parse(wire.strip())
        if len(_parsed) < 10_000:
            _parsed[wire] = known
    return known


def _parse(wire: str) -> tuple[Type, bool]:
    if wire.endswith("?"):
        return _parse(wire[:-1])[0], True
    if wire in _PLAIN:
        return _PLAIN[wire], False
    if wire.startswith("decimal(") and wire.endswith(")"):
        digits, scale = (int(part) for part in wire[8:-1].split(","))
        if 0 < digits <= MAX_DIGITS and 0 <= scale <= digits:
            return decimal_type(digits, scale), False
    if wire.startswith("list(") and wire.endswith(")"):
        return list_type(*_parse(wire[5:-1].strip())), False
    if wire.startswith("record{") and wire.endswith("}"):
        fields = []
        for part in _split(wire[7:-1]):
            name, _, kind = part.partition(":")
            fields.append((name.strip(), *_parse(kind.strip())))
        return record_type(tuple(fields)), False
    raise ValueError(f"Unknown type {wire!r}")


def from_python(annotation: object) -> tuple[Type, bool] | None:
    """The type of an annotation such as Decimal or list[str] | None, or None if there is no such type."""
    plain = _PYTHON.get(annotation) if getattr(annotation, "__hash__", None) else None
    if plain is not None:
        return plain, False
    if annotation is Decimal:
        return decimal_type(*DEFAULT_DECIMAL), False
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        kinds = [kind for kind in get_args(annotation) if kind is not type(None)]
        if len(kinds) == 1 and len(get_args(annotation)) == 2:
            inner = from_python(kinds[0])
            return None if inner is None else (inner[0], True)
        return None
    if origin is list:
        inner = from_python(get_args(annotation)[0])
        return None if inner is None else (list_type(*inner), False)
    columns = getattr(annotation, "__columns__", None)
    if isinstance(annotation, type) and isinstance(columns, dict) and columns:
        return record_type(tuple((name, made._type, made._says) for name, made in columns.items()), annotation), False
    return None


def _as_decimal(kind: Type) -> Type:
    return kind if kind.kind == "decimal" else decimal_type(_INT_DIGITS[kind.bits], 0)


def _bounded(whole: int, scale: int) -> Type:
    """The decimal that holds several. Past 38 digits the ones before the point stay."""
    scale = min(scale, MAX_DIGITS - whole)
    return decimal_type(whole + scale, scale)


def _either_empty(left: Type, right: Type) -> Type | None:
    """Two lists or records of the same types, where an item can be empty if it can in one of them."""
    if left.wire == right.wire:
        return left
    if left.item is not None and right.item is not None:
        item = _either_empty(left.item[0], right.item[0])
        return None if item is None else list_type(item, left.item[1] or right.item[1])
    if not left.fields or [name for name, _, _ in left.fields] != [name for name, _, _ in right.fields]:
        return None
    fields = []
    for (name, a, a_empty), (_, b, b_empty) in zip(left.fields, right.fields, strict=True):
        kind = _either_empty(a, b)
        if kind is None:
            return None
        fields.append((name, kind, a_empty or b_empty))
    return record_type(tuple(fields), left.model or right.model)


def widest(left: Type, right: Type) -> Type | None:
    """The type that holds both, or None. Whole numbers mix with decimals and floats, and those two don't mix."""
    if left.wire == right.wire:
        return left
    if left.kind == right.kind and left.kind in ("list", "record"):
        return _either_empty(left, right)
    kinds = {left.kind, right.kind}
    if kinds == {"int"}:
        return left if left.bits > right.bits else right
    if kinds == {"float"} or kinds == {"int", "float"}:
        return FLOAT
    if kinds == {"decimal"} or kinds == {"int", "decimal"}:
        a, b = _as_decimal(left), _as_decimal(right)
        return _bounded(max(a.digits - a.scale, b.digits - b.scale), max(a.scale, b.scale))
    return None


def rounded(kind: Type, places: int) -> Type:
    """What round() gives. A decimal keeps those digits after the point, and rounding up can add one before it."""
    if kind.kind != "decimal":
        return kind
    whole = kind.digits - kind.scale + 1
    if places < 0:
        return decimal_type(min(max(whole, 1 - places), MAX_DIGITS), 0)
    scale = min(places, kind.scale)
    return decimal_type(min(whole + scale, MAX_DIGITS), scale)


def arithmetic(fn: str, left: Type, right: Type) -> Type:
    """The type of a calculation on two numbers that can mix. The rules are PySpark's."""
    if left.kind == right.kind == "int":
        return FLOAT if fn == "div" else left if left.bits >= right.bits else right
    if "float" in (left.kind, right.kind):
        return left if left.wire == right.wire else FLOAT
    a, b = _as_decimal(left), _as_decimal(right)
    whole_a, whole_b, scale = a.digits - a.scale, b.digits - b.scale, max(a.scale, b.scale)
    if fn == "mul":
        return fitted(a.digits + b.digits + 1, a.scale + b.scale)
    if fn == "div":
        scale = max(6, a.scale + b.digits + 1)
        return fitted(whole_a + b.scale + scale, scale)
    if fn == "mod":
        return fitted(min(whole_a, whole_b) + scale, scale)
    return fitted(max(whole_a, whole_b) + scale + 1, scale)


def shown(value: object) -> str:
    """A value as a message shows it. The same in every language."""
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    return f"{value:f}" if isinstance(value, Decimal) else str(value)


def _decimal_literal(text: str) -> tuple[list[object], Type]:
    whole, _, fraction = text.lstrip("-").partition(".")
    digits = len(whole.lstrip("0")) + len(fraction)
    if digits > MAX_DIGITS:
        raise QueryError(f"{text} has {digits} digits, and a decimal holds {MAX_DIGITS}. "
                         "Write a shorter number.")
    return ["decimal", text], decimal_type(max(digits, len(fraction), 1), len(fraction))


def timestamp_text(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f").rjust(26, "0") + "Z"


WHOLE_TEXT = 'Clean it first with value.encode("utf-8", "replace").decode().'


def half_text(values: Iterable[str]) -> str | None:
    """The first text with half of a pair of UTF-16 in it, which is no character and has no bytes in UTF-8."""
    try:
        "".join(values).encode()
    except UnicodeEncodeError:
        return next(value for value in values if any("\ud800" <= sign <= "\udfff" for sign in value))
    return None


def literal(value: object, near: Type | None) -> tuple[list[object], Type] | None:
    """A Python value as an expression, in the type of the column it meets. None when they don't go together."""
    wanted = None if near is None else near.kind
    if isinstance(value, bool):
        return (["bool", value], BOOL) if wanted in (None, "bool") else None
    if isinstance(value, int):
        if not -2**63 <= value < 2**63 and wanted != "decimal":
            raise QueryError(f"{value} doesn't fit in an int of 64 bits. Write Decimal(\"{value}\") and a decimal column.")
        if near is None or near.kind == "int":
            # A number too large for a small int keeps 64 bits here. Whoever asks decides if that is a mistake.
            small = near is not None and -2**(near.bits - 1) <= value < 2**(near.bits - 1)
            return ["int", str(value)], near if near is not None and small else INT
        if wanted == "decimal":
            return _decimal_literal(str(value))
        return (["float", value], near) if wanted == "float" else None
    if isinstance(value, float):
        if wanted not in (None, "float", "int"):
            return None
        kind = near if near is not None and near.kind == "float" else FLOAT
        if not math.isfinite(value):
            return ["float", "NaN" if value != value else "Infinity" if value > 0 else "-Infinity"], kind
        return ["float", int(value) if value.is_integer() and abs(value) < 2**53 else value], kind
    if isinstance(value, Decimal):
        if wanted not in (None, "decimal", "int"):
            return None
        if not value.is_finite():
            raise QueryError(f"A decimal column can't hold {value}. Write a number.")
        return _decimal_literal(f"{value:f}")
    if isinstance(value, str):
        if wanted not in (None, "text"):
            return None
        if half_text((value,)) is not None:
            raise QueryError(f"This text has half a character in it, which can't be sent. {WHOLE_TEXT}")
        return ["text", str(value)], TEXT
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise QueryError(f"{value.isoformat()} has no time zone, so it could be several moments. "
                             "Write datetime(..., tzinfo=timezone.utc).")
        return (["timestamp", timestamp_text(value)], TIMESTAMP) if wanted in (None, "timestamp") else None
    if isinstance(value, date):
        return (["date", value.isoformat()], DATE) if wanted in (None, "date") else None
    if isinstance(value, bytes):
        return (["bytes", base64.b64encode(value).decode("ascii")], BYTES) if wanted in (None, "bytes") else None
    if isinstance(value, timedelta):
        raise QueryError("A timedelta can only be added to a date or a timestamp. "
                         "Write column + timedelta(...).")
    raise QueryError(f"{type(value).__name__} is not a type a column can have. Use str, int, float, Decimal, bool, "
                     "date, datetime or bytes.")
