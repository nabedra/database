"""What each function of orm/contract/olap/functions.json takes and gives, and the messages for a wrong use."""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import re

from ._types import (
    BOOL, DATE, FLOAT, INT, MOMENTS, NUMBERS, PHRASES, TEXT, TIMESTAMP, Type, arithmetic, decimal_type, fitted,
    list_type, literal, rounded, shown, widest,
)
from .errors import QueryError

# How an argument is chosen: by its kind, or by the type of the others.
_NEEDS: dict[str, frozenset[str]] = {
    "number": NUMBERS, "int": frozenset(("int",)), "text": frozenset(("text",)), "bool": frozenset(("bool",)),
    "date": MOMENTS, "timestamp": frozenset(("timestamp",)), "list": frozenset(("list",)),
    "record": frozenset(("record",)), "any": frozenset(PHRASES), "readable": frozenset(("text", "timestamp", "date")),
    "instant": frozenset(("text", "date", "int", "timestamp")),
}
_NEED_WORDS = {
    "number": "a number", "int": "an int", "text": "text", "bool": "a condition", "date": "a date or a timestamp",
    "timestamp": "a timestamp", "list": "a list", "record": "a record", "readable": "text or a timestamp",
    "instant": "text, a date or an int",
}
SIGNS = {"add": "+", "sub": "-", "mul": "*", "div": "/", "mod": "%", "floordiv": "//", "neg": "-"}
Result = Type | str | Callable[[Sequence[Type]], Type]


class Function:
    """needs: one for each argument, the last one repeated when many. result: a type, "same" or a rule.

    empty says when the answer is empty: "any" argument, "never", "always", "last" argument or "all" arguments. With
    "item" also when an item of the list can be: nobody knows whether an empty one is the one that isn't found.
    """

    __slots__ = ("empty", "many", "needs", "result", "total")

    def __init__(self, needs: str, result: Result = "same", empty: str = "any", *, total: str = "",
                 many: bool = False) -> None:
        self.needs = tuple(needs.split())
        self.result = result
        self.empty = empty
        self.total = total
        self.many = many


def _sum(types: Sequence[Type]) -> Type:
    kind = types[0]
    return decimal_type(38, kind.scale) if kind.kind == "decimal" else INT if kind.kind == "int" else FLOAT


def _avg(types: Sequence[Type]) -> Type:
    kind = types[0]
    return fitted(min(kind.digits + 4, 38), min(kind.scale + 4, 38)) if kind.kind == "decimal" else FLOAT


def _several(names: str, *args: object, **options: object) -> dict[str, Function]:
    return {name: Function(*args, **options) for name in names.split()}  # type: ignore[arg-type]


FUNCTIONS: dict[str, Function] = {
    **_several("add sub mul div mod", "mix mix", "arithmetic"),
    "floordiv": Function("int int", lambda types: arithmetic("floordiv", types[0], types[1])),
    **_several("neg abs", "number"),
    "round": Function("number", "round"),
    **_several("floor ceil sign", "number", INT),
    **_several("sqrt exp sin cos tan", "number", FLOAT),
    **_several("ln log10 log2", "number", FLOAT, "always"),
    **_several("pow atan2", "number number", FLOAT),
    **_several("eq ne lt le gt ge", "like like", BOOL),
    "between": Function("like like like", BOOL),
    "is_in": Function("like like", BOOL, many=True),
    "is_null": Function("any", BOOL, "never"),
    "same_as": Function("like like", BOOL, "never"),
    **_several("greatest least", "like like", "widest", "all", many=True),
    **_several("and or", "bool bool", BOOL),
    "not": Function("bool", BOOL),
    "when": Function("", "widest", "when"),
    "fill_null": Function("like like", "widest", "last"),
    "null_if": Function("like like", "same", "always"),
    **_several("lower upper title trim trim_start trim_end reverse sha256", "text"),
    "length": Function("text", INT),
    **_several("contains starts_with ends_with", "text text", BOOL),
    "find": Function("text text", INT),
    "matches": Function("text", BOOL),
    "extract": Function("text", TEXT, "always"),
    "replace": Function("text text text"),
    "replace_matches": Function("text", TEXT),
    "slice": Function("text int int"),
    "split": Function("text text", list_type(TEXT)),
    "concat": Function("text", TEXT, many=True),
    **_several("pad_start pad_end", "text int text"),
    "repeat": Function("text int"),
    "trunc": Function("date", DATE),
    "trunc_time": Function("timestamp"),
    **_several("year quarter month week day weekday day_of_year", "date", INT),
    **_several("hour minute second", "timestamp", INT),
    **_several("add_days add_months", "date int"),
    "add_seconds": Function("timestamp int"),
    **_several("days_until months_until", "date date", INT),
    "seconds_until": Function("timestamp timestamp", INT),
    "last_day": Function("date", DATE),
    "format": Function("date", TEXT),
    "in_zone": Function("timestamp"),
    "to_text": Function("any", TEXT),
    "to_int": Function("any", INT),
    "to_float": Function("any", FLOAT),
    "to_decimal": Function("any", "digits"),
    "to_bool": Function("any", BOOL),
    "to_date": Function("readable", DATE),
    "to_timestamp": Function("instant", TIMESTAMP),
    "list_length": Function("list", INT),
    "list_contains": Function("list item", BOOL, "item"),
    "list_get": Function("list int", lambda types: _item(types[0]), "always"),
    "field": Function("record", "field", "field"),
    "count_rows": Function("", INT, "never", total="total"),
    "count": Function("any", INT, "never", total="total"),
    "count_distinct": Function("any", INT, "never", total="total", many=True),
    "sum": Function("number", _sum, total="total"),
    **_several("avg percentile", "number", _avg, total="total"),
    **_several("min max", "any", total="total"),
    **_several("stddev variance", "number", FLOAT, "always", total="total"),
    "correlation": Function("number number", FLOAT, "always", total="total"),
    **_several("any all", "bool", total="total"),
    **_several("min_by max_by", "any any", total="total"),
    "to_list": Function("any", lambda types: list_type(types[0]), "never", total="total"),
    **_several("row_number rank dense_rank buckets", "", INT, "never", total="rank"),
    **_several("previous next", "any", "same", "always", total="rank"),
    **_several("first last", "any", total="rank"),
}


def _item(kind: Type) -> Type:
    assert kind.item is not None
    return kind.item[0]


def _call(fn: str) -> str:
    return SIGNS.get(fn) or f"{fn}()"


_CONVERSIONS = {
    "text": "Write .to_text() first.", "int": "Write .to_int() first.", "timestamp": "Write .to_timestamp() first.",
    "date": "Write .to_date() first.", "readable": "Write .to_text() first.", "instant": "Write .to_text() first.",
}


def _advice(need: str, kind: str) -> str:
    if need == "number":
        if kind in MOMENTS:
            return "Take a part of it first, such as .year()."
        if kind == "bool":
            return "Write .to_int() first."
        if kind == "text":
            return "Write .to_decimal(12, 2) or .to_float() first."
        return "Take one item or the length first, .list_get(0) or .list_length()." if kind == "list" \
            else "Pick a column that is a number."
    if need == "bool":
        return "Compare it with something, such as column > 0." if kind in NUMBERS \
            else "Compare it with something, such as column == value."
    if need == "list":
        return 'Write .split(",") first.' if kind == "text" else "Pick a column that is a list."
    if need == "record":
        return "Pick a column that is a record."
    if need == "int" and kind not in NUMBERS and kind != "text":
        return "Pick a column that is an int."
    if need in ("date", "timestamp", "readable", "instant") and kind not in ("text", "date", "timestamp", "int"):
        return "Pick a column that is a date."
    if need == "date" and kind == "int":
        return "Write .to_timestamp() first."
    return _CONVERSIONS[need]


def _wrong_kind(fn: str, need: str, name: str, kind: str) -> QueryError:
    if fn == "add" and kind == "text":
        return QueryError(f"+ adds numbers, and {name} is text. Write concat(a, b) to join texts.")
    return QueryError(f"{_call(fn)} needs {_NEED_WORDS[need]}, and {name} is {PHRASES[kind]}. {_advice(need, kind)}")


def _instead(value: object, kind: Type) -> str:
    """The value written in the type of the column, when there is one."""
    text = str(value)
    if kind.kind == "text" and not isinstance(value, str):
        return f"Write {shown(shown(value))}."
    if kind.kind == "decimal" and re.fullmatch(r"-?\d+(\.\d+)?", text):
        return f'Write Decimal("{text}").'
    if kind.kind == "int" and re.fullmatch(r"-?\d+", text):
        return f"Write {text}."
    if kind.kind == "float" and re.fullmatch(r"-?\d+(\.\d+)?", text):
        return f"Write {text}."
    if kind.kind == "bool":
        return "Write True or False."
    if kind.kind in MOMENTS:
        found = re.match(r"(\d{4})(?:-(\d\d)-(\d\d))?", text)
        parts = [str(int(part or 1)) for part in found.groups()] if found else ["2026", "1", "31"]
        name, zone = ("date", "") if kind.kind == "date" else ("datetime", ", tzinfo=timezone.utc")
        return f"Write {name}({', '.join(parts)}{zone})."
    return f"Write {PHRASES[kind.kind]}."


def _kind_of(value: object) -> str:
    made = literal(value, None)
    assert made is not None
    return made[1].kind


_CONVERT = {"text": ".to_text()", "int": ".to_int()", "float": ".to_float()", "decimal": ".to_decimal(12, 2)",
            "date": ".to_date()", "timestamp": ".to_timestamp()", "bool": ".to_bool()"}


def _apart(fn: str, first: str, left: Type, second: str, right: Type) -> QueryError:
    """Two columns whose types don't go together."""
    if {left.kind, right.kind} == {"decimal", "float"}:
        return QueryError(f"{first} is {PHRASES[left.kind]} and {second} is {PHRASES[right.kind]}, and mixing them loses "
                          "digits. Convert one with .to_decimal(12, 2) or .to_float().")
    if fn in SIGNS:
        fault = (first, left) if left.kind not in NUMBERS else (second, right)
        return _wrong_kind(fn, "number", fault[0], fault[1].kind)
    advice = f"Convert {second} with {_CONVERT[left.kind]}." if left.kind in _CONVERT and right.kind in _CONVERT \
        else "Compare columns of one type."
    verb = {"when": "be the values of one when()", "fill_null": "fill one column"}.get(fn, "be compared")
    return QueryError(f"{first} is {PHRASES[left.kind]} and {second} is {PHRASES[right.kind]}, so they can't {verb}. {advice}")


def _odd_value(fn: str, name: str, kind: Type, value: object) -> QueryError:
    """A value that doesn't go with the type of the column it meets."""
    other = _kind_of(value)
    if {kind.kind, other} == {"decimal", "float"}:
        hint = f'Write Decimal("{value}").' if kind.kind == "decimal" else f"Write {float(str(value))}."
        return QueryError(f"{name} is {PHRASES[kind.kind]} and {shown(value)} is {PHRASES[other]}, and mixing them loses "
                          f"digits. {hint}")
    if fn in SIGNS and kind.kind not in NUMBERS:
        return _wrong_kind(fn, "number", name, kind.kind)
    verb = {"when": "goes with", "fill_null": "can be filled with", "list_contains": "holds"}.get(fn)
    if verb == "goes with":
        return QueryError(f"when() gives {PHRASES[kind.kind]} in one case and {shown(value)} in another. "
                          f"{_instead(value, kind)}")
    done = "worked out with" if fn in SIGNS else "filled with" if fn == "fill_null" else "compared with"
    return QueryError(f"{name} is {PHRASES[kind.kind]}, so it can't be {done} {shown(value)}. {_instead(value, kind)}")


Bound = Type | None
# Where a value becomes part of the answer. Elsewhere it is only compared, and a large one does no harm.
_KEEPS = frozenset(("add", "sub", "mul", "mod", "floordiv", "greatest", "least", "when", "fill_null"))


def _fits(fn: str, value: object, kind: Type, near: Type | None) -> None:
    """The answer has the type of the column, so a value must fit in it."""
    if near is not None and near.kind == kind.kind == "int" and kind.bits > near.bits and fn in _KEEPS:
        raise QueryError(f"{shown(value)} doesn't fit in an int of {near.bits} bits. Convert the column with .to_int().")


def check(fn: str, values: Sequence[object], types: Sequence[Bound], names: Callable[[int], str],
          plain: Sequence[object] = (), options: Mapping[str, object] | None = None,
          ) -> tuple[Type, list[list[object] | None]]:
    """The type of fn over these arguments and the wire form of each plain Python value among them.

    types has None where values has a Python value. Raises QueryError with the correction.
    """
    spec = FUNCTIONS[fn]
    if fn == "when":
        return _check_when(values, types, names)
    needs = spec.needs
    wires: list[list[object] | None] = [None] * len(values)
    if needs and needs[0] in ("like", "mix"):
        kinds = _alike(fn, list(values), list(types), names, wires)
        if spec.result == "arithmetic":
            for at, one in enumerate(kinds):
                if one.kind not in NUMBERS:
                    raise _wrong_kind(fn, "number", names(at), one.kind)
            return arithmetic(fn, kinds[0], kinds[1]), wires
        if isinstance(spec.result, Type):
            return spec.result, wires
        return (kinds[0] if spec.result == "same" else _widest_of(kinds)), wires
    found: list[Type] = []
    for at, value in enumerate(values):
        need = needs[min(at, len(needs) - 1)]
        kind: Bound = types[at]
        if need == "item":
            inner = _item(found[0])
            if kind is None:
                made = literal(value, inner)
                if made is None:
                    raise _odd_value(fn, f"An item of {names(0)}", inner, value)
                wires[at], kind = made
            elif widest(inner, kind) is None:
                raise _apart(fn, f"An item of {names(0)}", inner, names(at), kind)
        elif kind is None:
            near = INT if need == "int" else None
            if fn == "floordiv":
                near = next((each for each in types if each is not None and each.kind == "int"), INT)
            made = literal(value, near)
            if made is None or made[1].kind not in _NEEDS[need]:
                raise QueryError(f"{_call(fn)} needs {_NEED_WORDS[need]}, not {shown(value)}. "
                                 f"{_instead(value, _EXAMPLES[need])}")
            _fits(fn, value, made[1], near)
            wires[at], kind = made
        elif kind.kind not in _NEEDS[need]:
            raise _wrong_kind(fn, need, names(at), kind.kind)
        found.append(kind)
    result = spec.result
    if isinstance(result, Type):
        return result, wires
    if result == "same":
        return found[0], wires
    if result == "round":
        return rounded(found[0], int(str((options or {}).get("digits", 0)))), wires
    if result == "digits":
        return decimal_type(int(str(plain[0])), int(str(plain[1]))), wires
    if result == "field":
        return field(found[0], str(plain[0]), names(0))[0], wires
    assert callable(result)
    return result(found), wires


_EXAMPLES = {"number": INT, "int": INT, "text": TEXT, "bool": BOOL, "date": DATE, "timestamp": TIMESTAMP,
             "readable": TEXT, "instant": TEXT, "any": TEXT, "list": TEXT, "record": TEXT}


def field(record: Type, name: str, label: str) -> tuple[Type, bool]:
    for known, kind, empty in record.fields:
        if known == name:
            return kind, empty
    raise QueryError(f'{label} has no field "{name}". {suggest(name, [known for known, _, _ in record.fields], "It has")}')


def suggest(name: str, known: Sequence[str], otherwise: str) -> str:
    """Name the closest one, or list them. Close means that one letter in three, or a single one, is different."""
    best, least = "", max(1, len(name) // 3) + 1
    for each in known:
        if abs(len(each) - len(name)) < least:
            changes = _changes(name.lower(), each.lower())
            if changes < least:
                best, least = each, changes
    return f'Did you mean "{best}"?' if best else f"{otherwise}: {', '.join(known)}."


def _changes(a: str, b: str) -> int:
    """How many letters to add, remove or change to turn one text into the other."""
    row = list(range(len(b) + 1))
    for at, sign in enumerate(a, 1):
        before, row[0] = row[0], at
        for to, other in enumerate(b, 1):
            before, row[to] = row[to], min(row[to] + 1, row[to - 1] + 1, before + (sign != other))
    return row[-1]


def _widest_of(kinds: Sequence[Type]) -> Type:
    result = kinds[0]
    for kind in kinds[1:]:
        wide = widest(result, kind)
        assert wide is not None
        result = wide
    return result


def _alike(fn: str, values: list[object], types: list[Bound], names: Callable[[int], str],
           wires: list[list[object] | None]) -> list[Type]:
    """Check that all go together. A Python value takes the type of the columns it meets."""
    near: Type | None = None
    first = 0
    for at, kind in enumerate(types):
        if kind is not None:
            wide = kind if near is None else widest(near, kind)
            if wide is None:
                assert near is not None
                raise _apart(fn, names(first), near, names(at), kind)
            if near is None:
                first = at
            near = wide
    if near is None:
        # Only values, as in when(a, 1).otherwise(Decimal("0.5")): they decide together.
        for value in values:
            made = literal(value, None) if value is not None else None
            if made is not None:
                wide = made[1] if near is None else widest(near, made[1])
                if wide is None:
                    assert near is not None
                    raise _odd_value(fn, "", near, value)
                near = wide
        if near is None:
            raise QueryError("when() needs a value that isn't empty in at least one case. Write when(condition, value).")
    kinds: list[Type] = []
    for at, kind in enumerate(types):
        if kind is None:
            if values[at] is None:
                wires[at], kind = ["null", near.wire], near
            else:
                made = literal(values[at], near)
                if made is None:
                    raise _odd_value(fn, names(first), near, values[at])
                _fits(fn, values[at], made[1], near)
                wires[at], kind = made
        kinds.append(kind)
    return kinds


def _check_when(values: Sequence[object], types: Sequence[Bound],
                names: Callable[[int], str]) -> tuple[Type, list[list[object] | None]]:
    wires: list[list[object] | None] = [None] * len(values)
    chosen = [at for at in range(len(values)) if at % 2 or at == len(values) - 1 and len(values) % 2]
    for at in range(len(values)):
        kind = types[at]
        if at not in chosen and (kind is None or kind.kind != "bool"):
            name = names(at) if kind is not None else shown(values[at])
            raise QueryError(f"when() needs a condition first, and {name} is {PHRASES[kind.kind] if kind else 'a value'}. "
                             "Write when(column > 0, value).")
    picked: list[list[object] | None] = [None] * len(chosen)
    kinds = _alike("when", [values[at] for at in chosen], [types[at] for at in chosen], lambda at: names(chosen[at]), picked)
    for at, wire in zip(chosen, picked, strict=True):
        wires[at] = wire
    return _widest_of(kinds), wires
