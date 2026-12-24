"""The columns a step can see, and expressions as the server reads them."""
from __future__ import annotations

from collections.abc import Iterable, Sequence

from ._functions import FUNCTIONS, check, field, suggest
from ._types import Type
from .columns import Expression, Ordering, label
from .errors import QueryError

# Why a column can be empty.
VALUE, JOIN, ROWS = "", " when the join finds no row", " when there are no rows"
Wire = list[object]


class Slot:
    """One column of a step."""

    __slots__ = ("empty", "name", "type")

    def __init__(self, name: str, kind: Type, empty: str | None) -> None:
        self.name = name
        self.type = kind
        self.empty = empty


class Scope:
    """The columns a step can see, by position, by model and by plain name. It never changes."""

    __slots__ = ("gone", "named", "slots", "typed")

    def __init__(self, slots: tuple[Slot, ...], typed: dict[tuple[type, str], int],
                 gone: frozenset[tuple[type, str]] = frozenset()) -> None:
        self.slots = slots
        self.typed = typed
        self.gone = gone                  # what a select() left out, for a better message
        named: dict[str, int] = {}
        for at, slot in enumerate(slots):
            named[slot.name] = -1 if slot.name in named else at
        self.named = named                # -1 when two columns have the name

    def find(self, owner: type | None, name: str) -> int:
        if owner is not None:
            at = self.typed.get((owner, name))
            if at is not None:
                return at
            model = owner.__name__
            if (owner, name) in self.gone:
                raise QueryError(f"{model}.{name} is no longer here: this step has {', '.join(self.named)}. "
                                 "Add it to the select() before.")
            if any(known is owner for known, _ in self.typed):
                raise QueryError(f"{model}.{name} was replaced in an earlier step. Write col.{name} for the new one.")
            if not self.typed and not self.gone and name in self.named:
                raise QueryError(f"{model}.{name} is not in this step, because the table was opened without a model. "
                                 f"Write col.{name}.")
            if getattr(owner, "__table__", None):
                raise QueryError(f"{model}.{name} is not in this step. Did you forget to join {model}?")
            raise QueryError(f"{model}.{name} is not in this step. Did you forget select({model})?")
        found = self.named.get(name)
        if found is None:
            raise QueryError(f'There is no column "{name}" in this step. {suggest(name, list(self.named), "It has")}')
        if found < 0:
            models = [f"{owner.__name__}.{name}" for (owner, known), _ in
                      sorted(self.typed.items(), key=lambda item: item[1]) if known == name]
            write = " or ".join(models) if len(models) > 1 else "select() with another name for one of them"
            raise QueryError(f'Two tables have a column "{name}". Write {write}.')
        return found


def positions(at: int, count: int) -> list[Wire]:
    return [["col", each] for each in range(at, at + count)]


def bind(value: Expression[object], scope: Scope, grouped: bool = True) -> tuple[Wire, Type, str | None]:
    """The wire form of an expression, its type and why it can be empty (None when it can't)."""
    fn = value._fn
    if fn == "ref":
        at = scope.find(value._owner, value._name or "")
        slot = scope.slots[at]
        return ["col", at], slot.type, slot.empty
    if fn == "over":
        return _over(value, scope)
    wires: list[object] = []
    types: list[Type | None] = []
    empties: list[str | None] = []
    for arg in value._args:
        if isinstance(arg, Expression):
            wire, kind, empty = bind(arg, scope, grouped)
            wires.append(wire)
            types.append(kind)
            empties.append(empty)
        else:
            wires.append(None)
            types.append(None)
            empties.append(VALUE if arg is None else None)
    if fn == "optional":
        kind_ = types[0]
        assert kind_ is not None
        return wires[0], kind_, empties[0]  # type: ignore[return-value]
    plain = value._plain
    result, made = check(fn, value._args, types, lambda at: label(value._args[at]), plain, value._options)
    for at, wire_ in enumerate(made):
        if wire_ is not None:
            wires[at] = wire_
    options = value._options
    empty = _empty(fn, value, types, empties)
    if options:
        options = dict(options)
        if "default" in options:
            first = types[0]
            assert first is not None
            result, filled = check("fill_null", (value._args[0], options["default"]), (first, None),
                                   lambda at: label(value._args[0]))
            options["default"] = filled[1]
            empty = empties[0]
        if options.get("errors") == "null":
            empty = VALUE
    if empty is None and not grouped and FUNCTIONS[fn].total == "total" and FUNCTIONS[fn].empty != "never":
        empty = ROWS
    return [fn, *wires, *plain, *([options] if options else [])], result, empty


def _empty(fn: str, value: Expression[object], types: Sequence[Type | None], empties: list[str | None]) -> str | None:
    rule = FUNCTIONS[fn].empty
    if rule == "never":
        return None
    if rule == "always":
        return VALUE
    if rule == "last":
        return empties[-1]
    if rule == "all":
        return None if None in empties else empties[0]
    if rule == "when":
        if len(empties) % 2 == 0:
            return VALUE
        empties = [*empties[1::2], empties[-1]]
    if rule == "field":
        kind = types[0]
        assert kind is not None
        inside = field(kind, str(value._plain[0]), "")[1]
        return empties[0] if empties[0] is not None else VALUE if inside else None
    for empty in empties:
        if empty is not None:
            return empty
    if rule == "item" and types[0] is not None and types[0].item is not None and types[0].item[1]:
        return VALUE
    return None


def _over(value: Expression[object], scope: Scope) -> tuple[Wire, Type, str | None]:
    total = value._args[0]
    assert isinstance(total, Expression)
    wire, kind, empty = bind(total, scope)
    per, order = value._plain
    options: dict[str, object] = {}
    if per:
        options["per"] = [bind(each, scope)[0] for each in per]  # type: ignore[attr-defined]
    if order:
        options["order"] = sort_keys(order, scope)  # type: ignore[arg-type]
    if value._options:
        last = value._options["last"]
        if "seconds" in last:  # type: ignore[operator]
            by = bind(order[0].column, scope)[1]  # type: ignore[index]
            if by.kind not in ("date", "timestamp"):
                raise QueryError("last=timedelta(...) needs an order by one date or timestamp. "
                                 "Write last=7 for the last 7 rows.")
        options["last"] = last
    return ["over", wire, options], kind, empty


def sort_keys(order: Iterable[Ordering], scope: Scope) -> list[Wire]:
    return [["desc" if key.descending else "asc", bind(key.column, scope)[0], *(["first"] if key.nulls_first else [])]
            for key in order]
