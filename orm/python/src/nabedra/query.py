"""Questions. Each step returns a new query, and nothing runs until you ask for rows."""
from __future__ import annotations

from collections.abc import AsyncIterator, Coroutine, Iterator, Sequence
from typing import TYPE_CHECKING, Any, Generic, Literal, Self, TypeAlias, TypeVar, cast, overload

from ._functions import FUNCTIONS, check, suggest
from ._plan import JOIN, VALUE, Scope, Slot, Wire, bind, positions, sort_keys
from ._run import run
from ._types import PHRASES, Type, shown, widest
from ._where import on_user_line, unknown_name
from .columns import Column, Expression, Ordering, _unfinished, label, orderings, reference
from .errors import NotFoundError, ProtocolError, QueryError, ValidationError
from .models import Model, Row

if TYPE_CHECKING:
    import pandas
    import polars
    import pyarrow

    from .client import _Database
    from .stream import AsyncBatchStream, AsyncStreamSnapshot, BatchStream, StreamSnapshot

__all__ = ["AsyncQuery", "JoinKind", "Query", "SaveMode"]

R = TypeVar("R", covariant=True)
S = TypeVar("S")
O_ = TypeVar("O_")
T_ = TypeVar("T_")
_K = TypeVar("_K")
# What a method of an async class gives: something to await. A checker reports a line that forgets it.
Wait: TypeAlias = Coroutine[object, object, T_]
Many: TypeAlias = Literal["inner", "left", "right", "full"]
Few: TypeAlias = Literal["semi", "anti"]
JoinKind: TypeAlias = Literal["inner", "left", "right", "full", "semi", "anti"]
SaveMode: TypeAlias = Literal["create", "append", "replace", "merge"]

_JOINS = ("inner", "left", "right", "full", "semi", "anti")
_OTHER_JOINS = {"outer": "full", "full_outer": "full", "fullouter": "full", "left_outer": "left", "leftouter": "left",
                "right_outer": "right", "rightouter": "right", "left_semi": "semi", "leftsemi": "semi",
                "left_anti": "anti", "leftanti": "anti"}
_MODES = ("create", "append", "replace", "merge")
_OLTP = ("needs an OLAP table. This database is OLTP, which takes where(), select() of plain columns, order_by() "
         'and limit(). For the rest open an OLAP one: Database(url, mode="olap").')
_OLTP_CONDITIONS = frozenset(("eq", "ne", "lt", "le", "gt", "ge", "between", "is_in", "is_null", "and", "or", "not"))
_GROUPS = "select(country=..., total=...): what isn't a total is a group"
# What PySpark and pandas call our steps. The answer completes "x() is ... here."
_OTHER_NAMES = {
    "filter": "where(condition)", "query": "where(condition)", "groupBy": _GROUPS, "groupby": _GROUPS,
    "group_by": _GROUPS, "agg": _GROUPS, "aggregate": _GROUPS, "withColumn": "with_columns(name=...)",
    "withColumns": "with_columns(name=...)", "assign": "with_columns(name=...)",
    "withColumnRenamed": "select(new_name=column)", "rename": "select(new_name=column)", "selectExpr": "select(name=...)",
    "orderBy": "order_by(column)", "sort": "order_by(column)", "sort_values": "order_by(column)",
    "dropDuplicates": "distinct()", "drop_duplicates": "distinct()", "merge": "join(other, on=...)",
    "crossJoin": "join(other, on=...)", "unionAll": "union(other)", "unionByName": "union(other)",
    "concat": "union(other)", "head": "limit(5)", "take": "limit(5).collect()", "tail": "order_by(column.desc()).limit(5)",
    "toPandas": "to_pandas()", "toArrow": "to_arrow()", "toLocalIterator": "for row in query",
    "iterrows": "for row in query", "write": 'save("name")', "saveAsTable": 'save("name")', "to_sql": 'save("name")',
    "cache": "not needed", "persist": "not needed", "repartition": "not needed", "coalesce": "not needed",
    "printSchema": "explain()", "describe": "select(low=column.min(), high=column.max())", "isEmpty": "first() is None",
    "stream_rows": "for row in query",
}


def _of_row(value: Expression[object]) -> bool:
    """Whether it can differ from row to row, which a calculation with values alone can't."""
    return value._fn == "ref" or any(isinstance(arg, Expression) and _of_row(arg) for arg in value._args)


class _Steps(Generic[R]):
    """What a question says and what each way to ask it does. Query blocks while it asks, and AsyncQuery is awaited.

    A method here that waits is a coroutine. It checks the question before it returns it, so that an error is on the line that asks.
    """

    __slots__ = ("_db", "_scope", "_shape", "_source", "_steps")

    _question: type[Any]                  # the class of a question, also when this is a table
    _loop: str                            # how a program goes through the rows
    _db: _Database
    _source: object                       # a model, a described table or the files, as the database resolves it
    _steps: tuple[object, ...]            # wire steps, and joins and unions that still hold the other query
    _scope: Scope
    _shape: type[object]

    if not TYPE_CHECKING:
        def __getattr__(self, name):
            if name.startswith("_"):
                raise AttributeError(name)
            known = _OTHER_NAMES.get(name)
            if known is not None:
                raise unknown_name(f"{name}() is {known.replace('for row in', self._loop)} here.")
            steps = [each for each in dir(type(self)) if not each.startswith("_")]
            if name in self._scope.named:
                raise unknown_name(f'A query has no "{name}" of its own. Write col.{name} for the column.')
            raise unknown_name(f"A query has no {name}(). {suggest(name, steps, 'It has').replace(chr(34), '')}")

        def __len__(self):
            raise QueryError("len() doesn't work on a query. Write query.count().")

    def __bool__(self) -> bool:
        raise QueryError("A query has no value yet. Write query.first() is not None to know if it has rows.")

    def _then(self, step: object, scope: Scope | None = None, shape: type[object] | None = None) -> Self:
        made: Any = object.__new__(self._question)
        made._db = self._db
        made._source = self._source
        made._steps = (*self._steps, step)
        made._scope = self._scope if scope is None else scope
        made._shape = self._shape if shape is None else shape
        return cast("Self", made)

    def _olap(self, step: str) -> None:
        if self._db.mode == "oltp":
            raise self._needs_olap(step)

    def _needs_olap(self, step: str) -> QueryError:
        return QueryError(f"{step} {_OLTP}".replace("Database(url", type(self._db).__name__ + "(url"))

    def where(self, *conditions: Expression[bool | None]) -> Self:
        """Keep the rows for which every condition is true."""
        if not conditions:
            raise QueryError("where() needs a condition. Write where(Order.price > 10).")
        return self._then({"do": "where", "all": [self._condition(each, "where()", self._scope) for each in conditions]})

    def _condition(self, value: object, step: str, scope: Scope) -> Wire:
        if not isinstance(value, Expression):
            if isinstance(value, bool):
                raise QueryError(f"{step} got {shown(value)}, not a condition. Python worked the comparison out by itself: "
                                 "one of its sides must be a column.")
            raise QueryError(f"{step} takes conditions, not {'text' if isinstance(value, str) else shown(value)}. "
                             'Write it with columns, such as col.country == "ES".')
        if value._total or value._window or _unfinished(value):
            raise QueryError(f"{step} looks at one row at a time. Put the total or rank in select() first, then use its "
                             "name in where().")
        wire, kind, _ = bind(value, scope)
        if kind.kind != "bool":
            hint = "column > 0" if kind.kind in ("int", "float", "decimal") else "column.is_null()" \
                if kind.kind in ("list", "record", "bytes") else "column == value"
            raise QueryError(f"{step} needs a condition, and {label(value)} is {PHRASES[kind.kind]}. "
                             f"Write a comparison, such as {hint}.")
        if self._db.mode == "oltp":
            self._simple(value)
        return wire

    def _simple(self, value: Expression[object]) -> None:
        if value._fn != "ref" and value._fn not in _OLTP_CONDITIONS:
            raise self._needs_olap(f"{value._fn}() in a condition")
        for arg in value._args:
            if isinstance(arg, Expression):
                self._simple(arg)

    def _select(self, /, *columns: Any, **named: Any) -> Any:
        items: dict[str, Expression[object]] = {}
        if columns and isinstance(columns[0], type):
            shape = columns[0]
            if not issubclass(shape, Model) or len(columns) > 1 or named:
                raise QueryError("select() takes one model, or columns. Write select(Sales), or "
                                 "select(Order.country, total=Order.price.sum()).")
            if not shape.__columns__:
                raise QueryError(f"{shape.__name__} has no columns. Write total = Order.price.sum() in it.")
            for name, own in shape.__columns__.items():
                made = shape.__made__.get(name)
                if made is None:
                    made = own if (shape, name) in self._scope.typed else reference(None, name, None, own._says)
                items[name] = made
            return self._project(items, shape)
        for each in columns:
            if not isinstance(each, Expression):
                raise self._not_a_column(each, "select()")
            if each._name is None:
                raise QueryError(f"A calculation needs a name. Write select(total=...) for {label(each)}.")
            if each._name in items:
                raise self._twice(each._name)
            items[each._name] = each
        for name, value in named.items():
            if not isinstance(value, Expression):
                raise self._not_a_column(value, "select()", name)
            if name in items:
                raise self._twice(name)
            items[name] = value
        if not items:
            raise QueryError("select() needs at least one column. Write select(Order.country).")
        return self._project(items, Row)

    @staticmethod
    def _twice(name: str) -> QueryError:
        return QueryError(f'select() has two columns called "{name}". Give one another name: select(other_{name}=...).')

    @staticmethod
    def _not_a_column(value: object, step: str, name: str = "total") -> QueryError:
        if isinstance(value, Ordering):
            return QueryError(f"{step} doesn't sort. Write order_by(column.desc()) after it.")
        if isinstance(value, str):
            return QueryError(f"{step} takes columns, not text. Write col.{value}." if value.isidentifier()
                              else f"{step} takes columns, not text. Write {name}=column.sum().")
        return QueryError(f"{step} takes columns, not {shown(value)}. Write {name}=column.sum().")

    def _project(self, items: dict[str, Expression[object]], shape: type[object]) -> Self:
        totals = any(value._total for value in items.values())
        if self._db.mode == "oltp" and any(value._fn != "ref" for value in items.values()):
            raise self._needs_olap("A calculation or a total in select()")
        if totals:
            for name, value in items.items():
                if value._window:
                    raise QueryError(f'"{name}" looks at other rows with over(), and other columns are totals. '
                                     "Put the totals in this select(), and over() in the next one.")
        grouped = not totals or any(not value._total and _of_row(value) for value in items.values())
        columns: list[Wire] = []
        slots: list[Slot] = []
        typed: dict[tuple[type, str], int] = {}
        declared = shape.__columns__ if issubclass(shape, Model) else {}
        for at, (name, value) in enumerate(items.items()):
            if _unfinished(value):
                raise QueryError(f"{value._fn}() needs to know which rows it looks at. "
                                 f"Write {value._fn}(...).over(order_by=column).".replace("(...)", "()"
                                 if value._fn != "buckets" else "(4)"))
            wire, kind, empty = bind(value, self._scope, grouped)
            columns.append([name, wire])
            slots.append(Slot(name, kind, empty))
            if declared:
                self._fits(name, declared[name], shape, kind, empty)
                typed[shape, name] = at
            if value._fn == "ref" and value._owner is not None and value._name is not None:
                typed[value._owner, value._name] = at
        scope = Scope(tuple(slots), typed, self._scope.gone | self._scope.typed.keys() - typed.keys())
        return self._then({"do": "select", "columns": columns}, scope, shape)

    @staticmethod
    def _fits(name: str, own: Column[object], shape: type[object], kind: Type, empty: str | None) -> None:
        """Does the answer have the type that the model promises?"""
        calculated = name in cast("type[Model]", shape).__made__
        if own._type is not None and own._type.kind != kind.kind:
            raise QueryError(f'"{name}" is {PHRASES[kind.kind]} here, and {PHRASES[own._type.kind]} in {shape.__name__}. '
                             f"Change its type in {shape.__name__}, or convert the column before.")
        if empty is None or own._says:
            return
        if not calculated:
            raise QueryError(f'"{name}" can be empty{empty}, and {shape.__name__} says it can\'t. '
                             f"Write {name}: Column[... | None].")
        fill = {"int": ".fill_null(0)", "float": ".fill_null(0)", "decimal": ".fill_null(0)", "text": '.fill_null("")',
                "bool": ".fill_null(False)"}.get(kind.kind)
        raise QueryError(f'"{name}" can be empty{empty}. Add .optional()' + (f" or {fill}." if fill else "."))

    def _with_columns(self, /, **named: Any) -> Any:
        self._olap("with_columns()")
        if not named:
            raise QueryError("with_columns() needs a name for each column. Write with_columns(total=...).")
        for name, value in named.items():
            if not isinstance(value, Expression):
                raise self._not_a_column(value, "with_columns()", name)
            if value._total:
                raise QueryError(f'"{name}" is a total, which joins rows into one. Put it in select(), or write '
                                 "column.sum().over() to keep every row.")
        self._one_of_each()
        slots, columns = list(self._scope.slots), [[slot.name, ["col", at]] for at, slot in enumerate(self._scope.slots)]
        replaced: set[int] = set()
        for name, value in named.items():
            if _unfinished(value):
                raise QueryError(f"{value._fn}() needs to know which rows it looks at. Write "
                                 f"{value._fn}().over(order_by=column).")
            wire, kind, empty = bind(value, self._scope)
            at = self._scope.named.get(name, len(slots))
            if at < len(self._scope.slots):
                replaced.add(at)
                slots[at], columns[at] = Slot(name, kind, empty), [name, wire]
            else:
                slots.append(Slot(name, kind, empty))
                columns.append([name, wire])
        typed = {key: at for key, at in self._scope.typed.items() if at not in replaced}
        return self._then({"do": "select", "columns": columns}, Scope(tuple(slots), typed, self._scope.gone), Row)

    def _one_of_each(self) -> None:
        """Each name once, as an answer needs."""
        for name, at in self._scope.named.items():
            if at < 0:
                raise QueryError(f'Two tables have a column "{name}". Pick the columns with select() after the join, '
                                 "and give one of them another name.")

    def _join(self, other: Any, on: Expression[bool | None] | str, how: Any = "inner") -> Any:
        self._olap("join()")
        if not isinstance(other, _Steps):
            what = f"db.table({other.__name__})" if isinstance(other, type) else "db.table(Customer)"
            raise QueryError(f"join() needs a query. Write join({what}, on=...).")
        if how not in _JOINS:
            known = _OTHER_JOINS.get(how) if isinstance(how, str) else None
            raise QueryError(f'how="{how}" is how="{known}" here.' if known
                             else f"There is no join {shown(how)}. {suggest(str(how), _JOINS, 'There is')}")
        if other._db is not self._db:
            raise QueryError(f"The two sides come from different {type(self._db).__name__} objects. Take both tables from the same one.")
        left, right = self._scope, other._scope
        both = left.typed.keys() & right.typed.keys()
        if both:
            model = next(iter(both))[0].__name__
            raise QueryError(f"Both sides have the columns of {model}. Use a second name for one: "
                             f"Other = {model}.alias(), then db.table(Other).")
        count = len(left.slots)
        typed = {**left.typed, **{key: at + count for key, at in right.typed.items()}}
        plain = Scope(left.slots + right.slots, typed, left.gone | right.gone)
        few = how in ("semi", "anti")
        if isinstance(on, str):
            a, b = self._side(on, left, "left"), self._side(on, right, "right")
            check("eq", (None, None), (left.slots[a].type, right.slots[b].type),
                  lambda at: f'"{on}" of the {"right" if at else "left"} side')
            condition: Wire = ["eq", ["col", a], ["col", count + b]]
        elif isinstance(on, Expression) or not isinstance(on, list | tuple):
            condition = self._condition(on, "on=", plain)
        else:
            raise QueryError('on= takes one condition or one name. Write on=(A.x == B.x) & (A.y == B.y).')
        step = _Pair("join", other, condition, how)
        if few:
            return self._then(step)
        slots = [*(self._loose(slot, how in ("right", "full")) for slot in left.slots),
                 *(self._loose(slot, how in ("left", "full")) for slot in right.slots)]
        made = self._then(step, Scope(tuple(slots), typed, plain.gone), Row)
        if not isinstance(on, str):
            return made
        return made._once(on, a, count + b, how, left.slots[a].empty is None and right.slots[b].empty is None)

    @staticmethod
    def _loose(slot: Slot, may_miss: bool) -> Slot:
        return Slot(slot.name, slot.type, JOIN) if may_miss and slot.empty is None else slot

    @staticmethod
    def _side(name: str, scope: Scope, side: str) -> int:
        at = scope.named.get(name)
        if at is None:
            raise QueryError(f'on="{name}" needs that column on both sides, and the {side} one has '
                             f"{', '.join(scope.named)}. Write on=Order.customer_id == Customer.id.")
        if at < 0:
            raise QueryError(f'The {side} side has "{name}" twice. Write on= with the two columns, such as '
                             "on=Order.customer_id == Customer.id.")
        return at

    def _once(self, name: str, left: int, right: int, how: str, filled: bool) -> Self:
        """After on="name", keep that column once: the side that is never empty, or either for full."""
        scope = self._scope
        keep = positions(0, len(scope.slots))
        slot = scope.slots[right if how == "right" else left]
        if how == "right":
            keep[left] = ["col", right]
        elif how == "full":
            keep[left] = ["fill_null", ["col", left], ["col", right]]
            wide = widest(scope.slots[left].type, scope.slots[right].type)
            assert wide is not None
            # Empty only where a side had an empty key, which matches nothing and is kept.
            slot = Slot(name, wide, None if filled else VALUE)
        slots = [each for at, each in enumerate(scope.slots) if at != right]
        slots[left] = slot
        columns = [[each.name, keep[at]] for at, each in enumerate(scope.slots) if at != right]
        typed = {key: left if at == right else at - (at > right) for key, at in scope.typed.items()}
        return self._then({"do": "select", "columns": columns}, Scope(tuple(slots), typed, scope.gone))

    def order_by(self, *columns: Expression[object] | Ordering) -> Self:
        """Sort by these, the first one first. column.desc() is from the largest to the smallest."""
        if not columns:
            raise QueryError("order_by() needs a column. Write order_by(Order.price.desc()).")
        keys = orderings(columns, "order_by()")
        if self._db.mode == "oltp" and any(key.column._fn != "ref" for key in keys):
            raise self._needs_olap("order_by() a calculation")
        return self._then({"do": "sort", "by": sort_keys(keys, self._scope)})

    def limit(self, n: int, *, per: Expression[object] | Sequence[Expression[object]] | None = None,
              skip: int = 0) -> Self:
        """The first n rows, or the first n for each value of per. skip leaves out the ones before."""
        for name, value in (("limit()", n), ("skip=", skip)):
            if type(value) is not int or value < 0:
                raise QueryError(f"{name} needs a whole number from 0, not {shown(value)}. Write "
                                 f"{'limit(10)' if value is n else 'limit(10, skip=20)'}.")
        step: dict[str, object] = {"do": "limit", "rows": n}
        if skip:
            step["skip"] = skip
        if per is not None:
            self._olap("limit(per=...)")
            columns = (per,) if isinstance(per, Expression | str) or not isinstance(per, Sequence) else per
            step["per"] = [bind(key.column, self._scope)[0] for key in orderings(columns, "per=")]
        return self._then(step)

    def distinct(self) -> Self:
        """Each different row once."""
        self._olap("distinct()")
        return self._then({"do": "distinct"})

    def union(self, other: Self) -> Self:
        """The rows of both, repeated ones included. The columns go by position."""
        self._olap("union()")
        if not isinstance(other, _Steps):
            raise QueryError("union() needs a query. Write union(db.table(Order)).")
        if other._db is not self._db:
            raise QueryError(f"The two sides come from different {type(self._db).__name__} objects. Take both tables from the same one.")
        mine, theirs = self._scope.slots, other._scope.slots
        if len(mine) != len(theirs):
            raise QueryError(f"union() needs the same columns on both sides, and there are {len(mine)} here and "
                             f"{len(theirs)} there. Pick them with select() on each side.")
        slots = []
        for at, (a, b) in enumerate(zip(mine, theirs, strict=True)):
            wide = widest(a.type, b.type)
            if wide is None:
                raise QueryError(f'union() needs the same types on both sides. Column {at + 1} is "{a.name}", '
                                 f'{PHRASES[a.type.kind]}, here and "{b.name}", {PHRASES[b.type.kind]}, there. '
                                 "Put them in the same order with select() on each side.")
            slots.append(Slot(a.name, wide, a.empty if a.empty is not None else b.empty))
        return self._then(_Pair("union", other), Scope(tuple(slots), self._scope.typed, self._scope.gone))

    def _explode(self, column: Expression[object]) -> Any:
        self._olap("explode()")
        if not isinstance(column, Expression):
            raise self._not_a_column(column, "explode()")
        if column._fn != "ref":
            raise QueryError("explode() needs a column of this step, not a calculation. Write "
                             "with_columns(part=...).explode(col.part).")
        at = self._scope.find(column._owner, column._name or "")
        slot = self._scope.slots[at]
        if slot.type.item is None:
            hint = 'Write with_columns(part=column.split(",")).explode(col.part).' if slot.type.kind == "text" \
                else "Leave it out."
            raise QueryError(f"explode() needs a list, and {label(column)} is {PHRASES[slot.type.kind]}. {hint}")
        slots = list(self._scope.slots)
        slots[at] = Slot(slot.name, slot.type.item[0], VALUE if slot.type.item[1] else None)
        typed = {key: where for key, where in self._scope.typed.items() if where != at}
        return self._then({"do": "explode", "column": at}, Scope(tuple(slots), typed, self._scope.gone), Row)

    # Asking for rows
    async def _tree(self) -> tuple[dict[str, object], bool]:
        """The source and steps as the server reads them, and whether a table was already known."""
        source, known = await self._db._resolve(self._source)
        steps: list[object] = []
        for step in self._steps:
            if isinstance(step, _Pair):
                other, other_known = await step.other._tree()
                known = known or other_known
                made: dict[str, object] = {"do": step.do, "with": other}
                if step.do == "join":
                    made.update({"on": step.on, "how": step.how})
                steps.append(made)
            else:
                steps.append(step)
        return {"from": source, "steps": steps}, known

    async def _ask(self, operation: str, decode: object, **more: object) -> Any:
        """Send the plan. A table that another program made again gets one more try."""
        await self._db._transport._begin()
        tree, known = await self._tree()
        try:
            return await self._db._send(operation, {"plan": {"version": 2, **tree}, **more}, decode)
        except (NotFoundError, ValidationError, ProtocolError) as error:
            if not known:
                raise
            # When a model no longer fits its table, this says so better than the server can.
            self._db._forget()
            now, _ = await self._tree()
            if now == tree or isinstance(error, ProtocolError):
                raise
        return await self._db._send(operation, {"plan": {"version": 2, **now}, **more}, decode)

    def _parts(self, decode: object, **more: object) -> _Parts:
        return _Parts(self, decode, more)

    def _row_parts(self) -> _Parts:
        from ._rows import page_decoder

        self._one_of_each()
        return self._parts(page_decoder(self._scope.slots, self._shape))

    def _collect(self) -> Coroutine[object, object, list[R]]:
        parts = self._row_parts()

        async def collect() -> list[R]:
            rows: list[R] = []
            while (part := await parts.next()) is not None:
                rows += part
            return rows

        return collect()

    def _first(self) -> Coroutine[object, object, R | None]:
        self._one_of_each()
        one = self.limit(1)

        async def first() -> R | None:
            found = await one._collect()
            return found[0] if found else None

        return first()

    def _count(self) -> Coroutine[object, object, int]:
        from ._rows import decode_count

        return self._ask("query.count", decode_count)

    def _explain(self) -> Coroutine[object, object, str]:
        from ._rows import decode_text

        return self._ask("query.explain", decode_text)

    def _show(self, n: int) -> Coroutine[object, object, None]:
        from ._rows import table_text

        self._one_of_each()
        rows, names = self.limit(n + 1), list(self._scope.named)

        async def show() -> None:
            found = await rows._collect()
            print(table_text(names, found[:n], len(found) > n))

        return show()

    def _to_arrow(self) -> Coroutine[object, object, pyarrow.Table]:
        from ._rows import to_arrow

        self._olap("to_arrow()")
        self._one_of_each()
        return to_arrow(self)

    def _to_pandas(self) -> Coroutine[object, object, pandas.DataFrame]:
        from ._rows import to_pandas

        self._one_of_each()
        return to_pandas(self)

    def _to_polars(self) -> Coroutine[object, object, polars.DataFrame]:
        from ._rows import to_polars

        self._one_of_each()
        return to_polars(self)

    def _save(self, name: str, mode: str, job: str | None) -> Coroutine[object, object, int]:
        from ._rows import decode_saved

        self._olap("save()")
        self._one_of_each()
        if mode not in _MODES:
            other = {"overwrite": "replace", "upsert": "merge", "error": "create", "errorifexists": "create",
                     "insert": "append"}.get(mode) if isinstance(mode, str) else None
            raise QueryError(f'mode="{mode}" is mode="{other}" here.' if other
                             else f"There is no mode {shown(mode)}. {suggest(str(mode), _MODES, 'There is')}")
        if not isinstance(name, str) or not name.isidentifier() or not name.isascii() or len(name) > 64:
            raise QueryError(f"{shown(name)} can't be the name of a table. Use letters, digits and _, such as "
                             'save("best_countries").')
        if job is not None and (not isinstance(job, str) or not job):
            raise QueryError('job= is a text that names this run. Write job="2026-12-22".')
        return self._ask("query.save", decode_saved, name=name, mode=mode, job=job)

    def _stream(self, kind: type[_K], step: str, format: str, batch_rows: int, prefetch_batches: int, drop_last: bool,
                snapshot: str | None, shard: int) -> _K:
        from .stream import _batch_stream

        self._olap(step)
        self._one_of_each()
        return _batch_stream(kind, self._db._transport, self._stream_plan, self._scope.slots, self._shape,
                             batch_rows=batch_rows, prefetch_batches=prefetch_batches, format=format, drop_last=drop_last,
                             snapshot=snapshot, shard=shard)

    def _stream_snapshot(self, kind: type[_K], shards: int) -> _K:
        from .stream import _stream_snapshot

        self._olap("stream_snapshot()")
        self._one_of_each()
        return _stream_snapshot(kind, self._db._transport, self._stream_plan, shards)

    async def _planned(self) -> dict[str, object]:
        """The plan as the server reads it."""
        return {"version": 2, **(await self._tree())[0]}

    async def _stream_plan(self) -> dict[str, object]:
        """A stream isn't asked for twice as other queries are, so it looks up its tables before it starts."""
        self._db._forget()
        return await self._planned()


class _Parts:
    """The parts of an answer, all from the moment it was asked. Each one is a request."""

    def __init__(self, query: _Steps[Any], decode: object, more: dict[str, object]) -> None:
        self._query = query
        self._decode = decode
        self._more = more
        self._after: str | None = ""

    async def next(self) -> Any:
        """The next part, or None after the last one."""
        if self._after is None:
            return None
        if self._after:
            answer = await self._query._db._send("query.collect", {"next": self._after}, self._decode)
        else:
            answer = await self._query._ask("query.collect", self._decode, **self._more)
        part, self._after = cast("tuple[Any, str | None]", answer)
        return part


class Query(_Steps[R]):
    """A question about one or more tables."""

    __slots__ = ()
    _loop = "for row in"

    # These give a query with other rows, so each class says which.
    @overload
    def select(self, shape: type[S], /) -> Query[S]: ...
    @overload
    def select(self, /, *columns: Expression[object], **named: Expression[object]) -> Query[Row]: ...
    def select(self, /, *columns: object, **named: Expression[object]) -> object:
        """Say what each row of the answer has: a model, or columns and name=calculation.

        With a total such as sum() or count(), the other columns are the groups.
        """
        return self._select(*columns, **named)

    def with_columns(self, /, **named: Expression[object]) -> Query[Row]:
        """Keep every column and add these. One with the name of another takes its place."""
        return cast("Query[Row]", self._with_columns(**named))

    @overload
    def join(self, other: Query[O_], on: Expression[bool | None] | str, how: Few) -> Self: ...
    @overload
    def join(self, other: Query[O_], on: Expression[bool | None] | str, how: Many = "inner") -> Query[Row]: ...
    def join(self, other: Query[O_], on: Expression[bool | None] | str, how: str = "inner") -> object:
        """Match rows with another query, by a condition or by the name of a column that both have.

        inner keeps the rows with a match, left also those of this side without one, right those of the other
        and full those of both. semi keeps the rows of this side that have a match, and anti those that don't.
        """
        return self._join(other, on, how)

    def explode(self, column: Expression[object]) -> Query[Row]:
        """One row for each item of a list, which takes the place of the list. An empty list gives no row."""
        return cast("Query[Row]", self._explode(column))

    def collect(self) -> list[R]:
        """All rows, in memory. For many of them write for row in query."""
        return run(self._collect())

    def __iter__(self) -> Iterator[R]:
        """One row after another, for answers of any size. It reads one part at a time."""
        # Checked here and not at the first row, so that an error is on the line of the loop.
        parts = self._row_parts()
        return (row for part in iter(lambda: run(parts.next()), None) for row in part)

    def first(self) -> R | None:
        """The first row, or None."""
        return run(self._first())

    def count(self) -> int:
        """How many rows."""
        return run(self._count())

    def explain(self) -> str:
        """What the server will read and do, without doing it."""
        return run(self._explain())

    def show(self, n: int = 20) -> None:
        """Print the first rows as a table."""
        run(self._show(n))

    def to_arrow(self) -> pyarrow.Table:
        """All rows as an Arrow table. Needs pyarrow."""
        return run(self._to_arrow())

    def to_pandas(self) -> pandas.DataFrame:
        """All rows as a pandas data frame. Needs pandas."""
        return run(self._to_pandas())

    def to_polars(self) -> polars.DataFrame:
        """All rows as a Polars data frame. Needs polars."""
        return run(self._to_polars())

    def save(self, name: str, mode: SaveMode = "create", *, job: str | None = None) -> int:
        """Write the rows to a table inside the database, in one commit, and return how many.

        create needs a new name. replace, append and merge change the table: merge replaces the rows with the
        same key and adds the others. A job that already finished does nothing when it is repeated.
        """
        return run(self._save(name, mode, job))

    def stream(self, *, batch_rows: int = 64, prefetch_batches: int = 1, drop_last: bool = False,
               snapshot: str | None = None, shard: int = 0) -> BatchStream[list[R]]:
        """Batches of one size, for training. Use it in a with block. For plain rows write for row in query."""
        from .stream import BatchStream

        return self._stream(BatchStream, "stream()", "rows", batch_rows, prefetch_batches, drop_last, snapshot, shard)

    def stream_arrow(self, *, batch_rows: int = 64, prefetch_batches: int = 1, drop_last: bool = False,
                     snapshot: str | None = None, shard: int = 0) -> BatchStream[pyarrow.RecordBatch]:
        """The same batches as Arrow record batches. Needs pyarrow."""
        from .stream import BatchStream

        return self._stream(BatchStream, "stream_arrow()", "arrow", batch_rows, prefetch_batches, drop_last, snapshot, shard)

    def stream_snapshot(self, *, shards: int) -> StreamSnapshot:
        """One moment of this query, for several streams that each read a part of it."""
        from .stream import StreamSnapshot

        return self._stream_snapshot(StreamSnapshot, shards)

    def _plan(self) -> dict[str, object]:
        return run(self._planned())


class AsyncQuery(_Steps[R]):
    """A question about one or more tables, from an AsyncDatabase. The steps are those of Query, and asking is awaited."""

    __slots__ = ()
    _loop = "async for row in"

    @overload
    def select(self, shape: type[S], /) -> AsyncQuery[S]: ...
    @overload
    def select(self, /, *columns: Expression[object], **named: Expression[object]) -> AsyncQuery[Row]: ...
    def select(self, /, *columns: object, **named: Expression[object]) -> object:
        """Say what each row of the answer has: a model, or columns and name=calculation.

        With a total such as sum() or count(), the other columns are the groups.
        """
        return self._select(*columns, **named)

    def with_columns(self, /, **named: Expression[object]) -> AsyncQuery[Row]:
        """Keep every column and add these. One with the name of another takes its place."""
        return cast("AsyncQuery[Row]", self._with_columns(**named))

    @overload
    def join(self, other: AsyncQuery[O_], on: Expression[bool | None] | str, how: Few) -> Self: ...
    @overload
    def join(self, other: AsyncQuery[O_], on: Expression[bool | None] | str, how: Many = "inner") -> AsyncQuery[Row]: ...
    def join(self, other: AsyncQuery[O_], on: Expression[bool | None] | str, how: str = "inner") -> object:
        """Match rows with another query, by a condition or by the name of a column that both have.

        inner keeps the rows with a match, left also those of this side without one, right those of the other
        and full those of both. semi keeps the rows of this side that have a match, and anti those that don't.
        """
        return self._join(other, on, how)

    def explode(self, column: Expression[object]) -> AsyncQuery[Row]:
        """One row for each item of a list, which takes the place of the list. An empty list gives no row."""
        return cast("AsyncQuery[Row]", self._explode(column))

    if not TYPE_CHECKING:
        def __iter__(self):
            raise QueryError("This query comes from an AsyncDatabase. Write async for row in query, or await query.collect().")

    def collect(self) -> Wait[list[R]]:
        """All rows, in memory. For many of them write async for row in query."""
        return self._collect()

    def __aiter__(self) -> AsyncIterator[R]:
        """One row after another, for answers of any size. It reads one part at a time."""
        # Checked here and not at the first row, so that an error is on the line of the loop.
        parts = self._row_parts()

        async def rows() -> AsyncIterator[R]:
            while (part := await parts.next()) is not None:
                for row in part:
                    yield row

        return rows()

    def first(self) -> Wait[R | None]:
        """The first row, or None."""
        return self._first()

    def count(self) -> Wait[int]:
        """How many rows."""
        return self._count()

    def explain(self) -> Wait[str]:
        """What the server will read and do, without doing it."""
        return self._explain()

    def show(self, n: int = 20) -> Wait[None]:
        """Print the first rows as a table."""
        return self._show(n)

    def to_arrow(self) -> Wait[pyarrow.Table]:
        """All rows as an Arrow table. Needs pyarrow."""
        return self._to_arrow()

    def to_pandas(self) -> Wait[pandas.DataFrame]:
        """All rows as a pandas data frame. Needs pandas."""
        return self._to_pandas()

    def to_polars(self) -> Wait[polars.DataFrame]:
        """All rows as a Polars data frame. Needs polars."""
        return self._to_polars()

    def save(self, name: str, mode: SaveMode = "create", *, job: str | None = None) -> Wait[int]:
        """Write the rows to a table inside the database, in one commit, and return how many.

        create needs a new name. replace, append and merge change the table: merge replaces the rows with the
        same key and adds the others. A job that already finished does nothing when it is repeated.
        """
        return self._save(name, mode, job)

    def stream(self, *, batch_rows: int = 64, prefetch_batches: int = 1, drop_last: bool = False,
               snapshot: str | None = None, shard: int = 0) -> AsyncBatchStream[list[R]]:
        """Batches of one size, for training. Use it in an async with block. For plain rows write async for row in query."""
        from .stream import AsyncBatchStream

        return self._stream(AsyncBatchStream, "stream()", "rows", batch_rows, prefetch_batches, drop_last, snapshot, shard)

    def stream_arrow(self, *, batch_rows: int = 64, prefetch_batches: int = 1, drop_last: bool = False,
                     snapshot: str | None = None, shard: int = 0) -> AsyncBatchStream[pyarrow.RecordBatch]:
        """The same batches as Arrow record batches. Needs pyarrow."""
        from .stream import AsyncBatchStream

        return self._stream(AsyncBatchStream, "stream_arrow()", "arrow", batch_rows, prefetch_batches, drop_last, snapshot, shard)

    def stream_snapshot(self, *, shards: int) -> AsyncStreamSnapshot:
        """One moment of this query, for several streams that each read a part of it."""
        from .stream import AsyncStreamSnapshot

        return self._stream_snapshot(AsyncStreamSnapshot, shards)


Query._question = Query
AsyncQuery._question = AsyncQuery


class _Pair:
    """A join or a union, which holds the other query until the plan is sent."""

    __slots__ = ("do", "how", "on", "other")

    def __init__(self, do: str, other: _Steps[Any], on: Wire | None = None, how: str = "") -> None:
        self.do = do
        self.other = other
        self.on = on
        self.how = how


if not TYPE_CHECKING:
    for _kind in (_Steps, Query, AsyncQuery):
        on_user_line(_kind)
