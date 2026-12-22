"""Working sketch of the OLAP query interface in plans/olap-replaces-pyspark.md. Not product code.

It fixes the names and the types, and runs on DuckDB so that tpch.py can check that every
TPC-H question can be asked. The product sends the same query to the server instead.
"""
from __future__ import annotations

import difflib
import inspect
from collections.abc import Callable, Iterable, Iterator
from copy import copy
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import (
    TYPE_CHECKING, ClassVar, Generic, Literal, Protocol, Self, TypeVar, cast, dataclass_transform, overload,
)

Value = str | int | float | Decimal | bool | date | datetime | timedelta | None
T = TypeVar("T")
V = TypeVar("V", str, int, float, Decimal, bool, date, datetime)
N = TypeVar("N", int, float, Decimal)
M = TypeVar("M")


class QueryError(Exception):
    """The query is wrong. Raised while it is built, before anything is sent."""


class Scope:
    """The columns a step can see, by model and by plain name."""

    def __init__(self) -> None:
        self.typed: dict[tuple[type, str], str] = {}
        self.plain: dict[str, list[str]] = {}
        self.optional: set[type] = set()

    def add(self, owner: type | None, name: str, sql: str) -> None:
        if owner is not None:
            self.typed[owner, name] = sql
        self.plain.setdefault(name, []).append(sql)

    def find(self, owner: type | None, name: str) -> str:
        if owner is not None:
            if (owner, name) in self.typed:
                return self.typed[owner, name]
            raise QueryError(f"{owner.__name__}.{name} is not in this step. Did you forget to join {owner.__name__}?")
        found = self.plain.get(name, [])
        if len(found) > 1:
            raise QueryError(f'Two tables have a column "{name}". Write Model.{name} to say which one.')
        if not found:
            close = difflib.get_close_matches(name, self.plain, 1)
            hint = f' Did you mean "{close[0]}"?' if close else ""
            raise QueryError(f'There is no column "{name}".{hint} This step has: {", ".join(self.plain)}.')
        return found[0]


class Expression:
    """Anything that has a value for each row or group."""

    _sql: Callable[[Scope], str]
    _total: bool = False      # needs a group
    _window: bool = False     # looks at other rows of the result
    _owners: frozenset[type] = frozenset()
    _declared_optional: bool = False
    _no_row_is_null: bool = False
    _name: str | None = None
    _reference: tuple[type, str] | None = None

    def _make(self, sql: Callable[[Scope], str], *others: object, total: bool | None = None,
              window: bool | None = None) -> Column[object]:
        parts = [self, *(item for item in others if isinstance(item, Expression))]
        made: Column[object] = Column.__new__(Column)
        made._sql = sql
        made._total = any(p._total for p in parts) if total is None else total
        made._window = any(p._window for p in parts) if window is None else window
        made._owners = frozenset[type]().union(*(p._owners for p in parts))
        made._declared_optional = any(p._declared_optional for p in parts)
        made._no_row_is_null = any(p._no_row_is_null for p in parts)
        return made

    def desc(self) -> Expression:
        return self._make(lambda s: f"{self._sql(s)} DESC NULLS LAST")

    def __bool__(self) -> bool:
        raise QueryError("Use & | ~ instead of and, or, not. where(a, b) already means both.")


def _literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).upper()
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value}'"
    if isinstance(value, date):
        return f"DATE '{value}'"
    if isinstance(value, timedelta):
        return f"INTERVAL {int(value.total_seconds())} SECOND"
    return str(value)


def _to_sql(value: object, scope: Scope) -> str:
    return value._sql(scope) if isinstance(value, Expression) else _literal(value)


class Column(Expression, Generic[T]):
    """A column. On a model it is Column[T], on a row it is the T itself."""

    @overload
    def __get__(self, row: None, owner: type) -> Column[T]: ...
    @overload
    def __get__(self, row: object, owner: type) -> T: ...
    def __get__(self, row: object, owner: type) -> Column[T] | T:
        if row is not None:
            raise AttributeError(self._name)
        return _reference(owner, cast(str, self._name))  # type: ignore[return-value]

    if TYPE_CHECKING:
        def __set__(self, row: object, value: T) -> None: ...

    def __set_name__(self, owner: type, name: str) -> None:
        self._name = name

    def _op(self, op: str, other: object, *, swap: bool = False) -> Column[object]:
        def sql(s: Scope) -> str:
            left, right = _to_sql(self, s), _to_sql(other, s)
            return f"({right} {op} {left})" if swap else f"({left} {op} {right})"
        return self._make(sql, other)

    def _call(self, template: str, *args: object) -> Column[object]:
        return self._make(lambda s: template.format(self._sql(s), *(_to_sql(a, s) for a in args)), *args)

    # Comparisons. The other side has the same type.
    def __eq__(self, other: T | Column[T]) -> Column[bool]:  # type: ignore[override]
        if other is None:
            raise QueryError("Nothing equals an empty value. Use .is_null().")
        return self._op("=", other)  # type: ignore[return-value]

    def __ne__(self, other: T | Column[T]) -> Column[bool]:  # type: ignore[override]
        if other is None:
            raise QueryError("Nothing equals an empty value. Use ~column.is_null().")
        return self._op("<>", other)  # type: ignore[return-value]

    @overload
    def __lt__(self: Column[Decimal] | Column[Decimal | None], other: int | Column[int]) -> Column[bool]: ...
    @overload
    def __lt__(self, other: T | Column[T]) -> Column[bool]: ...
    def __lt__(self, other: object) -> object:
        return self._op("<", other)

    @overload
    def __le__(self: Column[Decimal] | Column[Decimal | None], other: int | Column[int]) -> Column[bool]: ...
    @overload
    def __le__(self, other: T | Column[T]) -> Column[bool]: ...
    def __le__(self, other: object) -> object:
        return self._op("<=", other)

    @overload
    def __gt__(self: Column[Decimal] | Column[Decimal | None], other: int | Column[int]) -> Column[bool]: ...
    @overload
    def __gt__(self, other: T | Column[T]) -> Column[bool]: ...
    def __gt__(self, other: object) -> object:
        return self._op(">", other)

    @overload
    def __ge__(self: Column[Decimal] | Column[Decimal | None], other: int | Column[int]) -> Column[bool]: ...
    @overload
    def __ge__(self, other: T | Column[T]) -> Column[bool]: ...
    def __ge__(self, other: object) -> object:
        return self._op(">=", other)

    __hash__ = None  # type: ignore[assignment]

    def between(self, low: T, high: T) -> Column[bool]:
        """From low to high, both included."""
        return self._call("({} BETWEEN {} AND {})", low, high)  # type: ignore[return-value]

    def is_in(self, values: Iterable[T]) -> Column[bool]:
        listed = ", ".join(_literal(value) for value in values)
        return self._make(lambda s: f"({self._sql(s)} IN ({listed}))")  # type: ignore[return-value]

    def is_null(self) -> Column[bool]:
        return self._call("({} IS NULL)")  # type: ignore[return-value]

    # Conditions
    def __and__(self: Column[bool], other: Column[bool]) -> Column[bool]:
        return self._op("AND", other)  # type: ignore[return-value]

    def __or__(self: Column[bool], other: Column[bool]) -> Column[bool]:
        return self._op("OR", other)  # type: ignore[return-value]

    def __invert__(self: Column[bool]) -> Column[bool]:
        return self._call("(NOT {})")  # type: ignore[return-value]

    # Arithmetic. Whole numbers mix with decimals and floats; decimals and floats do not mix.
    @overload
    def __add__(self: Column[N], other: N | Column[N]) -> Column[N]: ...
    @overload
    def __add__(self: Column[Decimal], other: int | Column[int]) -> Column[Decimal]: ...
    @overload
    def __add__(self: Column[date], other: timedelta) -> Column[date]: ...
    def __add__(self, other: object) -> object:
        return self._op("+", other)

    @overload
    def __sub__(self: Column[N], other: N | Column[N]) -> Column[N]: ...
    @overload
    def __sub__(self: Column[Decimal], other: int | Column[int]) -> Column[Decimal]: ...
    @overload
    def __sub__(self: Column[date], other: timedelta) -> Column[date]: ...
    def __sub__(self, other: object) -> object:
        return self._op("-", other)

    @overload
    def __mul__(self: Column[N], other: N | Column[N]) -> Column[N]: ...
    @overload
    def __mul__(self: Column[Decimal], other: int | Column[int]) -> Column[Decimal]: ...
    @overload
    def __mul__(self: Column[int], other: Decimal | Column[Decimal]) -> Column[Decimal]: ...
    def __mul__(self, other: object) -> object:
        return self._op("*", other)

    @overload
    def __truediv__(self: Column[Decimal], other: Decimal | int | Column[Decimal] | Column[int]) -> Column[Decimal]: ...
    @overload
    def __truediv__(self: Column[int], other: int | Column[int]) -> Column[float]: ...
    @overload
    def __truediv__(self: Column[float], other: float | Column[float] | Column[int]) -> Column[float]: ...
    def __truediv__(self, other: object) -> object:
        return self._op("/", other)

    @overload
    def __radd__(self: Column[N], other: N) -> Column[N]: ...
    @overload
    def __radd__(self: Column[Decimal], other: int) -> Column[Decimal]: ...
    def __radd__(self, other: object) -> object:
        return self._op("+", other, swap=True)

    @overload
    def __rsub__(self: Column[N], other: N) -> Column[N]: ...
    @overload
    def __rsub__(self: Column[Decimal], other: int) -> Column[Decimal]: ...
    def __rsub__(self, other: object) -> object:
        return self._op("-", other, swap=True)

    @overload
    def __rmul__(self: Column[N], other: N) -> Column[N]: ...
    @overload
    def __rmul__(self: Column[Decimal], other: int) -> Column[Decimal]: ...
    def __rmul__(self, other: object) -> object:
        return self._op("*", other, swap=True)

    # Text
    def contains(self: Column[str], text: str) -> Column[bool]:
        return self._call("contains({}, {})", text)  # type: ignore[return-value]

    def starts_with(self: Column[str], text: str) -> Column[bool]:
        return self._call("starts_with({}, {})", text)  # type: ignore[return-value]

    def ends_with(self: Column[str], text: str) -> Column[bool]:
        return self._call("ends_with({}, {})", text)  # type: ignore[return-value]

    def matches(self: Column[str], pattern: str) -> Column[bool]:
        return self._call("regexp_matches({}, {})", pattern)  # type: ignore[return-value]

    def slice(self: Column[str], start: int, length: int) -> Column[str]:
        """Characters from start, counted from 0 as in Python."""
        return self._call("substring({}, {}, {})", start + 1, length)  # type: ignore[return-value]

    # Dates
    def trunc(self: Column[date] | Column[datetime], unit: Literal["year", "quarter", "month", "week", "day"]) -> Column[date]:
        """The first day of the year, quarter, month or week the moment is in."""
        return self._call(f"CAST(date_trunc('{unit}', {{}}) AS DATE)")  # type: ignore[return-value]

    def year(self: Column[date] | Column[datetime]) -> Column[int]:
        return self._call("year({})")  # type: ignore[return-value]

    # Empty values
    @overload
    def fill_null(self: Column[V | None], value: V | Column[V]) -> Column[V]: ...
    @overload
    def fill_null(self: Column[V], value: V | Column[V]) -> Column[V]: ...
    def fill_null(self, value: object) -> object:
        """Use value where this column is empty."""
        made = self._call("coalesce({}, {})", value)
        made._declared_optional = True
        return made

    def optional(self) -> Column[T | None]:
        """Accept that this column can be empty in the result."""
        made = self._call("{}")
        made._declared_optional = True
        return made  # type: ignore[return-value]

    # Totals. In select(), the columns that aren't totals are the groups.
    def _aggregate(self, template: str, *, no_row_is_null: bool = True) -> Column[object]:
        if self._total:
            raise QueryError("A total of a total needs two steps: select() the first one, then select() again.")
        made = self._call(template)
        made._total = True
        made._no_row_is_null = no_row_is_null
        if not no_row_is_null:
            made._owners = frozenset()
        return made

    # Written out for each type: both checkers then name the column that can't be added up.
    @overload
    def sum(self: Column[int]) -> Column[int]: ...
    @overload
    def sum(self: Column[float]) -> Column[float]: ...
    @overload
    def sum(self: Column[Decimal]) -> Column[Decimal]: ...
    @overload
    def sum(self: Column[int | None]) -> Column[int | None]: ...  # type: ignore[overload-overlap]  # pyright: ignore[reportOverlappingOverload]
    @overload
    def sum(self: Column[float | None]) -> Column[float | None]: ...  # type: ignore[overload-overlap]
    @overload
    def sum(self: Column[Decimal | None]) -> Column[Decimal | None]: ...
    def sum(self) -> object:
        return self._aggregate("sum({})")

    @overload
    def avg(self: Column[int]) -> Column[float]: ...
    @overload
    def avg(self: Column[float]) -> Column[float]: ...
    @overload
    def avg(self: Column[Decimal]) -> Column[Decimal]: ...
    @overload
    def avg(self: Column[int | None]) -> Column[float | None]: ...  # type: ignore[overload-overlap]  # pyright: ignore[reportOverlappingOverload]
    @overload
    def avg(self: Column[float | None]) -> Column[float | None]: ...  # type: ignore[overload-overlap]
    @overload
    def avg(self: Column[Decimal | None]) -> Column[Decimal | None]: ...
    def avg(self) -> object:
        return self._aggregate("avg({})")

    def min(self) -> Column[T]:
        return self._aggregate("min({})")  # type: ignore[return-value]

    def max(self) -> Column[T]:
        return self._aggregate("max({})")  # type: ignore[return-value]

    def count(self) -> Column[int]:
        """How many are not empty."""
        return self._aggregate("count({})", no_row_is_null=False)  # type: ignore[return-value]

    def count_distinct(self, *, error: float | None = None) -> Column[int]:
        """Different values. With error=0.01 it is quicker and within 1%."""
        fn = "count(DISTINCT {})" if error is None else "approx_count_distinct({})"
        return self._aggregate(fn, no_row_is_null=False)  # type: ignore[return-value]

    def percentile(self: Column[N], at: float) -> Column[N]:
        """percentile(0.5) is the median."""
        return self._aggregate(f"quantile_cont({{}}, {at})")  # type: ignore[return-value]

    # Other rows
    def over(self, *per: Expression, order_by: Expression | None = None,
             last: int | timedelta | None = None) -> Column[T]:
        """Compute over the rows with the same per, and keep every row. over() is the whole result.

        With order_by it runs from the first row to this one, or over the last 7 rows, or the
        last timedelta(days=7).
        """
        if last is not None and order_by is None:
            raise QueryError("last= needs order_by=: the last rows of what?")

        def sql(s: Scope) -> str:
            parts = ["PARTITION BY " + ", ".join(p._sql(s) for p in per)] if per else []
            if order_by is not None:
                parts.append("ORDER BY " + order_by._sql(s))
            if isinstance(last, int):
                parts.append(f"ROWS BETWEEN {last - 1} PRECEDING AND CURRENT ROW")
            elif last is not None:
                parts.append(f"RANGE BETWEEN {_literal(last)} PRECEDING AND CURRENT ROW")
            return f"{self._sql(s)} OVER ({' '.join(parts)})"
        return self._make(sql, *per, order_by, total=False, window=True)  # type: ignore[return-value]


def _reference(owner: type | None, name: str) -> Column[object]:
    made: Column[object] = Column.__new__(Column)
    made._sql = lambda s: s.find(owner, name)
    made._owners = frozenset((owner,)) if owner is not None else frozenset()
    made._name = name
    made._reference = (owner, name) if owner is not None else None
    return made


class _Col:
    """col.price is the column "price" of this step, when there is no model."""

    def __getattr__(self, name: str) -> Untyped:
        if name.startswith("__"):
            raise AttributeError(name)
        return cast("Untyped", _reference(None, name))

    __getitem__ = __getattr__


if TYPE_CHECKING:
    class Untyped(Column[Value]):
        """A column whose type is known when the query is built, not in the editor."""
        def __lt__(self, other: object) -> Column[bool]: ...
        def __le__(self, other: object) -> Column[bool]: ...
        def __gt__(self, other: object) -> Column[bool]: ...
        def __ge__(self, other: object) -> Column[bool]: ...
        def __add__(self, other: object) -> Untyped: ...
        def __sub__(self, other: object) -> Untyped: ...
        def __mul__(self, other: object) -> Untyped: ...
        def __truediv__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def sum(self) -> Untyped: ...  # type: ignore[override]
        def avg(self) -> Untyped: ...  # type: ignore[override]
        def trunc(self, unit: Literal["year", "quarter", "month", "week", "day"]) -> Untyped: ...  # type: ignore[override]
        def contains(self, text: str) -> Column[bool]: ...

col = _Col()


def _function(sql: str, *, total: bool) -> Column[int]:
    made: Column[int] = Column.__new__(Column)
    made._sql = lambda s: sql
    made._total = total
    return made


def count() -> Column[int]:
    """How many rows."""
    return _function("count(*)", total=True)


def rank() -> Column[int]:
    """1 for the first in the order of over(). Equal rows share a rank."""
    return _function("rank()", total=False)


class When(Column[T | None], Generic[T]):
    _cases: list[tuple[Column[bool], object]]

    def when(self, condition: Column[bool], value: Column[T] | T) -> When[T]:
        return _when([*self._cases, (condition, value)])

    def otherwise(self, value: Column[T] | T) -> Column[T]:
        return _case(self._cases, value, Column)


def _case(cases: list[tuple[Column[bool], object]], other: object, kind: type[M]) -> M:
    parts = [p for case in cases for p in case if isinstance(p, Expression)]
    made = parts[0]._make(lambda s: "CASE " + " ".join(
        f"WHEN {c._sql(s)} THEN {_to_sql(v, s)}" for c, v in cases) + f" ELSE {_to_sql(other, s)} END", *parts[1:], other)
    result = kind.__new__(kind)
    result.__dict__.update(made.__dict__)
    return result


def _when(cases: list[tuple[Column[bool], object]]) -> When[T]:
    made: When[T] = _case(cases, None, When)
    made._cases = cases
    return made


@overload
def when(condition: Column[bool], value: Column[T]) -> When[T]: ...
@overload
def when(condition: Column[bool], value: V) -> When[V]: ...
def when(condition: Column[bool], value: object) -> object:
    """when(a, 1).when(b, 2).otherwise(3). Without otherwise() the rest is empty."""
    made: When[object] = _when([(condition, value)])
    return made


def column(*, default: T, index: bool = False, unique: bool = False) -> Column[T]:  # pyright: ignore[reportInvalidTypeVarUse]
    """Options of a model's column."""
    made: Column[T] = Column.__new__(Column)
    return made


@dataclass_transform(kw_only_default=True, field_specifiers=(column,))
class Model:
    """A table, or the shape of an answer."""

    __columns__: ClassVar[dict[str, Expression]]
    __table__: ClassVar[str | None] = None
    __key__: ClassVar[str | None] = None

    def __init_subclass__(cls, table: str | None = None, key: str | None = None) -> None:
        cls.__table__ = table or cls.__table__
        cls.__key__ = key or cls.__key__
        columns = dict(getattr(cls, "__columns__", {}))
        for name, annotation in inspect.get_annotations(cls).items():
            if "Column[" in str(annotation) and "ClassVar" not in str(annotation):
                made: Column[object] = Column.__new__(Column)
                made._name = name
                setattr(cls, name, made)
                columns[name] = made
        columns.update({n: v for n, v in cls.__dict__.items() if isinstance(v, Expression)})
        cls.__columns__ = columns

    def __init__(self, **values: object) -> None:
        for name in self.__columns__:
            object.__setattr__(self, name, None)
        self.__dict__.update(values)

    def __setattr__(self, name: str, value: object) -> None:
        self.__dict__[name] = value

    if not TYPE_CHECKING:
        def __getattribute__(self, name):
            values = object.__getattribute__(self, "__dict__")
            return values[name] if name in values else object.__getattribute__(self, name)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({', '.join(f'{k}={v!r}' for k, v in self.__dict__.items())})"

    @classmethod
    def alias(cls) -> type[Self]:
        """The same table a second time, to join it with itself."""
        return cast("type[Self]", type(cls.__name__ + "_2", (cls,), {}))


class Row:
    """One row of a query without a model: row.price or row["price"]."""

    def __init__(self, values: dict[str, Value]) -> None:
        self.__dict__.update(values)

    def __getattr__(self, name: str) -> Value:
        raise AttributeError(name)

    def __getitem__(self, name: str) -> Value:
        return cast(Value, self.__dict__[name])

    def __repr__(self) -> str:
        return f"Row({', '.join(f'{k}={v!r}' for k, v in self.__dict__.items())})"


R = TypeVar("R", covariant=True)
Many = Literal["inner", "left", "right", "full"]
SPARK_NAMES = {
    "filter": "where(...)", "groupBy": "select(...): what isn't a total is a group",
    "group_by": "select(...): what isn't a total is a group", "agg": "select(...)",
    "withColumn": "with_columns(name=...)", "withColumns": "with_columns(name=...)", "orderBy": "order_by(...)",
    "sort": "order_by(...)", "dropDuplicates": "distinct()", "toPandas": "to_pandas()", "write": 'save("name")',
}


class Executes(Protocol):
    def run(self, sql: str) -> tuple[list[str], list[tuple[Value, ...]]]: ...


class Query(Generic[R]):
    """A question. Each step returns a new one, and nothing runs until you ask for rows."""

    _db: Executes
    _from: str
    _where: tuple[str, ...] = ()
    _tail: str = ""
    _scope: Scope
    _shape: type[object]
    _joined: bool = False

    def __getattr__(self, name: str) -> object:
        if name in SPARK_NAMES and not TYPE_CHECKING:
            raise AttributeError(f"{name}() is {SPARK_NAMES[name]} here.")
        raise AttributeError(name)

    if TYPE_CHECKING:
        __getattr__ = None  # type: ignore[assignment]

    def _body(self) -> str:
        return self._from + (" WHERE " + " AND ".join(self._where) if self._where else "")

    def _nested(self) -> Self:
        """This query as the input of the next step."""
        if not self._tail and not self._where and not self._joined:
            return self
        names = dict[str, str]()
        inner = []
        for spots in self._scope.plain.values():
            for sql in spots:
                names[sql] = f"c{len(names)}"
                inner.append(f"{sql} AS {names[sql]}")
        made = copy(self)
        made._from = f"(SELECT {', '.join(inner)} FROM {self._body()}{self._tail}) {_fresh()}"
        made._where, made._tail, made._joined = (), "", False
        made._scope = Scope()
        made._scope.optional = set(self._scope.optional)
        made._scope.typed = {k: names[v] for k, v in self._scope.typed.items()}
        made._scope.plain = {k: [names[v] for v in vs] for k, vs in self._scope.plain.items()}
        return made

    def where(self, *conditions: Column[bool]) -> Self:
        """Keep the rows for which every condition is true."""
        made = copy(self._nested() if self._tail else self)
        if any(c._total or c._window for c in conditions):
            raise QueryError("Put the total or rank in select() first, then filter on its name.")
        made._where = (*made._where, *(c._sql(made._scope) for c in conditions))
        return made

    @overload
    def select(self, shape: type[M], /) -> Query[M]: ...
    @overload
    def select(self, /, *columns: Expression, **named: Expression) -> Query[Row]: ...
    def select(self, /, *columns: object, **named: Expression) -> object:
        """Say what each row of the answer has.

        With a total such as sum() or count(), the other columns are the groups.
        """
        shape: type[object] = Row
        items: dict[str, Expression]
        if len(columns) == 1 and isinstance(columns[0], type):
            shape = columns[0]
            items = dict(cast("type[Model]", shape).__columns__)
        else:
            items = {}
            for c in cast("tuple[Expression, ...]", columns):
                if c._name is None:
                    raise QueryError("Give a computed column a name: select(total=...).")
                items[c._name] = c
            items |= named
        # A column that is only declared, as in a model of files, is the one with that name.
        items = {n: e if hasattr(e, "_sql") else _reference(None, n) for n, e in items.items()}
        return self._project(items, shape, keep=False)

    def with_columns(self, **named: Expression) -> Query[Row]:
        """Keep every column and add these."""
        return self._project(dict(named), Row, keep=True)

    def _project(self, items: dict[str, Expression], shape: type[object], *, keep: bool) -> Query[Row]:
        base = self._nested() if self._tail else self
        scope = base._scope
        totals = any(e._total for e in items.values())
        groups = [e for e in items.values() if not e._total]
        if totals and keep:
            raise QueryError("A total changes what a row is, so it goes in select(). To keep every row use .over().")
        if shape is not Row:
            for name, e in items.items():
                where = f"{shape.__name__}.{name} can be empty"
                if e._declared_optional:
                    continue
                if e._owners & scope.optional:
                    raise QueryError(f"{where} when the join finds no row. Add .optional() or .fill_null(...).")
                if e._no_row_is_null and not groups:
                    raise QueryError(f"{where} when there are no rows. Add .optional() or .fill_null(...).")
        made: Query[Row] = copy(cast("Query[Row]", base))
        made._shape = shape
        made._scope = Scope()
        kept: list[str] = []
        if keep:
            for name, spots in scope.plain.items():
                if name not in items:
                    if len(spots) > 1:
                        raise QueryError(f'Two tables have a column "{name}". Pick the columns with select().')
                    kept.append(f'{spots[0]} AS "{name}"')
                    made._scope.add(None, name, f'"{name}"')
            made._scope.typed = {k: f'"{k[1]}"' for k, v in scope.typed.items() if k[1] not in items}
        outs = [f'{e._sql(scope)} AS "{name}"' for name, e in items.items()]
        for name in items:
            made._scope.add(shape if shape is not Row else None, name, f'"{name}"')
        made._scope.typed |= {e._reference: f'"{n}"' for n, e in items.items() if e._reference is not None}
        tail = " GROUP BY " + ", ".join(e._sql(scope) for e in groups) if totals and groups else ""
        made._from = f"(SELECT {', '.join(kept + outs)} FROM {base._body()}{tail}) {_fresh()}"
        made._where, made._tail, made._joined = (), "", False
        return made

    @overload
    def join(self, other: Query[S], on: Column[bool] | str, how: Literal["semi", "anti"]) -> Self: ...
    @overload
    def join(self, other: Query[S], on: Column[bool] | str, how: Many = "inner") -> Query[Row]: ...
    def join(self, other: Query[S], on: Column[bool] | str, how: Many | Literal["semi", "anti"] = "inner") -> object:
        """Match rows with another query. semi keeps the rows that have a match, anti those that don't."""
        left, right = self._nested(), other._nested()
        a, b = _fresh(), _fresh()
        made = copy(left)
        both, only = Scope(), Scope()
        for source, name, target in ((left, a, only), (left, a, both), (right, b, both)):
            alias = name
            target.typed |= {k: f"{alias}.{v}" for k, v in source._scope.typed.items()}
            for k, vs in source._scope.plain.items():
                target.plain.setdefault(k, []).extend(f"{alias}.{v}" for v in vs)
            target.optional |= source._scope.optional
        if isinstance(on, str):
            condition = f"{a}.{left._scope.find(None, on)} = {b}.{right._scope.find(None, on)}"
            both.plain[on] = both.plain[on][:1]
        else:
            condition = on._sql(both)
        if how in ("left", "full"):
            both.optional |= {k[0] for k in right._scope.typed}
        if how in ("right", "full"):
            both.optional |= {k[0] for k in left._scope.typed}
        made._from = f"(SELECT * FROM {left._from}) {a} {how.upper()} JOIN (SELECT * FROM {right._from}) {b} ON {condition}"
        made._scope = only if how in ("semi", "anti") else both
        made._joined = True
        if how not in ("semi", "anti"):
            made._shape = Row
        return made

    def order_by(self, *keys: Expression) -> Self:
        made = copy(self._nested() if self._tail else self)
        made._tail = " ORDER BY " + ", ".join(k._sql(made._scope) for k in keys)
        return made

    def limit(self, n: int, *, per: Expression | None = None) -> Self:
        """The first n rows, or the first n for each value of per."""
        made = copy(self)
        if per is None:
            made._tail += f" LIMIT {n}"
        else:
            order = self._tail or ""
            made._tail = f" QUALIFY row_number() OVER (PARTITION BY {per._sql(self._scope)}{order}) <= {n}{order}"
        return made

    def distinct(self) -> Self:
        made = copy(self._nested())
        made._from = f"(SELECT DISTINCT * FROM {made._from}) {_fresh()}"
        return made

    def union(self, other: Self) -> Self:
        """The rows of both, repeated ones included."""
        a, b = self._nested(), other._nested()
        made = copy(a)
        made._from = f"(SELECT * FROM {a._from} UNION ALL SELECT * FROM {b._from}) {_fresh()}"
        return made

    # Asking for rows
    def _names(self) -> dict[str, str]:
        doubled = [name for name, spots in self._scope.plain.items() if len(spots) > 1]
        if doubled:
            raise QueryError(f'Both tables have "{doubled[0]}". Pick the columns with select().')
        return {name: spots[0] for name, spots in self._scope.plain.items()}

    def sql(self) -> str:
        columns = ", ".join(f'{sql} AS "{name}"' for name, sql in self._names().items())
        return f"SELECT {columns} FROM {self._body()}{self._tail}"

    def collect(self) -> list[R]:
        """All rows."""
        names, rows = self._db.run(self.sql())
        if self._shape is Row:
            return [cast(R, Row(dict(zip(names, row, strict=True)))) for row in rows]
        return [cast(R, self._shape(**dict(zip(names, row, strict=True)))) for row in rows]

    def __iter__(self) -> Iterator[R]:
        """One row after another, for answers of any size."""
        yield from self.collect()

    def first(self) -> R | None:
        return next(iter(self.limit(1)), None)

    def count(self) -> int:
        return cast(int, self._db.run(f"SELECT count(*) FROM {self._body()}{self._tail}")[1][0][0])


S = TypeVar("S")
_counter = iter(range(10**9))


def _fresh() -> str:
    return f"q{next(_counter)}"


class Database:
    def __init__(self, engine: Executes) -> None:
        self._engine = engine

    def table(self, model: type[M]) -> Query[M]:
        """A table of this database."""
        kind = cast("type[Model]", model)
        made: Query[M] = Query.__new__(Query)
        made._db, made._from, made._shape, made._scope = self._engine, cast(str, kind.__table__), model, Scope()
        for name in kind.__columns__:
            made._scope.add(model, name, f'"{name}"')
        return made

    def read(self, path: str) -> Query[Row]:
        """Files in a bucket or folder, by pattern. Asks for their columns at once."""
        made: Query[Row] = Query.__new__(Query)
        made._db, made._from, made._shape, made._scope = self._engine, f"'{path}'", Row, Scope()
        for name, *_ in self._engine.run(f"DESCRIBE SELECT * FROM '{path}'")[1]:
            made._scope.add(None, cast(str, name), f'"{name}"')
        return made
