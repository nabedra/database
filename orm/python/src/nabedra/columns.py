"""Columns, and everything that can be calculated from them. Nothing here talks to the server."""
# mypy: disable-error-code="no-any-return, overload-overlap"
# pyright: reportOverlappingOverload=false
from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Generic, Literal, Never, TypeAlias, TypeVar, overload

from ._functions import FUNCTIONS, check, suggest
from ._types import BYTES, DATE, INT, MOMENTS, PHRASES, TIMESTAMP, Type, literal, shown
from ._where import on_user_line, unknown_name
from .errors import QueryError

__all__ = [
    "Column", "Condition", "Expression", "Ordering", "Untyped", "Value", "When", "buckets", "col", "concat", "count", "dense_rank",
    "greatest", "least", "rank", "row_number", "when",
]

Value: TypeAlias = "str | int | float | Decimal | bool | date | datetime | bytes | list[Value] | dict[str, Value] | None"
DateUnit: TypeAlias = Literal["year", "quarter", "month", "week", "day"]
TimeUnit: TypeAlias = Literal["hour", "minute", "second"]
# What isn't empty. An int or a bool is a float here, and a datetime a date.
Filled: TypeAlias = "str | float | Decimal | date | bytes"
T = TypeVar("T")
U = TypeVar("U")
T_co = TypeVar("T_co", covariant=True)
# Each stands for one of its types exactly, so an answer keeps the type of the column it came from.
V = TypeVar("V", bool, str, int, float, Decimal, datetime, date, bytes)

_ORDERED = frozenset(("row_number", "rank", "dense_rank", "buckets", "previous", "next", "first", "last"))
_DATE_UNITS = ("year", "quarter", "month", "week", "day")
_TIME_UNITS = ("hour", "minute", "second")
_NO_TRUTH = ("A column has no value yet, so and, or, not, if and in can't use it. Write a & b, a | b, ~a, "
             "when(a, x).otherwise(y), column.between(1, 5) or column.is_in([...]).")
# What PySpark and pandas call our methods. The answer completes "x() is ... here."
_OTHER_NAMES = {
    "alias": "select(new_name=column)", "name": "select(new_name=column)", "isin": ".is_in([...])",
    "isNull": ".is_null()", "isnull": ".is_null()", "isna": ".is_null()", "isNotNull": "~column.is_null()",
    "notnull": "~column.is_null()", "notna": "~column.is_null()", "fillna": ".fill_null(value)",
    "eqNullSafe": ".same_as(other)", "rlike": ".matches(pattern)", "like": ".contains(text) or .matches(pattern)",
    "ilike": ".lower().contains(text)", "startswith": ".starts_with(text)", "endswith": ".ends_with(text)",
    "substr": ".slice(start, length)", "substring": ".slice(start, length)", "getItem": ".list_get(0)",
    "getField": '.field("name")', "initcap": ".title()", "ltrim": ".trim_start()", "rtrim": ".trim_end()",
    "strip": ".trim()", "lpad": ".pad_start(length)", "rpad": ".pad_end(length)", "len": ".length()",
    "regexp_extract": ".extract(pattern)", "regexp_replace": ".replace_matches(pattern, new)",
    "cast": ".to_int(), .to_float(), .to_decimal(12, 2), .to_text() or .to_date()",
    "astype": ".to_int(), .to_float(), .to_decimal(12, 2), .to_text() or .to_date()",
    "mean": ".avg()", "median": ".percentile(0.5)", "std": ".stddev()", "var": ".variance()", "corr": ".correlation(other)",
    "nunique": ".count_distinct()", "countDistinct": ".count_distinct()", "approx_count_distinct": ".count_distinct(error=0.01)",
    "collect_list": ".to_list()", "lag": ".previous()", "shift": ".previous()", "lead": ".next()",
    "date_add": ".add_days(1)", "date_sub": ".add_days(-1)", "datediff": "start.days_until(end)",
    "date_format": '.format("yyyy-MM-dd")', "strftime": '.format("yyyy-MM-dd")', "date_trunc": '.trunc("month")',
    "dayofweek": ".weekday()", "weekofyear": ".week()", "dayofyear": ".day_of_year()", "signum": ".sign()",
    "asc_nulls_first": ".asc(nulls_first=True)", "desc_nulls_first": ".desc(nulls_first=True)",
    "asc_nulls_last": ".asc()", "desc_nulls_last": ".desc()", "sort_values": "order_by(column) on the query",
}


class Expression(Generic[T_co]):
    """Anything that has a value for each row or each group."""

    __slots__ = ("_args", "_fn", "_loose", "_name", "_options", "_owner", "_plain", "_says", "_total",
                 "_type", "_window")

    _fn: str                              # "ref", "over", "optional" or a name of functions.json
    _args: tuple[object, ...]             # expressions, and Python values that take the type of what they meet
    _plain: tuple[object, ...]            # required options, as JSON
    _options: dict[str, object] | None    # the options that can be left out
    _type: Type | None                    # None while it depends on a column known by name only
    _says: bool                           # my annotations say that it can be empty
    _total: bool                          # joins rows into one
    _window: bool                         # looks at other rows, with over()
    _loose: bool                          # needs a column outside a total
    _name: str | None
    _owner: type | None

    if TYPE_CHECKING:
        def _value(self) -> T_co: ...


Condition: TypeAlias = Expression[bool | None]


class Ordering:
    """A column with the direction to sort in. order_by() takes it."""

    __slots__ = ("column", "descending", "nulls_first")

    def __init__(self, column: Expression[object], descending: bool, nulls_first: bool) -> None:
        self.column = column
        self.descending = descending
        self.nulls_first = nulls_first


class Column(Expression[T], Generic[T]):
    """A column. On a model it is Column[T], on a row it is the T itself."""

    __slots__ = ()
    __hash__ = None  # type: ignore[assignment]

    if TYPE_CHECKING:
        @overload
        def __get__(self, row: None, owner: type) -> Column[T]: ...
        @overload
        def __get__(self, row: object, owner: type) -> T: ...
        def __get__(self, row: object, owner: type) -> Column[T] | T: ...
        def __set__(self, row: object, value: T) -> None: ...
    else:
        def __getattr__(self, name):
            if name.startswith("__") or name in Expression.__slots__:
                raise AttributeError(name)
            known = _OTHER_NAMES.get(name)
            if known is not None:
                raise unknown_name(f"{name}() is {known} here.")
            methods = [each for each in dir(Column) if not each.startswith("_")]
            raise unknown_name(f"A column has no {name}(). "
                               f"{suggest(name, methods, 'It has').replace(chr(34), '')}")

    def _call(self, fn: str, *args: object, plain: tuple[object, ...] = (),
              options: dict[str, object] | None = None) -> Any:
        return _make(fn, (self, *args), plain, options)

    # Comparisons
    @overload  # type: ignore[override]
    def __eq__(self: Expression[Decimal | None], other: int | Decimal | Expression[int | None] | Expression[Decimal | None]) -> Column[bool]: ...  # noqa: E501
    @overload
    def __eq__(self: Expression[list[U] | None], other: Expression[list[U | None] | None]) -> Column[bool]: ...
    @overload
    def __eq__(self: Expression[list[U | None] | None], other: Expression[list[U] | None]) -> Column[bool]: ...
    @overload
    def __eq__(self, other: T | Expression[T | None]) -> Column[bool]: ...
    def __eq__(self, other: object) -> Column[bool]:
        return self._compared("eq", other)

    @overload  # type: ignore[override]
    def __ne__(self: Expression[Decimal | None], other: int | Decimal | Expression[int | None] | Expression[Decimal | None]) -> Column[bool]: ...  # noqa: E501
    @overload
    def __ne__(self: Expression[list[U] | None], other: Expression[list[U | None] | None]) -> Column[bool]: ...
    @overload
    def __ne__(self: Expression[list[U | None] | None], other: Expression[list[U] | None]) -> Column[bool]: ...
    @overload
    def __ne__(self, other: T | Expression[T | None]) -> Column[bool]: ...
    def __ne__(self, other: object) -> Column[bool]:
        return self._compared("ne", other)

    def _compared(self, fn: str, other: object) -> Any:
        if other is None:
            raise QueryError("Nothing equals an empty value. "
                             f"Write {'~column.is_null()' if fn == 'ne' else 'column.is_null()'}.")
        return self._call(fn, other)

    @overload
    def __lt__(self: Expression[Decimal | None], other: int | Decimal | Expression[int | None] | Expression[Decimal | None]) -> Column[bool]: ...  # noqa: E501
    @overload
    def __lt__(self: Expression[int | None], other: float | Decimal | Expression[float | None] | Expression[Decimal | None]) -> Column[bool]: ...  # noqa: E501
    @overload
    def __lt__(self, other: T | Expression[T | None]) -> Column[bool]: ...
    def __lt__(self, other: object) -> Column[bool]:
        return self._compared("lt", other)

    @overload
    def __le__(self: Expression[Decimal | None], other: int | Decimal | Expression[int | None] | Expression[Decimal | None]) -> Column[bool]: ...  # noqa: E501
    @overload
    def __le__(self: Expression[int | None], other: float | Decimal | Expression[float | None] | Expression[Decimal | None]) -> Column[bool]: ...  # noqa: E501
    @overload
    def __le__(self, other: T | Expression[T | None]) -> Column[bool]: ...
    def __le__(self, other: object) -> Column[bool]:
        return self._compared("le", other)

    @overload
    def __gt__(self: Expression[Decimal | None], other: int | Decimal | Expression[int | None] | Expression[Decimal | None]) -> Column[bool]: ...  # noqa: E501
    @overload
    def __gt__(self: Expression[int | None], other: float | Decimal | Expression[float | None] | Expression[Decimal | None]) -> Column[bool]: ...  # noqa: E501
    @overload
    def __gt__(self, other: T | Expression[T | None]) -> Column[bool]: ...
    def __gt__(self, other: object) -> Column[bool]:
        return self._compared("gt", other)

    @overload
    def __ge__(self: Expression[Decimal | None], other: int | Decimal | Expression[int | None] | Expression[Decimal | None]) -> Column[bool]: ...  # noqa: E501
    @overload
    def __ge__(self: Expression[int | None], other: float | Decimal | Expression[float | None] | Expression[Decimal | None]) -> Column[bool]: ...  # noqa: E501
    @overload
    def __ge__(self, other: T | Expression[T | None]) -> Column[bool]: ...
    def __ge__(self, other: object) -> Column[bool]:
        return self._compared("ge", other)

    @overload
    def between(self: Expression[Decimal | None], low: Decimal | int, high: Decimal | int) -> Column[bool]: ...
    @overload
    def between(self, low: T | Expression[T], high: T | Expression[T]) -> Column[bool]: ...
    def between(self, low: object, high: object) -> Column[bool]:
        """From low to high, both included."""
        if low is None or high is None:
            raise QueryError("between() needs two values that aren't empty. Write column >= low or column <= high.")
        return self._call("between", low, high)

    def is_in(self, values: Iterable[T]) -> Column[bool]:
        """One of these values."""
        if isinstance(values, str | bytes):
            raise QueryError(f"is_in() needs a list. Write is_in([{shown(values)}]).")
        if isinstance(values, Expression) or not isinstance(values, Iterable):
            raise QueryError("is_in() needs a list of values. To look in another table write "
                             'join(other, on=..., how="semi").')
        found = tuple(values)
        if None in found:
            raise QueryError("is_in() never finds an empty value. Write column.is_in([...]) | column.is_null().")
        if not found:
            raise QueryError("is_in() needs at least one value. Leave the condition out when there is none.")
        return self._call("is_in", *found)

    def is_null(self) -> Column[bool]:
        """Is it empty?"""
        return self._call("is_null")

    @overload
    def same_as(self: Expression[list[U] | None], other: Expression[list[U | None] | None]) -> Column[bool]: ...
    @overload
    def same_as(self: Expression[list[U | None] | None], other: Expression[list[U] | None]) -> Column[bool]: ...
    @overload
    def same_as(self, other: T | Expression[T | None]) -> Column[bool]: ...
    def same_as(self, other: object) -> Column[bool]:
        """Equal, and two empty values are equal too."""
        return self._call("same_as", other)

    # Conditions
    def __and__(self: Expression[bool | None], other: Expression[bool | None]) -> Column[bool]:
        return _joined("and", self, other)

    def __or__(self: Expression[bool | None], other: Expression[bool | None]) -> Column[bool]:
        return _joined("or", self, other)

    def __invert__(self: Expression[bool | None]) -> Column[bool]:
        return _make("not", (self,))

    if not TYPE_CHECKING:
        def __rand__(self, other):
            return _joined("and", other, self)

        def __ror__(self, other):
            return _joined("or", other, self)

        def __contains__(self, value):
            raise QueryError(f"in doesn't work on a column. Write column.contains({shown(value)}), "
                             f"or column.list_contains({shown(value)}) for a list.")

        def __iter__(self):
            raise QueryError("A column has no values yet. Write for row in query.select(column), "
                             "or query.explode(column) for a list.")

        def __len__(self):
            raise QueryError("len() doesn't work on a column. Write column.length(), "
                             "column.list_length() for a list, or count() for the rows.")

    def __bool__(self) -> Never:
        raise QueryError(_NO_TRUTH)

    # Arithmetic. Whole numbers mix with decimals and with floats. Decimals and floats don't mix.
    @overload
    def __add__(self: Expression[datetime], other: timedelta) -> Column[datetime]: ...
    @overload
    def __add__(self: Expression[date], other: timedelta) -> Column[date]: ...
    @overload
    def __add__(self: Expression[datetime | None], other: timedelta) -> Column[datetime | None]: ...
    @overload
    def __add__(self: Expression[date | None], other: timedelta) -> Column[date | None]: ...
    @overload
    def __add__(self: Expression[int], other: int | Expression[int]) -> Column[int]: ...
    @overload
    def __add__(self: Expression[float], other: float | Expression[float]) -> Column[float]: ...
    @overload
    def __add__(self: Expression[Decimal], other: Decimal | int | Expression[Decimal] | Expression[int]) -> Column[Decimal]: ...
    @overload
    def __add__(self: Expression[int], other: Decimal | Expression[Decimal]) -> Column[Decimal]: ...
    @overload
    def __add__(self: Expression[int | None], other: int | Expression[int | None]) -> Column[int | None]: ...
    @overload
    def __add__(self: Expression[float | None], other: float | Expression[float | None]) -> Column[float | None]: ...
    @overload
    def __add__(self: Expression[Decimal | None], other: Decimal | int | Expression[Decimal | None] | Expression[int | None]) -> Column[Decimal | None]: ...
    @overload
    def __add__(self: Expression[int | None], other: Decimal | Expression[Decimal | None]) -> Column[Decimal | None]: ...
    def __add__(self, other: object) -> object:
        return self._call("add", other)

    @overload
    def __radd__(self: Expression[int], other: int) -> Column[int]: ...
    @overload
    def __radd__(self: Expression[float], other: float) -> Column[float]: ...
    @overload
    def __radd__(self: Expression[Decimal], other: Decimal | int) -> Column[Decimal]: ...
    @overload
    def __radd__(self: Expression[int], other: Decimal) -> Column[Decimal]: ...
    @overload
    def __radd__(self: Expression[int | None], other: int) -> Column[int | None]: ...
    @overload
    def __radd__(self: Expression[float | None], other: float) -> Column[float | None]: ...
    @overload
    def __radd__(self: Expression[Decimal | None], other: Decimal | int) -> Column[Decimal | None]: ...
    @overload
    def __radd__(self: Expression[int | None], other: Decimal) -> Column[Decimal | None]: ...
    def __radd__(self, other: object) -> object:
        return _make("add", (other, self))

    @overload
    def __sub__(self: Expression[datetime], other: timedelta) -> Column[datetime]: ...
    @overload
    def __sub__(self: Expression[date], other: timedelta) -> Column[date]: ...
    @overload
    def __sub__(self: Expression[datetime | None], other: timedelta) -> Column[datetime | None]: ...
    @overload
    def __sub__(self: Expression[date | None], other: timedelta) -> Column[date | None]: ...
    @overload
    def __sub__(self: Expression[int], other: int | Expression[int]) -> Column[int]: ...
    @overload
    def __sub__(self: Expression[float], other: float | Expression[float]) -> Column[float]: ...
    @overload
    def __sub__(self: Expression[Decimal], other: Decimal | int | Expression[Decimal] | Expression[int]) -> Column[Decimal]: ...
    @overload
    def __sub__(self: Expression[int], other: Decimal | Expression[Decimal]) -> Column[Decimal]: ...
    @overload
    def __sub__(self: Expression[int | None], other: int | Expression[int | None]) -> Column[int | None]: ...
    @overload
    def __sub__(self: Expression[float | None], other: float | Expression[float | None]) -> Column[float | None]: ...
    @overload
    def __sub__(self: Expression[Decimal | None], other: Decimal | int | Expression[Decimal | None] | Expression[int | None]) -> Column[Decimal | None]: ...
    @overload
    def __sub__(self: Expression[int | None], other: Decimal | Expression[Decimal | None]) -> Column[Decimal | None]: ...
    def __sub__(self, other: object) -> object:
        return self._call("sub", other)

    @overload
    def __rsub__(self: Expression[int], other: int) -> Column[int]: ...
    @overload
    def __rsub__(self: Expression[float], other: float) -> Column[float]: ...
    @overload
    def __rsub__(self: Expression[Decimal], other: Decimal | int) -> Column[Decimal]: ...
    @overload
    def __rsub__(self: Expression[int], other: Decimal) -> Column[Decimal]: ...
    @overload
    def __rsub__(self: Expression[int | None], other: int) -> Column[int | None]: ...
    @overload
    def __rsub__(self: Expression[float | None], other: float) -> Column[float | None]: ...
    @overload
    def __rsub__(self: Expression[Decimal | None], other: Decimal | int) -> Column[Decimal | None]: ...
    @overload
    def __rsub__(self: Expression[int | None], other: Decimal) -> Column[Decimal | None]: ...
    def __rsub__(self, other: object) -> object:
        return _make("sub", (other, self))

    @overload
    def __mul__(self: Expression[int], other: int | Expression[int]) -> Column[int]: ...
    @overload
    def __mul__(self: Expression[float], other: float | Expression[float]) -> Column[float]: ...
    @overload
    def __mul__(self: Expression[Decimal], other: Decimal | int | Expression[Decimal] | Expression[int]) -> Column[Decimal]: ...
    @overload
    def __mul__(self: Expression[int], other: Decimal | Expression[Decimal]) -> Column[Decimal]: ...
    @overload
    def __mul__(self: Expression[int | None], other: int | Expression[int | None]) -> Column[int | None]: ...
    @overload
    def __mul__(self: Expression[float | None], other: float | Expression[float | None]) -> Column[float | None]: ...
    @overload
    def __mul__(self: Expression[Decimal | None], other: Decimal | int | Expression[Decimal | None] | Expression[int | None]) -> Column[Decimal | None]: ...
    @overload
    def __mul__(self: Expression[int | None], other: Decimal | Expression[Decimal | None]) -> Column[Decimal | None]: ...
    def __mul__(self, other: object) -> object:
        return self._call("mul", other)

    @overload
    def __rmul__(self: Expression[int], other: int) -> Column[int]: ...
    @overload
    def __rmul__(self: Expression[float], other: float) -> Column[float]: ...
    @overload
    def __rmul__(self: Expression[Decimal], other: Decimal | int) -> Column[Decimal]: ...
    @overload
    def __rmul__(self: Expression[int], other: Decimal) -> Column[Decimal]: ...
    @overload
    def __rmul__(self: Expression[int | None], other: int) -> Column[int | None]: ...
    @overload
    def __rmul__(self: Expression[float | None], other: float) -> Column[float | None]: ...
    @overload
    def __rmul__(self: Expression[Decimal | None], other: Decimal | int) -> Column[Decimal | None]: ...
    @overload
    def __rmul__(self: Expression[int | None], other: Decimal) -> Column[Decimal | None]: ...
    def __rmul__(self, other: object) -> object:
        return _make("mul", (other, self))

    @overload
    def __mod__(self: Expression[int], other: int | Expression[int]) -> Column[int]: ...
    @overload
    def __mod__(self: Expression[float], other: float | Expression[float]) -> Column[float]: ...
    @overload
    def __mod__(self: Expression[Decimal], other: Decimal | int | Expression[Decimal] | Expression[int]) -> Column[Decimal]: ...
    @overload
    def __mod__(self: Expression[int], other: Decimal | Expression[Decimal]) -> Column[Decimal]: ...
    @overload
    def __mod__(self: Expression[int | None], other: int | Expression[int | None]) -> Column[int | None]: ...
    @overload
    def __mod__(self: Expression[float | None], other: float | Expression[float | None]) -> Column[float | None]: ...
    @overload
    def __mod__(self: Expression[Decimal | None], other: Decimal | int | Expression[Decimal | None] | Expression[int | None]) -> Column[Decimal | None]: ...
    @overload
    def __mod__(self: Expression[int | None], other: Decimal | Expression[Decimal | None]) -> Column[Decimal | None]: ...
    def __mod__(self, other: object) -> object:
        return self._call("mod", other)

    @overload
    def __rmod__(self: Expression[int], other: int) -> Column[int]: ...
    @overload
    def __rmod__(self: Expression[float], other: float) -> Column[float]: ...
    @overload
    def __rmod__(self: Expression[Decimal], other: Decimal | int) -> Column[Decimal]: ...
    @overload
    def __rmod__(self: Expression[int], other: Decimal) -> Column[Decimal]: ...
    @overload
    def __rmod__(self: Expression[int | None], other: int) -> Column[int | None]: ...
    @overload
    def __rmod__(self: Expression[float | None], other: float) -> Column[float | None]: ...
    @overload
    def __rmod__(self: Expression[Decimal | None], other: Decimal | int) -> Column[Decimal | None]: ...
    @overload
    def __rmod__(self: Expression[int | None], other: Decimal) -> Column[Decimal | None]: ...
    def __rmod__(self, other: object) -> object:
        return _make("mod", (other, self))

    @overload
    def __truediv__(self: Expression[Decimal], other: Decimal | int | Expression[Decimal] | Expression[int]) -> Column[Decimal]: ...
    @overload
    def __truediv__(self: Expression[int], other: Decimal | Expression[Decimal]) -> Column[Decimal]: ...
    @overload
    def __truediv__(self: Expression[float], other: float | Expression[float]) -> Column[float]: ...
    @overload
    def __truediv__(self: Expression[Decimal | None], other: Decimal | int | Expression[Decimal | None] | Expression[int | None]) -> Column[Decimal | None]: ...  # noqa: E501
    @overload
    def __truediv__(self: Expression[int | None], other: Decimal | Expression[Decimal | None]) -> Column[Decimal | None]: ...
    @overload
    def __truediv__(self: Expression[float | None], other: float | Expression[float | None]) -> Column[float | None]: ...
    def __truediv__(self, other: object) -> object:
        return self._call("div", other)

    @overload
    def __rtruediv__(self: Expression[Decimal], other: Decimal | int) -> Column[Decimal]: ...
    @overload
    def __rtruediv__(self: Expression[int], other: Decimal) -> Column[Decimal]: ...
    @overload
    def __rtruediv__(self: Expression[float], other: float) -> Column[float]: ...
    @overload
    def __rtruediv__(self: Expression[Decimal | None], other: Decimal | int) -> Column[Decimal | None]: ...
    @overload
    def __rtruediv__(self: Expression[int | None], other: Decimal) -> Column[Decimal | None]: ...
    @overload
    def __rtruediv__(self: Expression[float | None], other: float) -> Column[float | None]: ...
    def __rtruediv__(self, other: object) -> object:
        return _make("div", (other, self))

    @overload
    def __floordiv__(self: Expression[int], other: int | Expression[int]) -> Column[int]: ...
    @overload
    def __floordiv__(self: Expression[int | None], other: int | Expression[int | None]) -> Column[int | None]: ...
    def __floordiv__(self, other: int | Expression[int | None]) -> object:
        return self._call("floordiv", other)

    @overload
    def __pow__(self: Expression[float | Decimal], other: float | Decimal | Expression[float | Decimal]) -> Column[float]: ...
    @overload
    def __pow__(self: Expression[float | Decimal | None], other: float | Decimal | Expression[float | Decimal | None]) -> Column[float | None]: ...
    def __pow__(self, other: float | Decimal | Expression[float | Decimal | None]) -> object:
        return self._call("pow", other)

    @overload
    def __neg__(self: Expression[int]) -> Column[int]: ...
    @overload
    def __neg__(self: Expression[float]) -> Column[float]: ...
    @overload
    def __neg__(self: Expression[Decimal]) -> Column[Decimal]: ...
    @overload
    def __neg__(self: Expression[int | None]) -> Column[int | None]: ...
    @overload
    def __neg__(self: Expression[float | None]) -> Column[float | None]: ...
    @overload
    def __neg__(self: Expression[Decimal | None]) -> Column[Decimal | None]: ...
    def __neg__(self) -> object:
        return _make("neg", (self,))

    @overload
    def __abs__(self: Expression[int]) -> Column[int]: ...
    @overload
    def __abs__(self: Expression[float]) -> Column[float]: ...
    @overload
    def __abs__(self: Expression[Decimal]) -> Column[Decimal]: ...
    @overload
    def __abs__(self: Expression[int | None]) -> Column[int | None]: ...
    @overload
    def __abs__(self: Expression[float | None]) -> Column[float | None]: ...
    @overload
    def __abs__(self: Expression[Decimal | None]) -> Column[Decimal | None]: ...
    def __abs__(self) -> object:
        return _make("abs", (self,))

    # Numbers
    @overload
    def abs(self: Expression[int]) -> Column[int]: ...
    @overload
    def abs(self: Expression[float]) -> Column[float]: ...
    @overload
    def abs(self: Expression[Decimal]) -> Column[Decimal]: ...
    @overload
    def abs(self: Expression[int | None]) -> Column[int | None]: ...
    @overload
    def abs(self: Expression[float | None]) -> Column[float | None]: ...
    @overload
    def abs(self: Expression[Decimal | None]) -> Column[Decimal | None]: ...
    def abs(self) -> object:
        """Without its sign."""
        return _make("abs", (self,))

    @overload
    def round(self: Expression[int], digits: int = 0) -> Column[int]: ...
    @overload
    def round(self: Expression[float], digits: int = 0) -> Column[float]: ...
    @overload
    def round(self: Expression[Decimal], digits: int = 0) -> Column[Decimal]: ...
    @overload
    def round(self: Expression[int | None], digits: int = 0) -> Column[int | None]: ...
    @overload
    def round(self: Expression[float | None], digits: int = 0) -> Column[float | None]: ...
    @overload
    def round(self: Expression[Decimal | None], digits: int = 0) -> Column[Decimal | None]: ...
    def round(self, digits: int = 0) -> object:
        """To this many decimals. A half goes away from zero. A decimal keeps that many digits after the point."""
        _whole("round", digits, -38)
        return _make("round", (self,), (), {"digits": digits} if digits else None)

    @overload
    def floor(self: Expression[float | Decimal]) -> Column[int]: ...
    @overload
    def floor(self: Expression[float | Decimal | None]) -> Column[int | None]: ...
    def floor(self) -> object:
        """The whole number below or equal."""
        return self._call("floor")

    @overload
    def ceil(self: Expression[float | Decimal]) -> Column[int]: ...
    @overload
    def ceil(self: Expression[float | Decimal | None]) -> Column[int | None]: ...
    def ceil(self) -> object:
        """The whole number above or equal."""
        return self._call("ceil")

    @overload
    def sign(self: Expression[float | Decimal]) -> Column[int]: ...
    @overload
    def sign(self: Expression[float | Decimal | None]) -> Column[int | None]: ...
    def sign(self) -> object:
        """-1, 0 or 1."""
        return self._call("sign")

    @overload
    def sqrt(self: Expression[float | Decimal]) -> Column[float]: ...
    @overload
    def sqrt(self: Expression[float | Decimal | None]) -> Column[float | None]: ...
    def sqrt(self) -> object:
        """The square root."""
        return self._call("sqrt")

    @overload
    def pow(self: Expression[float | Decimal], power: float | Decimal | Expression[float | Decimal]) -> Column[float]: ...
    @overload
    def pow(self: Expression[float | Decimal | None], power: float | Decimal | Expression[float | Decimal | None]) -> Column[float | None]: ...
    def pow(self, power: float | Decimal | Expression[float | Decimal | None]) -> object:
        """To this power. The same as column ** power."""
        return self._call("pow", power)

    @overload
    def exp(self: Expression[float | Decimal]) -> Column[float]: ...
    @overload
    def exp(self: Expression[float | Decimal | None]) -> Column[float | None]: ...
    def exp(self) -> object:
        """e to this power."""
        return self._call("exp")

    def ln(self: Expression[float | Decimal | None]) -> Column[float | None]:
        """The natural logarithm. Empty for 0 and less."""
        return self._call("ln")

    def log10(self: Expression[float | Decimal | None]) -> Column[float | None]:
        """The logarithm in base 10. Empty for 0 and less."""
        return self._call("log10")

    def log2(self: Expression[float | Decimal | None]) -> Column[float | None]:
        """The logarithm in base 2. Empty for 0 and less."""
        return self._call("log2")

    @overload
    def sin(self: Expression[float | Decimal]) -> Column[float]: ...
    @overload
    def sin(self: Expression[float | Decimal | None]) -> Column[float | None]: ...
    def sin(self) -> object:
        """The sine of an angle in radians."""
        return self._call("sin")

    @overload
    def cos(self: Expression[float | Decimal]) -> Column[float]: ...
    @overload
    def cos(self: Expression[float | Decimal | None]) -> Column[float | None]: ...
    def cos(self) -> object:
        """The cosine of an angle in radians."""
        return self._call("cos")

    @overload
    def tan(self: Expression[float | Decimal]) -> Column[float]: ...
    @overload
    def tan(self: Expression[float | Decimal | None]) -> Column[float | None]: ...
    def tan(self) -> object:
        """The tangent of an angle in radians."""
        return self._call("tan")

    @overload
    def atan2(self: Expression[float | Decimal], x: float | Decimal | Expression[float | Decimal]) -> Column[float]: ...
    @overload
    def atan2(self: Expression[float | Decimal | None], x: float | Decimal | Expression[float | Decimal | None]) -> Column[float | None]: ...
    def atan2(self, x: float | Decimal | Expression[float | Decimal | None]) -> object:
        """The angle of the point (x, this), in radians."""
        return self._call("atan2", x)

    # Text
    @overload
    def lower(self: Expression[str]) -> Column[str]: ...
    @overload
    def lower(self: Expression[str | None]) -> Column[str | None]: ...
    def lower(self) -> object:
        """In small letters."""
        return _make("lower", (self,))

    @overload
    def upper(self: Expression[str]) -> Column[str]: ...
    @overload
    def upper(self: Expression[str | None]) -> Column[str | None]: ...
    def upper(self) -> object:
        """In capitals."""
        return _make("upper", (self,))

    @overload
    def title(self: Expression[str]) -> Column[str]: ...
    @overload
    def title(self: Expression[str | None]) -> Column[str | None]: ...
    def title(self) -> object:
        """Each word with a capital."""
        return _make("title", (self,))

    @overload
    def trim(self: Expression[str]) -> Column[str]: ...
    @overload
    def trim(self: Expression[str | None]) -> Column[str | None]: ...
    def trim(self) -> object:
        """Without spaces at both ends."""
        return _make("trim", (self,))

    @overload
    def trim_start(self: Expression[str]) -> Column[str]: ...
    @overload
    def trim_start(self: Expression[str | None]) -> Column[str | None]: ...
    def trim_start(self) -> object:
        """Without spaces at the start."""
        return _make("trim_start", (self,))

    @overload
    def trim_end(self: Expression[str]) -> Column[str]: ...
    @overload
    def trim_end(self: Expression[str | None]) -> Column[str | None]: ...
    def trim_end(self) -> object:
        """Without spaces at the end."""
        return _make("trim_end", (self,))

    @overload
    def reverse(self: Expression[str]) -> Column[str]: ...
    @overload
    def reverse(self: Expression[str | None]) -> Column[str | None]: ...
    def reverse(self) -> object:
        """From the last character to the first."""
        return _make("reverse", (self,))

    @overload
    def sha256(self: Expression[str]) -> Column[str]: ...
    @overload
    def sha256(self: Expression[str | None]) -> Column[str | None]: ...
    def sha256(self) -> object:
        """The SHA-256 of its UTF-8 bytes, as 64 hexadecimal digits."""
        return _make("sha256", (self,))

    @overload
    def replace(self: Expression[str], old: str | Expression[str], new: str | Expression[str]) -> Column[str]: ...
    @overload
    def replace(self: Expression[str | None], old: str | Expression[str], new: str | Expression[str]) -> Column[str | None]: ...
    def replace(self, old: str | Expression[str], new: str | Expression[str]) -> object:
        """Each old text by the new one."""
        return _make("replace", (self, old, new))

    @overload
    def repeat(self: Expression[str], times: int | Expression[int]) -> Column[str]: ...
    @overload
    def repeat(self: Expression[str | None], times: int | Expression[int]) -> Column[str | None]: ...
    def repeat(self, times: int | Expression[int]) -> object:
        """This text so many times."""
        return _make("repeat", (self, times))

    @overload
    def pad_start(self: Expression[str], length: int | Expression[int], fill: str | Expression[str] = " ") -> Column[str]: ...
    @overload
    def pad_start(self: Expression[str | None], length: int | Expression[int], fill: str | Expression[str] = " ") -> Column[str | None]: ...
    def pad_start(self, length: int | Expression[int], fill: str | Expression[str] = " ") -> object:
        """Filled at the start up to this length."""
        return _make("pad_start", (self, length, fill))

    @overload
    def pad_end(self: Expression[str], length: int | Expression[int], fill: str | Expression[str] = " ") -> Column[str]: ...
    @overload
    def pad_end(self: Expression[str | None], length: int | Expression[int], fill: str | Expression[str] = " ") -> Column[str | None]: ...
    def pad_end(self, length: int | Expression[int], fill: str | Expression[str] = " ") -> object:
        """Filled at the end up to this length."""
        return _make("pad_end", (self, length, fill))

    @overload
    def slice(self: Expression[str], start: int | Expression[int], length: int | Expression[int] | None = None) -> Column[str]: ...
    @overload
    def slice(self: Expression[str | None], start: int | Expression[int], length: int | Expression[int] | None = None) -> Column[str | None]: ...
    def slice(self, start: int | Expression[int], length: int | Expression[int] | None = None) -> object:
        """Characters from start, counted from 0 as in Python. Without a length, up to the end."""
        for value in (start, length):
            if isinstance(value, int) and value < 0:
                raise QueryError(f"slice() counts from 0, not {value}. For the last characters write "
                                 "column.reverse().slice(0, 3).reverse().")
        return _make("slice", (self, start) if length is None else (self, start, length))

    @overload
    def replace_matches(self: Expression[str], pattern: str, new: str) -> Column[str]: ...
    @overload
    def replace_matches(self: Expression[str | None], pattern: str, new: str) -> Column[str | None]: ...
    def replace_matches(self, pattern: str, new: str) -> object:
        """Each match of a regular expression by the new text. $1 is the first group."""
        return _make("replace_matches", (self,), (_text("replace_matches", pattern), _text("replace_matches", new)))

    @overload
    def length(self: Expression[str]) -> Column[int]: ...
    @overload
    def length(self: Expression[str | None]) -> Column[int | None]: ...
    def length(self) -> object:
        """How many characters."""
        return self._call("length")

    @overload
    def find(self: Expression[str], text: str | Expression[str]) -> Column[int]: ...
    @overload
    def find(self: Expression[str | None], text: str | Expression[str | None]) -> Column[int | None]: ...
    def find(self, text: str | Expression[str | None]) -> object:
        """Where the text starts, from 0. -1 when it isn't there."""
        return self._call("find", text)

    @overload
    def split(self: Expression[str], by: str | Expression[str]) -> Column[list[str]]: ...
    @overload
    def split(self: Expression[str | None], by: str | Expression[str | None]) -> Column[list[str] | None]: ...
    def split(self, by: str | Expression[str | None]) -> object:
        """The parts between each separator."""
        return self._call("split", by)

    def contains(self: Expression[str | None], text: str | Expression[str | None]) -> Column[bool]:
        """Is this text in it? Letters and capitals are different."""
        return _make("contains", (self, text))

    def starts_with(self: Expression[str | None], text: str | Expression[str | None]) -> Column[bool]:
        return _make("starts_with", (self, text))

    def ends_with(self: Expression[str | None], text: str | Expression[str | None]) -> Column[bool]:
        return _make("ends_with", (self, text))

    def matches(self: Expression[str | None], pattern: str) -> Column[bool]:
        """Does a regular expression match some part of it?"""
        return _make("matches", (self,), (_text("matches", pattern),))

    def extract(self: Expression[str | None], pattern: str, group: int | None = None) -> Column[str | None]:
        """What a regular expression finds first: its first group, or all of it when it has none.

        group=2 gives the second group, and group=0 always all of it. Empty when nothing matches.
        """
        if group is not None:
            _whole("extract", group, 0)
        return _make("extract", (self,), (_text("extract", pattern),), None if group is None else {"group": group})

    # Dates and timestamps
    @overload
    def trunc(self: Expression[date], unit: DateUnit) -> Column[date]: ...
    @overload
    def trunc(self: Expression[date | None], unit: DateUnit) -> Column[date | None]: ...
    def trunc(self, unit: str) -> object:
        """The first day of the year, quarter, month or week it is in."""
        if unit in _TIME_UNITS:
            raise QueryError(f'trunc() gives a date, which has no {unit}. Write .trunc_time("{unit}").')
        return self._call("trunc", plain=(_unit("trunc", unit, _DATE_UNITS),))

    @overload
    def trunc_time(self: Expression[datetime], unit: TimeUnit) -> Column[datetime]: ...
    @overload
    def trunc_time(self: Expression[datetime | None], unit: TimeUnit) -> Column[datetime | None]: ...
    def trunc_time(self, unit: str) -> object:
        """The start of the hour, minute or second it is in."""
        if unit in _DATE_UNITS:
            raise QueryError(f'trunc_time() gives the start of an hour, minute or second. Write .trunc("{unit}").')
        return self._call("trunc_time", plain=(_unit("trunc_time", unit, _TIME_UNITS),))

    @overload
    def year(self: Expression[date]) -> Column[int]: ...
    @overload
    def year(self: Expression[date | None]) -> Column[int | None]: ...
    def year(self) -> object:
        return self._call("year")

    @overload
    def quarter(self: Expression[date]) -> Column[int]: ...
    @overload
    def quarter(self: Expression[date | None]) -> Column[int | None]: ...
    def quarter(self) -> object:
        """1 to 4."""
        return self._call("quarter")

    @overload
    def month(self: Expression[date]) -> Column[int]: ...
    @overload
    def month(self: Expression[date | None]) -> Column[int | None]: ...
    def month(self) -> object:
        """1 to 12."""
        return self._call("month")

    @overload
    def week(self: Expression[date]) -> Column[int]: ...
    @overload
    def week(self: Expression[date | None]) -> Column[int | None]: ...
    def week(self) -> object:
        """The ISO week, 1 to 53."""
        return self._call("week")

    @overload
    def day(self: Expression[date]) -> Column[int]: ...
    @overload
    def day(self: Expression[date | None]) -> Column[int | None]: ...
    def day(self) -> object:
        """The day of the month."""
        return self._call("day")

    @overload
    def weekday(self: Expression[date]) -> Column[int]: ...
    @overload
    def weekday(self: Expression[date | None]) -> Column[int | None]: ...
    def weekday(self) -> object:
        """Monday is 1 and Sunday is 7."""
        return self._call("weekday")

    @overload
    def day_of_year(self: Expression[date]) -> Column[int]: ...
    @overload
    def day_of_year(self: Expression[date | None]) -> Column[int | None]: ...
    def day_of_year(self) -> object:
        """1 to 366."""
        return self._call("day_of_year")

    @overload
    def hour(self: Expression[datetime]) -> Column[int]: ...
    @overload
    def hour(self: Expression[datetime | None]) -> Column[int | None]: ...
    def hour(self) -> object:
        return self._call("hour")

    @overload
    def minute(self: Expression[datetime]) -> Column[int]: ...
    @overload
    def minute(self: Expression[datetime | None]) -> Column[int | None]: ...
    def minute(self) -> object:
        return self._call("minute")

    @overload
    def second(self: Expression[datetime]) -> Column[int]: ...
    @overload
    def second(self: Expression[datetime | None]) -> Column[int | None]: ...
    def second(self) -> object:
        return self._call("second")

    @overload
    def add_days(self: Expression[datetime], days: int | Expression[int]) -> Column[datetime]: ...
    @overload
    def add_days(self: Expression[date], days: int | Expression[int]) -> Column[date]: ...
    @overload
    def add_days(self: Expression[datetime | None], days: int | Expression[int]) -> Column[datetime | None]: ...
    @overload
    def add_days(self: Expression[date | None], days: int | Expression[int]) -> Column[date | None]: ...
    def add_days(self, days: int | Expression[int]) -> object:
        """So many days later, or earlier when negative."""
        return _make("add_days", (self, days))

    @overload
    def add_months(self: Expression[datetime], months: int | Expression[int]) -> Column[datetime]: ...
    @overload
    def add_months(self: Expression[date], months: int | Expression[int]) -> Column[date]: ...
    @overload
    def add_months(self: Expression[datetime | None], months: int | Expression[int]) -> Column[datetime | None]: ...
    @overload
    def add_months(self: Expression[date | None], months: int | Expression[int]) -> Column[date | None]: ...
    def add_months(self, months: int | Expression[int]) -> object:
        """The same day so many months later, or the last day of a shorter month."""
        return _make("add_months", (self, months))

    @overload
    def add_seconds(self: Expression[datetime], seconds: int | Expression[int]) -> Column[datetime]: ...
    @overload
    def add_seconds(self: Expression[datetime | None], seconds: int | Expression[int | None]) -> Column[datetime | None]: ...
    def add_seconds(self, seconds: int | Expression[int | None]) -> object:
        """So many seconds later."""
        return self._call("add_seconds", seconds)

    @overload
    def days_until(self: Expression[date], end: date | Expression[date]) -> Column[int]: ...
    @overload
    def days_until(self: Expression[date | None], end: date | Expression[date | None]) -> Column[int | None]: ...
    def days_until(self, end: date | Expression[date | None]) -> object:
        """Days from this one to the end. Negative when the end is before."""
        return self._call("days_until", end)

    @overload
    def months_until(self: Expression[date], end: date | Expression[date]) -> Column[int]: ...
    @overload
    def months_until(self: Expression[date | None], end: date | Expression[date | None]) -> Column[int | None]: ...
    def months_until(self, end: date | Expression[date | None]) -> object:
        """Whole months from this one to the end."""
        return self._call("months_until", end)

    @overload
    def seconds_until(self: Expression[datetime], end: datetime | Expression[datetime]) -> Column[int]: ...
    @overload
    def seconds_until(self: Expression[datetime | None], end: datetime | Expression[datetime | None]) -> Column[int | None]: ...
    def seconds_until(self, end: datetime | Expression[datetime | None]) -> object:
        """Whole seconds from this one to the end."""
        return self._call("seconds_until", end)

    @overload
    def last_day(self: Expression[date]) -> Column[date]: ...
    @overload
    def last_day(self: Expression[date | None]) -> Column[date | None]: ...
    def last_day(self) -> object:
        """The last day of its month."""
        return self._call("last_day")

    @overload
    def format(self: Expression[date], pattern: str) -> Column[str]: ...
    @overload
    def format(self: Expression[date | None], pattern: str) -> Column[str | None]: ...
    def format(self, pattern: str) -> object:
        """As text, such as format("yyyy-MM-dd HH:mm")."""
        return self._call("format", plain=(_date_pattern("format", pattern),))

    @overload
    def in_zone(self: Expression[datetime], zone: str) -> Column[datetime]: ...
    @overload
    def in_zone(self: Expression[datetime | None], zone: str) -> Column[datetime | None]: ...
    def in_zone(self, zone: str) -> object:
        """What the clock on the wall shows there, such as in_zone("Europe/Madrid")."""
        return self._call("in_zone", plain=(_text("in_zone", zone),))

    # Other types. Text that can't be converted is an error, or empty with errors="null".
    @overload
    def to_text(self: Expression[Filled]) -> Column[str]: ...
    @overload
    def to_text(self: Expression[object]) -> Column[str | None]: ...
    def to_text(self) -> object:
        """As text. Bytes are read as UTF-8, with U+FFFD for what isn't text."""
        return self._call("to_text")

    @overload
    def to_int(self, *, errors: Literal["null"]) -> Column[int | None]: ...
    @overload
    def to_int(self: Expression[Filled]) -> Column[int]: ...
    @overload
    def to_int(self) -> Column[int | None]: ...
    def to_int(self, *, errors: str | None = None) -> object:
        """A whole number. With errors="null", empty when it can't be one."""
        return self._call("to_int", options=_errors(errors))

    @overload
    def to_float(self, *, errors: Literal["null"]) -> Column[float | None]: ...
    @overload
    def to_float(self: Expression[Filled]) -> Column[float]: ...
    @overload
    def to_float(self) -> Column[float | None]: ...
    def to_float(self, *, errors: str | None = None) -> object:
        """A float. With errors="null", empty when it can't be one."""
        return self._call("to_float", options=_errors(errors))

    @overload
    def to_bool(self, *, errors: Literal["null"]) -> Column[bool | None]: ...
    @overload
    def to_bool(self: Expression[Filled]) -> Column[bool]: ...
    @overload
    def to_bool(self) -> Column[bool | None]: ...
    def to_bool(self, *, errors: str | None = None) -> object:
        """True or false, from "true" and "false" or from a number. With errors="null", empty when it can't be one."""
        return self._call("to_bool", options=_errors(errors))

    @overload
    def to_decimal(self, digits: int, scale: int, *, errors: Literal["null"]) -> Column[Decimal | None]: ...
    @overload
    def to_decimal(self: Expression[Filled], digits: int, scale: int) -> Column[Decimal]: ...
    @overload
    def to_decimal(self, digits: int, scale: int) -> Column[Decimal | None]: ...
    def to_decimal(self, digits: int, scale: int, *, errors: str | None = None) -> object:
        """to_decimal(12, 2) has 12 digits, 2 of them after the point. More of them are rounded."""
        _digits(digits, scale, "to_decimal(12, 2)")
        return self._call("to_decimal", plain=(digits, scale), options=_errors(errors))

    @overload
    def to_date(self: Expression[str | date | None], pattern: str | None = None, *, errors: Literal["null"]) -> Column[date | None]: ...  # noqa: E501
    @overload
    def to_date(self: Expression[str | date], pattern: str | None = None) -> Column[date]: ...
    @overload
    def to_date(self: Expression[str | date | None], pattern: str | None = None) -> Column[date | None]: ...
    def to_date(self, pattern: str | None = None, *, errors: str | None = None) -> object:
        """Text such as "2026-12-22", or in a pattern such as "dd/MM/yyyy"."""
        options = _errors(errors) or {}
        if pattern is not None:
            options = {"pattern": _date_pattern("to_date", pattern), **options}
        return self._call("to_date", options=options or None)

    @overload
    def to_timestamp(self: Expression[str | date | int | None], pattern: str | None = None, *, errors: Literal["null"]) -> Column[datetime | None]: ...  # noqa: E501
    @overload
    def to_timestamp(self: Expression[str | date | int], pattern: str | None = None) -> Column[datetime]: ...
    @overload
    def to_timestamp(self: Expression[str | date | int | None], pattern: str | None = None) -> Column[datetime | None]: ...
    def to_timestamp(self, pattern: str | None = None, *, errors: str | None = None) -> object:
        """Text such as "2026-12-22T10:00:00Z" or in a pattern, the start of a date, or seconds since 1970."""
        options = _errors(errors) or {}
        if pattern is not None:
            options = {"pattern": _date_pattern("to_timestamp", pattern), **options}
        return self._call("to_timestamp", options=options or None)

    # Empty values
    @overload
    def fill_null(self: Expression[Decimal | None], value: Decimal | int | Expression[Decimal] | Expression[int]) -> Column[Decimal]: ...  # noqa: E501
    @overload
    def fill_null(self: Expression[V | None], value: V | Expression[V]) -> Column[V]: ...
    @overload
    def fill_null(self: Expression[list[U] | None], value: Expression[list[U]]) -> Column[list[U]]: ...
    @overload
    def fill_null(self: Expression[list[U] | None], value: Expression[list[U | None]]) -> Column[list[U | None]]: ...
    @overload
    def fill_null(self: Expression[list[U | None] | None], value: Expression[list[U]]) -> Column[list[U | None]]: ...
    def fill_null(self, value: object) -> object:
        """This value where the column is empty."""
        if value is None:
            raise QueryError("fill_null() needs a value that isn't empty. Write .optional() to accept empty values.")
        return self._call("fill_null", value)

    def null_if(self, value: T | Expression[T]) -> Column[T | None]:
        """Empty where it has this value, such as null_if(0) before a division."""
        return self._call("null_if", value)

    def optional(self) -> Column[T | None]:
        """Accept that this can be empty in the answer."""
        return self._call("optional")

    # Lists and records
    @overload
    def list_length(self: Expression[list[U]]) -> Column[int]: ...
    @overload
    def list_length(self: Expression[list[U] | None]) -> Column[int | None]: ...
    def list_length(self) -> object:
        """How many items."""
        return self._call("list_length")

    def list_contains(self: Expression[list[U] | None], item: U | Expression[U]) -> Column[bool]:
        """Whether an item is this value. Empty when none is and one of them is empty."""
        return _make("list_contains", (self, item))

    def list_get(self: Expression[list[U] | None], at: int | Expression[int]) -> Column[U | None]:
        """The item at this place, from 0. Empty when there is none."""
        if isinstance(at, int) and at < 0:
            raise QueryError(f"list_get() counts from 0, not {at}. For the last item write "
                             "column.list_get(column.list_length() - 1).")
        return _make("list_get", (self, at))

    @overload
    def field(self, name: str) -> Untyped: ...
    @overload
    def field(self, name: Expression[U]) -> Column[U]: ...
    def field(self, name: object) -> object:
        """A field of a record: Order.address.field(Address.city), or field("city")."""
        found = name._name if isinstance(name, Expression) else name
        if not isinstance(found, str):
            raise QueryError('field() needs the name of a field. Write .field("city").')
        return self._call("field", plain=(found,))

    # Totals. In select(), the columns that aren't totals are the groups.
    @overload
    def sum(self: Expression[int]) -> Column[int]: ...
    @overload
    def sum(self: Expression[float]) -> Column[float]: ...
    @overload
    def sum(self: Expression[Decimal]) -> Column[Decimal]: ...
    @overload
    def sum(self: Expression[int | None]) -> Column[int | None]: ...
    @overload
    def sum(self: Expression[float | None]) -> Column[float | None]: ...
    @overload
    def sum(self: Expression[Decimal | None]) -> Column[Decimal | None]: ...
    def sum(self) -> object:
        """All added up. Empty values don't count."""
        return self._call("sum")

    @overload
    def avg(self: Expression[int]) -> Column[float]: ...
    @overload
    def avg(self: Expression[float]) -> Column[float]: ...
    @overload
    def avg(self: Expression[Decimal]) -> Column[Decimal]: ...
    @overload
    def avg(self: Expression[int | None]) -> Column[float | None]: ...
    @overload
    def avg(self: Expression[float | None]) -> Column[float | None]: ...
    @overload
    def avg(self: Expression[Decimal | None]) -> Column[Decimal | None]: ...
    def avg(self) -> object:
        """The mean."""
        return self._call("avg")

    @overload
    def percentile(self: Expression[int], at: float, *, error: float | None = None) -> Column[float]: ...
    @overload
    def percentile(self: Expression[float], at: float, *, error: float | None = None) -> Column[float]: ...
    @overload
    def percentile(self: Expression[Decimal], at: float, *, error: float | None = None) -> Column[Decimal]: ...
    @overload
    def percentile(self: Expression[int | None], at: float, *, error: float | None = None) -> Column[float | None]: ...
    @overload
    def percentile(self: Expression[float | None], at: float, *, error: float | None = None) -> Column[float | None]: ...
    @overload
    def percentile(self: Expression[Decimal | None], at: float, *, error: float | None = None) -> Column[Decimal | None]: ...
    def percentile(self, at: float, *, error: float | None = None) -> object:
        """percentile(0.5) is the median. With error=0.01 it is quicker and within 1%."""
        if isinstance(at, bool) or not isinstance(at, int | float) or not 0 <= at <= 1:
            raise QueryError(f"percentile() takes a part from 0 to 1, not {shown(at)}. Write percentile("
                             f"{at / 100 if type(at) in (int, float) and 1 < at <= 100 else 0.5}).")
        return self._call("percentile", plain=(at,), options=_error("percentile", error))

    def min(self) -> Column[T]:
        return self._call("min")

    def max(self) -> Column[T]:
        return self._call("max")

    def count(self) -> Column[int]:
        """How many are not empty."""
        return self._call("count")

    def count_distinct(self, *others: Expression[object], error: float | None = None) -> Column[int]:
        """How many different values. With error=0.01 it is quicker and within 1%."""
        return self._call("count_distinct", *others, options=_error("count_distinct", error))

    def stddev(self: Expression[float | Decimal | None]) -> Column[float | None]:
        """How far the values are from their mean. Empty with fewer than two values."""
        return _make("stddev", (self,))

    def variance(self: Expression[float | Decimal | None]) -> Column[float | None]:
        """The square of stddev(). Empty with fewer than two values."""
        return _make("variance", (self,))

    def correlation(self: Expression[float | Decimal | None],
                    other: Expression[float | Decimal | None]) -> Column[float | None]:
        """From -1 to 1. Empty with fewer than two pairs."""
        return _make("correlation", (self, other))

    @overload
    def any(self: Expression[bool]) -> Column[bool]: ...
    @overload
    def any(self: Expression[bool | None]) -> Column[bool | None]: ...
    def any(self) -> object:
        """Is it true for at least one?"""
        return self._call("any")

    @overload
    def all(self: Expression[bool]) -> Column[bool]: ...
    @overload
    def all(self: Expression[bool | None]) -> Column[bool | None]: ...
    def all(self) -> object:
        """Is it true for each one?"""
        return self._call("all")

    def min_by(self, other: Expression[object]) -> Column[T]:
        """The value of this column in the row where the other one is smallest."""
        return self._call("min_by", other)

    def max_by(self, other: Expression[object]) -> Column[T]:
        """The value of this column in the row where the other one is largest."""
        return self._call("max_by", other)

    def to_list(self: Expression[U | None]) -> Column[list[U]]:
        """All values that aren't empty, in one list."""
        return _make("to_list", (self,))

    # Other rows. Each needs .over(order_by=...).
    @overload
    def previous(self, offset: int = 1) -> Column[T | None]: ...
    @overload
    def previous(self, offset: int = 1, *, default: T) -> Column[T]: ...
    def previous(self, offset: int = 1, *, default: object = None) -> object:
        """The value so many rows before, in the order of over(). Empty when there is no such row."""
        return self._call("previous", options=self._offset("previous", offset, default))

    @overload
    def next(self, offset: int = 1) -> Column[T | None]: ...
    @overload
    def next(self, offset: int = 1, *, default: T) -> Column[T]: ...
    def next(self, offset: int = 1, *, default: object = None) -> object:
        """The value so many rows after, in the order of over(). Empty when there is no such row."""
        return self._call("next", options=self._offset("next", offset, default))

    def _offset(self, fn: str, offset: int, default: object) -> dict[str, object] | None:
        _whole(fn, offset, 1)
        options: dict[str, object] = {"offset": offset} if offset != 1 else {}
        if default is not None:
            options["default"] = default
        return options or None

    def first(self) -> Column[T]:
        """The value of the first row, in the order of over()."""
        return self._call("first")

    def last(self) -> Column[T]:
        """The value of the last row so far, in the order of over()."""
        return self._call("last")

    def over(self, *per: Expression[object],
             order_by: Expression[object] | Ordering | Sequence[Expression[object] | Ordering] | None = None,
             last: int | timedelta | None = None) -> Column[T]:
        """Compute over the rows with the same per, and keep every row. over() is the whole result.

        With order_by it runs from the first row to this one, or over the last 7 rows, or over the
        last timedelta(days=7).
        """
        kind = "" if self._fn not in FUNCTIONS else FUNCTIONS[self._fn].total
        if not kind:
            raise QueryError(".over() goes right after a total or a rank. Write column.sum().over(...).")
        for each in per:
            _row_value(each, "over()", "column.sum().over(Order.country)")
        order = orderings((order_by,) if isinstance(order_by, Expression | Ordering) else order_by or (), "over()")
        if self._fn in _ORDERED and not order:
            raise QueryError(f"{self._fn}() needs an order. Write .over(order_by=column).")
        options: dict[str, object] = {}
        if last is not None:
            if not order:
                raise QueryError("last= needs an order: the last rows of what? Write .over(order_by=column, last=7).")
            if kind == "rank" and self._fn not in ("first", "last"):
                raise QueryError(f"{self._fn}() looks at one row, so last= changes nothing. Leave last= out.")
            options["last"] = _span(last, order)
        made: Any = _node("over", (self,), self._type, self._says, total=False, window=True, loose=True)
        made._options = options
        made._plain = (per, order)
        return made

    # Order
    def desc(self, *, nulls_first: bool = False) -> Ordering:
        """From the largest to the smallest. Empty values are last unless you say so."""
        return Ordering(self, True, nulls_first)

    def asc(self, *, nulls_first: bool = False) -> Ordering:
        """From the smallest to the largest, as without it."""
        return Ordering(self, False, nulls_first)


if TYPE_CHECKING:
    class Untyped(Column[Never]):
        """A column known by name only. Its type is checked when the step is built, not in the editor."""

        def __lt__(self, other: object) -> Column[bool]: ...
        def __le__(self, other: object) -> Column[bool]: ...
        def __gt__(self, other: object) -> Column[bool]: ...
        def __ge__(self, other: object) -> Column[bool]: ...
        def __eq__(self, other: object) -> Column[bool]: ...  # type: ignore[override]
        def __ne__(self, other: object) -> Column[bool]: ...  # type: ignore[override]
        def __add__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __sub__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __mul__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __mod__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __truediv__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __floordiv__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __pow__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __radd__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __rsub__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __rmul__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __rmod__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __rtruediv__(self, other: object) -> Untyped: ...  # type: ignore[override]
        def __neg__(self) -> Untyped: ...  # type: ignore[override]
        def __abs__(self) -> Untyped: ...  # type: ignore[override]
        def abs(self) -> Untyped: ...  # type: ignore[override]
        def sum(self) -> Untyped: ...  # type: ignore[override]
        def avg(self) -> Untyped: ...  # type: ignore[override]
        def min(self) -> Untyped: ...
        def max(self) -> Untyped: ...
        def first(self) -> Untyped: ...
        def last(self) -> Untyped: ...
        def round(self, digits: int = 0) -> Untyped: ...  # type: ignore[override]
        def between(self, low: object, high: object) -> Column[bool]: ...
        def is_in(self, values: Iterable[object]) -> Column[bool]: ...
        def same_as(self, other: object) -> Column[bool]: ...
        def fill_null(self, value: object) -> Untyped: ...  # type: ignore[override]
        def null_if(self, value: object) -> Untyped: ...  # type: ignore[override]
        def optional(self) -> Untyped: ...  # type: ignore[override]
        def percentile(self, at: float, *, error: float | None = None) -> Untyped: ...  # type: ignore[override]
        def min_by(self, other: Expression[object]) -> Untyped: ...
        def max_by(self, other: Expression[object]) -> Untyped: ...
        def previous(self, offset: int = 1, *, default: object = None) -> Untyped: ...  # type: ignore[override]
        def next(self, offset: int = 1, *, default: object = None) -> Untyped: ...  # type: ignore[override]
        def list_get(self, at: int | Expression[int]) -> Untyped: ...  # type: ignore[override]
        def list_contains(self, item: object) -> Column[bool]: ...
        def over(self, *per: Expression[object],
                 order_by: Expression[object] | Ordering | Sequence[Expression[object] | Ordering] | None = None,
                 last: int | timedelta | None = None) -> Untyped: ...
else:
    Untyped = Column


def _node(fn: str, args: tuple[object, ...], kind: Type | None, says: bool, *, total: bool, window: bool,
          loose: bool) -> Column[object]:
    made: Column[object] = Column.__new__(Column)
    made._fn = fn
    made._args = args
    made._plain = ()
    made._options = None
    made._type = kind
    made._says = says
    made._total = total
    made._window = window
    made._loose = loose
    made._name = None
    made._owner = None
    return made


def reference(owner: type | None, name: str, kind: Type | None, says: bool) -> Column[object]:
    made = _node("ref", (), kind, says, total=False, window=False, loose=True)
    made._name = name
    made._owner = owner
    return made


def label(value: object) -> str:
    """How a message names it."""
    if not isinstance(value, Expression):
        return shown(value)
    if value._fn == "ref":
        return f'"{value._name}"'
    if value._fn in ("count_rows", "row_number", "rank", "dense_rank", "buckets"):
        return "count()" if value._fn == "count_rows" else f"{value._fn}()"
    for arg in value._args:
        if isinstance(arg, Expression):
            inner = label(arg)
            return inner if inner.startswith("the calculation") or not inner.startswith('"') \
                else f"the calculation on {inner}"
    return "the calculation"


_SAYS_NOT = frozenset(("to_list", "fill_null"))


def _says_empty(fn: str, args: tuple[object, ...], options: dict[str, object] | None) -> bool:
    """What the type of the answer in columns.py says. The answer itself is checked against it in select()."""
    spec = FUNCTIONS.get(fn)
    if spec is None:
        return True
    if fn in _SAYS_NOT or spec.empty == "never":
        return False
    if options and options.get("errors") == "null":
        return True
    if spec.empty == "always":
        if not (options and "default" in options):
            return True
    if spec.result is _BOOL and fn != "to_bool":
        return False
    if fn == "when" and len(args) % 2 == 0:
        return True
    if fn in ("min_by", "max_by"):
        args = args[:1]
    for arg in args:
        if isinstance(arg, Expression) and arg._says:
            return True
    return False


_BOOL = FUNCTIONS["eq"].result


def _make(fn: str, args: tuple[object, ...], plain: tuple[object, ...] = (),
          options: dict[str, object] | None = None) -> Any:
    total = window = loose = False
    known = True
    types: list[Type | None] = []
    first: Expression[object] | None = None
    for arg in args:
        if isinstance(arg, Expression):
            if first is None:
                first = arg
            kind = arg._type
            types.append(kind)
            known = known and kind is not None
            total = total or arg._total
            window = window or arg._window
            loose = loose or arg._loose
        elif isinstance(arg, Ordering):
            raise QueryError(".desc() and .asc() go last, in order_by(). Write order_by(column.sum().desc()).")
        else:
            types.append(None)
    spec = FUNCTIONS.get(fn)
    result: Type | None = None
    if spec is None:
        result = first._type if first is not None else None
    else:
        if fn in ("add", "sub"):
            moved = _moved(fn, args, types)
            if moved is not None:
                return moved
        if known:
            result, _ = check(fn, args, types, lambda at: label(args[at]), plain, options)
        if spec.total:
            if total or window:
                raise QueryError(f"{fn}() is a total of {'a total' if total else 'an over()'}, which takes two steps. "
                                 "Put the first one in select(), and this one in the next select().")
            total, loose = spec.total == "total", spec.total != "total"
        elif total and loose:
            raise QueryError("This mixes a total with a column of each row. "
                             "Write column.sum().over() to have the total next to each row.")
    says = _says_empty(fn, args, options)
    if fn == "field" and result is not None:
        assert first is not None and first._type is not None
        says = first._says or any(empty for name, _, empty in first._type.fields if name == plain[0])
    made = _node(fn, args, result, says, total=total, window=window, loose=loose)
    made._plain = plain
    made._options = options
    return made


def _joined(fn: str, left: object, right: object) -> Any:
    for side in (left, right):
        if not isinstance(side, Expression):
            sign = "&" if fn == "and" else "|"
            raise QueryError(f"{sign} joins two conditions, and {shown(side)} is a value. Put each comparison in brackets: "
                             f"(a > 5) {sign} (b < 3).")
    return _make(fn, (left, right))


def _moved(fn: str, args: tuple[object, ...], types: list[Type | None]) -> Any:
    """A date plus a timedelta. None when it is ordinary arithmetic."""
    column, other = args
    if isinstance(column, timedelta) and fn == "add":
        column, other, types = other, column, types[::-1]
    kind = types[0]
    if isinstance(other, timedelta):
        if kind is None or kind.kind not in MOMENTS:
            raise QueryError(f"A timedelta can only be added to a date or a timestamp, and {label(column)} is "
                             f"{PHRASES[kind.kind] if kind else 'known by name only'}. Write .add_days(1).")
        seconds = other.total_seconds() * (1 if fn == "add" else -1)
        if kind is DATE and seconds % 86400:
            raise QueryError(f"{label(column)} is a date, so it moves by whole days. Write timedelta(days=1).")
        if seconds % 1:
            raise QueryError("A timestamp moves by whole seconds here. Write timedelta(seconds=1).")
        whole = int(seconds)
        return _make("add_days", (column, whole // 86400)) if kind is DATE else _make("add_seconds", (column, whole))
    for at, each in enumerate(types):
        if each is not None and each.kind in MOMENTS:
            if fn == "sub" and (types[1] is not None and types[1].kind in MOMENTS or isinstance(other, date)):
                raise QueryError("Dates aren't subtracted here. Write start.days_until(end).")
            raise QueryError(f"{label(args[at])} is {PHRASES[each.kind]}, and a number could be days or months. "
                             "Write .add_days(1) or .add_months(1).")
    return None


def _whole(fn: str, value: object, least: int) -> None:
    if type(value) is not int or value < least:
        raise QueryError(f"{fn}() needs a whole number from {least}, not {shown(value)}. Write {fn}({max(least, 1)}).")


def _text(fn: str, value: object) -> str:
    if not isinstance(value, str):
        what = label(value) + " is a column" if isinstance(value, Expression) else shown(value) + " is not"
        raise QueryError(f'{fn}() needs a text here, and {what}. Write "...".')
    return value


def _unit(fn: str, unit: object, units: tuple[str, ...]) -> str:
    if unit not in units or not isinstance(unit, str):
        raise QueryError(f"{fn}() has no unit {shown(unit)}. {suggest(str(unit), units, 'It has')}")
    return unit


def _date_pattern(fn: str, pattern: object) -> str:
    text = _text(fn, pattern)
    if "%" in text:
        raise QueryError(f'{fn}() has no % signs in its patterns. Write "yyyy-MM-dd HH:mm:ss".')
    return text


def _errors(errors: object) -> dict[str, object] | None:
    if errors is None:
        return None
    if errors != "null":
        raise QueryError(f'errors= can only be "null", which gives an empty value, not {shown(errors)}. '
                         'Write errors="null", or leave it out to stop at the first error.')
    return {"errors": "null"}


def _error(fn: str, error: object) -> dict[str, object] | None:
    if error is None:
        return None
    if isinstance(error, bool) or not isinstance(error, float) or not 0 < error < 1:
        raise QueryError(f"error= is a part of 1, not {shown(error)}. Write {fn}({'0.5, ' if fn == 'percentile' else ''}"
                         "error=0.01) for 1%.")
    return {"error": error}


def _digits(digits: object, scale: object, right: str) -> None:
    if type(digits) is not int or type(scale) is not int or not 0 < digits <= 38 or not 0 <= scale <= digits:
        raise QueryError(f"A decimal has 1 to 38 digits, and its scale is part of them. {shown(digits)} and {shown(scale)} "
                         f"don't fit. Write {right}.")


def _span(last: object, order: tuple[Ordering, ...]) -> dict[str, object]:
    if isinstance(last, timedelta):
        seconds = last.total_seconds()
        if seconds <= 0 or seconds % 1:
            raise QueryError("last= needs at least one whole second. Write last=timedelta(days=7).")
        kind = order[0].column._type
        if len(order) != 1 or kind is not None and kind.kind not in MOMENTS:
            raise QueryError("last=timedelta(...) needs an order by one date or timestamp. Write last=7 for the last 7 rows.")
        return {"seconds": int(seconds)}
    if type(last) is not int or last < 1:
        raise QueryError(f"last= needs a number of rows from 1, or a timedelta, not {shown(last)}. Write last=7.")
    return {"rows": last}


def _row_value(value: object, step: str, example: str) -> None:
    """A column of each row: not a total, a rank or a plain value."""
    if isinstance(value, str):
        raise QueryError(f"{step} takes columns, not text. Write col.{value}." if value.isidentifier()
                         else f"{step} takes columns, not text. Write {example}.")
    if not isinstance(value, Expression):
        raise QueryError(f"{step} takes columns, not {shown(value)}. Write {example}.")
    if value._total or value._window or _unfinished(value):
        raise QueryError(f"{step} can't use a total or a rank directly. Put it in select() first, then use its name.")


def _unfinished(value: Expression[object]) -> bool:
    return value._fn in FUNCTIONS and FUNCTIONS[value._fn].total == "rank"


def orderings(keys: Iterable[object], step: str) -> tuple[Ordering, ...]:
    made = []
    for key in keys:
        order = key if isinstance(key, Ordering) else Ordering(key, False, False)  # type: ignore[arg-type]
        _row_value(order.column, step, "order_by(Order.price.desc())")
        made.append(order)
    return tuple(made)


# Functions
def count() -> Column[int]:
    """How many rows."""
    return _node("count_rows", (), INT, False, total=True, window=False, loose=False)  # type: ignore[return-value]


def _rank(fn: str) -> Any:
    return _node(fn, (), INT, False, total=False, window=False, loose=True)


def rank() -> Column[int]:
    """1 for the first in the order of over(). Equal rows share a rank, and the next one skips."""
    return _rank("rank")


def dense_rank() -> Column[int]:
    """As rank(), without skipping after equal rows."""
    return _rank("dense_rank")


def row_number() -> Column[int]:
    """1, 2, 3 in the order of over()."""
    return _rank("row_number")


def buckets(n: int) -> Column[int]:
    """Divide the rows into n groups of the same size, in the order of over(). buckets(4) gives quarters."""
    _whole("buckets", n, 1)
    made = _rank("buckets")
    made._plain = (n,)
    return made


class When(Column[T | None], Generic[T]):
    """when(...) without otherwise(): empty where no case is true."""

    __slots__ = ()

    @overload
    def when(self, condition: Expression[bool | None], value: T | Expression[T]) -> When[T]: ...
    @overload
    def when(self: When[Decimal], condition: Expression[bool | None], value: int | Expression[int]) -> When[Decimal]: ...
    @overload
    def when(self: When[int], condition: Expression[bool | None], value: Decimal | Expression[Decimal]) -> When[Decimal]: ...
    def when(self, condition: Expression[bool | None], value: object) -> object:
        """The next case. The first one that is true counts."""
        return _case((*self._args, condition, value))

    @overload
    def otherwise(self, value: T | Expression[T]) -> Column[T]: ...
    @overload
    def otherwise(self: When[list[U]], value: Expression[list[U | None]]) -> Column[list[U | None]]: ...
    @overload
    def otherwise(self: When[list[U | None]], value: Expression[list[U]]) -> Column[list[U | None]]: ...
    @overload
    def otherwise(self: When[Decimal], value: int | Expression[int]) -> Column[Decimal]: ...
    @overload
    def otherwise(self: When[int], value: Decimal | Expression[Decimal]) -> Column[Decimal]: ...
    def otherwise(self, value: object) -> object:
        """The value where no case is true."""
        return _make("when", (*self._args, value))


def _case(args: tuple[object, ...]) -> Any:
    made = _make("when", args)
    made.__class__ = When
    return made


@overload
def when(condition: Expression[bool | None], value: Expression[U]) -> When[U]: ...
@overload
def when(condition: Expression[bool | None], value: V) -> When[V]: ...
def when(condition: Expression[bool | None], value: object) -> object:
    """when(a, 1).when(b, 2).otherwise(3). Without otherwise() the rest is empty."""
    return _case((condition, value))


@overload
def concat(first: str | Expression[str], *others: str | Expression[str]) -> Column[str]: ...
@overload
def concat(first: str | Expression[str | None], *others: str | Expression[str | None]) -> Column[str | None]: ...
def concat(first: str | Expression[str | None], *others: object) -> object:
    """Texts one after another. Empty when one of them is: use .fill_null("") on those."""
    return _make("concat", (first, *others))


def greatest(first: Expression[T], *others: Expression[T] | T) -> Column[T]:
    """The largest of several columns. Empty ones don't count."""
    return _make("greatest", (first, *others))


def least(first: Expression[T], *others: Expression[T] | T) -> Column[T]:
    """The smallest of several columns. Empty ones don't count."""
    return _make("least", (first, *others))


class _Names:
    """col.price is the column "price" of this step, when there is no model for it. Also col["unit price"]."""

    __slots__ = ()

    def __getattr__(self, name: str) -> Untyped:
        if name.startswith("__"):
            raise AttributeError(name)
        return reference(None, name, None, True)  # type: ignore[return-value]

    def __getitem__(self, name: str) -> Untyped:
        if not isinstance(name, str):
            raise QueryError(f"col[...] needs a name, not {shown(name)}. Write col[\"price\"].")
        return reference(None, name, None, True)  # type: ignore[return-value]

    def __call__(self, name: str) -> Never:
        raise QueryError(f"col is not a function here. Write col.{name} or col[{shown(name)}].")


col = _Names()

if not TYPE_CHECKING:
    for _kind in (Column, When, _Names):
        on_user_line(_kind)
    count, rank, dense_rank, row_number, buckets, when, concat, greatest, least = map(
        on_user_line, (count, rank, dense_rank, row_number, buckets, when, concat, greatest, least))
