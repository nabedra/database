"""References to the columns described by a table handle."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Generic, TypeVar

from .agg import Aggregate, AggregateFunction
from .errors import ValidationError
from .expr import Expr
from .validation import Scalar, validate_identifier

_Model = TypeVar("_Model")
_Scalar = TypeVar("_Scalar", bound=Scalar)
_Name = TypeVar("_Name", bound=str, covariant=True)
_Value = TypeVar("_Value", bound=Scalar | None, covariant=True)


@dataclass(frozen=True, slots=True, eq=False)
class Column(Generic[_Scalar]):
    """A table-bound column for use in predicates and query builders."""

    _name: str
    _scope: object
    __hash__ = None  # type: ignore[assignment]

    def _expr(self) -> Expr:
        return Expr._from_node(("column", self._name), frozenset((self._scope,)))

    def __eq__(self, value: object) -> Expr:  # type: ignore[override]
        return self._expr()._compare("eq", value)

    def __ne__(self, value: object) -> Expr:  # type: ignore[override]
        return self._expr()._compare("ne", value)

    def __lt__(self, value: _Scalar) -> Expr:
        return self._expr()._compare("lt", value)

    def __le__(self, value: _Scalar) -> Expr:
        return self._expr()._compare("le", value)

    def __gt__(self, value: _Scalar) -> Expr:
        return self._expr()._compare("gt", value)

    def __ge__(self, value: _Scalar) -> Expr:
        return self._expr()._compare("ge", value)

    def is_null(self) -> Expr:
        """Match a column whose value is null."""
        return self._expr().is_null()

    def is_not_null(self) -> Expr:
        """Match a column whose value is present and non-null."""
        return self._expr().is_not_null()

    def _aggregate(self, fn: AggregateFunction) -> Aggregate:
        return Aggregate._build(fn, self._name, scope=self._scope)

    def count(self) -> Aggregate[int]:
        """Count non-null values in this column."""
        return self._aggregate("count")

    def sum(self) -> Aggregate[int | float | None]:
        """Add up values in this int or float column."""
        return self._aggregate("sum")

    def avg(self) -> Aggregate[float | None]:
        """Average values in this int or float column."""
        return self._aggregate("avg")

    def min(self) -> Aggregate[int | float | str | None]:
        """Take the smallest value in this int, float or str column."""
        return self._aggregate("min")

    def max(self) -> Aggregate[int | float | str | None]:
        """Take the largest value in this int, float or str column."""
        return self._aggregate("max")


class _NamedColumn(Column[_Scalar], Generic[_Scalar, _Name, _Value]):
    """Keep the name available to the optional mypy plugin."""

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class Columns(Generic[_Model]):
    """Look up a table column by attribute or by name."""

    __schema: Mapping[str, type]
    __scope: object

    def __getitem__(self, name: str) -> _NamedColumn[Scalar, str, Scalar | None]:
        name = validate_identifier(name)
        if name not in self.__schema:
            raise ValidationError(f"Unknown column {name!r}")
        return _NamedColumn(name, self.__scope)

    def __getattr__(self, name: str) -> _NamedColumn[Scalar, str, Scalar | None]:
        if name.startswith('__') or name not in self.__schema:
            raise AttributeError(f"Unknown column {name!r}")
        return self[name]

    def __dir__(self) -> list[str]:
        return sorted(set(object.__dir__(self)) | self.__schema.keys())
