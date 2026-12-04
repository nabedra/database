"""Aggregate functions for OLAP queries. Building an aggregate makes no request.

Name each aggregate with a keyword of Query.aggregate():

    orders.group_by("country").aggregate(revenue=agg.sum("amount"), orders=agg.count())

The query checks the column's existence and type when the aggregate is attached.
Aggregates are supported by the OLAP engine only.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Generic, Literal, TypeAlias, TypeVar

from .validation import validate_identifier

__all__ = ["Aggregate", "AggregateFunction", "count", "sum", "avg", "min", "max"]

AggregateFunction: TypeAlias = Literal["count", "sum", "avg", "min", "max"]
_Result = TypeVar("_Result", covariant=True)


@dataclass(frozen=True, slots=True, eq=False, init=False)
class Aggregate(Generic[_Result]):
    """One immutable aggregate: a function and the column it reads.

    Build it with agg.count(), agg.sum(), agg.avg(), agg.min() or agg.max().
    column is None for COUNT(*).
    """

    fn: AggregateFunction
    column: str | None
    _scope: object | None

    def __init__(self) -> None:
        raise TypeError("Build aggregates with agg.count(), agg.sum(), agg.avg(), agg.min() or agg.max()")

    @classmethod
    def _build(cls, fn: AggregateFunction, column: str | None, *, scope: object | None = None) -> Aggregate[Any]:
        aggregate = object.__new__(cls)
        object.__setattr__(aggregate, "fn", fn)
        object.__setattr__(aggregate, "column", column)
        object.__setattr__(aggregate, "_scope", scope)
        return aggregate


def count(column: str | None = None) -> Aggregate[int]:
    """Count all rows or the non-null values in a column. The result is an int."""
    return Aggregate._build("count", None if column is None else validate_identifier(column))


def sum(column: str) -> Aggregate[int | float | None]:
    """Add up an int or float column. The result keeps the column type.

    An int sum that leaves the int64 range fails with LimitExceededError.
    """
    return Aggregate._build("sum", validate_identifier(column))


def avg(column: str) -> Aggregate[float | None]:
    """Average an int or float column. The result is a float."""
    return Aggregate._build("avg", validate_identifier(column))


def min(column: str) -> Aggregate[int | float | str | None]:
    """Take the smallest value of an int, float or str column. Strings compare by code point."""
    return Aggregate._build("min", validate_identifier(column))


def max(column: str) -> Aggregate[int | float | str | None]:
    """Take the largest value of an int, float or str column. Strings compare by code point."""
    return Aggregate._build("max", validate_identifier(column))
