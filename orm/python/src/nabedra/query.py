"""Immutable query builders and synchronous terminal execution."""
from __future__ import annotations

from copy import copy
from dataclasses import dataclass
from decimal import Decimal
import re
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar, overload
from collections.abc import Mapping

from .agg import Aggregate
from .columns import Column
from .errors import ProtocolError, ValidationError
from .expr import Expr, col
from .stream import BatchStream, StreamSnapshot, _batch_stream, _stream_snapshot
from .validation import (
    AggregateRow, Row, Scalar, _decode_row, validate_identifier, validate_schema, validate_value,
)

if TYPE_CHECKING:
    from pyarrow import RecordBatch

    from .table import Table

_R = TypeVar("_R")
_MAX_ROWS = 10_000
_MAX_GROUP_BY = 16
_MAX_AGGREGATES = 64
_AGGREGATE_TYPES = {
    "count": (int, float, str, bool),
    "sum": (int, float), "avg": (int, float), "min": (int, float, str), "max": (int, float, str),
}
_TYPE_NAMES = {int: "int", float: "float", str: "str", bool: "bool"}
_DECIMAL_COUNT = re.compile(r'0|[1-9][0-9]*')


def _decode_count(value: object, *, allow_numeric: bool = False) -> int:
    if type(value) is str and _DECIMAL_COUNT.fullmatch(value):
        # Decimal converts long valid strings exactly without changing Python's
        # process-wide limit on converting decimal strings to integers.
        return int(value) if len(value) <= 20 else int(Decimal(value))
    if allow_numeric and type(value) is int and 0 <= value < 2**64:
        return value
    raise ProtocolError('Expected an exact nonnegative count')


@dataclass(frozen=True, slots=True, eq=False, init=False)
class Query(Generic[_R]):
    """Retain a table handle and a schema snapshot without making requests.

    Table.query() constructs Query(self). Terminal methods use the retained
    handle's ID and transport. Reads capture a fresh snapshot by default.
    Stream methods can reuse a shared snapshot.

    Builders can be called in any order and a repeated call replaces the
    previous setting. Checks that involve several builders, such as group_by
    without aggregate, run when a terminal method is called.
    """

    _table: Table[Any]
    _schema: Mapping[str, type]
    _selection: tuple[str, ...] | None
    _predicate: Expr | None
    _group_by: tuple[str, ...] | None
    _aggregates: tuple[tuple[str, Aggregate], ...] | None
    _order: tuple[str, bool] | None
    _bound_order: bool
    _limit: int | None

    def __init__(self, table: Table[Any]) -> None:
        object.__setattr__(self, "_table", table)
        object.__setattr__(self, "_schema", MappingProxyType(validate_schema(table.schema, key=table.key)))
        object.__setattr__(self, "_selection", None)
        object.__setattr__(self, "_predicate", None)
        object.__setattr__(self, "_group_by", None)
        object.__setattr__(self, "_aggregates", None)
        object.__setattr__(self, "_order", None)
        object.__setattr__(self, "_bound_order", False)
        object.__setattr__(self, "_limit", None)

    def _replace(self, **changes: object) -> Query[_R]:
        query = copy(self)
        for field, value in changes.items():
            object.__setattr__(query, field, value)
        return query

    def _check_scope(self, scope: object | None) -> None:
        if scope is not None and scope is not self._table._scope:
            raise ValidationError("Column belongs to another table handle")

    def _column(self, column: str | Column[Any]) -> str:
        if isinstance(column, Column):
            self._check_scope(column._scope)
            column = column._name
        validate_identifier(column)
        if column not in self._schema:
            raise ValidationError(f"Unknown column {column!r}")
        return column

    def select(self, *columns: str | Column[Any]) -> Query[_R]:
        """Return only these columns. Not available together with aggregate()."""
        if not columns:
            raise ValidationError("Select requires at least one column")
        checked = tuple(self._column(column) for column in columns)
        if len(set(checked)) != len(checked):
            raise ValidationError("Selected columns must be unique")
        return self._replace(_selection=checked)

    def where(self, expr: Expr | None = None, **filters: Scalar) -> Query[_R]:
        """Keep rows matching expr and every column=value filter. Filters run before grouping."""
        if expr is not None and not isinstance(expr, Expr):
            raise ValidationError("Filter must be an Expr")
        if expr is not None:
            for scope in expr._scopes:
                self._check_scope(scope)
        predicates = []
        if self._predicate is not None:
            predicates.append(self._predicate)
        if expr is not None:
            predicates.append(expr)
        predicates.extend(col(column) == value for column, value in filters.items())
        predicate = None
        if len(predicates) == 1:
            predicate = predicates[0]
        elif predicates:
            predicate = Expr._from_node(
                ("and", *(item._node for item in predicates)),
                frozenset().union(*(item._scopes for item in predicates)),
            )
        if predicate is not None:
            predicate._to_wire(self._schema)
        return self._replace(_predicate=predicate)

    def group_by(self, *columns: str | Column[Any]) -> Query[_R]:
        """Group rows by 1 to 16 columns of any type. OLAP only; requires aggregate().

        Each result row holds the group's column values, then the aggregates.
        """
        if not columns:
            raise ValidationError("group_by requires at least one column")
        if len(columns) > _MAX_GROUP_BY:
            raise ValidationError(f"group_by accepts at most {_MAX_GROUP_BY} columns")
        checked = tuple(self._column(column) for column in columns)
        if len(set(checked)) != len(checked):
            raise ValidationError("group_by columns must be unique")
        return self._replace(_group_by=checked)

    def aggregate(self, /, **aggregates: Aggregate) -> Query[AggregateRow]:
        """Compute 1 to 64 named aggregates, per group with group_by(), else over all rows. OLAP only.

        Each keyword names an output column: aggregate(revenue=agg.sum("amount")).
        sum and avg take int or float columns; min and max also take str columns.
        """
        if not aggregates:
            raise ValidationError("aggregate requires at least one named aggregate, such as orders=agg.count()")
        if len(aggregates) > _MAX_AGGREGATES:
            raise ValidationError(f"aggregate accepts at most {_MAX_AGGREGATES} aggregates")
        checked = []
        for name, aggregate in aggregates.items():
            validate_identifier(name)
            if type(aggregate) is not Aggregate:
                raise ValidationError(
                    f"Aggregate {name!r} must be built with agg.count(), agg.sum(), agg.avg(), agg.min() or agg.max()")
            self._check_scope(aggregate._scope)
            if aggregate.column is not None:
                column = self._column(aggregate.column)
                typ = self._schema[column]
                allowed = _AGGREGATE_TYPES[aggregate.fn]
                if typ not in allowed:
                    kinds = ", ".join(_TYPE_NAMES[kind] for kind in allowed[:-1]) + " or " + _TYPE_NAMES[allowed[-1]]
                    hint = "; bool columns support count() and grouping" if typ is bool else ""
                    raise ValidationError(
                        f"agg.{aggregate.fn}() requires an {kinds} column, "
                        f"but {column!r} is {_TYPE_NAMES[typ]}{hint}")
            checked.append((name, aggregate))
        return self._replace(_aggregates=tuple(checked))

    def order_by(self, column: str | Column[Any], desc: bool = False) -> Query[_R]:
        """Sort by a column. With aggregate(), name a group_by column or an aggregate name.

        The name is checked against the query when a terminal method is called.
        """
        bound = isinstance(column, Column)
        name = self._column(column) if bound else validate_identifier(column)
        if type(desc) is not bool:
            raise ValidationError("Order desc must be an exact bool")
        return self._replace(_order=(name, desc), _bound_order=bound)

    def limit(self, n: int) -> Query[_R]:
        """Return at most n rows, or n groups with aggregate()."""
        if type(n) is not int or n < 0:
            raise ValidationError("Limit must be a nonnegative integer, not bool")
        return self._replace(_limit=n)

    def _check(self) -> None:
        """Run the checks that span several builders."""
        if self._aggregates is None:
            if self._group_by is not None:
                raise ValidationError("group_by requires aggregate(); add an aggregate such as orders=agg.count()")
            if self._order is not None and self._order[0] not in self._schema:
                raise ValidationError(f"Unknown column {self._order[0]!r}")
            return
        if self._selection is not None:
            raise ValidationError(
                "select cannot be combined with aggregate(); the result columns are the "
                "group_by columns and the aggregate names")
        keys = self._group_by or ()
        for name, _ in self._aggregates:
            if name in keys:
                raise ValidationError(f"Aggregate name {name!r} is also a group_by column; choose another name")
        if self._order is not None:
            column = self._order[0]
            if self._bound_order and column not in keys:
                raise ValidationError(f"Bound order_by column {column!r} must be a group_by column")
            if column not in keys and all(name != column for name, _ in self._aggregates):
                raise ValidationError(
                    f"order_by column {column!r} must be a group_by column or an aggregate name")

    def _to_wire(self) -> dict:
        """Validate the query and return fresh JSON data for an operation payload."""
        self._check()
        return {
            "select": list(self._selection) if self._selection is not None else None,
            "filter": self._predicate._to_wire(self._schema) if self._predicate is not None else None,
            "group_by": list(self._group_by) if self._group_by is not None else None,
            "aggregates": [{"name": name, "fn": aggregate.fn, "column": aggregate.column}
                           for name, aggregate in self._aggregates] if self._aggregates is not None else None,
            "order_by": {"column": self._order[0], "desc": self._order[1]} if self._order is not None else None,
            "limit": self._limit,
        }

    def _stream_columns(self) -> tuple[str, ...]:
        if self._group_by is not None or self._aggregates is not None:
            raise ValidationError("Aggregate queries cannot be streamed; use collect()")
        return self._selection if self._selection is not None else tuple(self._schema)

    def _result_columns(self) -> list[tuple[str, type, bool, bool]]:
        """Return each result column, its type, nullability and count encoding."""
        nullable_columns = self._table.nullable_columns
        result = [(column, self._schema[column], column in nullable_columns, False)
                  for column in self._group_by or ()]
        for name, aggregate in self._aggregates or ():
            is_count = aggregate.fn == "count"
            if is_count:
                typ = int
            elif aggregate.fn == "avg":
                typ = float
            else:
                typ = self._schema[aggregate.column]
            nullable = not is_count and (
                self._group_by is None or aggregate.column in nullable_columns
            )
            result.append((name, typ, nullable, is_count))
        return result

    @overload
    def stream(
        self, *, batch_rows: int = 64, prefetch_batches: int = 1,
        format: Literal["rows"] = "rows", drop_last: bool = False,
        snapshot: str | None = None, shard: int = 0,
    ) -> BatchStream[list[Row]]: ...

    @overload
    def stream(
        self, *, batch_rows: int = 64, prefetch_batches: int = 1,
        format: Literal["arrow"], drop_last: bool = False,
        snapshot: str | None = None, shard: int = 0,
    ) -> BatchStream[RecordBatch]: ...

    def stream(
        self, *, batch_rows: int = 64, prefetch_batches: int = 1,
        format: Literal["rows", "arrow"] = "rows", drop_last: bool = False,
        snapshot: str | None = None, shard: int = 0,
    ) -> BatchStream[list[Row]] | BatchStream[RecordBatch]:
        """Prepare a single-use OLAP batch iterator. Use it in a with block.

        Aggregate queries cannot be streamed; use collect().
        """
        columns = self._stream_columns()
        return _batch_stream(
            self._table._transport, self._table.id, self._to_wire(),
            {column: self._schema[column] for column in columns},
            nullable_columns=self._table.nullable_columns,
            batch_rows=batch_rows, prefetch_batches=prefetch_batches, format=format,
            drop_last=drop_last, snapshot=snapshot, shard=shard, limit=self._limit,
        )

    def stream_snapshot(self, *, shards: int) -> StreamSnapshot:
        """Prepare a pinned snapshot of this query for disjoint shard streams."""
        self._stream_columns()
        return _stream_snapshot(self._table._transport, self._table.id, self._to_wire(), shards)

    def collect(self) -> list[_R]:
        """Fetch a fresh result, validating the exact result columns.

        With aggregate(), each row holds the group_by columns, then the
        aggregates, in request order.
        """
        wire = self._to_wire()
        schema = self._schema if self._selection is None else {
            column: self._schema[column] for column in self._selection
        }
        columns = self._result_columns()
        expected = {name for name, _, _, _ in columns}
        single_row = self._aggregates is not None and self._group_by is None

        def rows_result(data: object) -> list[_R]:
            if type(data) is not list:
                raise ProtocolError('Expected a row list')
            if len(data) > _MAX_ROWS or (self._limit is not None and len(data) > self._limit):
                raise ProtocolError('Row result exceeds query or response row limit')
            if single_row and len(data) != (0 if self._limit == 0 else 1):
                raise ProtocolError('An aggregate without group_by must return exactly one row')
            if self._aggregates is None:
                return [_decode_row(row, schema, self._table.nullable_columns) for row in data]
            rows = []
            for row in data:
                if type(row) is not dict or set(row) != expected:
                    raise ProtocolError('Row must contain exactly the result columns')
                decoded = {}
                for name, typ, nullable, is_count in columns:
                    value = row[name]
                    if is_count:
                        decoded[name] = _decode_count(value)
                    elif nullable and value is None:
                        decoded[name] = None
                    else:
                        decoded[name] = validate_value(value, typ, column=name)
                rows.append(decoded)
            return rows

        return self._table._transport.request(
            'query.collect', {'table_id': self._table.id, 'query': wire}, decode=rows_result)

    def count(self) -> int:
        """Count a fresh snapshot after applying the explicit query limit.

        With aggregate(), count the result groups after the limit.
        """
        wire = self._to_wire()

        def count_result(data: object) -> int:
            count = _decode_count(data, allow_numeric=True)
            if self._limit is not None and count > self._limit:
                raise ProtocolError('Count exceeds the query limit')
            return count

        return self._table._transport.request(
            'query.count', {'table_id': self._table.id, 'query': wire}, decode=count_result)

    def explain(self) -> str:
        """Request the server's textual query plan, including any aggregate step."""
        wire = self._to_wire()

        def text_result(data: object) -> str:
            if type(data) is not str:
                raise ProtocolError('Expected query plan text')
            return data

        return self._table._transport.request(
            'query.explain', {'table_id': self._table.id, 'query': wire}, decode=text_result)
