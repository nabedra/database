"""Immutable server table handles and single-request row operations."""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from copy import copy
from dataclasses import dataclass
import json
from types import MappingProxyType
from typing import Any, Generic, Literal, Never, TypeVar, cast, overload
from uuid import UUID

from .agg import Aggregate
from .client import _Transport
from .columns import Column, Columns
from .errors import LimitExceededError, ProtocolError, ValidationError
from .expr import Expr
from .join import JoinAggregate, JoinGroup, JoinPair, JoinQuery, QualifiedColumn, _build_join
from ._models import _dataclass_row, _dataclass_schema
from .query import Query
from .validation import (
    AggregateRow, Key, Row, Scalar, Schema, _decode_row, _validate_nullable_columns,
    _validate_row_for_schema, schema_from_wire, schema_to_wire, validate_format,
    validate_identifier, validate_key, validate_schema,
)

_MAX_ROWS = 10_000
_MAX_BODY = 8 * 1024 * 1024
_DESCRIPTOR_FIELDS = {'id', 'name', 'schema', 'key', 'format'}
_OPTIONAL_DESCRIPTOR_FIELDS = {'nullable_columns', 'column_ids'}
_Model = TypeVar('_Model')
_Bound = TypeVar('_Bound')


def _null_result(data: object) -> None:
    if data is not None:
        raise ProtocolError('Expected a null result')


def _bool_result(data: object) -> bool:
    if type(data) is not bool:
        raise ProtocolError('Expected a boolean result')
    return data


@dataclass(frozen=True, slots=True, eq=False, init=False)
class Table(Generic[_Model]):
    """Construct from a wire descriptor; keep its ID and schema for this handle."""

    id: str
    name: str
    key: str
    format: Literal['parquet']
    nullable_columns: frozenset[str]
    _schema: Mapping[str, type]
    _column_ids: Mapping[str, int]
    _transport: _Transport
    _model: type[_Model] | None
    _scope: object
    columns: Columns[_Model]

    def __init__(self: Table[Never], transport: _Transport, descriptor: object) -> None:
        if (type(descriptor) is not dict or _DESCRIPTOR_FIELDS - descriptor.keys()
                or descriptor.keys() - _DESCRIPTOR_FIELDS - _OPTIONAL_DESCRIPTOR_FIELDS):
            raise ProtocolError('Invalid table descriptor fields')
        table_id = descriptor['id']
        if type(table_id) is not str or len(table_id) != 36:
            raise ProtocolError('Table ID must be a hyphenated UUID string')
        try:
            parsed = UUID(table_id)
        except ValueError:
            raise ProtocolError('Invalid table UUID') from None
        if str(parsed) != table_id.lower():
            raise ProtocolError('Table ID must be a hyphenated UUID string')
        name = validate_identifier(descriptor['name'])
        key = validate_identifier(descriptor['key'])
        format = validate_format(descriptor['format'])
        schema = validate_schema(schema_from_wire(descriptor['schema']), key=key)
        nullable = descriptor.get('nullable_columns', [])
        if type(nullable) is not list:
            raise ProtocolError('Expected an array of nullable columns')
        nullable_columns = _validate_nullable_columns(nullable, schema, key)
        ids = descriptor.get('column_ids', {})
        if (type(ids) is not dict or (ids and ids.keys() != schema.keys())
                or any(type(value) is not int or not 0 <= value < 2**64 for value in ids.values())
                or len(set(ids.values())) != len(ids)):
            raise ProtocolError('Invalid table column IDs')
        for field, value in (('id', table_id), ('name', name), ('key', key), ('format', format),
                             ('nullable_columns', nullable_columns), ('_schema', MappingProxyType(schema)),
                             ('_column_ids', MappingProxyType(dict(ids))), ('_transport', transport)):
            object.__setattr__(self, field, value)
        scope = object()
        object.__setattr__(self, '_model', None)
        object.__setattr__(self, '_scope', scope)
        object.__setattr__(self, 'columns', Columns(self._schema, scope))

    @property
    def schema(self) -> Schema:
        return dict(self._schema)

    @property
    def column_ids(self) -> dict[str, int]:
        return dict(self._column_ids)

    def _with_model(self, model: type[_Bound]) -> Table[_Bound]:
        schema, nullable = _dataclass_schema(model)
        if validate_schema(schema, key=self.key) != self._schema or nullable != self.nullable_columns:
            raise ValidationError(f"Dataclass {model.__name__!r} does not match the table descriptor")
        table = copy(self)
        object.__setattr__(table, '_model', model)
        return cast(Table[_Bound], table)

    def _write_row(self, row: object) -> Row:
        if self._model is not None and (isinstance(row, self._model) or not isinstance(row, Mapping)):
            row = _dataclass_row(self._model, row)
        return _validate_row_for_schema(row, self._schema, key=self.key, nullable_columns=self.nullable_columns)

    def insert(self, row: Mapping[str, Scalar | None] | _Model) -> None:
        checked = self._write_row(row)
        return self._transport.request('table.insert', {'table_id': self.id, 'row': checked}, decode=_null_result)

    def insert_many(self, rows: Iterable[Mapping[str, Scalar | None] | _Model]) -> int:
        # Empty rows already account for both brackets and the entire envelope.
        envelope = {'request_id': '0' * 36, 'operation': 'table.insert_many',
                    'payload': {'table_id': self.id, 'rows': []}}
        encode = json.JSONEncoder(ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode
        size = len(encode(envelope).encode('utf-8'))
        batch = []
        try:
            iterator = iter(rows)
        except TypeError:
            raise ValidationError('Rows must be iterable') from None
        for row in iterator:
            if len(batch) == _MAX_ROWS:
                raise LimitExceededError('Batch exceeds 10000 rows')
            checked = self._write_row(row)
            try:
                encoded = encode(checked).encode('utf-8')
            except (ValueError, TypeError, UnicodeError, RecursionError):
                raise ValidationError('Row must encode as finite UTF-8 JSON') from None
            size += len(encoded) + bool(batch)
            if size > _MAX_BODY:
                raise LimitExceededError('Encoded request exceeds 8 MiB')
            batch.append(checked)

        def count_result(data: object) -> int:
            if type(data) is not int or data != len(batch):
                raise ProtocolError('Inserted count must match submitted batch')
            return data

        return self._transport.request('table.insert_many', {'table_id': self.id, 'rows': batch}, decode=count_result)

    def get(self, key: Key) -> Row | None:
        checked = validate_key(key, self._schema, self.key)

        def row_result(data: object) -> Row | None:
            if data is None:
                return None
            return _decode_row(data, self._schema, self.nullable_columns)

        return self._transport.request('table.get', {'table_id': self.id, 'key': checked}, decode=row_result)

    def update(self, key: Key, values: Row) -> bool:
        checked_key = validate_key(key, self._schema, self.key)
        checked_values = _validate_row_for_schema(values, self._schema, key=self.key, partial=True,
                                                  nullable_columns=self.nullable_columns)
        return self._transport.request('table.update', {'table_id': self.id, 'key': checked_key, 'values': checked_values}, decode=_bool_result)

    def upsert(self, row: Mapping[str, Scalar | None] | _Model) -> None:
        checked = self._write_row(row)
        return self._transport.request('table.upsert', {'table_id': self.id, 'row': checked}, decode=_null_result)

    def delete(self, key: Key) -> bool:
        checked = validate_key(key, self._schema, self.key)
        return self._transport.request('table.delete', {'table_id': self.id, 'key': checked}, decode=_bool_result)

    def query(self) -> Query[Row]:
        return Query(self)

    @overload
    def inner_join(
        self, right: Table[Any], *, left_on: str, right_on: str,
        left_columns: Sequence[str] | None = None, right_columns: Sequence[str] | None = None,
        group_by: None = None, aggregates: None = None,
    ) -> JoinQuery[list[JoinPair]]: ...

    @overload
    def inner_join(
        self, right: Table[Any], *, left_on: str, right_on: str,
        left_columns: None = None, right_columns: None = None,
        group_by: Sequence[QualifiedColumn], aggregates: Mapping[str, JoinAggregate],
    ) -> JoinQuery[list[JoinGroup]]: ...

    @overload
    def inner_join(
        self, right: Table[Any], *, left_on: str, right_on: str,
        left_columns: Sequence[str] | None = None, right_columns: Sequence[str] | None = None,
        group_by: Sequence[QualifiedColumn] | None = None,
        aggregates: Mapping[str, JoinAggregate] | None = None,
    ) -> JoinQuery[list[JoinPair] | list[JoinGroup]]: ...

    def inner_join(
        self, right: Table[Any], *, left_on: str, right_on: str,
        left_columns: Sequence[str] | None = None, right_columns: Sequence[str] | None = None,
        group_by: Sequence[QualifiedColumn] | None = None,
        aggregates: Mapping[str, JoinAggregate] | None = None,
    ) -> JoinQuery[list[JoinPair] | list[JoinGroup]]:
        """Build a bounded native inner join. Omitted raw sides use sorted schema columns."""
        return _build_join(self, right, left_on, right_on, left_columns, right_columns, group_by, aggregates)

    def where(self, expr: Expr | None = None, **filters: Scalar) -> Query[Row]:
        return self.query().where(expr, **filters)

    def group_by(self, *columns: str | Column[Any]) -> Query[Row]:
        """Start an OLAP aggregate query; see Query.group_by."""
        return self.query().group_by(*columns)

    def aggregate(self, /, **aggregates: Aggregate) -> Query[AggregateRow]:
        """Start an OLAP aggregate query; see Query.aggregate."""
        return self.query().aggregate(**aggregates)

    def drop(self) -> None:
        return self._transport.request('table.drop', {'table_id': self.id}, decode=_null_result)

    def add_column(self, column: str, column_type: type) -> Table[Never]:
        """Add a nullable OLAP column and return the updated table handle."""
        column = validate_identifier(column)
        wire_type = schema_to_wire({column: column_type})[column]
        payload = {'table_id': self.id, 'column': column, 'type': wire_type}
        return self._transport.request(
            'table.add_column', payload, decode=lambda data: self._changed_table(data, column, column_type))

    def drop_column(self, column: str) -> Table[Never]:
        """Drop a non-key OLAP column and return the updated table handle."""
        column = validate_identifier(column)
        if column == self.key:
            raise ValidationError('Cannot drop the primary key')
        return self._transport.request(
            'table.drop_column', {'table_id': self.id, 'column': column},
            decode=lambda data: self._changed_table(data, column, None))

    def _changed_table(self, data: object, column: str, column_type: type | None) -> Table[Never]:
        table = _table_from_descriptor(self._transport, data)
        if (table.id.lower() != self.id.lower() or table.name != self.name
                or table.key != self.key or table.format != self.format
                or table._schema.get(column) is not column_type
                or (column_type is not None and column not in table.nullable_columns)):
            raise ProtocolError('Updated descriptor does not match the column operation')
        return table


def _table_from_descriptor(transport: _Transport, data: object) -> Table[Never]:
    """Decode one descriptor inside transport.request's decode callback.

    Database uses decode=lambda data: _table_from_descriptor(transport, data).
    Invalid data raises ProtocolError, ValidationError or LimitExceededError.
    """
    return Table(transport, data)
