"""A versioned native inner equijoin with bounded full-result collection."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Generic, Literal, TypedDict, TypeVar, cast

from .errors import ProtocolError, ValidationError
from .query import _decode_count
from .validation import MAX_COLUMNS, Scalar, validate_identifier, validate_value

if TYPE_CHECKING:
    from .table import Table

QualifiedColumn = tuple[Literal["left", "right"], str]
JoinAggregate = tuple[Literal["count"]] | tuple[Literal["sum"], Literal["left", "right"], str]
JoinPair = tuple[tuple[Scalar | None, ...], tuple[Scalar | None, ...]]


class JoinGroup(TypedDict):
    key: list[Scalar | None]
    values: dict[str, int | None]


_Result = TypeVar('_Result', bound=list[JoinPair] | list[JoinGroup], covariant=True)


@dataclass(frozen=True, slots=True)
class _Column:
    name: str
    type: type
    nullable: bool

    def decode(self, value: object) -> Scalar | None:
        if value is None and self.nullable:
            return None
        return validate_value(value, self.type, column=self.name)


def _column(table: Table, name: str) -> _Column:
    name = validate_identifier(name)
    if name not in table._schema:
        raise ValidationError(f'Unknown join column {name!r}')
    return _Column(name, table._schema[name], name in table.nullable_columns)


def _sequence(values, limit: int, label: str):
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes)) or not 1 <= len(values) <= limit:
        raise ValidationError(f'{label} requires an ordered list of 1 to {limit} entries')
    return tuple(values)


def _projection(table: Table, names: Sequence[str] | None, label: str) -> tuple[_Column, ...]:
    selected = sorted(table._schema) if names is None else _sequence(names, MAX_COLUMNS, label)
    return tuple(_column(table, name) for name in selected)


def _tuple_result(value: object, columns: tuple[_Column, ...]) -> tuple[Scalar | None, ...]:
    if type(value) is not list or len(value) != len(columns):
        raise ProtocolError('Invalid positional join values')
    return tuple(column.decode(cell) for column, cell in zip(columns, value, strict=True))


@dataclass(frozen=True, slots=True)
class JoinQuery(Generic[_Result]):
    """An immutable join request. Collect returns one complete bounded result."""

    _left: Table
    _right: Table
    _left_on: str
    _right_on: str
    _left_columns: tuple[_Column, ...]
    _right_columns: tuple[_Column, ...]
    _groups: tuple[tuple[str, _Column], ...]
    _aggregates: tuple[tuple[str, tuple[str, _Column] | None], ...]
    _limit: int | None = None

    def limit(self, n: int) -> JoinQuery[_Result]:
        """Return at most n matched pairs or finished groups."""
        if type(n) is not int or n < 0:
            raise ValidationError('Join limit must be a nonnegative integer')
        return replace(self, _limit=n)

    def collect(self) -> _Result:
        """Execute one native request, with no silent retry or streaming fallback."""
        payload = {
            'left': {'table_id': self._left.id, 'key': self._left_on},
            'right': {'table_id': self._right.id, 'key': self._right_on},
            'limit': self._limit,
        }
        if self._groups:
            aggregates = []
            for label, source in self._aggregates:
                if source is None:
                    aggregates.append({'fn': 'count', 'label': label})
                else:
                    side, column = source
                    aggregates.append({'fn': 'sum', 'label': label, 'column': {'side': side, 'column': column.name}})
            payload['output'] = {'kind': 'grouped', 'aggregates': aggregates,
                                 'columns': [{'side': side, 'column': column.name}
                                             for side, column in self._groups]}
            return cast(_Result, self._left._transport.join(payload, self._decode_groups))
        payload['output'] = {'kind': 'rows', 'left_columns': [column.name for column in self._left_columns],
                             'right_columns': [column.name for column in self._right_columns]}
        return cast(_Result, self._left._transport.join(payload, self._decode_rows))

    def _checked_results(self, data: object, name: str) -> list:
        if type(data) is not dict or set(data) != {name} or type(data[name]) is not list:
            raise ProtocolError('Invalid join result envelope')
        rows = data[name]
        if self._limit is not None and len(rows) > self._limit:
            raise ProtocolError('Join result exceeds its requested limit')
        return rows

    def _decode_rows(self, data: object) -> list[JoinPair]:
        result = []
        for pair in self._checked_results(data, 'rows'):
            if type(pair) is not list or len(pair) != 2:
                raise ProtocolError('Invalid join pair')
            result.append((_tuple_result(pair[0], self._left_columns), _tuple_result(pair[1], self._right_columns)))
        return result

    def _decode_groups(self, data: object) -> list[JoinGroup]:
        result: list[JoinGroup] = []
        keys = tuple(column for _, column in self._groups)
        labels = {label for label, _ in self._aggregates}
        for group in self._checked_results(data, 'groups'):
            if (type(group) is not dict or set(group) != {'key', 'values'}
                    or type(group['values']) is not dict or group['values'].keys() != labels):
                raise ProtocolError('Invalid grouped join result')
            values: dict[str, int | None] = {}
            for label, source in self._aggregates:
                value = group['values'][label]
                values[label] = (_decode_count(value) if source is None else
                                 None if value is None else cast(int, validate_value(value, int, column=label)))
            result.append({'key': list(_tuple_result(group['key'], keys)), 'values': values})
        return result


def _build_join(left, right, left_on, right_on, left_columns, right_columns, group_by, aggregates) -> JoinQuery:
    from .table import Table

    if not isinstance(right, Table) or left._transport is not right._transport:
        raise ValidationError('Both join tables must belong to the same database connection')
    left_key, right_key = _column(left, left_on), _column(right, right_on)
    if left_key.type is not right_key.type or left_key.type not in (int, bool, str):
        raise ValidationError('Join keys require the same int, bool or str type')

    if group_by is None and aggregates is None:
        return JoinQuery(left, right, left_on, right_on,
                         _projection(left, left_columns, 'Left projection'),
                         _projection(right, right_columns, 'Right projection'),
                         (), ())
    if left_columns is not None or right_columns is not None:
        raise ValidationError('Grouped joins replace raw projections')
    if not isinstance(aggregates, Mapping) or not 1 <= len(aggregates) <= 64:
        raise ValidationError('Grouped joins require 1 to 64 labeled aggregates')

    def qualified(value):
        parts = _sequence(value, 2, 'Qualified column')
        if len(parts) != 2 or parts[0] not in ('left', 'right'):
            raise ValidationError('Qualified column must specify left or right')
        role, name = parts
        return role, _column(left if role == 'left' else right, name)

    groups = tuple(qualified(value) for value in _sequence(group_by, 4, 'Grouping columns'))
    normalized = []
    for label, value in aggregates.items():
        label = validate_identifier(label)
        parts = _sequence(value, 3, 'Join aggregate')
        if parts == ('count',):
            normalized.append((label, None))
        elif len(parts) == 3 and parts[0] == 'sum':
            field = qualified(parts[1:])
            if field[1].type is not int:
                raise ValidationError('Join SUM requires an int column')
            normalized.append((label, field))
        else:
            raise ValidationError('Join aggregates support COUNT(*) and SUM(int)')
    return JoinQuery(left, right, left_on, right_on, (), (), groups, tuple(normalized))
