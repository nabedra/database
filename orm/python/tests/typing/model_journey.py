from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from nabedra import Database, Table, agg
from nabedra.client import _Transport
from typing import Any, Literal, Never, assert_type

@dataclass
class Order:
    id: str
    amount: float
    paid: bool

@dataclass
class ExportedOrder(Order):
    source: str

@dataclass
class Other:
    id: str

@dataclass
class Note:
    id: int
    text: str | None

@dataclass
class InvalidSchema:
    id: int
    metadata: dict[str, str]

db = Database('http://127.0.0.1:8000', token='test')
orders = db.create_table('orders', Order, key='id')
notes = db.create_table('notes', Note, 'id')
orders.insert(Order('a', 1.0, True))
orders.insert({'id': 'b', 'amount': 2.0, 'paid': False})
orders.insert(ExportedOrder('c', 3.0, True, 'import'))
notes.insert({'id': 1})
notes.insert({'id': 2, 'text': None})
orders.insert_many([Order('d', 4.0, False), {'id': 'e', 'amount': 5.0, 'paid': True}])
if row := orders.get('a'):
    orders.upsert(row)
    orders.insert_many(row for _ in range(1))

def write_rows(row: Mapping[str, str | float | bool | None],
               rows: Iterable[Mapping[str, str | float | bool | None]], value: Any) -> None:
    orders.insert(row)
    orders.insert_many(rows)
    orders.upsert({'id': 'a', 'amount': value, 'paid': False})
    orders.insert({**row, 'id': 'b'})

def create_with_dynamic_key(key: str) -> None:
    db.create_table('orders', Order, key=key)

def direct_table(transport: _Transport, descriptor: object) -> None:
    table = Table(transport, descriptor)
    assert_type(table, Table[Never])
    table.insert({'id': 'existing API'})

def repeat_dynamic_group(name: str) -> None:
    query = orders.group_by(name).aggregate(first=orders.columns.amount.sum())
    query = query.aggregate(second=orders.columns.amount.avg())
    assert_type(query.collect()[0][name], str | int | float | bool | None)

def repeat_named_group(aggregates: dict[str, agg.Aggregate[int]]) -> None:
    query = orders.group_by(orders.columns.paid).aggregate(**aggregates)
    result = query.aggregate(total=orders.columns.amount.sum()).collect()
    assert_type(result[0]['paid'], bool)
    assert_type(result[0]['total'], float | None)

orders.where(orders.columns.amount > 0.0).select(orders.columns.id)
orders.update('a', orders.query().select(orders.columns.paid).collect()[0])
orders.aggregate(total=orders.columns.amount.sum())
grouped = orders.group_by(orders.columns.paid).aggregate(total=orders.columns.amount.sum(), rows=orders.columns.id.count()).collect()
assert_type(grouped[0]['paid'], bool)
assert_type(grouped[0]['total'], float | None)
assert_type(grouped[0]['rows'], int)
mixed = orders.group_by(orders.columns.paid, 'id').limit(1).aggregate(total=orders.columns.amount.sum()).collect()
assert_type(mixed[0]['id'], str | int | float | bool | None)
unknown_key: Literal['missing'] = 'missing'
db.create_table('bad', Order, key=unknown_key)  # reject-unknown-key
db.create_table('bad', Order, key='not-a-name')  # reject-invalid-key
db.create_table('bad', Order, key='paid')  # reject-bool-key
db.create_table('bad', Note, key='text')  # reject-nullable-key
db.create_table('bad', InvalidSchema, key='id')  # reject-schema
orders.insert(Other('bad'))  # reject-row
orders.insert({'id': 'a', 'paid': False})  # reject-missing-field
orders.insert({'id': 'a', 'amount': 1.0, 'paid': False, 'extra': 2})  # reject-extra-field
orders.upsert({'id': 'a', 'amount': 1, 'paid': False})  # reject-int-for-float
orders.upsert({'id': 'a', 'amount': None, 'paid': False})  # reject-null-value
notes.insert_many(({'id': True}, {'id': 1}))  # reject-bool-for-int
orders.columns.missing  # reject-column
orders.columns.amount > 'invalid'  # reject-comparison
orders.aggregate(total=orders.columns.paid.sum())  # reject-aggregate
