"""Tables of the Python ORM for the OLTP process tests, which write and compare rows as dicts."""
from pathlib import Path
import sys
import types

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'orm/python/src'))
from nabedra import Column, Model


class Rows:
    """A table or query of the ORM whose rows come as dicts. Everything else is the ORM's."""

    def __init__(self, query):
        self._query = query

    def __getattr__(self, name):
        return getattr(self._query, name)

    @property
    def id(self):
        return self._query.describe().id

    @property
    def columns(self):
        return list(self._query.describe().columns)

    @property
    def key(self):
        return self._query.describe().key

    def where(self, *conditions):
        return Rows(self._query.where(*conditions))

    def select(self, *columns):
        return Rows(self._query.select(*columns))

    def order_by(self, *columns):
        return Rows(self._query.order_by(*columns))

    def limit(self, n, **options):
        return Rows(self._query.limit(n, **options))

    def collect(self):
        return [dict(vars(row)) for row in self._query.collect()]

    def get(self, key):
        row = self._query.get(key)
        return None if row is None else dict(vars(row))

    def plan(self):
        """The payload of query.collect, query.count and query.explain."""
        return {'plan': self._query._plan()}


def open_table(db, name):
    return Rows(db.table(name))


def create_table(db, name, columns, key):
    """Create a table from {'id': int, 'label': str}."""
    model = types.new_class(name, (Model,), dict(table=name, key=key), lambda body: body.update(
        __annotations__={column: Column[kind] for column, kind in columns.items()}))
    db.create_table(model)
    return open_table(db, name)


def by_column(rows):
    """The columns and values of table.insert_many for these rows, which all have the same columns."""
    names = list(rows[0]) if rows else []
    return {'columns': names, 'values': [[row[name] for row in rows] for name in names]}


def rows_of(columns, values):
    return [dict(zip(columns, row, strict=True)) for row in zip(*values, strict=True)]


def plain(data):
    """What an operation answered, with the rows of a query as dicts. The query came in one part."""
    if type(data) is not dict or data.keys() != {'columns', 'values', 'next'}:
        return data
    assert data['next'] is None, data
    return rows_of([name for name, _ in data['columns']], data['values'])
