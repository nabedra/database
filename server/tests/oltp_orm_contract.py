#!/usr/bin/env python3.11
"""The same public ORM program for OLAP/OLTP O01 production fixtures.

Server startup, TLS and failure injection belong to the owning scenario. This
program does not substitute a mock backend or certify distributed behavior.
"""
import argparse
import json
import os
from pathlib import Path
import sys
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'orm/python/src'))
from nabedra import AuthenticationError, Column, ConflictError, Database, Model, NotFoundError

OPERATIONS = (
    'table.create', 'table.describe', 'table.list', 'table.insert', 'table.insert_many',
    'table.get', 'table.update', 'table.upsert', 'table.delete', 'table.add_column', 'table.drop',
    'query.collect', 'query.count', 'query.explain',
)


def rejected(kind, action):
    try:
        action()
    except kind as error:
        assert error.outcome == 'not_applied', (error.code, error.outcome)
        return error.code
    raise AssertionError(f'{kind.__name__} was not raised')


def exercise(url, token, database, *, ca_file=None, unauthorized_database=None, scales=(1, 100, 1000)):
    """Return engine-independent observations after asserting every operation."""
    options = dict(url=url, token=token, database=database, ca_file=ca_file, timeout=20)
    db = Database(**options, mode='olap')
    prefix = 'orm_' + uuid.uuid4().hex[:16]
    owned = []
    observations = dict(operations=list(OPERATIONS), scales=[])
    try:
        class User(Model, table=prefix, key='id'):
            id: Column[str]
            age: Column[int]
            score: Column[float]
            active: Column[bool]

        users = db.create_table(User)
        owned.append(users)
        described = users.describe()
        assert str(uuid.UUID(described.id)) == described.id and described.name == prefix and described.key == 'id'
        assert described.columns == {'id': 'text', 'age': 'int', 'score': 'float', 'active': 'bool'}
        assert db.table(prefix).describe() == described
        assert next(table for table in db.tables() if table.name == prefix).describe() == described
        assert Database(**options, mode='oltp').table(User).describe() == described
        alice = User(id='alice', age=24, score=-0.0, active=True)
        bob = User(id='bob', age=17, score=0.5, active=False)
        carol = User(id='carol', age=24, score=1.5, active=True)
        assert users.insert(alice) is None
        submitted = users.insert_many([bob, carol])
        assert type(submitted) is int and submitted == 2
        assert users.insert_many([]) == 0
        assert users.get('alice') == alice and users.get('missing') is None
        assert [type(value) for value in vars(users.get('alice')).values()] == [str, int, float, bool]
        selected = users.where((User.age >= 18) & ~(User.active == False))
        rows = selected.order_by(User.age.desc(), User.id).select(User.id).limit(2).collect()
        assert [vars(row) for row in rows] == [{'id': 'alice'}, {'id': 'carol'}]
        assert selected.limit(1).count() == 1
        assert type(selected.count()) is int
        assert isinstance(selected.explain(), str) and selected.explain()
        assert users.update('bob', {'age': 18, 'active': True}) is True
        assert users.update('missing', {'age': 1}) is False
        assert users.upsert(User(id='alice', age=25, score=-0.0, active=True)) is None
        assert users.get('alice').age == 25
        assert users.delete('missing') is False
        assert users.delete('carol') is True
        observations['conflict'] = rejected(ConflictError, lambda: users.insert_many([
            User(id='new', age=30, score=2.0, active=True), alice]))
        assert users.get('new') is None and users.get('alice').age == 25
        identity = str(uuid.uuid4())
        payload = {'table_id': described.id, 'row': {'id': 'receipt', 'age': 42, 'score': 2.5, 'active': True}}
        receipt = db.submit('table.upsert', payload, request_id=identity).wait(timeout=20)
        assert receipt.request_id == identity and receipt.state == 'succeeded' and receipt.result is None
        assert db.receipt(receipt.run_id, identity).wait(timeout=20).result is None
        replay = db.submit('table.upsert', payload, request_id=identity).wait(timeout=20)
        assert replay.request_id == identity and replay.result is None
        rejected(ConflictError, lambda: db.submit('table.upsert', {
            **payload, 'row': {**payload['row'], 'age': 43}}, request_id=identity))
        assert vars(users.get('receipt')) == payload['row']
        observations['unauthorized'] = rejected(AuthenticationError, lambda: Database(
            **{**options, 'token': 'invalid-' + uuid.uuid4().hex}).tables())
        if unauthorized_database:
            observations['database_scope'] = rejected(AuthenticationError, lambda: Database(
                **{**options, 'database': unauthorized_database}).tables())
        class Noted(User, table=prefix, key='id'):
            note: Column[str | None]

        noted = Database(**options).table(Noted)
        noted.add_column(Noted.note)
        assert noted.describe().columns == {**described.columns, 'note': 'text?'}
        assert noted.get('alice').note is None and noted.where(Noted.note.is_null()).count() == users.count()
        assert noted.update('alice', {'note': 'first'}) is True
        assert noted.get('alice').note == 'first' and noted.where(Noted.note == 'first').count() == 1
        # A handle knows the columns the table had when it was opened. This one sees one more than its model has.
        users = db.table(User)
        observations['ordered_rows'] = [vars(row) for row in users.order_by(User.id).collect()]
        for size in scales:
            class Batch(Model, table=f'{prefix}_{size}', key='id'):
                id: Column[int]
                value: Column[str]

            table = db.create_table(Batch)
            owned.append(table)
            data = [Batch(id=i, value=f'row-{i}-é') for i in range(size)]
            count = table.insert_many(data)
            assert type(count) is int and count == size
            assert table.count() == size
            assert table.get(size - 1) == data[-1]
            assert table.where(Batch.id >= max(0, size - 3)).order_by(Batch.id).collect() == data[-3:]
            assert table.limit(1).count() == 1
            observations['scales'].append(size)
            table.drop()
        users.drop()
        observations['stale_handle'] = rejected(NotFoundError, lambda: users.get('alice'))
        replacement = db.create_table(User)
        owned.append(replacement)
        assert replacement.describe().id != described.id
        return observations
    finally:
        original_failure = sys.exc_info()[0] is not None
        for table in reversed(owned):
            try:
                table.drop()
            except NotFoundError:
                pass
            except BaseException:
                if not original_failure:
                    raise
                print("ORM cleanup failed while preserving original exception", file=sys.stderr)
                import traceback
                traceback.print_exc()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', required=True)
    parser.add_argument('--token-env', default='NABEDRA_TEST_TOKEN')
    parser.add_argument('--database', default='test')
    parser.add_argument('--unauthorized-database')
    parser.add_argument('--ca-file')
    args = parser.parse_args()
    result = exercise(args.url, os.environ[args.token_env], args.database,
                      ca_file=args.ca_file, unauthorized_database=args.unauthorized_database)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
