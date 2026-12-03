#!/usr/bin/env python3
"""Compare native OLAP join results with SQLite using the public Python SDK."""

import argparse
from collections import Counter
from contextlib import ExitStack, closing
import json
from pathlib import Path
import sqlite3
from time import perf_counter
from uuid import uuid4


SQL_TYPES = {int: 'INTEGER', bool: 'INTEGER', str: 'TEXT'}
RELATIONS = {
    'left': (int, [
        (1, 7, 'same', 20, 'a'),
        (2, 7, 'same', 20, 'a'),
        (3, 7, 'different', -15, None),
        (4, 8, 'null-cents', None, 'b'),
        (5, None, 'unmatched-null', 990, 'a'),
        (6, 9, 'unmatched-key', 980, 'a'),
    ]),
    'right': (int, [
        (11, 7, 'copy', 2, 'x'),
        (12, 7, 'copy', 2, 'x'),
        (13, 7, 'other', 3, None),
        (14, 8, 'null-cents-match', None, 'y'),
        (15, None, 'unmatched-null', 970, None),
        (16, 10, 'unmatched-key', 960, 'z'),
    ]),
    'empty': (int, []),
    'text': (str, [
        (1, 'é', 'composed', 1, None),
        (2, 'e\u0301', 'decomposed', 2, None),
        (3, '', 'empty-string', 3, None),
        (4, None, 'null', 4, None),
    ]),
    'boolean': (bool, [
        (1, True, 'true', 1, None),
        (2, False, 'false', 2, None),
        (3, None, 'null', 3, None),
    ]),
}

# Each expected cardinality also checks the SQLite fixture in oracle-only mode.
RAW_CASES = (
    ('duplicates', 'left', 'right', ('label', 'cents'), ('cents', 'label'), 10),
    ('reversed', 'right', 'left', ('cents', 'id'), ('label', 'id'), 10),
    ('self', 'left', 'left', ('id', 'label'), ('label', 'id'), 11),
    ('empty-left', 'empty', 'right', ('id',), ('label',), 0),
    ('empty-right', 'left', 'empty', ('id',), ('label',), 0),
    ('text-keys', 'text', 'text', ('join_key', 'id'), ('id',), 3),
    ('boolean-keys', 'boolean', 'boolean', ('join_key', 'id'), ('id',), 2),
)
GROUPS = (('right', 'bucket'), ('left', 'bucket'))
AGGREGATES = {'matches': ('count',), 'balance_cents': ('sum', 'left', 'cents')}
EXPECTED_GROUPS = Counter({
    (('x', 'a'), 4, 80): 1,
    (('x', None), 2, -30): 1,
    ((None, 'a'), 2, 40): 1,
    ((None, None), 1, -15): 1,
    (('y', 'b'), 1, None): 1,
})


def join_column(relation):
    return 'match_key' if relation == 'right' else 'join_key'


def relation_schema(name):
    key_type = RELATIONS[name][0]
    fields = ('id', join_column(name), 'label', 'cents', 'bucket')
    return dict(zip(fields, (int, key_type, str, int, str), strict=True))


def load_sqlite(connection):
    for name, (_, rows) in RELATIONS.items():
        schema = relation_schema(name)
        definitions = ', '.join(f'"{column}" {SQL_TYPES[kind]}' for column, kind in schema.items())
        connection.execute(f'CREATE TABLE "{name}" ({definitions})')
        connection.executemany(f'INSERT INTO "{name}" VALUES (?, ?, ?, ?, ?)', rows)


def sqlite_raw(connection, left, right, left_columns, right_columns):
    fields = ', '.join(f'{alias}."{column}"'
                       for alias, columns in (('l', left_columns), ('r', right_columns)) for column in columns)
    rows = connection.execute(f'SELECT {fields} FROM "{left}" AS l '
                              f'JOIN "{right}" AS r ON l."{join_column(left)}" = r."{join_column(right)}"')
    kinds = [relation_schema(name)[column]
             for name, columns in ((left, left_columns), (right, right_columns)) for column in columns]
    split = len(left_columns)
    for row in rows:
        converted = tuple(bool(value) if kind is bool and value is not None else value
                          for kind, value in zip(kinds, row, strict=True))
        yield converted[:split], converted[split:]


def sqlite_grouped(connection, right):
    rows = connection.execute(f'SELECT r.bucket, l.bucket, COUNT(*), SUM(l.cents) '
                              f'FROM "left" AS l JOIN "{right}" AS r ON l.join_key = r."{join_column(right)}" '
                              'GROUP BY r.bucket, l.bucket')
    return Counter(((first, second), count, balance) for first, second, count, balance in rows)


def typed_bag(rows):
    # Python equality treats True and 1 alike. Include types to detect scalar decoding drift.
    return Counter(tuple(tuple((type(value).__name__, value) for value in side) for side in row) for row in rows)


def require_equal(actual, expected, label):
    if actual != expected:
        raise AssertionError(f'{label}: expected {expected!r}, got {actual!r}')


def compare(connection, tables):
    checks = []
    for label, left, right, left_columns, right_columns, known_count in RAW_CASES:
        expected = list(sqlite_raw(connection, left, right, left_columns, right_columns))
        require_equal(len(expected), known_count, f'{label} oracle cardinality')
        if label == 'duplicates':
            require_equal(Counter(expected)[(('same', 20), (2, 'copy'))], 4, 'identical projected pairs')

        check = {'case': label, 'rows': len(expected)}
        if tables is not None:
            started = perf_counter()
            query = tables[left].inner_join(
                tables[right], left_on=join_column(left), right_on=join_column(right),
                left_columns=list(left_columns), right_columns=list(right_columns),
            )
            result = query.collect()
            check['request_seconds'] = perf_counter() - started
            require_equal(all(type(row) is tuple and len(row) == 2 and
                              all(type(side) is tuple for side in row) for row in result),
                          True, f'{label} result shape')
            require_equal(typed_bag(result), typed_bag(expected), label)
            with query.stream(batch_rows=2) as batches:
                streamed = []
                for batch in batches:
                    require_equal(0 < len(batch) <= 2, True, f'{label} batch length')
                    streamed.extend(batch)
            require_equal(typed_bag(streamed), typed_bag(expected), f'{label} streamed')
            limited = typed_bag(query.limit(3).collect())
            require_equal(limited.total(), min(3, len(expected)), f'{label} logical limit')
            require_equal(limited <= typed_bag(expected), True, f'{label} limited bag')
        checks.append(check)

    for right in ('right', 'empty'):
        label = f'grouped-{right}'
        expected = sqlite_grouped(connection, right)
        require_equal(expected, EXPECTED_GROUPS if right == 'right' else Counter(), f'{label} oracle')
        check = {'case': label, 'rows': expected.total()}
        if tables is not None:
            started = perf_counter()
            query = tables['left'].inner_join(
                tables[right], left_on='join_key', right_on=join_column(right),
                group_by=list(GROUPS), aggregates=AGGREGATES.copy(),
            )
            result = query.collect()
            check['request_seconds'] = perf_counter() - started
            require_equal(all(type(row['values']['matches']) is int and
                              (row['values']['balance_cents'] is None or
                               type(row['values']['balance_cents']) is int) for row in result),
                          True, f'{label} aggregate scalar types')
            require_equal(Counter((tuple(row['key']), row['values']['matches'], row['values']['balance_cents'])
                                  for row in result), expected, label)
            with query.stream(batch_rows=2) as batches:
                streamed = Counter()
                for batch in batches:
                    require_equal(0 < len(batch) <= 2, True, f'{label} batch length')
                    streamed.update((tuple(row['key']), row['values']['matches'], row['values']['balance_cents'])
                                    for row in batch)
            require_equal(streamed, expected, f'{label} streamed')
        checks.append(check)
    return checks


def load_nabedra(args, stack):
    from nabedra import Database

    credentials = json.loads(args.nabedra_auth_file.read_text(encoding='utf-8'))
    database = stack.enter_context(Database(
        args.nabedra_url, token=credentials['data_token'], mode='olap', timeout=args.timeout,
        ca_file=str(args.nabedra_ca_file) if args.nabedra_ca_file else None,
    ))
    prefix = f'join_diff_{uuid4().hex[:12]}'
    tables = {}
    for name, (_, rows) in RELATIONS.items():
        schema = relation_schema(name)
        table = database.create_table(f'{prefix}_{name}', schema, key='id',
                                      nullable_columns=[join_column(name), 'cents', 'bucket'])
        stack.callback(table.drop)
        if rows:
            require_equal(table.insert_many(dict(zip(schema, row, strict=True)) for row in rows), len(rows), name)
        tables[name] = table
    return tables


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--nabedra-url')
    parser.add_argument('--nabedra-auth-file', type=Path)
    parser.add_argument('--nabedra-ca-file', type=Path)
    parser.add_argument('--timeout', type=float, default=30)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--oracle-only', action='store_true')
    args = parser.parse_args()
    if not args.oracle_only and not (args.nabedra_url and args.nabedra_auth_file):
        parser.error('Supply --nabedra-url and --nabedra-auth-file for a live run')
    with closing(sqlite3.connect(':memory:')) as connection, ExitStack() as stack:
        load_sqlite(connection)
        tables = None if args.oracle_only else load_nabedra(args, stack)
        checks = compare(connection, tables)
    report = json.dumps({'mode': 'oracle-only' if args.oracle_only else 'live',
                         'sqlite': sqlite3.sqlite_version, 'checks': checks}, indent=2) + '\n'
    if args.output:
        args.output.write_text(report, encoding='utf-8')
    else:
        print(report, end='')


if __name__ == '__main__':
    main()
