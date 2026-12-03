#!/usr/bin/env python3
"""Compare native OLAP join results with SQLite using the public Python SDK."""

import argparse
from collections import Counter
from contextlib import ExitStack, closing, nullcontext
from itertools import islice
import json
from pathlib import Path
import sqlite3
import tempfile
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
# Facts, dimension rows, and matches per side of the separate skew fixture.
SCALE = {
    'paged': (2_049, 2_049, 37, 41),
    'large': (250_003, 7, 1_001, 1_003),
    'release': (1_050_001, 7, 1_001, 1_003),
}
SCALE_AGGREGATES = {'matches': ('count',), 'balance_cents': ('sum', 'left', 'cents')}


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


def compare(connection, tables, collect_only):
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
            if not collect_only:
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
            if not collect_only:
                with query.stream(batch_rows=2) as batches:
                    streamed = Counter()
                    for batch in batches:
                        require_equal(0 < len(batch) <= 2, True, f'{label} batch length')
                        streamed.update((tuple(row['key']), row['values']['matches'], row['values']['balance_cents'])
                                        for row in batch)
                require_equal(streamed, expected, f'{label} streamed')
        checks.append(check)
    return checks


def fact_rows(rows, dimensions):
    for row_id in range(rows):
        cents = None if row_id % 17 == 0 else row_id % 101 - 47
        yield row_id, row_id % dimensions, cents


def dimension_rows(rows):
    return ((row_id, row_id, 'all') for row_id in range(rows))


def skew_rows(rows):
    # One extra unmatched row on each side prevents a bare Cartesian product.
    return ((row_id, 7 if row_id < rows else None) for row_id in range(rows + 1))


def scale_oracle(connection, sizes):
    rows, dimensions, left_rows, right_rows = sizes
    connection.executescript('''
        CREATE TABLE fact (id INTEGER PRIMARY KEY, join_key INTEGER, cents INTEGER);
        CREATE TABLE dimension (id INTEGER PRIMARY KEY, match_key INTEGER, bucket TEXT);
        CREATE TABLE skew_left (id INTEGER PRIMARY KEY, join_key INTEGER);
        CREATE TABLE skew_right (id INTEGER PRIMARY KEY, match_key INTEGER);
    ''')
    with connection:
        connection.executemany('INSERT INTO fact VALUES (?, ?, ?)', fact_rows(rows, dimensions))
        connection.executemany('INSERT INTO dimension VALUES (?, ?, ?)', dimension_rows(dimensions))
        connection.executemany('INSERT INTO skew_left VALUES (?, ?)', skew_rows(left_rows))
        connection.executemany('INSERT INTO skew_right VALUES (?, ?)', skew_rows(right_rows))
    connection.execute('CREATE UNIQUE INDEX dimension_key ON dimension(match_key)')
    grouped = connection.execute('''
        SELECT d.bucket, COUNT(*), SUM(f.cents)
        FROM fact AS f JOIN dimension AS d ON f.join_key = d.match_key
        GROUP BY d.bucket
    ''').fetchall()
    expected_sum = sum(row_id % 101 - 47 for row_id in range(rows) if row_id % 17)
    require_equal(grouped, [('all', rows, expected_sum)], 'scale SQLite group')
    pairs = connection.execute('''
        SELECT COUNT(*) FROM skew_left AS l JOIN skew_right AS r ON l.join_key = r.match_key
    ''').fetchone()[0]
    require_equal(pairs, left_rows * right_rows, 'scale SQLite skew cardinality')
    return grouped[0], pairs


def load_scale(database, args, stack, sizes):
    rows, dimensions, left_rows, right_rows = sizes
    prefix = f'join_scale_{uuid4().hex[:12]}'
    specs = (
        ('fact', {'id': int, 'join_key': int, 'cents': int}, ['cents'], fact_rows(rows, dimensions)),
        ('dimension', {'id': int, 'match_key': int, 'bucket': str}, [], dimension_rows(dimensions)),
        ('left', {'id': int, 'join_key': int}, ['join_key'], skew_rows(left_rows)),
        ('right', {'id': int, 'match_key': int}, ['match_key'], skew_rows(right_rows)),
    )
    tables = {}
    started = perf_counter()
    for name, schema, nullable, source in specs:
        table = database.create_table(f'{prefix}_{name}', schema, key='id', nullable_columns=nullable)
        stack.callback(table.drop)
        while batch := list(islice(source, args.insert_batch_rows)):
            payload = (dict(zip(schema, row, strict=True)) for row in batch)
            require_equal(table.insert_many(payload), len(batch), f'{name} batch ACK')
        tables[name] = table
    return tables, perf_counter() - started


def check_scale(tables, sizes, expected, args):
    rows, dimensions, left_rows, right_rows = sizes
    (bucket, grouped_count, cents), pair_count = expected
    grouped = tables['fact'].inner_join(
        tables['dimension'], left_on='join_key', right_on='match_key',
        group_by=[('right', 'bucket')], aggregates=SCALE_AGGREGATES.copy(),
    )
    started = perf_counter()
    if args.collect_only:
        result = grouped.collect()
        first = None
    else:
        with grouped.stream(batch_rows=args.page_rows) as batches:
            result = []
            first = None
            for batch in batches:
                if first is None:
                    first = perf_counter() - started
                require_equal(len(batch), 1, 'scale grouped batch')
                require_equal(not result, True, 'scale single group appears once')
                result.extend(batch)
    require_equal(len(result), 1, 'scale grouped rows')
    values = result[0]['values']
    require_equal(tuple(result[0]['key']), (bucket,), 'scale group key')
    for label, value in (('matches', grouped_count), ('balance_cents', cents)):
        require_equal(type(values[label]) is int and values[label] == value, True, f'scale {label}')
    group_check = {'case': 'scale-grouped', 'input_rows': [rows, dimensions], 'rows': 1,
                   'matched_pairs': grouped_count, 'balance_cents': cents,
                   'first_batch_seconds': first, 'request_seconds': perf_counter() - started}

    raw = tables['left'].inner_join(
        tables['right'], left_on='join_key', right_on='match_key',
        left_columns=['id'], right_columns=['id'],
    )
    if args.collect_only and args.scale in ('large', 'release'):
        from nabedra import LimitExceededError

        started = perf_counter()
        try:
            raw.collect()
        except LimitExceededError as error:
            require_equal(error.status_code, 413, 'oversize join collect status')
            return [group_check, {'case': 'scale-skew', 'expected_pairs': pair_count,
                                  'outcome': 'limit_exceeded', 'request_seconds': perf_counter() - started}]
        raise AssertionError('The scale skew fixture exceeds the full-result byte budget')
    # Ordinal bitset verifies the exact bag without imposing row order or
    # retaining the output. The excluded nullable rows fall outside the domain.
    seen = bytearray((pair_count + 7) // 8)
    pages = count = 0
    first = None
    started = perf_counter()
    batches_context = nullcontext([raw.collect()]) if args.collect_only else raw.stream(batch_rows=args.page_rows)
    with batches_context as batches:
        for batch in batches:
            if first is None and not args.collect_only:
                first = perf_counter() - started
            if not args.collect_only:
                require_equal(0 < len(batch) <= args.page_rows, True, 'scale raw batch bounds')
            pages += 1
            for (left,), (right,) in batch:
                if type(left) is not int or type(right) is not int or not (
                    0 <= left < left_rows and 0 <= right < right_rows
                ):
                    raise AssertionError(f'Unexpected scale pair {(left, right)!r}')
                byte, bit = divmod(left * right_rows + right, 8)
                if seen[byte] & (1 << bit):
                    raise AssertionError(f'Duplicate physical pair {(left, right)!r}')
                seen[byte] |= 1 << bit
                count += 1
    elapsed = perf_counter() - started
    require_equal(count, pair_count, 'scale raw matched pairs')
    if not args.collect_only:
        require_equal(pages > 1, True, 'scale hot key spans multiple pages')
        # Context exit must close a partially consumed stream. Opening a
        # separate limited query verifies that the fixture is still readable.
        with raw.stream(batch_rows=args.page_rows) as batches:
            require_equal(bool(next(iter(batches))), True, 'early-close first batch')
    require_equal(len(raw.limit(1).collect()), 1, 'read after early close')
    raw_check = {'case': 'scale-skew', 'input_rows': [left_rows + 1, right_rows + 1],
                 'rows': count, 'pages': pages, 'first_batch_seconds': first,
                 'request_seconds': elapsed}
    return [group_check, raw_check]


def connect_nabedra(args, stack):
    from nabedra import Database

    credentials = json.loads(args.nabedra_auth_file.read_text(encoding='utf-8'))
    return stack.enter_context(Database(
        args.nabedra_url, token=credentials['data_token'], mode='olap', timeout=args.timeout,
        ca_file=str(args.nabedra_ca_file) if args.nabedra_ca_file else None,
    ))


def load_nabedra(database, stack):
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


def check_grouped_output_budget(database, stack, oracle):
    rows = 4_300
    label_bytes = 2_200
    oracle.executescript('''
        CREATE TABLE wide_fact (join_key INTEGER, label TEXT);
        CREATE TABLE wide_dimension (id INTEGER);
        INSERT INTO wide_dimension VALUES (1);
    ''')
    labels = [str(index).ljust(label_bytes, 'x') for index in range(rows)]
    oracle.executemany('INSERT INTO wide_fact VALUES (1, ?)', ((label,) for label in labels))
    expected = dict(oracle.execute('''
        SELECT label, COUNT(*) FROM wide_fact JOIN wide_dimension ON join_key = id GROUP BY label
    '''))
    require_equal(len(expected), rows, 'wide SQLite grouped rows')
    minimum_bytes = sum(len(key.encode('utf-8')) for key in expected)
    if minimum_bytes <= 8 * 1024 * 1024:
        raise AssertionError('The fixture must exceed the full-result byte budget')
    check = {
        'case': 'grouped-output-budget', 'input_rows': [rows, 1],
        'sqlite_groups': len(expected), 'key_payload_bytes_lower_bound': minimum_bytes,
    }
    if database is None:
        return check

    from nabedra import LimitExceededError

    prefix = f'join_group_cap_{uuid4().hex[:12]}'
    facts = database.create_table(f'{prefix}_fact', {'id': int, 'join_key': int, 'label': str}, key='id')
    stack.callback(facts.drop)
    dimension = database.create_table(f'{prefix}_dim', {'id': int}, key='id')
    stack.callback(dimension.drop)
    require_equal(dimension.insert_many([{'id': 1}]), 1, 'wide dimension insert ACK')
    for start in range(0, rows, 500):
        indexes = range(start, min(start + 500, rows))
        require_equal(facts.insert_many(
            {'id': index, 'join_key': 1, 'label': labels[index]} for index in indexes
        ), len(indexes), 'wide fact insert ACK')

    grouped = facts.inner_join(
        dimension, left_on='join_key', right_on='id',
        group_by=[('left', 'label')], aggregates={'matches': ('count',)},
    )
    started = perf_counter()
    try:
        grouped.collect()
    except LimitExceededError as error:
        check.update(outcome=error.code, message=str(error), status_code=error.status_code,
                     request_seconds=perf_counter() - started)
    else:
        raise AssertionError('Oversized grouped join unexpectedly collected')
    limited = grouped.limit(1).collect()
    require_equal(len(limited), 1, 'wide grouped join with limit(1)')
    require_equal(limited[0]['values']['matches'], expected[limited[0]['key'][0]],
                  'wide grouped limited result against SQLite')
    return dict(check, limited_collect_rows=len(limited))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--nabedra-url')
    parser.add_argument('--nabedra-auth-file', type=Path)
    parser.add_argument('--nabedra-ca-file', type=Path)
    parser.add_argument('--timeout', type=float, default=30)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--oracle-only', action='store_true')
    parser.add_argument('--collect-only', action='store_true', help='exercise only the bounded native collect endpoint')
    parser.add_argument('--check-output-budget', action='store_true', help='add an oversized grouped collect')
    parser.add_argument('--scale', choices=SCALE, help='add paged CI or large release fixtures')
    parser.add_argument('--insert-batch-rows', type=int, default=5_000)
    parser.add_argument('--page-rows', type=int, default=257)
    args = parser.parse_args()
    if not args.oracle_only and not (args.nabedra_url and args.nabedra_auth_file):
        parser.error('Supply --nabedra-url and --nabedra-auth-file for a live run')
    if not (1 <= args.insert_batch_rows <= 10_000 and 1 <= args.page_rows <= 1_000):
        parser.error('Insert batches need 1–10,000 rows and result pages need 1–1,000 rows')
    if args.scale and args.page_rows >= SCALE[args.scale][2] * SCALE[args.scale][3]:
        parser.error('Scale fixture must span more than one result page')
    with ExitStack() as stack:
        if args.scale:
            scratch = stack.enter_context(tempfile.TemporaryDirectory(prefix='nabedra-join-oracle-'))
            oracle_path = Path(scratch) / 'oracle.sqlite'
        else:
            oracle_path = ':memory:'
        connection = stack.enter_context(closing(sqlite3.connect(oracle_path)))
        connection.execute('PRAGMA temp_store=FILE')
        load_sqlite(connection)
        database = None if args.oracle_only else connect_nabedra(args, stack)
        tables = None if database is None else load_nabedra(database, stack)
        checks = compare(connection, tables, args.collect_only)
        setup_seconds = None
        if args.scale:
            sizes = SCALE[args.scale]
            grouped, pairs = scale_oracle(connection, sizes)
            if database is None:
                checks.extend([{'case': 'scale-grouped', 'input_rows': [sizes[0], sizes[1]],
                                'rows': 1, 'matched_pairs': grouped[1], 'balance_cents': grouped[2]},
                               {'case': 'scale-skew', 'input_rows': [sizes[2] + 1, sizes[3] + 1],
                                'rows': pairs}])
            else:
                tables, setup_seconds = load_scale(database, args, stack, sizes)
                checks.extend(check_scale(tables, sizes, (grouped, pairs), args))
        if args.check_output_budget:
            checks.append(check_grouped_output_budget(database, stack, connection))
    report = json.dumps({'mode': 'oracle-only' if args.oracle_only else 'live',
                         'collect_only': args.collect_only,
                         'sqlite': sqlite3.sqlite_version, 'scale': args.scale,
                         'scale_setup_seconds': setup_seconds, 'checks': checks}, indent=2) + '\n'
    if args.output:
        args.output.write_text(report, encoding='utf-8')
    else:
        print(report, end='')


if __name__ == '__main__':
    main()
