#!/usr/bin/env python3.11
"""OLAP aggregates through the public Python ORM against a real server.

Starts an OLAP API and two workers on the local conditional object store (4 KiB
partitions, so every table spans many partitions and both workers), then runs:

- end to end: the dashboard example of plans/olap-aggregates.md, group count,
  explain, the empty global row, -0.0 keys, code point string order, the int64
  sum boundary and the client-side refusals;
- differential: seeded random aggregate queries over random rows inserted
  through the ORM, compared with a plain Python computation of the semantics.

Requires Python 3.11 and a supplied nabedra-db binary built with the olap
feature. No AWS or provider claim.
"""
import argparse
from dataclasses import dataclass, asdict
from collections import Counter
import json
import math
import os
from pathlib import Path
import random
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
if not os.environ.get('NABEDRA_TEST_INSTALLED_PACKAGE'):
    sys.path.insert(0, str(ROOT / 'orm' / 'python' / 'src'))

from nabedra import Database, LimitExceededError, Table, ValidationError, agg, col  # noqa: E402

from acceptance_scheduler import Cluster, Evidence  # noqa: E402

INT64_MAX = 2**63 - 1
INT64_MIN = -(2**63)
KEY_STRINGS = ['', 'B', 'a', 'a b', 'b', 'z', 'é', 'Ω', '日本']
KEY_INTS = [-(2**40), -3, -1, 0, 1, 2, 7, 2**40]
KEY_FLOATS = [-2.5, -0.0, 0.0, 0.25, 1.5, 3.0]
FACTS_SCHEMA = {'id': str, 'k_str': str, 'k_int': int, 'k_float': float, 'k_bool': bool,
                'v_int': int, 'v_float': float, 'v_str': str, 'big': int}
NUMERIC = ['k_int', 'k_float', 'v_int', 'v_float', 'big']
ORDERED = NUMERIC + ['k_str', 'v_str', 'id']
KEYS = ['k_str', 'k_int', 'k_float', 'k_bool', 'v_str']


def connect(cluster):
    return Database(cluster.api_door.url, token=cluster.auth['data_token'], mode='olap', timeout=60)


def dataclass_journey(db, evidence):
    """ORM51: the same paid-orders report through both native row forms."""
    @dataclass
    class Order:
        id: str
        country: str
        amount: float | None
        paid: bool

    @dataclass
    class ExtendedOrder(Order):
        source: str

    rows = [Order('a', 'ES', 25.0, True), Order('b', 'ES', None, True),
            Order('c', 'PT', 20.0, True), Order('d', 'ES', 90.0, False)]
    typed = db.create_table('orm51_models', Order, key='id')
    plain = db.create_table('orm51_dicts', {'id': str, 'country': str, 'amount': float, 'paid': bool},
                            key='id', nullable_columns=['amount'])
    assert typed.insert_many([ExtendedOrder(**asdict(rows[0]), source='import'), asdict(rows[1]), *rows[2:]]) == 4
    assert plain.insert_many(map(asdict, rows)) == 4
    rebound = db.table(typed.name, model=Order)
    assert rebound.get('a') == asdict(rows[0])
    assert db.table_by_id(typed.id, model=Order).get('a') == asdict(rows[0])
    expected = [{'country': 'ES', 'total': 25.0, 'present': 1, 'rows': 2,
                 'mean': 25.0, 'low': 25.0, 'high': 25.0},
                {'country': 'PT', 'total': 20.0, 'present': 1, 'rows': 1,
                 'mean': 20.0, 'low': 20.0, 'high': 20.0}]
    for table in (typed, plain):
        c = table.columns
        query = (table.where(c.paid == True).group_by(c.country)
                 .aggregate(total=c.amount.sum(), present=c.amount.count(), rows=agg.count(),
                            mean=c.amount.avg(), low=c.amount.min(), high=c.amount.max())
                 .order_by('total', desc=True))
        assert query.collect() == expected
        assert query.count() == 2
        replaced = query.aggregate(first=c.amount.sum(), second=c.amount.sum()).order_by(c.country)
        assert replaced.collect() == [{'country': 'ES', 'first': 25.0, 'second': 25.0},
                                      {'country': 'PT', 'first': 20.0, 'second': 20.0}]
        assert query.collect() == expected
        projected = table.where(c.id == 'a').select(c.id)
        assert projected.select(c.country).collect() == [{'country': 'ES'}]
        assert projected.collect() == [{'id': 'a'}]
        assert table.where(c.amount.is_null()).select(c.id).collect() == [{'id': 'b'}]
        assert table.where(c.amount.is_not_null()).order_by(c.id).select(c.id).count() == 3
        legacy = (table.where(col('paid') == True).group_by('country')
                  .aggregate(total=agg.sum('amount'), present=agg.count('amount'), rows=agg.count(),
                             mean=agg.avg('amount'), low=agg.min('amount'), high=agg.max('amount'))
                  .order_by('total', desc=True))
        assert legacy.collect() == expected
    before = typed.query().count()
    @dataclass
    class WrongOrder:
        id: str
        country: str
        amount: float | None
        paid: bool
    @dataclass
    class WrongSchema:
        id: str
        country: str
        amount: str
        paid: bool

    @dataclass
    class UnsupportedSchema:
        id: str
        labels: list[str]

    descriptor = typed._transport.request('table.describe', {'name': typed.name})
    assert Table(typed._transport, descriptor).schema == typed.schema
    try:
        Table(typed._transport, descriptor, model=WrongSchema)
    except TypeError:
        pass
    else:
        raise AssertionError('the descriptor constructor accepted an unchecked model binding')

    bad_cases = [lambda: typed.insert_many([Order('new', 'ES', 1.0, True), {'id': 'bad'}]),
                 lambda: db.table(typed.name, model=WrongSchema),
                 lambda: db.table_by_id(typed.id, model=WrongSchema),
                 lambda: db.create_table('orm51_unsupported', UnsupportedSchema, key='id'),
                 lambda: db.create_table('orm51_nullable_mismatch', Order, key='id', nullable_columns=['paid']),
                 lambda: typed.insert(WrongOrder('wrong', 'ES', 1.0, True)),
                 lambda: typed.insert(Order('badbool', 'ES', 1.0, 1)),
                 lambda: typed.columns['missing'],
                 lambda: typed.where(plain.columns.paid == True),
                 lambda: typed.aggregate(bad=typed.columns.country.sum()),
                 lambda: typed.where(typed.columns.amount > 'invalid'),
                 lambda: typed.query().select(typed.columns.id, 'id'),
                 lambda: typed.group_by(typed.columns.country).aggregate(country=agg.count()).collect(),
                 lambda: typed.query().select(typed.columns.id).aggregate(total=agg.count()).collect()]
    mismatch = db.create_table('orm51_descriptor_mismatch', {'id': str, 'country': str, 'amount': float, 'paid': bool},
                               key='id', nullable_columns=['amount', 'paid'])
    bad_cases.append(lambda: db.table(mismatch.name, model=Order))
    for index, action in enumerate(bad_cases):
        try:
            action()
        except ValidationError:
            pass
        else:
            raise AssertionError(f'invalid model, row or column case {index} was accepted')
    assert typed.query().count() == before and typed.get('new') is None
    # Bypass SDK checks: descriptors and server validation remain authoritative.
    for operation, payload in [('table.insert', {'table_id': typed.id, 'row': {
                                   'id': 'wire', 'country': 'ES', 'amount': 1.0, 'paid': 1}}),
                               ('query.collect', {'table_id': typed.id, 'query': {
                                   'select': ['missing'], 'filter': None, 'group_by': None,
                                   'aggregates': None, 'order_by': None, 'limit': None}})]:
        try:
            typed._transport.request(operation, payload)
        except ValidationError:
            pass
        else:
            raise AssertionError('server accepted invalid wire input')
    evidence.append('ORM51: dataclass/dict/free-function reports agree; null count differs from row count; '
                    'bound aggregates and projections can be replaced; model subclasses write declared fields; '
                    'invalid bindings and query shapes are rejected; invalid batch is atomic; SDK and server reject invalid inputs')


def end_to_end(db, evidence):
    orders = db.create_table('orders', {'id': str, 'country': str, 'status': str, 'amount': float,
                                        'quantity': int, 'paid': bool}, 'id')
    rows = []
    for number in range(240):
        rows.append({'id': f'o-{number:03d}', 'country': ['ES', 'US', 'FR', 'DE', 'JP'][number % 5],
                     'status': ['paid', 'open', 'refunded'][number % 3],
                     'amount': [0.0, 12.5, 99.75, 3.25, 40.0, -5.0][number % 6] + number,
                     'quantity': number % 7, 'paid': number % 3 == 0})
    assert orders.insert_many(rows) == len(rows)

    # The dashboard example of the design, with the reference computed here.
    dashboard = (orders.where(col('amount') > 0.0)
                 .group_by('country', 'status')
                 .aggregate(revenue=agg.sum('amount'), orders=agg.count(), avg_amount=agg.avg('amount'),
                            first_id=agg.min('id'), last_id=agg.max('id'))
                 .order_by('revenue', desc=True)
                 .limit(5))
    groups = {}
    for row in rows:
        if row['amount'] > 0.0:
            groups.setdefault((row['country'], row['status']), []).append(row)
    expected = []
    for (country, status), members in sorted(groups.items()):
        revenue = sum(row['amount'] for row in members)
        expected.append({'country': country, 'status': status, 'revenue': revenue, 'orders': len(members),
                         'avg_amount': revenue / len(members), 'first_id': min(row['id'] for row in members),
                         'last_id': max(row['id'] for row in members)})
    expected.sort(key=lambda row: row['revenue'], reverse=True)
    result = dashboard.collect()
    assert result == expected[:5], (result, expected[:5])
    assert [list(row) for row in result] == [list(expected[0])] * 5
    assert dashboard.count() == 5 and dashboard.limit(100).count() == len(groups)
    plan = dashboard.explain()
    assert 'aggregate group by country, status' in plan, plan
    evidence.append('AGG-E2E-1: the design dashboard query matches Python; count gives groups after limit; explain shows the aggregate step')

    # One row without group_by, also for empty input.
    totals = orders.aggregate(orders=agg.count(), units=agg.sum('quantity'), revenue=agg.sum('amount'),
                              mean=agg.avg('quantity'), first=agg.min('id'), top=agg.max('amount'))
    assert totals.collect() == [{'orders': 240, 'units': sum(r['quantity'] for r in rows),
                                 'revenue': sum(r['amount'] for r in rows),
                                 'mean': sum(r['quantity'] for r in rows) / 240, 'first': 'o-000',
                                 'top': max(r['amount'] for r in rows)}]
    empty = totals.where(col('amount') > 1e9).collect()
    assert empty == [{'orders': 0, 'units': None, 'revenue': None, 'mean': None, 'first': None, 'top': None}], empty
    nonempty = totals.collect()[0]
    assert type(nonempty['units']) is int and type(nonempty['revenue']) is float
    assert totals.where(col('amount') > 1e9).count() == 1 and totals.limit(0).collect() == []
    evidence.append('AGG-E2E-2: without group_by the result is one row; empty input gives count 0 and null sum/avg/min/max')

    # Bool keys group; -0.0 and 0.0 are one key returned as 0.0; strings order by code point.
    signs = db.create_table('signs', {'id': str, 'x': float, 'label': str, 'flag': bool}, 'id')
    signs.insert_many([{'id': 'a', 'x': -0.0, 'label': 'z', 'flag': True},
                       {'id': 'b', 'x': 0.0, 'label': 'é', 'flag': False},
                       {'id': 'c', 'x': 1.5, 'label': 'B', 'flag': True},
                       {'id': 'd', 'x': 0.0, 'label': 'a', 'flag': True}])
    by_x = signs.group_by('x').aggregate(n=agg.count(), low=agg.min('label'), high=agg.max('label')).collect()
    assert by_x == [{'x': 0.0, 'n': 3, 'low': 'a', 'high': 'é'}, {'x': 1.5, 'n': 1, 'low': 'B', 'high': 'B'}], by_x
    assert math.copysign(1.0, by_x[0]['x']) == 1.0, by_x
    by_flag = signs.group_by('flag').aggregate(n=agg.count()).order_by('n', desc=True).collect()
    assert by_flag == [{'flag': True, 'n': 3}, {'flag': False, 'n': 1}], by_flag
    by_label = signs.group_by('label').aggregate(n=agg.count()).collect()
    assert [row['label'] for row in by_label] == ['B', 'a', 'z', 'é'], by_label
    evidence.append('AGG-E2E-3: bool keys group, -0.0 and 0.0 form one group returned as 0.0, strings order by code point')

    # The int64 sum boundary: exactly INT64_MAX succeeds, one more fails with limit_exceeded.
    edge = db.create_table('edge', {'id': int, 'v': int}, 'id')
    edge.insert_many([{'id': 1, 'v': INT64_MAX - 10}, {'id': 2, 'v': 10}, {'id': 3, 'v': -5}, {'id': 4, 'v': 6}])
    assert edge.where(col('id') <= 2).aggregate(total=agg.sum('v')).collect() == [{'total': INT64_MAX}]
    assert edge.where(col('id') <= 3).aggregate(mean=agg.avg('v')).collect() == [{'mean': (INT64_MAX - 5) / 3}]
    try:
        edge.aggregate(total=agg.sum('v')).collect()
    except LimitExceededError as error:
        assert 'sum exceeds int64' in str(error), error
    else:
        raise AssertionError('an int64 sum overflow was not reported')
    evidence.append('AGG-E2E-4: int sums reach INT64_MAX exactly and fail with LimitExceededError one past it; int avg uses the exact sum')

    # The client refuses invalid queries before sending them.
    for query in (orders.group_by('country'), orders.aggregate(n=agg.count()).select('id'),
                  orders.group_by('country').aggregate(n=agg.count()).order_by('amount')):
        try:
            query.collect()
        except ValidationError:
            pass
        else:
            raise AssertionError('an invalid aggregate query was sent')
    for build in (lambda: orders.aggregate(total=agg.sum('country')), lambda: orders.aggregate(low=agg.min('paid')),
                  lambda: orders.aggregate(n=agg.count()).stream()):
        try:
            build()
        except ValidationError:
            pass
        else:
            raise AssertionError('an invalid aggregate was accepted')
    evidence.append('AGG-E2E-5: the ORM refuses group_by without aggregate, select with aggregate, foreign order_by, bad types and streams')


def random_facts(rng, count):
    rows = []
    for number in range(count):
        rows.append({
            'id': f'r{number:04d}', 'k_str': rng.choice(KEY_STRINGS), 'k_int': rng.choice(KEY_INTS),
            'k_float': rng.choice(KEY_FLOATS), 'k_bool': rng.random() < 0.5,
            'v_int': rng.randint(-1000, 1000),
            # Multiples of 0.25 keep every float sum exact in any order.
            'v_float': rng.randint(-400, 400) / 4,
            'v_str': rng.choice(KEY_STRINGS[:5]) + rng.choice(['', 'x', 'y']),
            # Sums of a few of these come near the int64 limit, and some pass it.
            'big': rng.choice([-1, 1, 1, 1]) * rng.randint(2**59, 2**61),
        })
    return rows


COMPARE = {'eq': lambda a, b: a == b, 'ne': lambda a, b: a != b, 'gt': lambda a, b: a > b,
           'ge': lambda a, b: a >= b, 'lt': lambda a, b: a < b, 'le': lambda a, b: a <= b}
OPERATORS = {'eq': '__eq__', 'ne': '__ne__', 'gt': '__gt__', 'ge': '__ge__', 'lt': '__lt__', 'le': '__le__'}


def random_predicate(rng, depth=0):
    """Return (Expr, Python test) for a random filter."""
    if depth < 2 and rng.random() < 0.3:
        left, test_left = random_predicate(rng, depth + 1)
        right, test_right = random_predicate(rng, depth + 1)
        if rng.random() < 0.5:
            return left & right, lambda row: test_left(row) and test_right(row)
        return left | right, lambda row: test_left(row) or test_right(row)
    if depth < 2 and rng.random() < 0.1:
        inner, test_inner = random_predicate(rng, depth + 1)
        return ~inner, lambda row: not test_inner(row)
    column = rng.choice(['k_str', 'k_int', 'k_float', 'k_bool', 'v_int', 'v_float', 'big'])
    if column == 'k_bool':
        op, value = rng.choice(['eq', 'ne']), rng.random() < 0.5
    else:
        op = rng.choice(list(COMPARE))
        value = {'k_str': lambda: rng.choice(KEY_STRINGS), 'k_int': lambda: rng.choice(KEY_INTS),
                 'k_float': lambda: rng.choice(KEY_FLOATS), 'v_int': lambda: rng.randint(-1000, 1000),
                 'v_float': lambda: rng.randint(-400, 400) / 4,
                 'big': lambda: rng.randint(-(2**61), 2**61)}[column]()
    expr = getattr(col(column), OPERATORS[op])(value)
    return expr, lambda row: COMPARE[op](row[column], value)


def random_query(rng):
    spec = {'group_by': None, 'filter': None, 'order_by': None, 'limit': None}
    if rng.random() < 0.75:
        spec['group_by'] = rng.sample(KEYS, rng.randint(1, 3))
    aggregates = []
    for index in range(rng.randint(1, 4)):
        fn = rng.choice(['count', 'sum', 'avg', 'min', 'max'])
        column = None if fn == 'count' else rng.choice(NUMERIC if fn in ('sum', 'avg') else ORDERED)
        if fn == 'sum' and rng.random() < 0.3:
            column = 'big'
        aggregates.append((f'a{index}_{fn}', fn, column))
    spec['aggregates'] = aggregates
    if rng.random() < 0.05:
        # No row matches: the empty input case.
        spec['filter'] = (col('k_int') > 2**41, lambda row: row['k_int'] > 2**41)
    elif rng.random() < 0.7:
        spec['filter'] = random_predicate(rng)
    if rng.random() < 0.6:
        names = (spec['group_by'] or []) + [name for name, _, _ in aggregates]
        spec['order_by'] = (rng.choice(names), rng.random() < 0.5)
    if rng.random() < 0.5:
        spec['limit'] = rng.choice([0, 1, 2, 3, 5, 10, 50])
    return spec


def build(table, spec, rng):
    """Apply the builders in a random order: the result must not depend on it."""
    steps = [lambda q: q.aggregate(**{name: getattr(agg, fn)(*([] if column is None else [column]))
                                      for name, fn, column in spec['aggregates']})]
    if spec['group_by']:
        steps.append(lambda q: q.group_by(*spec['group_by']))
    if spec['filter']:
        steps.append(lambda q: q.where(spec['filter'][0]))
    if spec['order_by']:
        steps.append(lambda q: q.order_by(spec['order_by'][0], desc=spec['order_by'][1]))
    if spec['limit'] is not None:
        steps.append(lambda q: q.limit(spec['limit']))
    rng.shuffle(steps)
    query = table.query()
    for step in steps:
        query = step(query)
    return query


def reference(rows, spec):
    """Compute the expected rows, or LimitExceededError, from plans/olap-aggregates.md."""
    keys = spec['group_by'] or []
    selected = [row for row in rows if spec['filter'] is None or spec['filter'][1](row)]
    groups = {}
    for row in selected:
        # -0.0 == 0.0 in Python too; the server returns the key as 0.0.
        key = tuple(0.0 if type(row[k]) is float and row[k] == 0.0 else row[k] for k in keys)
        groups.setdefault(key, []).append(row)
    if not keys:
        groups = {(): selected}
    result = []
    for key in sorted(groups):
        members = groups[key]
        out = dict(zip(keys, key))
        for name, fn, column in spec['aggregates']:
            values = [row[column] for row in members] if column else []
            if fn == 'count':
                out[name] = len(members)
            elif fn == 'sum':
                total = sum(values, 0.0 if FACTS_SCHEMA[column] is float else 0) if values else None
                if type(total) is int and not INT64_MIN <= total <= INT64_MAX:
                    return LimitExceededError
                out[name] = total
            elif fn == 'avg':
                # int / int is correctly rounded, as the server's exact average is.
                out[name] = sum(values) / len(values) if values else None
            else:
                out[name] = (min if fn == 'min' else max)(values) if values else None
        result.append(out)
    if spec['order_by']:
        column, desc = spec['order_by']
        # Stable sort: ties keep ascending group-key order, also when descending.
        result.sort(key=lambda row: (row[column] is not None, row[column]), reverse=desc)
    if spec['limit'] is not None:
        result = result[:spec['limit']]
    return result


def same(actual, expected):
    if type(actual) is not type(expected):
        return False
    if type(actual) is float:
        return actual == expected
    if type(actual) is dict:
        return list(actual) == list(expected) and all(same(actual[k], expected[k]) for k in actual)
    if type(actual) is list:
        return len(actual) == len(expected) and all(map(same, actual, expected))
    return actual == expected


def differential(db, evidence, seed, queries, row_count):
    rng = random.Random(seed)
    facts = db.create_table('facts', FACTS_SCHEMA, 'id')
    rows = random_facts(rng, row_count)
    for start in range(0, len(rows), 150):
        assert facts.insert_many(rows[start:start + 150]) == len(rows[start:start + 150])
    coverage = Counter()
    for number in range(queries):
        spec = random_query(rng)
        expected = reference(rows, spec)
        query = build(facts, spec, rng)
        description = json.dumps({'seed': seed, 'query': number, 'group_by': spec['group_by'],
                                   'aggregates': spec['aggregates'], 'order_by': spec['order_by'],
                                   'limit': spec['limit'], 'filter': query._to_wire()['filter']}, ensure_ascii=False)
        if expected is LimitExceededError:
            try:
                query.collect()
            except LimitExceededError as error:
                assert 'sum exceeds int64' in str(error), (description, error)
            else:
                raise AssertionError('expected an int64 overflow: ' + description)
            coverage['int64 overflow'] += 1
            continue
        actual = query.collect()
        assert same(actual, expected), f'{description}\nactual   {actual}\nexpected {expected}'
        if number % 10 == 0:
            assert query.count() == len(expected), description
            coverage['count'] += 1
        coverage['groups' if spec['group_by'] else 'single row'] += 1
        coverage.update('key ' + FACTS_SCHEMA[k].__name__ for k in spec['group_by'] or [])
        coverage.update('fn ' + fn for _, fn, _ in spec['aggregates'])
        if spec['filter']:
            coverage['filter'] += 1
        if spec['order_by']:
            column, desc = spec['order_by']
            coverage[('order key' if column in (spec['group_by'] or []) else 'order aggregate')
                     + (' desc' if desc else ' asc')] += 1
        if spec['limit'] is not None:
            coverage['limit'] += 1
        if not spec['group_by'] and expected and any(value is None for value in expected[0].values()):
            coverage['empty single row'] += 1
        if any(fn == 'sum' and column == 'big' for _, fn, column in spec['aggregates']):
            coverage['big int sum'] += 1
    required = ['groups', 'single row', 'key str', 'key int', 'key float', 'key bool', 'fn count', 'fn sum',
                'fn avg', 'fn min', 'fn max', 'filter', 'order key asc', 'order key desc', 'order aggregate asc',
                'order aggregate desc', 'limit', 'empty single row', 'int64 overflow', 'big int sum', 'count']
    missing = [name for name in required if not coverage[name]]
    assert not missing, f'seed {seed} did not cover {missing}: {dict(coverage)}'
    evidence.append(f'AGG-DIFF: {queries} seeded random aggregate queries (seed {seed}) over {row_count} rows '
                    f'matched the Python reference: {dict(sorted(coverage.items()))}')


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--binary', type=Path, required=True, help='nabedra-db built with the olap feature')
    parser.add_argument('--evidence', type=Path, help='write the JSON result here as well')
    parser.add_argument('--seed', type=int, default=20261201)
    parser.add_argument('--queries', type=int, default=300)
    parser.add_argument('--rows', type=int, default=400)
    parser.add_argument('--orm51-only', action='store_true', help='run only the dataclass and bound-column journey')
    args = parser.parse_args()
    binary = args.binary.resolve()
    evidence = Evidence(binary)
    started = time.monotonic()
    result = {'binary_sha256': evidence.binary_sha256, 'seed': args.seed, 'passed_assertions': evidence,
              'provider_evidence': False}
    try:
        with tempfile.TemporaryDirectory(prefix='nabedra-olap-aggregates-') as directory:
            cluster = Cluster(binary, directory)
            try:
                cluster.start_worker(10, 1)
                cluster.start_worker(20, 2)
                with connect(cluster) as db:
                    dataclass_journey(db, evidence)
                    if not args.orm51_only:
                        end_to_end(db, evidence)
                        differential(db, evidence, args.seed, args.queries, args.rows)
                result['status'] = 'passed'
            except BaseException:
                result['status'] = 'failed'
                cluster.diagnostics.flush()
                sys.stderr.write((Path(directory) / 'diagnostics').read_text(errors='replace')[-20000:])
                raise
            finally:
                cluster.close()
    finally:
        result['seconds'] = round(time.monotonic() - started, 1)
        encoded = json.dumps(result, indent=2, ensure_ascii=False)
        if args.evidence:
            args.evidence.parent.mkdir(parents=True, exist_ok=True)
            args.evidence.write_text(encoded + '\n')
        print(encoded)


if __name__ == '__main__':
    main()
