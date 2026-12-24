#!/usr/bin/env python3.11
"""OLAP aggregates through the public Python ORM against a real server.

Starts an OLAP API and two workers on the local conditional object store (4 KiB
partitions, so every table spans many partitions and both workers), then runs:

- models: one report through a model and through plain column names, and the
  mistakes that the ORM and the server refuse;
- end to end: the dashboard example of plans/olap-aggregates.md, group count,
  explain, the empty global row, -0.0 keys, code point string order, the int64
  sum boundary and the client-side refusals;
- differential: seeded random aggregate queries over random rows inserted
  through the ORM, compared with a plain Python computation of the semantics.

Requires Python 3.11 and a supplied nabedra-db binary built with the olap
feature. No AWS or provider claim.
"""
import argparse
from collections import Counter
import json
import math
import os
from pathlib import Path
import random
import sys
import tempfile
import time
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if not os.environ.get('NABEDRA_TEST_INSTALLED_PACKAGE'):
    sys.path.insert(0, str(ROOT / 'orm' / 'python' / 'src'))

from nabedra import (  # noqa: E402
    Column, Database, LimitExceededError, Model, ValidationError, col, count,
)

from nabedra._run import run  # noqa: E402
from acceptance_scheduler import Cluster, Evidence  # noqa: E402

INT64_MAX = 2**63 - 1
INT64_MIN = -(2**63)
KEY_STRINGS = ['', 'B', 'a', 'a b', 'b', 'z', 'é', 'Ω', '日本']
KEY_INTS = [-(2**40), -3, -1, 0, 1, 2, 7, 2**40]
KEY_FLOATS = [-2.5, -0.0, 0.0, 0.25, 1.5, 3.0]
NUMERIC = ['k_int', 'k_float', 'v_int', 'v_float', 'big']
ORDERED = NUMERIC + ['k_str', 'v_str', 'id']
KEYS = ['k_str', 'k_int', 'k_float', 'k_bool', 'v_str']


class Fact(Model, table='facts', key='id'):
    id: Column[str]
    k_str: Column[str]
    k_int: Column[int]
    k_float: Column[float]
    k_bool: Column[bool]
    v_int: Column[int]
    v_float: Column[float]
    v_str: Column[str]
    big: Column[int]


def connect(cluster):
    return Database(cluster.api_door.url, token=cluster.auth['data_token'], mode='olap', timeout=60)


def answers(query):
    return [vars(row) for row in query.collect()]


def refused(cases):
    """Each action must be refused with a message that has this text."""
    for text, action in cases:
        try:
            action()
        except ValidationError as error:
            assert text in str(error), (text, str(error))
        else:
            raise AssertionError(f'accepted what should be refused with: {text}')


def overflows(query, *columns):
    """The sum must fail with an error that names the column."""
    try:
        query.collect()
    except LimitExceededError as error:
        assert 'sum' in str(error) and any(f'"{name}"' in str(error) for name in columns), error
    else:
        raise AssertionError('an int64 sum overflow was not reported')


def model_journey(db, evidence):
    """ORM51: the same paid-orders report through a model and through the names of the columns."""
    class Order(Model, table='orm51_orders', key='id'):
        id: Column[str]
        country: Column[str]
        amount: Column[float | None]
        paid: Column[bool]

    class Report(Model):
        country = Order.country
        total = Order.amount.sum()
        present = Order.amount.count()
        rows = count()
        mean = Order.amount.avg()
        low = Order.amount.min()
        high = Order.amount.max()

    rows = [Order(id='a', country='ES', amount=25.0, paid=True), Order(id='b', country='ES', amount=None, paid=True),
            Order(id='c', country='PT', amount=20.0, paid=True), Order(id='d', country='ES', amount=90.0, paid=False)]
    typed = db.create_table(Order)
    assert typed.insert_many(rows) == 4
    plain = db.table('orm51_orders')
    described = typed.describe()
    assert described == plain.describe() and described.key == 'id'
    assert described.columns == {'id': 'text', 'country': 'text', 'amount': 'float?', 'paid': 'bool'}
    assert db.table(Order).get('a') == rows[0]
    row = db.table_by_id(described.id).get('d')
    assert vars(row) == vars(rows[3])
    assert plain.delete('d')
    plain.insert(row)
    assert typed.get('d') == rows[3]

    expected = [{'country': 'ES', 'total': 25.0, 'present': 1, 'rows': 2,
                 'mean': 25.0, 'low': 25.0, 'high': 25.0},
                {'country': 'PT', 'total': 20.0, 'present': 1, 'rows': 1,
                 'mean': 20.0, 'low': 20.0, 'high': 20.0}]
    forms: list[tuple[Any, Any]] = [(typed, Order), (plain, col)]
    for table, c in forms:
        paid = table.where(c.paid)
        query = (paid.select(c.country, total=c.amount.sum(), present=c.amount.count(), rows=count(),
                             mean=c.amount.avg(), low=c.amount.min(), high=c.amount.max())
                 .order_by(col.total.desc()))
        assert answers(query) == expected
        assert query.count() == 2
        other = paid.select(c.country, first=c.amount.sum(), second=c.amount.sum()).order_by(c.country)
        assert answers(other) == [{'country': 'ES', 'first': 25.0, 'second': 25.0},
                                  {'country': 'PT', 'first': 20.0, 'second': 20.0}]
        assert answers(query) == expected
        assert answers(table.where(c.id == 'a').select(c.country)) == [{'country': 'ES'}]
        assert answers(table.where(c.amount.is_null()).select(c.id)) == [{'id': 'b'}]
        assert table.where(~c.amount.is_null()).order_by(c.id).select(c.id).count() == 3
        assert answers(table.select(c.id).select(total=count())) == [{'total': 4}]
    assert answers(typed.where(Order.paid).select(Report).order_by(Report.total.desc())) == expected

    before = typed.count()

    class ExtendedOrder(Order):
        source: Column[str]

    class WrongOrder(Model):
        id: Column[str]
        country: Column[str]
        amount: Column[float | None]
        paid: Column[bool]

    class WrongAmount(Model, table='orm51_orders', key='id'):
        id: Column[str]
        country: Column[str]
        amount: Column[str]
        paid: Column[bool]

    class EmptyKey(Model, table='orm51_empty_key', key='id'):
        id: Column[str | None]

    class MaybePaid(Model, table='orm51_maybe_paid', key='id'):
        id: Column[str]
        country: Column[str]
        amount: Column[float | None]
        paid: Column[bool | None]

    class AlwaysPaid(Order, table='orm51_maybe_paid'):
        pass

    def unsupported():
        class Unsupported(Model, table='orm51_unsupported', key='id'):
            id: Column[str]
            labels: Column[set[str]]

    db.create_table(MaybePaid)
    good: Any = dict(id='new', country='ES', amount=1.0, paid=True)
    # Without its types, so that the editor doesn't find these mistakes first.
    order: Any = Order
    refused([
        ('insert takes Order(...), not dict', lambda: typed.insert_many([order(**good), {'id': 'bad'}])),
        ('insert takes Order(...), not WrongOrder', lambda: typed.insert(WrongOrder(**good))),
        ('has no column "source"', lambda: typed.insert(ExtendedOrder(**good, source='import'))),
        ('"paid" is a bool, and row 1 has 1 (int)', lambda: typed.insert(order(**{**good, 'paid': 1}))),
        ('"amount" is a float in the table "orm51_orders", and text in WrongAmount', lambda: db.table(WrongAmount).count()),
        ('"paid" can be empty in the table "orm51_maybe_paid"', lambda: db.table(AlwaysPaid).count()),
        ('The key "id" is text?', lambda: db.create_table(EmptyKey)),
        ('"labels" can\'t be set', unsupported),
        ('Order has no column "contry". Did you mean "country"?', lambda: order.contry),
        ('WrongAmount.paid is not in this step', lambda: typed.where(WrongAmount.paid)),
        ('sum() needs a number, and "country" is text', lambda: typed.select(bad=order.country.sum())),
        ('"amount" is a float, so it can\'t be compared with "invalid"', lambda: typed.where(order.amount > 'invalid')),
        ('select() has two columns called "id"', lambda: typed.select(Order.id, id=Order.id)),
        ('select() has two columns called "country"', lambda: typed.select(Order.country, country=count())),
        ('Order.country is no longer here: this step has id', lambda: typed.select(Order.id).select(Order.country)),
    ])
    assert typed.count() == before and typed.get('new') is None

    # Past the checks of the ORM, the server makes its own.
    source = {'version': 2, 'from': {'table': described.id, 'columns': list(described.columns)}}
    for operation, payload in [
        ('table.insert', {'table_id': described.id, 'row': {**good, 'paid': 1}}),
        ('query.collect', {'plan': {**source, 'steps': [{'do': 'select', 'columns': [['missing', ['col', 4]]]}]}}),
        ('query.collect', {'plan': {**source, 'steps': [{'do': 'select', 'columns': [['bad', ['sum', ['col', 1]]]]}]}}),
    ]:
        try:
            run(db._transport.request(operation, payload))
        except ValidationError:
            pass
        else:
            raise AssertionError('server accepted invalid wire input')
    assert typed.count() == before
    evidence.append('ORM51: the report through a model and through column names agree; null count differs from row count; '
                    'one query starts several others; rows read by name can be written back; mistakes in models, rows and '
                    'steps are refused with a message that says what is wrong; invalid batch is atomic; '
                    'SDK and server reject invalid inputs')


def end_to_end(db, evidence):
    class Order(Model, table='orders', key='id'):
        id: Column[str]
        country: Column[str]
        status: Column[str]
        amount: Column[float]
        quantity: Column[int]
        paid: Column[bool]

    orders = db.create_table(Order)
    rows = []
    for number in range(240):
        rows.append(Order(id=f'o-{number:03d}', country=['ES', 'US', 'FR', 'DE', 'JP'][number % 5],
                          status=['paid', 'open', 'refunded'][number % 3],
                          amount=[0.0, 12.5, 99.75, 3.25, 40.0, -5.0][number % 6] + number,
                          quantity=number % 7, paid=number % 3 == 0))
    assert orders.insert_many(rows) == len(rows)

    # The dashboard example of the design, with the reference computed here.
    report = (orders.where(Order.amount > 0.0)
              .select(Order.country, Order.status, revenue=Order.amount.sum(), orders=count(),
                      avg_amount=Order.amount.avg(), first_id=Order.id.min(), last_id=Order.id.max())
              .order_by(col.revenue.desc()))
    dashboard = report.limit(5)
    groups: dict[tuple[str, str], list[Order]] = {}
    for row in rows:
        if row.amount > 0.0:
            groups.setdefault((row.country, row.status), []).append(row)
    expected: list[dict[str, Any]] = []
    for (country, status), members in sorted(groups.items()):
        revenue = sum(row.amount for row in members)
        expected.append({'country': country, 'status': status, 'revenue': revenue, 'orders': len(members),
                         'avg_amount': revenue / len(members), 'first_id': min(row.id for row in members),
                         'last_id': max(row.id for row in members)})
    expected.sort(key=lambda row: row['revenue'], reverse=True)
    result = answers(dashboard)
    assert result == expected[:5], (result, expected[:5])
    assert [list(row) for row in result] == [list(expected[0])] * 5
    assert dashboard.count() == 5 and report.count() == len(groups)
    plan = dashboard.explain()
    assert any('country' in line and 'status' in line for line in plan.splitlines()), plan
    evidence.append('AGG-E2E-1: the design dashboard query matches Python; count gives groups after limit; explain shows the groups')

    # One row without a group, also for empty input.
    def totals(query):
        return query.select(orders=count(), units=Order.quantity.sum(), revenue=Order.amount.sum(),
                            mean=Order.quantity.avg(), first=Order.id.min(), top=Order.amount.max())

    assert answers(totals(orders)) == [{'orders': 240, 'units': sum(r.quantity for r in rows),
                                        'revenue': sum(r.amount for r in rows),
                                        'mean': sum(r.quantity for r in rows) / 240, 'first': 'o-000',
                                        'top': max(r.amount for r in rows)}]
    nothing = totals(orders.where(Order.amount > 1e9))
    empty = answers(nothing)
    assert empty == [{'orders': 0, 'units': None, 'revenue': None, 'mean': None, 'first': None, 'top': None}], empty
    nonempty = totals(orders).first()
    assert type(nonempty.units) is int and type(nonempty.revenue) is float
    assert nothing.count() == 1 and totals(orders).limit(0).collect() == []
    evidence.append('AGG-E2E-2: without a group the result is one row; empty input gives count 0 and null sum/avg/min/max')

    # Bool keys group; -0.0 and 0.0 are one key returned as 0.0; strings order by code point.
    class Sign(Model, table='signs', key='id'):
        id: Column[str]
        x: Column[float]
        label: Column[str]
        flag: Column[bool]

    signs = db.create_table(Sign)
    signs.insert(Sign(id='a', x=-0.0, label='z', flag=True), Sign(id='b', x=0.0, label='é', flag=False),
                 Sign(id='c', x=1.5, label='B', flag=True), Sign(id='d', x=0.0, label='a', flag=True))
    by_x = answers(signs.select(Sign.x, n=count(), low=Sign.label.min(), high=Sign.label.max()).order_by(Sign.x))
    assert by_x == [{'x': 0.0, 'n': 3, 'low': 'a', 'high': 'é'}, {'x': 1.5, 'n': 1, 'low': 'B', 'high': 'B'}], by_x
    assert math.copysign(1.0, by_x[0]['x']) == 1.0, by_x
    by_flag = answers(signs.select(Sign.flag, n=count()).order_by(col.n.desc()))
    assert by_flag == [{'flag': True, 'n': 3}, {'flag': False, 'n': 1}], by_flag
    by_label = answers(signs.select(Sign.label, n=count()).order_by(Sign.label))
    assert [row['label'] for row in by_label] == ['B', 'a', 'z', 'é'], by_label
    evidence.append('AGG-E2E-3: bool keys group, -0.0 and 0.0 form one group returned as 0.0, strings order by code point')

    # The int64 sum boundary: exactly INT64_MAX succeeds, one more fails with limit_exceeded.
    class Edge(Model, table='edge', key='id'):
        id: Column[int]
        v: Column[int]

    edge = db.create_table(Edge)
    edge.insert(Edge(id=1, v=INT64_MAX - 10), Edge(id=2, v=10), Edge(id=3, v=-5), Edge(id=4, v=6))
    assert answers(edge.where(Edge.id <= 2).select(total=Edge.v.sum())) == [{'total': INT64_MAX}]
    assert answers(edge.where(Edge.id <= 3).select(mean=Edge.v.avg())) == [{'mean': (INT64_MAX - 5) / 3}]
    overflows(edge.select(total=Edge.v.sum()), 'total', 'v')
    evidence.append('AGG-E2E-4: int sums reach INT64_MAX exactly and fail with LimitExceededError one past it; int avg uses the exact sum')

    # The client refuses invalid queries before sending them. Totals can be streamed.
    grouped = orders.select(Order.country, n=count())
    refused([
        ('group_by() is select(country=..., total=...)', lambda: orders.group_by('country')),
        ('A calculation needs a name', lambda: orders.select(Order.country, Order.amount.sum())),
        ('Order.id is no longer here: this step has n', lambda: orders.select(n=count()).select(Order.id)),
        ('Order.amount is no longer here: this step has country, n', lambda: grouped.order_by(Order.amount)),
        ('where() looks at one row at a time', lambda: orders.where(Order.amount.sum() > 1.0)),
        ('sum() needs a number, and "country" is text', lambda: orders.select(total=col.country.sum())),
        ('avg() needs a number, and "paid" is a bool', lambda: orders.select(mean=col.paid.avg())),
    ])
    in_order = grouped.order_by(Order.country)
    with in_order.stream() as batches:
        streamed = [row for batch in batches for row in batch]
    assert streamed and streamed == in_order.collect(), 'a stream of totals differs from the collected answer'
    evidence.append('AGG-E2E-5: the ORM refuses group_by, a total without a name or in where, columns that a total left out '
                    'and bad types, and a stream of totals equals the collected answer')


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


def random_predicate(rng, depth=0):
    """Return (condition, Python test) for a random filter."""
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
    return COMPARE[op](col[column], value), lambda row: COMPARE[op](row[column], value)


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
        spec['filter'] = (Fact.k_int > 2**41, lambda row: row['k_int'] > 2**41)
    elif rng.random() < 0.7:
        spec['filter'] = random_predicate(rng)
    if rng.random() < 0.6:
        names = (spec['group_by'] or []) + [name for name, _, _ in aggregates]
        spec['order_by'] = (rng.choice(names), rng.random() < 0.5)
    if rng.random() < 0.5:
        spec['limit'] = rng.choice([0, 1, 2, 3, 5, 10, 50])
    return spec


def build(table, spec):
    keys = [col[name] for name in spec['group_by'] or []]
    query = table.where(spec['filter'][0]) if spec['filter'] else table
    query = query.select(*keys, **{name: count() if fn == 'count' else getattr(col[column], fn)()
                                   for name, fn, column in spec['aggregates']})
    # Groups have no order of their own, so the keys decide it and settle ties.
    order: list[Any] = list(keys)
    if spec['order_by']:
        column, desc = spec['order_by']
        order.insert(0, col[column].desc() if desc else col[column])
    if order:
        query = query.order_by(*order)
    return query if spec['limit'] is None else query.limit(spec['limit'])


def reference(rows, spec):
    """Compute the expected rows, or LimitExceededError, from the rules of orm/contract/olap/PLAN.md."""
    if spec['limit'] == 0:
        return []  # Nothing is calculated for no rows, so nothing can be too large.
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
                total = sum(values) if values else None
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
        # Only the single row without groups can have an empty value.
        result.sort(key=lambda row: row[column], reverse=desc)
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
    facts = db.create_table(Fact)
    rows = random_facts(rng, row_count)
    for start in range(0, len(rows), 150):
        chunk = [Fact(**row) for row in rows[start:start + 150]]
        assert facts.insert_many(chunk) == len(chunk)
    coverage: Counter[str] = Counter()
    for number in range(queries):
        spec = random_query(rng)
        expected = reference(rows, spec)
        query = build(facts, spec)
        description = json.dumps({'seed': seed, 'query': number, 'steps': query._plan()['steps']}, ensure_ascii=False)
        if expected is LimitExceededError:
            try:
                overflows(query, 'big', *(name for name, fn, _ in spec['aggregates'] if fn == 'sum'))
            except AssertionError as error:
                raise AssertionError('expected an int64 overflow: ' + description) from error
            coverage['int64 overflow'] += 1
            continue
        actual = answers(query)
        assert same(actual, expected), f'{description}\nactual   {actual}\nexpected {expected}'
        if number % 10 == 0:
            assert query.count() == len(expected), description
            coverage['count'] += 1
        coverage['groups' if spec['group_by'] else 'single row'] += 1
        coverage.update('key ' + type(rows[0][k]).__name__ for k in spec['group_by'] or [])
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
    parser.add_argument('--orm51-only', action='store_true', help='run only the journey of models and column names')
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
                    model_journey(db, evidence)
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
