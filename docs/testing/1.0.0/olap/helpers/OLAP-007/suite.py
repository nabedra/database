"""The 1,000 data sets on 1, 2 and 3 machines, through the Python ORM."""
import json
import math
import random
import re
import threading
import time
import types
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from fractions import Fraction

from nabedra import Column, Database, Model, column, count
from nabedra.errors import NabedraError, OverloadedError

import reference as R

PART = 1 / Fraction(10 ** 12)


def decimal_of(whole, scale):
    """Without a context, which would round a number of 38 digits."""
    return Decimal((int(whole < 0), tuple(int(digit) for digit in str(abs(whole))), -scale))


def whole_of(value, scale):
    sign, digits, exponent = value.as_tuple()
    assert exponent == -scale, (value, scale)
    return (-1 if sign else 1) * int(''.join(map(str, digits)))


def model(name, kind, pad=False):
    options = dict(default=None)
    if kind[0] == 'dec':
        python, options = Decimal, dict(default=None, digits=kind[1], scale=kind[2])
    else:
        python = int if kind[0] == 'int' else float
        if kind[1] != 64:
            options['bits'] = kind[1]
    annotations = {'id': Column[int], 'g': Column[int | None], 'v': Column[python | None]}
    fields = {'g': column(default=None), 'v': column(**options)}
    if pad:
        annotations['pad'] = Column[str]
    return types.new_class(name, (Model,), {'table': name, 'key': 'id'},
                           lambda space: space.update(fields, __annotations__=annotations))


class Client:
    """One Database for each thread. A busy server is asked again."""

    def __init__(self, cluster):
        self.cluster, self.local = cluster, threading.local()

    def db(self):
        if not hasattr(self.local, 'db'):
            self.local.db = Database(self.cluster.url, token=self.cluster.token, mode='olap', timeout=900)
        return self.local.db

    @staticmethod
    def patiently(work):
        for attempt in range(60):
            try:
                return work()
            except OverloadedError:
                time.sleep(0.05 * (attempt + 1))
        return work()


class Report:
    """What was observed, by sentence. Each finding keeps a few examples."""

    def __init__(self):
        self.counts, self.problems, self.examples, self.lock = Counter(), Counter(), {}, threading.Lock()

    def seen(self, what, n=1):
        with self.lock:
            self.counts[what] += n

    def wrong(self, sentence, what, detail):
        with self.lock:
            self.problems[f'{sentence}: {what}'] += 1
            kept = self.examples.setdefault(f'{sentence}: {what}', [])
            if len(kept) < 8:
                kept.append(detail)
                print('NOT', sentence, what, json.dumps(detail, default=str)[:900], flush=True)


def compare(report, kind, what, got, want, exact, where):
    """One total against the reference. Returns the value in a form that two runs can be compared by."""
    number = R.name_of(kind)
    if want is None or got is None:
        if want is not got:
            report.wrong('1' if kind[0] != 'float' else '3', f'{what} empty or not', dict(where, got=repr(got), want=str(want), type=number))
        return None if got is None else repr(got)
    if isinstance(got, float):
        form = R.bits(got)
        if kind[0] == 'float' or what in ('a', 'm'):
            if isinstance(want, float) and math.isnan(want):
                same = math.isnan(got)
            elif isinstance(want, float) and not math.isfinite(want):
                same = got == want
            else:
                same = math.isfinite(got) and (got == want == 0.0 or R.bits(got) == R.bits(want))
            report.seen('float results compared')
            if not same:
                detail = dict(where, got=got.hex(), want=want.hex() if isinstance(want, float) else str(want), type=number)
                if kind[0] != 'float':
                    report.wrong('1', f'{what} is not the exact value rounded once', detail)
                else:
                    # The record asks for 1 part in 10^12. The documented rule asks for the exact value rounded
                    # once, so a difference from that is written down too.
                    report.wrong('rule', f'{what} is not the exact value rounded once', detail)
                    if not (math.isfinite(got) and isinstance(exact, Fraction)
                            and abs(Fraction(got) - exact) <= abs(exact) * PART):
                        report.wrong('3', f'{what} is off by more than 1 part in 10^12', detail)
        else:
            report.wrong('1', f'{what} is a float', dict(where, got=got, type=number))
        return form
    if isinstance(got, Decimal):
        scale = kind[2] if what in ('s', 'w', 'r', 'l') else R.average_type(kind)[1]
        got = whole_of(got, scale)
    report.seen('integer and decimal results compared')
    if got != want:
        report.wrong('1', f'{what} differs', dict(where, got=str(got), want=str(want), type=number))
    return str(got)


NAMES = dict(s='total_v', a='mean_v', c='filled', n='all_rows', d='different', w='group_total', t='group_filled',
             r='running_total', l='last_total', m='last_mean', k='last_filled')


class Suite:
    def __init__(self, cluster, report, seed, indexes, threads=4):
        self.cluster, self.report, self.seed, self.threads = cluster, report, seed, threads
        self.client = Client(cluster)
        self.sets = [R.data_set(seed, index) for index in indexes]
        self.tables = {}  # name -> (model, table id)
        self.answers = {}  # (workers, key) -> the returned values, to compare between runs
        self.expected = {}

    # --- loading ---------------------------------------------------------------------------------

    def load(self):
        with ThreadPoolExecutor(self.threads) as pool:
            list(pool.map(self.load_one, self.sets))

    def load_one(self, found):
        kind, index = found['kind'], found['index']
        variants = [(f'd{index}', found['rows'], False)]
        if kind[0] == 'float' and found['rows']:
            variants.append((f'd{index}b', R.again(self.seed, found), True))
        rng = random.Random(f'{self.seed}:{index}:load')
        for name, rows, pad in variants:
            made = model(name, kind, pad)
            table = self.client.patiently(lambda: self.client.db().create_table(made))
            values = [(row, group, decimal_of(value, kind[2]) if kind[0] == 'dec' and value is not None else value)
                      for row, group, value in rows]
            objects = [made(id=row, g=group, v=value, **({'pad': '%040x' % rng.getrandbits(160)} if pad else {}))
                       for row, group, value in values]
            batches = rng.randrange(1, 9)
            step = max(1, -(-len(objects) // batches))
            step = min(step, 10_000)
            for start in range(0, len(objects), step):
                part = objects[start:start + step]
                self.client.patiently(lambda: table.insert_many(part))
            self.tables[name] = (made, table.describe().id)
            self.report.seen('rows inserted', len(objects))
            # What is stored is what the reference is about.
            stored = self.client.patiently(lambda: table.select(made.id, made.g, made.v).collect()) if objects else []

            def form(value):
                return R.bits(value) if isinstance(value, float) else None if value is None else str(value)
            want = sorted((row, -1 if group is None else group, 'nan' if value != value else form(value))
                          for row, group, value in values)
            have = sorted((one.id, -1 if one.g is None else one.g, 'nan' if one.v != one.v else form(one.v))
                          for one in stored)
            if want != have:
                differ = [(w, h) for w, h in zip(want, have) if w != h][:3]
                self.report.wrong('setup', 'a value read back differs from the one inserted',
                                  dict(table=name, type=R.name_of(kind), first=differ, rows=(len(want), len(have))))
        self.report.seen('data sets loaded')
        each, whole = R.grouped(kind, found['rows'])
        self.expected[index] = (each, whole, R.windows(kind, found['rows'], 3) if 0 < len(found['rows']) <= 300 else None)

    # --- asking ----------------------------------------------------------------------------------

    def overflow(self, ask, column_name, where):
        """A query whose total does not fit must fail, and say which column."""
        try:
            rows = self.client.patiently(ask)
        except NabedraError as error:
            text = str(error)
            if f'"{column_name}"' in text and 'does not fit' in text:
                self.report.seen('overflow errors that name the column')
                with self.report.lock:
                    self.report.examples.setdefault('message', {}).setdefault(
                        f'{type(error).__name__} {getattr(error, "code", "")}', text)
            else:
                self.report.wrong('2', 'an overflow without the column or with another error',
                                  dict(where, column=column_name, error=f'{type(error).__name__}: {text}'))
            return
        self.report.wrong('2', 'no error where the total does not fit', dict(where, column=column_name, answer=str(rows)[:500]))

    def rows_of(self, query, float_columns, where):
        """The rows as dicts. Floats come through Arrow, which carries their own 8 bytes."""
        try:
            if float_columns:
                table = self.client.patiently(query.to_arrow)
                return table.to_pylist()
            return [vars(row) for row in self.client.patiently(query.collect)]
        except NabedraError as error:
            self.report.wrong('1' if 'does not fit' not in str(error) else '2', 'a query failed that should answer',
                              dict(where, error=f'{type(error).__name__}: {error}'[:600]))
            return None

    def totals(self, table, made, found, by_group, expected, workers, name):
        """sum, avg, count, count of rows and of different values, with or without groups."""
        kind, is_float = found['kind'], found['kind'][0] == 'float'
        where = dict(data_set=found['index'], table=name, how=found['how'], rows=len(found['rows']), workers=workers,
                     groups=by_group)
        build = dict(s=lambda: made.v.sum(), a=lambda: made.v.avg(), c=lambda: made.v.count(), n=count,
                     d=lambda: made.v.count_distinct())

        def query(keys):
            chosen = {NAMES[key]: build[key]() for key in keys}
            return table.select(made.g, **chosen) if by_group else table.select(**chosen)

        groups = expected if by_group else {'all': expected}
        over = [key for key in ('s', 'a') if any(group[key] == R.OVER for group in groups.values())]
        if not found['rows'] and by_group:
            groups = {}
        asked = [['c', 'n', 'd'], *[[key] for key in ('s', 'a')]] if over else [['s', 'a', 'c', 'n', 'd']]
        answer = {}
        for keys in asked:
            if len(keys) == 1 and keys[0] in over:
                self.overflow(query(keys).collect, NAMES[keys[0]], where)
                continue
            rows = self.rows_of(query(keys), is_float and set(keys) & {'s', 'a'}, where)
            if rows is None:
                continue
            got = {(row['g'] if by_group else 'all'): row for row in rows}
            if set(got) != set(groups) or len(rows) != len(groups):
                self.report.wrong('1', 'other groups', dict(where, got=len(rows), want=len(groups)))
                continue
            for group, row in got.items():
                want = groups[group]
                for key in keys:
                    form = compare(self.report, kind, key, row[NAMES[key]], want[key],
                                   want.get('exact_' + key), dict(where, group=group, values=want['c'])) \
                        if key in ('s', 'a') else self.counted(key, row[NAMES[key]], want[key], dict(where, group=group))
                    answer[f'{group}:{key}'] = form
        return answer

    def counted(self, key, got, want, where):
        self.report.seen('counts compared')
        if got != want or type(got) is not int:
            self.report.wrong('1', f'{NAMES[key]} differs', dict(where, got=repr(got), want=want))
        return str(got)

    def windows(self, table, made, found, expected, workers):
        kind, is_float = found['kind'], found['kind'][0] == 'float'
        where = dict(data_set=found['index'], how=found['how'], rows=len(found['rows']), workers=workers, over=True)
        build = dict(w=lambda: made.v.sum().over(made.g), t=lambda: made.v.count().over(made.g),
                     r=lambda: made.v.sum().over(made.g, order_by=made.id),
                     l=lambda: made.v.sum().over(made.g, order_by=made.id, last=3),
                     m=lambda: made.v.avg().over(made.g, order_by=made.id, last=3),
                     k=lambda: made.v.count().over(made.g, order_by=made.id, last=3))
        over = [key for key in 'wrlm' if any(row[key] == R.OVER for row in expected.values())]
        fine = [key for key in build if key not in over]
        answer = {}
        for key in over:
            query = table.select(made.id, **{NAMES[key]: build[key]()})
            self.overflow(query.collect, NAMES[key], where)
        query = table.select(made.id, **{NAMES[key]: build[key]() for key in fine})
        rows = self.rows_of(query, is_float, where)
        if rows is None:
            return answer
        if len(rows) != len(expected) or {row['id'] for row in rows} != set(expected):
            self.report.wrong('1', 'other rows over a window', dict(where, got=len(rows), want=len(expected)))
            return answer
        for row in sorted(rows, key=lambda row: row['id']):
            want = expected[row['id']]
            for key in fine:
                got = row[NAMES[key]]
                if key in 'tk':
                    answer[f'{row["id"]}:{key}'] = self.counted(key, got, want[key], dict(where, id=row['id']))
                    continue
                # What the float windows must be is the float of the exact value, which `want` is.
                exact = Fraction(want[key]) if isinstance(want[key], float) and math.isfinite(want[key]) else None
                answer[f'{row["id"]}:{key}'] = compare(self.report, kind, key, got, want[key], exact,
                                                       dict(where, id=row['id']))
        return answer

    def run_one(self, found, workers, repeat=0):
        index, kind = found['index'], found['kind']
        each, whole, over = self.expected[index]
        answer = {}
        names = [f'd{index}'] + ([f'd{index}b'] if f'd{index}b' in self.tables else [])
        for name in names:
            made, table_id = self.tables[name]
            table = self.client.db().table(made)
            mark = self.cluster.mark()
            first = self.totals(table, made, found, True, each, workers, name)
            if not repeat:
                read = self.cluster.readers(mark, table_id)
                self.reads[(workers, name)] = [len(files) for files in read]
                self.files[name] = max(self.files.get(name, 0), len(set().union(*read)))
            second = self.totals(table, made, found, False, whole, workers, name)
            answer[name] = dict(grouped=first, whole=second)
        if over is not None and not repeat:
            made, _ = self.tables[f'd{index}']
            answer['over'] = self.windows(self.client.db().table(made), made, found, over, workers)
        # Over no rows, sums and averages are empty and counts are 0.
        if found['how'] in ('empty table', 'all null values', 'groups with only nulls', 'all null groups') or index % 40 == 0:
            made, _ = self.tables[f'd{index}']
            table = self.client.db().table(made).where(made.id < 0)
            nothing = dict(found, rows=[])
            self.totals(table, made, nothing, False, R.totals(kind, [], 0), workers, f'd{index} where nothing')
            self.totals(table, made, nothing, True, {}, workers, f'd{index} where nothing')
        self.report.seen(f'data sets asked on {workers}' + (' again' if repeat else ''))
        return index, answer

    def ask(self, workers, only=None, repeat=0):
        chosen = [found for found in self.sets if only is None or only(found)]
        with ThreadPoolExecutor(self.threads) as pool:
            for index, answer in pool.map(lambda found: self.run_one(found, workers, repeat), chosen):
                self.answers[(workers, repeat, index)] = answer

    def between_runs(self):
        """(3): for each float data set, every run, either layout, the same bytes."""
        report, compared, differing = self.report, 0, []
        for found in self.sets:
            index = found['index']
            runs = {key[:2]: answer for key, answer in self.answers.items() if key[2] == index}
            if not runs:
                continue
            forms = {}
            for (workers, repeat), answer in runs.items():
                for name, both in answer.items():
                    items = both.items() if name == 'over' else \
                        [(f'{part}:{key}', value) for part, values in both.items() for key, value in values.items()]
                    for key, value in items:
                        # The other layout has the same totals.
                        forms.setdefault((name == 'over', key), {})[(workers, repeat, name)] = value
            compared += len(forms)
            bad = {key: values for key, values in forms.items() if len(set(values.values())) > 1}
            if bad:
                key, values = next(iter(bad.items()))
                differing.append(index)
                report.wrong('3' if found['kind'][0] == 'float' else '1', 'different answers between runs',
                             dict(data_set=index, key=key, type=R.name_of(found['kind']),
                                  values={' '.join(map(str, run)): value for run, value in values.items()}))
        report.seen('values compared between runs', compared)
        return differing

    reads: dict
    files: dict

    def division(self, workers):
        """Which tables were read by more than one machine, of those with more than one file."""
        several = [name for name, files in self.files.items() if files > 1]
        divided = [name for name in several if sum(1 for n in self.reads.get((workers, name), []) if n) > 1]
        other = [name for name in several if any(self.reads.get((workers, name), [0])[1:])]
        return dict(tables=len(self.files), with_several_files=len(several), read_by_two_machines_or_more=len(divided),
                    read_by_a_machine_that_was_not_asked=len(other),
                    most_files=max(self.files.values(), default=0))


def explain_of(client, made, cluster, table_id):
    """The server's explanation after it ran a grouped total, and which machines read the table for it."""
    table = client.db().table(made)
    query = table.select(made.g, total_v=made.v.sum(), all_rows=count())
    mark = cluster.mark()
    client.patiently(query.collect)
    read = cluster.readers(mark, table_id)
    return dict(explain=query.explain(), files_read_by_each_machine=[len(files) for files in read])


def run(cluster, report, seed, indexes, results, repeats=3, at_each=lambda workers: None):
    suite = Suite(cluster, report, seed, indexes)
    suite.reads, suite.files = {}, {}
    start = time.time()
    suite.load()
    results['load_s'] = round(time.time() - start, 1)
    print('loaded', len(suite.sets), 'data sets in', results['load_s'], 's', flush=True)
    wide = None
    for workers in (1, 2, 3):
        if workers > 1:
            cluster.grow()
        cluster.restart()
        if workers == 1:
            candidates = [name for name in suite.tables if not name.endswith('b')]
        start = time.time()
        suite.ask(workers)
        print(workers, 'machines:', round(time.time() - start, 1), 's', dict(report.problems), flush=True)
        results[f'ask_{workers}_s'] = round(time.time() - start, 1)
        at_each(workers)
        results[f'division_{workers}'] = suite.division(workers)
        print(json.dumps(results[f'division_{workers}']), flush=True)
        if wide is None:
            wide = max(candidates, key=lambda name: (suite.files.get(name, 0), name))
        cluster.restart()
        results.setdefault('explain', {})[workers] = explain_of(suite.client, suite.tables[wide][0], cluster,
                                                                suite.tables[wide][1])
    for repeat in range(1, repeats + 1):
        suite.ask(3, only=lambda found: found['kind'][0] == 'float', repeat=repeat)
    results['differing_between_runs'] = suite.between_runs()
    return suite
