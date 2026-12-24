"""The data sets of millions of rows, on the server as it is built, on 1, 2 and 3 machines.

Two tables: `large_numbers` (integers and decimals) and `large_floats`, the latter also as `large_floats_b`,
the same rows under other ids, loaded from more files one by one in another order.

The reference is exact and made with whole numbers only: each column is cut into limbs small enough that
their sums in int64 (or float64, below 2^53) lose nothing, and Python adds those sums with no limit.
"""
import itertools
import math
import random
import tempfile
import time
from fractions import Fraction
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from nabedra import Column, Database, Model, col, column, count
from nabedra.errors import NabedraError
from decimal import Decimal

import reference as R
from cluster import BUCKET
from suite import compare, whole_of

GROUPS = 6  # 0 to 4, and 5 for no group.
MASK = (1 << 32) - 1


class Numbers(Model, table='large_numbers', key='id'):
    id: Column[int]
    g: Column[int | None] = column(default=None)
    i: Column[int | None] = column(default=None)          # far past int64 on the way, small at the end
    edge: Column[int]                                     # group 0 adds up to 2^63 - 1
    over: Column[int]                                     # group 0 adds up to 2^63
    d: Column[Decimal | None] = column(default=None, digits=38, scale=6)
    dedge: Column[Decimal] = column(digits=38, scale=0)   # group 0 adds up to 10^38 - 1
    dover: Column[Decimal] = column(digits=38, scale=0)   # group 0 adds up to 10^38
    o: Column[int]                                        # an order with the two rows of each pair together


class Floats(Model, table='large_floats', key='id'):
    id: Column[int]
    g: Column[int | None] = column(default=None)
    f: Column[float | None] = column(default=None)        # pairs up to 2^300 that cancel, and small values
    money: Column[float]                                  # amounts with cents
    single: Column[float] = column(bits=32)
    huge: Column[float]                                   # past the largest float in total
    odd: Column[float]                                    # a NaN in group 1, infinities in groups 2 and 3


class FloatsB(Floats, table='large_floats_b'):
    pass


def paired(rng, n):
    """Positions of pairs of rows of one group: (groups of each row, first of each pair, second)."""
    half = n // 2
    of_pair = rng.integers(0, 100, half)
    of_pair = np.where(of_pair < 5, 5, of_pair % 5).astype(np.int32)
    groups = np.concatenate([of_pair, of_pair])
    return groups, np.arange(half), np.arange(half) + half


def numbers(rng, n):
    g, first, second = paired(rng, n)
    out = dict(g=g)
    zero = int(np.flatnonzero(g[:n // 2] == 0)[0])
    a, b = int(first[zero]), int(second[zero])

    def cancel(values, noise):
        out = np.empty(n, dtype=np.int64)
        out[first] = values + noise
        out[second] = -values
        return out

    out['i'] = cancel(rng.integers(2 ** 61, 2 ** 62, n // 2), rng.integers(-1000, 1001, n // 2))
    for name, last in (('edge', 2 ** 62 - 1), ('over', 2 ** 62)):
        column = cancel(rng.integers(-2 ** 62, 2 ** 62, n // 2), 0)
        column[a], column[b] = 2 ** 62, last
        out[name] = column
    # A decimal is (hi, lo): hi * 2^64 + lo, with 0 <= lo < 2^64.
    hi = rng.integers(2 ** 55, 2 ** 58, n // 2)
    lo = rng.integers(0, 2 ** 63, n // 2)
    noise = rng.integers(1, 10 ** 12, n // 2)

    def decimals(noise):
        high, low = np.empty(n, dtype=np.int64), np.empty(n, dtype=np.uint64)
        high[first], low[first] = hi, lo.astype(np.uint64) + noise.astype(np.uint64)
        # -(hi * 2^64 + lo) is (-hi - 1) * 2^64 + (2^64 - lo), and lo is below 2^63.
        high[second], low[second] = -hi - (lo != 0), np.uint64(0) - lo.astype(np.uint64)
        return high, low

    def put(pair, row, value):
        pair[0][row], pair[1][row] = value >> 64, value & (2 ** 64 - 1)

    out['d'] = decimals(noise)
    for name, last in (('dedge', 5 * 10 ** 37 - 1), ('dover', 5 * 10 ** 37)):
        pair = decimals(np.zeros(n // 2, dtype=np.int64))
        put(pair, a, 5 * 10 ** 37)
        put(pair, b, last)
        out[name] = pair
    # The pair that carries `edge`, `over`, `dedge` and `dover` to their totals comes last in this order,
    # so that their running sums fit at every row before it.
    pairs = rng.permutation(n // 2)
    at_end = int(np.flatnonzero(pairs == zero)[0])
    pairs[at_end], pairs[-1] = pairs[-1], pairs[at_end]
    place = np.empty(n // 2, dtype=np.int64)
    place[pairs] = np.arange(n // 2, dtype=np.int64)
    out['o'] = np.empty(n, dtype=np.int64)
    out['o'][first], out['o'][second] = 2 * place, 2 * place + 1
    return out


def floats(rng, n):
    g, first, second = paired(rng, n)
    out = dict(g=g)
    half = n // 2
    far = np.ldexp(1 + rng.random(half), rng.integers(-40, 300, half).astype(np.int32)) * rng.choice([-1.0, 1.0], half)
    small = rng.uniform(-1e6, 1e6, half)
    tiny = rng.integers(0, 1000, half) * 5e-324
    values = np.empty(n)
    values[first] = far
    values[second] = np.where(rng.random(half) < 0.98, -far, small)
    values[second[::997]] = tiny[::997]
    values[second[1::4999]] = -0.0
    out['f'] = values
    out['money'] = rng.integers(-10 ** 9, 10 ** 9, n) / 100
    out['single'] = (rng.standard_normal(n) * np.exp2(rng.integers(-20, 60, n))).astype(np.float32)
    out['huge'] = 1e302 * (1 + rng.random(n))
    odd = rng.uniform(-1000, 1000, n)
    for group, value in ((1, math.nan), (2, math.inf), (3, -math.inf), (3, math.inf)):
        row = int(rng.choice(np.flatnonzero(g == group)))
        odd[row] = value
    out['odd'] = odd
    return out


NULLABLE = {'i': 101, 'd': 103, 'f': 107}  # Every how many rows the value is null.


def arrow(name, data, chosen):
    """One column, for the rows `chosen`."""
    mask = None
    if name in NULLABLE:
        mask = chosen % NULLABLE[name] == 1
    if name == 'g':
        values = data['g'][chosen]
        return pa.array(values, type=pa.int64(), mask=values == 5)
    if name in ('d', 'dedge', 'dover'):
        high, low = data[name]
        both = np.empty((len(chosen), 2), dtype=np.uint64)
        both[:, 0], both[:, 1] = low[chosen], high[chosen].astype(np.uint64)
        validity = None
        if mask is not None:
            validity = pa.py_buffer(np.packbits(~mask, bitorder='little').tobytes())
        kind = pa.decimal128(38, 6 if name == 'd' else 0)
        return pa.Array.from_buffers(kind, len(chosen), [validity, pa.py_buffer(both.tobytes())])
    values = data[name][chosen]
    kind = pa.float32() if name == 'single' else pa.int64() if values.dtype == np.int64 else pa.float64()
    return pa.array(values, type=kind, mask=mask, from_pandas=False)


def upload(store, folder, data, ids, files, rng):
    """Writes the rows, in a shuffled order, to `files` Parquet files of one folder of the bucket."""
    n = len(ids)
    order = rng.permutation(n)
    paths = []
    with tempfile.TemporaryDirectory() as work:
        for part in range(files):
            chosen = order[n * part // files:n * (part + 1) // files]
            columns = {'id': pa.array(ids[chosen])}
            columns.update({name: arrow(name, data, chosen) for name in data})
            path = Path(work) / f'{part:03}.parquet'
            pq.write_table(pa.table(columns), path, compression='zstd')
            key = f'files/{folder}/{part:03}.parquet'
            store.s3.upload_file(str(path), BUCKET, key)
            path.unlink()
            paths.append(f's3://{BUCKET}/{key}')
    return paths


class Reference:
    """Exact totals of one column, for the rows of each group and of all."""

    def __init__(self, name, data):
        self.name = name
        g = data['g']
        n = len(g)
        valid = np.arange(n) % NULLABLE[name] != 1 if name in NULLABLE else np.ones(n, dtype=bool)
        decimal = name in ('d', 'dedge', 'dover')
        is_float = name in ('f', 'money', 'single', 'huge', 'odd')
        self.kind = ('dec', 38, 6 if name == 'd' else 0) if decimal else ('float', 64) if is_float else ('int', 64)
        self.groups = {}
        everything = []
        for group in range(GROUPS):
            of = valid & (g == group)
            rows = int((g == group).sum())
            total, special = self._sum(data[name], of, decimal, is_float)
            keys = self._distinct(data[name], of, decimal, is_float)
            everything.append((total, special, int(of.sum()), rows))
            s, a = R.finish(self.kind, total, special, int(of.sum()))
            self.groups[None if group == 5 else group] = self._totals(total, special, int(of.sum()), rows, len(keys))
        total = sum((one[0] for one in everything), Fraction(0) if is_float else 0)
        special = self._special(data[name], valid) if is_float else None
        self.whole = self._totals(total, special, int(valid.sum()), n, len(self._distinct(data[name], valid, decimal, is_float)))

    def _totals(self, total, special, c, n, d):
        s, a = R.finish(self.kind, total, special, c)
        found = dict(s=s, a=a, c=c, n=n, d=d)
        if self.kind[0] == 'float' and c:
            found['exact_s'] = special if special is not None else total
            found['exact_a'] = special if special is not None else total / c
        return found

    @staticmethod
    def _special(values, of):
        values = values[of]
        nan = bool(np.isnan(values).any())
        up, down = bool(np.isposinf(values).any()), bool(np.isneginf(values).any())
        return math.nan if nan or up and down else math.inf if up else -math.inf if down else None

    def _sum(self, values, of, decimal, is_float):
        def limbs(part):
            """The exact sum of int64 values."""
            return (int(np.sum(part >> 32, dtype=np.int64)) << 32) + int(np.sum(part & MASK, dtype=np.int64))

        if decimal:
            high, low = values[0][of], values[1][of]
            return (limbs(high) << 64) + (int(np.sum(low >> np.uint64(32), dtype=np.uint64)) << 32) \
                + int(np.sum(low & np.uint64(MASK), dtype=np.uint64)), None
        if not is_float:
            return limbs(values[of]), None
        part = values[of].astype(np.float64)
        part = part[np.isfinite(part)]
        return exact_sum(part), self._special(values, of)

    @staticmethod
    def _distinct(values, of, decimal, is_float):
        if decimal:
            both = np.empty((int(of.sum()), 2), dtype=np.uint64)
            both[:, 0], both[:, 1] = values[1][of], values[0][of].astype(np.uint64)
            return np.unique(both.view([('lo', np.uint64), ('hi', np.uint64)]))
        part = values[of]
        if is_float:
            part = np.where(part == 0, 0, part)
            return np.unique(part, equal_nan=True)
        return np.unique(part)


def exact_sum(values):
    """The exact sum of finite floats, as a Fraction."""
    if not len(values):
        return Fraction(0)
    mantissa, exponent = np.frexp(values)
    whole = np.ldexp(mantissa, 53).astype(np.int64)
    exponent = exponent.astype(np.int64) - 53
    low = int(exponent.min())
    at = exponent - low
    size = int(at.max()) + 1
    high = np.bincount(at, weights=(whole >> 26).astype(np.float64), minlength=size)
    rest = np.bincount(at, weights=(whole & ((1 << 26) - 1)).astype(np.float64), minlength=size)
    # Each of these sums is a whole number below 2^53, so float64 holds it without loss.
    assert np.abs(high).max() < 2 ** 53 and rest.max() < 2 ** 53
    total = 0
    for place in range(size):
        total += ((int(high[place]) << 26) + int(rest[place])) << place
    return Fraction(total) * Fraction(2) ** low


def self_test():
    """The limb sums against Fraction on each value alone."""
    rng = np.random.default_rng(5)
    values = np.ldexp(rng.random(20_000) - 0.5, rng.integers(-1100, 1000, 20_000).astype(np.int32))
    assert exact_sum(values) == sum(map(Fraction, values.tolist()), Fraction(0))


class Large:
    def __init__(self, cluster, report, store, rows, results, seed):
        self.cluster, self.report, self.results = cluster, report, results
        self.db = Database(cluster.url, token=cluster.token, mode='olap', timeout=1800)
        self.forms = {}  # key -> {run: value}
        rng = np.random.default_rng(seed)
        self_test()
        start = time.time()
        n = rows - rows % 2
        data = numbers(rng, n)
        ids = rng.permutation(n).astype(np.int64)
        self.db.create_table(Numbers)
        folder_paths = upload(store, 'numbers', data, ids, 8, rng)
        loaded = self.db.table(Numbers).load(f's3://{BUCKET}/files/numbers/', format='parquet')
        assert loaded.rows == n, loaded
        self.reference = {name: Reference(name, data) for name in data if name not in ('g', 'o')}
        # For the running sums: the last rows by `o`, and whether the running sum of `i` by id leaves 64 bits.
        order = np.argsort(data['o'])[-20:]
        self.tail = {'edge': [int(data['edge'][row]) for row in order]}
        high, low = data['dedge']
        self.tail['dedge'] = [(int(high[row]) << 64) + int(low[row]) for row in order]
        by_id = np.argsort(ids)
        values = np.where(by_id % NULLABLE['i'] == 1, 0, data['i'][by_id])
        self.running_i_fits = all(R.BOTTOM <= total <= R.TOP for total in itertools.accumulate(map(int, values)))
        del data, values, by_id
        data = floats(rng, n)
        for model, folder, files, one_by_one in ((Floats, 'floats', 8, False), (FloatsB, 'floats-b', 37, True)):
            ids = rng.permutation(n).astype(np.int64)
            self.db.create_table(model)
            paths = upload(store, folder, data, ids, files, rng)
            table = self.db.table(model)
            if one_by_one:
                random.Random(seed).shuffle(paths)
                got = sum(table.load(path, format='parquet').rows for path in paths)
            else:
                got = table.load(f's3://{BUCKET}/files/{folder}/', format='parquet').rows
            assert got == n, (got, n)
            if model is Floats:
                last = np.argsort(ids)[-1020:]
                self.float_tail = [(int(ids[row]), float(data['money'][row])) for row in last]
        self.reference.update({name: Reference(name, data) for name in data if name != 'g'})
        del data
        results['large'] = dict(rows=n, load_and_reference_s=round(time.time() - start, 1))
        self.n = n
        print('large tables loaded', results['large'], flush=True)

    def note(self, key, run, value):
        self.forms.setdefault(key, {})[run] = value

    def ask(self, workers, run):
        """Every total of every table. `run` names this round, to compare the bytes between rounds."""
        division = self.results['large'].setdefault('files_read_by_each_machine', {})
        for model in (Numbers, Floats, FloatsB):
            table = self.db.table(model)
            names = [name for name in ('i', 'edge', 'over', 'd', 'dedge', 'dover', 'f', 'money', 'single', 'huge', 'odd')
                     if name in model.__columns__]
            table_id = table.describe().id
            mark = self.cluster.mark()
            for by_group in (True, False):
                self.totals(table, model, names, by_group, workers, run)
                if by_group and run == 0:
                    division.setdefault(model.__table__, {})[str(workers)] = [
                        len(files) for files in self.cluster.readers(mark, table_id)]
        self.report.seen(f'large rounds on {workers}')

    def totals(self, table, model, names, by_group, workers, run):
        where = dict(table=model.__table__, rows=self.n, workers=workers, groups=by_group, round=run)
        refs = {name: self.reference[name] for name in names}
        wanted = {name: (ref.groups if by_group else {'all': ref.whole}) for name, ref in refs.items()}
        fine, over = {}, []
        for name in names:
            column_of = getattr(model, name)
            for key, build in (('s', column_of.sum), ('a', column_of.avg)):
                if any(group[key] == R.OVER for group in wanted[name].values()):
                    over.append((f'{name}_{key}', build))
                else:
                    fine[f'{name}_{key}'] = build()
            fine[f'{name}_c'] = column_of.count()
        for name in ('i', 'd', 'f', 'money'):
            if name in names:
                fine[f'{name}_d'] = getattr(model, name).count_distinct()
        fine['all_rows'] = count()

        def query(chosen):
            return table.select(model.g, **chosen) if by_group else table.select(**chosen)

        if run == 0:
            for name, build in over:
                try:
                    rows = query({name: build()}).collect()
                except NabedraError as error:
                    text = str(error)
                    if f'"{name}"' in text and 'does not fit' in text:
                        self.report.seen('overflow errors that name the column')
                    else:
                        self.report.wrong('2', 'an overflow without the column or with another error', dict(where, column=name, error=text[:600]))
                else:
                    self.report.wrong('2', 'no error where the total does not fit', dict(where, column=name, answer=str(rows)[:400]))
        try:
            rows = query(fine).to_arrow().to_pylist()
        except NabedraError as error:
            self.report.wrong('1', 'a large query failed', dict(where, error=f'{type(error).__name__}: {error}'[:600]))
            return
        got = {(row['g'] if by_group else 'all'): row for row in rows}
        if set(got) != set(wanted[names[0]]):
            self.report.wrong('1', 'other groups', dict(where, got=list(map(str, got))))
            return
        for group, row in got.items():
            for name, value in row.items():
                if name == 'g':
                    continue
                column_name, key = ('', 'n') if name == 'all_rows' else name.rsplit('_', 1)
                want = wanted[column_name or names[0]][group]
                here = dict(where, group=group, column=name)
                if key in 'sa':
                    kind = refs[column_name].kind
                    form = compare(self.report, kind, key, value, want[key], want.get('exact_' + key), here)
                else:
                    self.report.seen('counts compared')
                    if value != want[key]:
                        self.report.wrong('1', 'a count differs', dict(here, got=value, want=want[key]))
                    form = str(value)
                shared = model.__table__.removesuffix('_b')
                self.note(f'{shared} {group} {name}', (workers, run, model.__table__), form)

    def refused(self, query, name, where):
        """A total that does not fit must be an error that names the column."""
        try:
            rows = query.to_arrow().to_pylist()
        except NabedraError as error:
            if f'"{name}"' in str(error) and 'does not fit' in str(error):
                self.report.seen('overflow errors that name the column')
            else:
                self.report.wrong('2', 'an overflow without the column or with another error',
                                  dict(where, column=name, error=str(error)[:600]))
        else:
            self.report.wrong('2', 'no error where the total does not fit', dict(where, column=name, answer=str(rows)[:400]))

    def windows(self, workers):
        """Running and sliding sums over millions of rows, of which the last few are kept."""
        table = self.db.table(Numbers)
        by_o = dict(order_by=Numbers.o)
        here = dict(window=True, rows=self.n, workers=workers)
        rows = (table.select(Numbers.id, Numbers.o, running=Numbers.edge.sum().over(**by_o),
                             last=Numbers.edge.sum().over(**by_o, last=8), decimals=Numbers.dedge.sum().over(**by_o))
                .where(col.o >= self.n - 10).to_arrow().to_pylist())
        totals = dict(edge=2 ** 63 - 1, dedge=10 ** 38 - 1)
        for row in rows:
            at = 20 - (self.n - row['o'])
            running = totals['edge'] - sum(self.tail['edge'][at + 1:])
            last = sum(self.tail['edge'][at - 7:at + 1])
            decimals = totals['dedge'] - sum(self.tail['dedge'][at + 1:])
            self.report.seen('integer and decimal results compared', 3)
            got = (row['running'], row['last'], int(row['decimals']))
            if got != (running, last, decimals):
                self.report.wrong('1', 'a window over millions of rows differs',
                                  dict(here, o=row['o'], got=str(got), want=str((running, last, decimals))))
        if len(rows) != 10:
            self.report.wrong('1', 'a window over millions of rows gave other rows', dict(here, got=len(rows)))
        for name in ('over', 'dover'):
            running = getattr(Numbers, name).sum().over(**by_o)
            self.refused(table.select(Numbers.o, running=running).where(col.o >= self.n - 10), 'running', dict(here, of=name))
        if not self.running_i_fits:
            running = Numbers.i.sum().over(order_by=Numbers.id)
            self.refused(table.select(Numbers.id, running=running).where(col.id >= self.n - 10), 'running', dict(here, of='i'))
        table = self.db.table(Floats)
        rows = (table.select(Floats.id, last=Floats.money.sum().over(order_by=Floats.id, last=1000))
                .where(col.id >= self.n - 10).to_arrow().to_pylist())
        ids = [row_id for row_id, _ in self.float_tail]
        for row in rows:
            at = ids.index(row['id'])
            exact = sum(map(Fraction, (v for _, v in self.float_tail[at - 999:at + 1])), Fraction(0))
            compare(self.report, ('float', 64), 'l', row['last'], float(exact), exact,
                    dict(id=row['id'], workers=workers, rows=self.n))
            self.note(f'window {row["id"]}', (workers, 0, 'large_floats'), R.bits(row['last']))
        # A running sum of floats that filters leave for other machines.
        rows = (table.where(Floats.g == 2).select(Floats.id, last=Floats.f.sum().over(order_by=Floats.id))
                .order_by(col.id.desc()).limit(5).to_arrow().to_pylist())
        for row in rows:
            self.note(f'running f {row["id"]}', (workers, 0, 'large_floats'), R.bits(row['last']))

    def saved(self, workers):
        """The same overflow by the road that writes: nothing is saved, and the error names the column. A total
        that fits is saved the same way, so that an error says whether it is about the total or about saving."""
        table = self.db.table(Numbers)
        here = dict(table='large_numbers', rows=self.n, workers=workers, road='save()')
        for name, total, expected in (('over_s', Numbers.over.sum(), 'error'), ('edge_s', Numbers.edge.sum(), 'saved')):
            target = f'large_{expected}_{workers}'
            start = time.time()
            try:
                table.select(**{name: total}).save(target)
                outcome = 'saved'
            except NabedraError as error:
                outcome = f'{type(error).__name__}: {error}'[:300]
            self.results['large'].setdefault('save', {})[f'{workers} machines, {name}'] = dict(
                outcome=outcome, seconds=round(time.time() - start, 1))
            if expected == 'saved':
                if outcome != 'saved':
                    self.report.wrong('also', 'a total that fits cannot be saved', dict(here, column=name, error=outcome))
            elif f'"{name}"' in outcome and 'does not fit' in outcome:
                self.report.seen('overflow errors that name the column')
            else:
                self.report.wrong('2', 'save() of a total that does not fit: no error that names the column',
                                  dict(here, column=name, outcome=outcome))

    def between_runs(self):
        bad = {key: values for key, values in self.forms.items() if len(set(values.values())) > 1}
        self.report.seen('values compared between runs', len(self.forms))
        for key, values in list(bad.items()):
            self.report.wrong('3', 'different bytes between large runs',
                              dict(key=key, values={' '.join(map(str, run)): v for run, v in values.items()}))
        self.results['large']['values_that_differ_between_runs'] = len(bad)


def run(cluster, report, store, rows, results, seed, repeats=3):
    large = Large(cluster, report, store, rows, results, seed)
    for workers in (1, 2, 3):
        if workers > 1:
            cluster.grow()
        cluster.restart()
        start = time.time()
        for repeat in range(repeats):
            large.ask(workers, repeat)
        large.windows(workers)
        large.saved(workers)
        results['large'][f'ask_{workers}_s'] = round(time.time() - start, 1)
        print('large on', workers, results['large'][f'ask_{workers}_s'], 's', dict(report.problems), flush=True)
    table = large.db.table(Floats)
    query = table.select(Floats.g, f_s=Floats.f.sum())
    query.collect()
    results['large']['explain_on_3'] = query.explain()
    large.between_runs()
