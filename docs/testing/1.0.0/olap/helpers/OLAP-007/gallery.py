"""(2): a total that does not fit, reached by every road a user has to a result."""
from decimal import Decimal
from fractions import Fraction

from nabedra import Column, Database, Model, col, column
from nabedra.errors import NabedraError

TOP = 2 ** 63 - 1
MOST38 = 10 ** 38 - 1
BIG = float.fromhex('0x1.fffffffffffffp+1023')


class Gallery(Model, table='gallery', key='id'):
    id: Column[int]
    g: Column[int]
    over: Column[int]      # group 7 and the whole table add up to 2^63
    half: Column[int]      # adds up to 2^62
    edge: Column[int]      # adds up to 2^63 - 1
    times: Column[int]     # 2^31 in two rows, so that the total of times * times is past 2^63
    money: Column[Decimal] = column(digits=38, scale=0)   # group 7 adds up to 10^38
    part: Column[Decimal] = column(digits=38, scale=0)    # adds up to 5 * 10^37
    wide: Column[float]    # group 7 is past the largest float; its average is not
    small: Column[int] = column(bits=8)


class Twice(Model, table='gallery_twice', key='id'):
    id: Column[int]
    g: Column[int]


class Many(Model, table='gallery_many', key='id'):
    id: Column[int]
    pair: Column[int]
    v: Column[int]


def rows_of(count=3000):
    rows = []
    for row in range(count):
        g = row % 10
        sign = 1 if (row // 10) % 2 == 0 else -1
        rows.append(dict(id=row, g=g, over=sign * 1000, half=sign * 1000, edge=sign * 1000, times=sign,
                         money=Decimal(sign * 10 ** 30), part=Decimal(sign * 10 ** 30), wide=sign * 1.5,
                         small=sign * 127))
    at = [row for row in rows if row['g'] == 7]
    # Two rows of a group that are far apart in the table, so in different files.
    a, b = at[0], at[-1]
    assert a['over'] == -b['over']
    a.update(over=2 ** 62, half=2 ** 61, edge=2 ** 62, times=2 ** 31, money=Decimal(5 * 10 ** 37),
             part=Decimal(25 * 10 ** 36), wide=BIG)
    b.update(over=2 ** 62, half=2 ** 61, edge=2 ** 62 - 1, times=2 ** 31, money=Decimal(5 * 10 ** 37),
             part=Decimal(25 * 10 ** 36), wide=BIG)
    return rows


def run(cluster, report, workers, load):
    db = Database(cluster.url, token=cluster.token, mode='olap', timeout=900)
    if load:
        table = db.create_table(Gallery)
        rows = rows_of()
        for start in range(0, len(rows), 500):
            table.insert_many(Gallery(**row) for row in rows[start:start + 500])
        twice = db.create_table(Twice)
        twice.insert_many(Twice(id=i, g=i % 10) for i in range(20))
        many = db.create_table(Many)
        # 60,000 pairs, of which the last one does not fit.
        values = [1] * 119_998 + [TOP, 1]
        for start in range(0, len(values), 10_000):
            many.insert_many(Many(id=i, pair=i // 2, v=values[i]) for i in range(start, start + 10_000))
    t = db.table(Gallery)
    twice, many = db.table(Twice), db.table(Many)
    total = lambda: t.select(total_v=Gallery.over.sum())
    by_group = lambda: t.select(Gallery.g, total_v=Gallery.over.sum())

    def iterate(query):
        return [row for row in query]

    cases = {
        'a total': (lambda: total().collect(), 'total_v'),
        'a total for each group': (lambda: by_group().collect(), 'total_v'),
        'first()': (lambda: total().first(), 'total_v'),
        'show()': (lambda: total().show(), 'total_v'),
        'for row in query': (lambda: iterate(by_group()), 'total_v'),
        'to_arrow()': (lambda: by_group().to_arrow(), 'total_v'),
        'sorted, the first row only': (lambda: by_group().order_by(col.total_v).limit(1).collect(), 'total_v'),
        'kept by the total afterwards': (lambda: by_group().where(col.total_v < 0).collect(), 'total_v'),
        'two totals added': (lambda: t.select(both=Gallery.half.sum() + Gallery.half.sum()).collect(), 'both'),
        'a total plus one': (lambda: t.select(one_more=Gallery.edge.sum() + 1).collect(), 'one_more'),
        'a total of a product': (lambda: t.select(squares=(Gallery.times * Gallery.times).sum()).collect(), 'squares'),
        'a decimal total': (lambda: t.select(money_total=Gallery.money.sum()).collect(), 'money_total'),
        'a decimal total for each group': (lambda: t.select(Gallery.g, money_total=Gallery.money.sum()).collect(), 'money_total'),
        'a decimal average past 10^34, the most its type holds': (lambda: t.select(mean_money=Gallery.money.avg()).collect(), 'mean_money'),
        'two decimal totals added': (lambda: t.select(both=Gallery.part.sum() + Gallery.part.sum()).collect(), 'both'),
        'a float total': (lambda: t.select(wide_total=Gallery.wide.sum()).collect(), 'wide_total'),
        'a float total for each group': (lambda: t.select(Gallery.g, wide_total=Gallery.wide.sum()).to_arrow(), 'wide_total'),
        'over the whole group': (lambda: t.select(Gallery.id, running=Gallery.over.sum().over(Gallery.g)).collect(), 'running'),
        'over a running window': (lambda: t.select(Gallery.id, running=Gallery.over.sum().over(Gallery.g, order_by=Gallery.id)).collect(), 'running'),
        'over the last 300 rows': (lambda: t.where(Gallery.g == 7).select(Gallery.id, running=Gallery.over.sum().over(order_by=Gallery.id, last=300)).collect(), 'running'),
        'over the whole result': (lambda: t.select(Gallery.id, running=Gallery.over.sum().over()).collect(), 'running'),
        'a float window': (lambda: t.select(Gallery.id, running=Gallery.wide.sum().over(Gallery.g, order_by=Gallery.id)).to_arrow(), 'running'),
        'over the rows of a union': (lambda: t.select(Gallery.half).union(t.select(Gallery.half)).select(total_v=col.half.sum()).collect(), 'total_v'),
        'after a join that repeats rows': (lambda: t.join(twice, on=Gallery.g == Twice.g).select(total_v=Gallery.half.sum()).collect(), 'total_v'),
        'one pair of 60,000, all rows': (lambda: many.select(Many.pair, total_v=Many.v.sum()).collect(), 'total_v'),
        'one pair of 60,000, row by row': (lambda: iterate(many.select(Many.pair, total_v=Many.v.sum())), 'total_v'),
        'saved to a table': (lambda: total().save(f'gallery_saved_{workers}'), 'total_v'),
    }
    for label, (ask, name) in cases.items():
        where = dict(road=label, workers=workers)
        try:
            answer = ask()
        except NabedraError as error:
            text = f'{type(error).__name__}: {error}'
            if f'"{name}"' in text and 'does not fit' in text:
                report.seen('overflow errors that name the column')
                report.seen('roads to an overflow that ended in an error')
                report.examples.setdefault('message', {}).setdefault(label, text)
            else:
                report.wrong('2', 'an overflow without the column or with another error', dict(where, column=name, error=text[:600]))
            continue
        report.wrong('2', 'no error where the total does not fit', dict(where, column=name, answer=str(answer)[:600]))
    saved = [one for one in db.tables() if str(getattr(one, 'name', one)).startswith('gallery_saved')]
    if saved:
        report.wrong('2', 'a table was saved with a total that does not fit', dict(tables=str(saved)))
    # What fits, at the very ends, answers: the sum just below, and averages of what is past it.
    rows = rows_of()
    fits = t.select(edge=Gallery.edge.sum(), mean=Gallery.over.avg(), wide=Gallery.wide.avg(),
                    small=Gallery.small.sum()).collect()[0]
    got = (fits.edge, fits.mean, fits.wide, fits.small)
    want = (TOP, sum(r['over'] for r in rows) / len(rows),
            float(sum(Fraction(r['wide']) for r in rows) / len(rows)), sum(r['small'] for r in rows))
    if got != want:
        report.wrong('1', 'a total at the end of its type differs', dict(got=str(got), want=str(want), workers=workers))
    report.seen('totals at the very end of their type that answered')
