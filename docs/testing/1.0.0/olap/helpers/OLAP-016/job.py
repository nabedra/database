"""One program of a user, in Python: it asks for one save() and says what it got. job.mjs is the same in
TypeScript. It prints "ready", waits for a line, so that two can start at the same moment, and then saves.

    job.py '{"url", "token", "rows", "job": {"kind", "size"}, "table", "mode", "id", "timeout"}'
"""
import json
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[6] / 'orm/python/src'))

from nabedra import Column, Database, Model, column, count, when  # noqa: E402


class Src(Model, table='src'):
    id: Column[int]
    v: Column[int]
    price: Column[Decimal] = column(digits=12, scale=2)
    name: Column[str]
    day: Column[date]


def query(src, job, rows):
    """Every job reads all the rows of src and writes `size` rows, or fails on the way."""
    kind, size = job['kind'], job['size']
    last = rows - 1
    same = dict(total=Src.price, label=Src.name, day=Src.day)
    if kind == 'other':
        # What another program puts into the table: the first rows as they are.
        return src.where(Src.id < 1000).select(k=Src.id, n=Src.v, **same)
    if kind == 'fail-zero':
        # A division by zero in the last row that is read.
        return src.select(k=Src.id, n=Src.v // (Src.id - last), **same)
    if kind == 'fail-key':
        # The last row has a key that the table has already.
        return src.select(k=when(Src.id == last, 0).otherwise(Src.id + 1_000_000_000), n=Src.v, **same)
    if kind == 'fail-twice':
        # Many rows of the result have the same key.
        return src.select(k=Src.id % 1000, n=Src.v, **same)
    if size == rows:
        return src.select(k=Src.id, n=Src.v, **same)
    if size == rows // 10:
        return src.where(Src.id % 10 == 4).select(k=Src.id, n=Src.v, **same)
    totals = dict(n=count(), total=Src.price.sum(), label=Src.name.max(), day=Src.day.min())
    if size == 1:
        # A total without groups has no rows to add up when there are none, so the ORM wants this said.
        return src.select(k=Src.id.min().optional(), n=totals['n'], total=totals['total'].optional(),
                          label=totals['label'].optional(), day=totals['day'].optional())
    return src.select(k=Src.id % size, **totals)


def main():
    spec = json.loads(sys.argv[1])
    db = Database(spec['url'], spec['token'], mode='olap', timeout=spec['timeout'])
    made = query(db.table(Src), spec['job'], spec['rows'])
    print('ready', flush=True)
    sys.stdin.readline()
    try:
        rows = made.save(spec['table'], spec['mode'], job=spec['id'])
        said = dict(ok=True, rows=rows)
    except Exception as error:  # whatever the user's program would see
        said = dict(ok=False, error=type(error).__name__, code=getattr(error, 'code', None),
                    message=str(error)[:600])
    print(json.dumps(said), flush=True)


if __name__ == '__main__':
    main()
