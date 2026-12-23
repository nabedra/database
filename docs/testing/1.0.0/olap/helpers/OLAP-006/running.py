"""The same as adjudicate.py for a running total over a window, whose inputs are too large to list.

    running.py D Q STEP COLUMN avg|correlation PARTITION ORDER INPUTS

STEP is the number of steps up to and with the one that makes COLUMN. PARTITION, ORDER and INPUTS are
DuckDB SQL over the rows before that step. The order has to be total, and each row is known by its id.
"""
from __future__ import annotations

import math
import os
import sys
import tempfile
from fractions import Fraction
from pathlib import Path

import compare
import data
import engines
import queries


class Running:
    """The exact total of the rows seen so far."""

    def __init__(self, how):
        self.how = how
        self.n = 0
        self.odd = set()
        self.x = self.y = self.xx = self.yy = self.xy = Fraction(0)

    def add(self, values):
        if any(v is None for v in values):
            return
        numbers = [float(v) for v in (values if self.how == "correlation" else values[:1])]
        if not all(map(math.isfinite, numbers)):
            self.n += 1
            self.odd |= {repr(v) if self.how == "avg" else "nan" for v in numbers if not math.isfinite(v)}
            return
        x = Fraction(values[0])
        y = Fraction(values[1]) if self.how == "correlation" else Fraction(0)
        self.n += 1
        self.x += x
        if self.how == "correlation":
            self.y += y
            self.xx += x * x
            self.yy += y * y
            self.xy += x * y

    def value(self):
        if self.odd and self.n >= (1 if self.how == "avg" else 2):
            return float(next(iter(self.odd))) if len(self.odd) == 1 else math.nan
        if self.how == "avg":
            return compare.to_float(self.x / self.n) if self.n else None
        if self.n < 2:
            return None
        top = self.xy - self.x * self.y / self.n
        bottom = (self.xx - self.x * self.x / self.n) * (self.yy - self.y * self.y / self.n)
        if not bottom:
            return math.nan
        return math.copysign(math.sqrt(compare.to_float(top * top / bottom)), 1 if top >= 0 else -1)


def main():
    number, q, step = map(int, sys.argv[1:4])
    column, how, partition, order, inputs = sys.argv[4:9]
    work = Path(tempfile.mkdtemp(prefix="t06-run-"))
    store = engines.Store()
    alone = spark = None
    try:
        spark = engines.Spark(work)
        alone = engines.Alone(Path(os.environ["OLAP006_BINARY"]).resolve(), store, work / "alone")
        dataset = engines.Dataset(number, store, work)
        alone.partition_size = engines.SIZES[number % len(engines.SIZES)]
        alone.restart()
        names = dataset.load(alone.db)
        alone.restart()
        duck = engines.Duck(dataset)
        spark.register(dataset)
        maker = queries.Maker(data.SEED, number, dataset.size)
        query = [maker.query(at) for at in range(q + 1)][-1]
        before, prefix = query.with_steps(query.steps[:step - 1]), query.with_steps(query.steps[:step])
        prefix.terminal = "arrow"
        print(prefix.orm)
        rows = duck.run(f"SELECT {partition} AS p, id, {inputs} FROM ({before.state.statement(1)}) t "
                        f"ORDER BY p NULLS LAST, {order}")
        assert not rows.error, rows.error
        exact, seen, total = {}, object(), None
        for row in rows.rows:
            if row[0] != seen:
                seen, total = row[0], Running(how)
            total.add(row[2:])
            exact[row[1]] = total.value()
        at = [s.name for s in prefix.state.slots]
        key, value = at.index("id"), at.index(column)
        answers = {"ours": engines.ask(alone.db, names, prefix), "duckdb": duck.run(prefix.state.statement(1)),
                   "pyspark": spark.run(prefix.state.statement(2), "arrow")}
        for name, answer in answers.items():
            if answer.error:
                print(f"  {name}: {answer.error[:200]}")
                continue
            hit, worst = 0, 0.0
            for row in answer.rows:
                mine, wanted = row[value], exact[row[key]]
                if wanted is not None and wanted != wanted:
                    ok = mine is None or mine != mine
                else:
                    ok = compare.same(mine, wanted)
                    if not ok and mine is not None and wanted is not None and math.isfinite(mine):
                        worst = max(worst, abs(mine - wanted) / max(abs(mine), abs(wanted)))
                hit += ok
            print(f"  {name} exact: {column} {hit}/{len(answer.rows)}, worst relative error {worst:.2g}")
        duck.close()
    finally:
        for thing in (alone and alone.stop, spark and spark.close, store.close):
            if thing:
                thing()


if __name__ == "__main__":
    main()
