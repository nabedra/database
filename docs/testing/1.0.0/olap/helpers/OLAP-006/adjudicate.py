"""Says who is right where float totals differ, by working them out without rounding.

    run.sh is not needed: adjudicate.py D:Q [D:Q ...], with OLAP006_BINARY and PYTHONPATH as run.sh sets them.

The check does this by itself only for the last step of a query. Here the query is cut after each step that
makes a float total, and the server, DuckDB and PySpark are each held against the exact value of every row.
"""
from __future__ import annotations

import collections
import os
import sys
import tempfile
from pathlib import Path

import check
import compare
import data
import engines
import queries


def right(judge, prefix, answer, lists):
    """For each float total of the prefix, how many rows of an answer equal the exact value."""
    state = prefix.state
    flags = check.loose_flags(prefix)
    loose = [at for at, slot in enumerate(state.slots) if "floatagg" in slot.flags]
    # By the key where the rows have one: the references can differ in other columns, such as a title().
    rest = [at for at, slot in enumerate(state.slots) if slot.name in (state.key or ())] or \
        [at for at, slot in enumerate(state.slots) if not slot.flags & {"floatagg", "approx", "inexact"}]

    def key(row):
        return compare.row_order(tuple(compare.loosened(row[i], flags[i]) for i in rest))

    groups = collections.defaultdict(list)
    for row in lists:
        groups[key(row)].append(row)
    hit, seen, unmatched = collections.Counter(), collections.Counter(), 0
    taken = collections.Counter()
    for row in compare.shaped(answer, flags):
        found = groups.get(key(row))
        if not found:
            unmatched += 1
            continue
        other = found[taken[key(row)] % len(found)]
        taken[key(row)] += 1
        for at in loose:
            name = state.slots[at].name
            seen[name] += 1
            hit[name] += compare.exactly(state.floats[name], other[at], row[at])
    said = ", ".join(f"{name} {hit[name]}/{seen[name]}" for name in seen)
    return said + (f", {unmatched} rows with no group" if unmatched else "")


def main():
    wanted = [tuple(map(int, a.split(":"))) for a in sys.argv[1:]]
    work = Path(tempfile.mkdtemp(prefix="t06-adj-"))
    store = engines.Store()
    alone = spark = None
    try:
        spark = engines.Spark(work)
        alone = engines.Alone(Path(os.environ["OLAP006_BINARY"]).resolve(), store, work / "alone")
        for number in sorted({d for d, _ in wanted}):
            dataset = engines.Dataset(number, store, work)
            alone.partition_size = engines.SIZES[number % len(engines.SIZES)]
            alone.restart()
            names = dataset.load(alone.db)
            alone.restart()
            duck = engines.Duck(dataset)
            spark.register(dataset)
            maker = queries.Maker(data.SEED, number, dataset.size)
            last = max(q for d, q in wanted if d == number)
            batch = [maker.query(at) for at in range(last + 1)]
            for q in sorted(q for d, q in wanted if d == number):
                query = batch[q]
                print(f"== set {number} query {q}", flush=True)
                judge = check.Judge(duck)
                before = set()
                for steps in range(1, len(query.steps) + 1):
                    prefix = query.with_steps(query.steps[:steps])
                    prefix.terminal = "arrow"
                    totals = {s.name for s in prefix.state.slots if "floatagg" in s.flags}
                    if not totals - before:
                        continue
                    before |= totals
                    listed = duck.run(prefix.state.listed_statement())
                    if listed.error:
                        print(f"  step {steps}: the inputs could not be listed: {listed.error[:200]}")
                        continue
                    lists = [tuple(compare.plain(v) for v in row) for row in listed.rows]
                    answers = {"ours": engines.ask(alone.db, names, prefix),
                               "duckdb": duck.run(prefix.state.statement(1)),
                               "pyspark": spark.run(prefix.state.statement(2), "arrow")}
                    print(f"  step {steps}, {len(lists)} rows: {prefix.orm[:600]}")
                    for name, answer in answers.items():
                        print(f"    {name} exact: {answer.error[:200] if answer.error else right(judge, prefix, answer, lists)}",
                              flush=True)
            duck.close()
            dataset.drop_local()
    finally:
        for thing in (alone and alone.stop, spark and spark.close, store.close):
            if thing:
                thing()


if __name__ == "__main__":
    main()
