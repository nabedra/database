#!/usr/bin/env python3
"""Check OLAP table capacity through the Python ORM against a fresh server.

Use a server with default resources and a disposable store prefix.
Set NABEDRA_TOKEN to its data token. The check creates uniquely named tables.
Use --events-parquet with the 100k fixture from PR #189 to also check that loader.
"""
import argparse
import os
from pathlib import Path
import string
import sys
from types import new_class
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "orm/python/src"))
from nabedra import Column, Database, Model, col, count


FORMER_PAYLOAD_CAP = 64 << 20
BATCH_ROWS = 10_000


def load(table, batches):
    inserted = 0
    for rows in batches:
        try:
            saved = table.insert_many(rows)
        except Exception as error:
            raise RuntimeError(f"insert failed after {inserted:,} acknowledged rows") from error
        assert saved == len(rows)
        inserted += saved
        print(f"{table.name}: {inserted:,} rows acknowledged", flush=True)
    return inserted


def wide_model(name, columns):
    return new_class("Wide", (Model,), {"table": name, "key": "id"},
                     lambda body: body.update(__annotations__=columns))


def check_capacity(db, width, size, batch_size, full_result_rows):
    # Short names and nonempty strings stress the number of allocated cells
    # across the old logical size limit, including on the 128-column schema.
    names = list(string.ascii_letters + "_")
    names.extend("a" + letter for letter in string.ascii_letters)
    names.extend("b" + letter for letter in string.ascii_letters)
    cell_names = names[:width - 1]
    first_column = cell_names[0]
    logical_overhead = 8 + (8 + len("id") + 8) + sum(8 + len(name) + 1 for name in cell_names)
    pad = (FORMER_PAYLOAD_CAP + (1 << 20)) // size - logical_overhead
    row_payload = logical_overhead + pad
    assert pad >= 0 and size * row_payload > FORMER_PAYLOAD_CAP

    defaults = dict.fromkeys(cell_names, "x")
    defaults[first_column] = "x" * (1 + pad)
    name = f"capacity_{width}_{uuid.uuid4().hex[:8]}"
    Wide = wide_model(name, {"id": Column[int], **dict.fromkeys(cell_names, Column[str])})
    first = getattr(Wide, first_column)
    table = db.create_table(Wide)
    print(f"{name}: {size:,} rows, {width} columns, {size * row_payload:,} logical bytes",
          flush=True)
    batches = ([Wide(id=key, **defaults) for key in range(start, min(start + batch_size, size))]
               for start in range(0, size, batch_size))
    assert load(table, batches) == size
    assert table.count() == size
    assert table.where(col.id >= size - 25).count() == 25
    assert table.order_by(col.id.desc()).limit(full_result_rows).collect() == [
        Wide(id=key, **defaults) for key in range(size - 1, size - 1 - full_result_rows, -1)
    ]
    assert [row.id for row in table.select(col.id).order_by(col.id.desc()).limit(10_001).collect()] == list(
        range(size - 1, size - 10_002, -1))
    totals, = table.select(
        rows=count(), total=col.id.sum(), smallest=col.id.min(), largest=col.id.max(), mean=col.id.avg(),
    ).collect()
    assert vars(totals) == {
        "rows": size, "total": size * (size - 1) // 2, "smallest": 0,
        "largest": size - 1, "mean": (size - 1) / 2,
    }
    assert [vars(row) for row in table.select(first, rows=count())] == [
        {first_column: defaults[first_column], "rows": size}
    ]
    changed = "y" * (len(defaults[first_column]) + 4096)
    assert table.update(size - 1, {first_column: changed})
    assert table.get(size - 1) == Wide(id=size - 1, **defaults | {first_column: changed})
    assert table.count() == size
    assert table.where(first == changed).count() == 1
    extra = Wide(id=size, **defaults)
    assert table.insert_many([extra]) == 1
    assert table.get(size) == extra and table.count() == size + 1
    print(f"{name}: collect, count, aggregates and growth passed", flush=True)
    table.drop()


def check_events(db, fixture):
    import pyarrow.parquet as pq

    ints = {"id", "event_ts", "user_id", "quantity", "projection_bucket"}
    parquet = pq.ParquetFile(fixture)
    assert parquet.metadata.num_rows == 100_000
    Sale = wide_model(f"events_{uuid.uuid4().hex[:8]}", {
        name: Column[int] if name in ints else Column[float] if name == "amount" else Column[str]
        for name in parquet.schema.names})
    table = db.create_table(Sale)
    assert load(table, ([Sale(**row) for row in batch.to_pylist()]
                        for batch in parquet.iter_batches(batch_size=BATCH_ROWS))) == 100_000
    assert table.count() == 100_000
    assert [row.id for row in table.select(col.id).order_by(col.id.desc()).limit(3)] == [99_999, 99_998, 99_997]
    assert [row.rows for row in table.select(rows=count())] == [100_000]
    assert table.update(99_999, {"country": "ZZ"})
    assert table.get(99_999).country == "ZZ"
    extra = Sale(**vars(table.get(99_999)) | {"id": 100_000})
    assert table.insert_many([extra]) == 1 and table.get(100_000) == extra
    assert table.count() == 100_001
    print(f"{table.name}: parquet load, collect, count, aggregate and growth passed", flush=True)
    table.drop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="URL of an isolated OLAP server")
    parser.add_argument("--case", choices=("all", "joint", "wide", "events"), default="all")
    parser.add_argument("--events-parquet", type=Path)
    args = parser.parse_args()
    if args.case == "events" and args.events_parquet is None:
        parser.error("--case events requires --events-parquet")
    with Database(args.url, token=os.environ["NABEDRA_TOKEN"], mode="olap", timeout=60) as db:
        if args.events_parquet and args.case in ("all", "events"):
            check_events(db, args.events_parquet)
        if args.case in ("all", "joint"):
            check_capacity(db, width=62, size=100_001, batch_size=BATCH_ROWS,
                           full_result_rows=10_000)
        if args.case in ("all", "wide"):
            check_capacity(db, width=128, size=48_000, batch_size=5_000,
                           full_result_rows=5_000)


if __name__ == "__main__":
    main()
