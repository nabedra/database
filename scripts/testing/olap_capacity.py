#!/usr/bin/env python3
"""Check OLAP table capacity through the Python ORM against a fresh server.

Start nabedra-db serve with default resources and a disposable S3 prefix.
Set NABEDRA_TOKEN to its data token. The check creates uniquely named tables.
Use --events-parquet with the 100k fixture from PR #189 to also check that loader.
"""
import argparse
import os
from pathlib import Path
import string
import sys
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "orm/python/src"))
from nabedra import Database, LimitExceededError, agg, col


PAYLOAD_CAP = 64 << 20
BATCH_ROWS = 10_000


def load(table, batches):
    inserted = 0
    for rows in batches:
        try:
            count = table.insert_many(rows)
        except Exception as error:
            raise RuntimeError(f"insert failed after {inserted:,} acknowledged rows") from error
        assert count == len(rows)
        inserted += count
        print(f"{table.name}: {inserted:,} rows acknowledged", flush=True)
    return inserted


def check_capacity(db, width, count, batch_size, full_result_rows):
    # Short names and nonempty strings stress the number of allocated cells
    # allowed by the logical size limit, including on the 128-column schema.
    names = list(string.ascii_letters + "_")
    names.extend("a" + letter for letter in string.ascii_letters)
    names.extend("b" + letter for letter in string.ascii_letters)
    cell_names = names[:width - 1]
    schema = {"id": int, **dict.fromkeys(cell_names, str)}
    first_column = cell_names[0]
    logical_overhead = 8 + (8 + len("id") + 8) + sum(8 + len(name) + 1 for name in cell_names)
    pad = (PAYLOAD_CAP - 1) // count - logical_overhead
    row_payload = logical_overhead + pad
    assert pad >= 0 and 0 < PAYLOAD_CAP - count * row_payload <= count

    defaults = dict.fromkeys(cell_names, "x")
    defaults[first_column] = "x" * (1 + pad)
    name = f"capacity_{width}_{uuid.uuid4().hex[:8]}"
    table = db.create_table(name, schema, key="id")
    print(f"{name}: {count:,} rows, {width} columns, {count * row_payload:,} logical bytes",
          flush=True)
    batches = ([{"id": key, **defaults} for key in range(start, min(start + batch_size, count))]
               for start in range(0, count, batch_size))
    assert load(table, batches) == count
    assert table.query().count() == count
    assert table.where(col("id") >= count - 25).count() == 25
    assert table.query().order_by("id", desc=True).limit(full_result_rows).collect() == [
        {"id": key, **defaults} for key in range(count - 1, count - 1 - full_result_rows, -1)
    ]
    assert table.query().select("id").order_by("id", desc=True).limit(10_000).collect() == [
        {"id": key} for key in range(count - 1, count - 10_001, -1)
    ]
    assert table.aggregate(
        rows=agg.count(), total=agg.sum("id"), smallest=agg.min("id"),
        largest=agg.max("id"), mean=agg.avg("id"),
    ).collect() == [{
        "rows": count, "total": count * (count - 1) // 2, "smallest": 0,
        "largest": count - 1, "mean": (count - 1) / 2,
    }]
    assert table.group_by(first_column).aggregate(rows=agg.count()).collect() == [
        {first_column: defaults[first_column], "rows": count}
    ]
    changed = "y" * len(defaults[first_column])
    assert table.update(count - 1, {first_column: changed})
    assert table.get(count - 1) == {"id": count - 1, **defaults, first_column: changed}
    assert table.query().count() == count
    assert table.where(**{first_column: changed}).count() == 1
    if count == 100_000:
        try:
            table.insert_many([{"id": count, **defaults}])
        except LimitExceededError:
            assert table.get(count) is None
        else:
            raise AssertionError("100,001st row was accepted")
    try:
        table.update(count - 1, {first_column: changed + "x" * (PAYLOAD_CAP - count * row_payload + 1)})
    except LimitExceededError:
        assert table.get(count - 1)[first_column] == changed
    else:
        raise AssertionError("update crossed the decoded payload limit")
    print(f"{name}: collect, count, aggregates, update and limit rejections passed", flush=True)


def check_events(db, fixture):
    import pyarrow.parquet as pq

    ints = {"id", "event_ts", "user_id", "quantity", "projection_bucket"}
    parquet = pq.ParquetFile(fixture)
    assert parquet.metadata.num_rows == 100_000
    schema = {name: int if name in ints else float if name == "amount" else str
              for name in parquet.schema.names}
    table = db.create_table(f"events_{uuid.uuid4().hex[:8]}", schema, key="id")
    assert load(table, (batch.to_pylist() for batch in parquet.iter_batches(batch_size=BATCH_ROWS))) == 100_000
    assert table.query().count() == 100_000
    assert table.query().select("id").order_by("id", desc=True).limit(3).collect() == [
        {"id": 99_999}, {"id": 99_998}, {"id": 99_997},
    ]
    assert table.aggregate(rows=agg.count()).collect() == [{"rows": 100_000}]
    assert table.update(99_999, {"country": "ZZ"})
    assert table.get(99_999)["country"] == "ZZ"
    print(f"{table.name}: collect, count, aggregate and update passed", flush=True)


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
            check_capacity(db, width=62, count=100_000, batch_size=BATCH_ROWS,
                           full_result_rows=10_000)
        if args.case in ("all", "wide"):
            check_capacity(db, width=128, count=48_000, batch_size=5_000,
                           full_result_rows=5_000)


if __name__ == "__main__":
    main()
