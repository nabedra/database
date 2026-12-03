"""Prepare the supplier fixtures and the independent SF10 Q11 oracle."""

import json
from collections import defaultdict
from pathlib import Path

import pyarrow.parquet as pq

DATA_DIR = Path(__file__).parent / "data"


def parquet_rows(table, columns):
    parquet = pq.ParquetFile(DATA_DIR / f"{table}_0.parquet")
    for batch in parquet.iter_batches(columns=columns):
        yield from batch.to_pylist()


def write_jsonl(path, records):
    with path.open("w") as output:
        for row in records:
            output.write(json.dumps(row, separators=(",", ":")) + "\n")


def main():
    nations = [
        dict(nation=row["n_nationkey"], name=row["n_name"].decode().rstrip("\x00 "))
        for row in parquet_rows("nation", ["n_nationkey", "n_name"])
    ]
    suppliers = [
        dict(id=row["s_suppkey"], nation=row["s_nationkey"], cents=int(100 * row["s_acctbal"]))
        for row in parquet_rows("supplier", ["s_suppkey", "s_nationkey", "s_acctbal"])
    ]
    write_jsonl(DATA_DIR / "nation.jsonl", nations)
    write_jsonl(DATA_DIR / "supplier.jsonl", suppliers)

    germany = next(row["nation"] for row in nations if row["name"] == "GERMANY")
    german_suppliers = {row["id"] for row in suppliers if row["nation"] == germany}
    part_values = defaultdict(int)
    columns = ["ps_partkey", "ps_suppkey", "ps_availqty", "ps_supplycost"]
    for row in parquet_rows("partsupp", columns):
        if row["ps_suppkey"] in german_suppliers:
            part_values[row["ps_partkey"]] += int(100 * row["ps_supplycost"]) * row["ps_availqty"]

    total = sum(part_values.values())
    # Multiply by 10,000 to apply the strict 0.0001 threshold using exact cents.
    expected = sorted((key, value) for key, value in part_values.items() if value * 10_000 > total)
    (DATA_DIR / "q11-oracle.json").write_text(json.dumps(expected))
    print("Independent Q11 result rows", len(expected), "groups", len(part_values), "cents", total, flush=True)


if __name__ == "__main__":
    main()
