"""Times a filter and a multiplication of `server/columnar` against DuckDB on one thread.

The filter is `a > 500000 and b = 'y'` and the multiplication `price * quantity`, a decimal(10,2) by an int,
over 10,000,000 rows, 5% of them empty in each column. More than 3 times DuckDB's time is a defect.

    venv/bin/pip install duckdb pyarrow numpy
    cargo build --release -p nabedra-columnar --example functions_benchmark     # in server/
    venv/bin/python scripts/testing/columnar_functions_speed.py server/target/release/examples/functions_benchmark

Both run on the same core, one after the other, and the best of seven runs counts. DuckDB's multiplication is
the time of its projection alone, from its profile, so what reads the table and adds up the result is not in it.
"""

import json
import pathlib
import subprocess
import sys
import tempfile
import time

import duckdb
import numpy as np
import pyarrow as pa

ROWS = 10_000_000
RUNS = 7


def rows() -> pa.Table:
    rng = np.random.default_rng(1)

    def some(values, kind):
        return pa.array(values, kind, mask=rng.random(ROWS) < 0.05)

    # The 16 bytes of a decimal: the number, then its sign again.
    price = rng.integers(0, 10**10, ROWS)
    wide = np.stack([price, price >> 63], axis=1)
    empty = pa.array(rng.random(ROWS) >= 0.05).buffers()[1]
    prices = pa.Array.from_buffers(pa.decimal128(10, 2), ROWS, [empty, pa.py_buffer(wide)])
    letters = np.array(["y", "n", "maybe", "a longer text than that"], dtype=object)
    return pa.table(
        {
            "a": some(rng.integers(0, 1_000_000, ROWS), pa.int64()),
            "b": some(letters[rng.integers(0, 4, ROWS)], pa.string()),
            "price": prices,
            "quantity": some(rng.integers(1, 100, ROWS), pa.int64()),
        }
    )


def projection(node: dict) -> float:
    """The seconds of the projection that multiplies, inside a profile."""
    own = node["timing"] if node["type"] == "PROJECTION" else 0
    return own + sum(projection(child) for child in node.get("children", []))


def main() -> int:
    binary = sys.argv[1]
    table = rows()
    with tempfile.TemporaryDirectory() as folder:
        folder = pathlib.Path(folder)
        with pa.ipc.new_file(folder / "rows.arrow", table.schema) as writer:
            writer.write_table(table)
        ours: dict[str, list[float]] = {"filter": [], "product": []}
        output = subprocess.run([binary, folder / "rows.arrow"], capture_output=True, text=True, check=True).stdout
        kept = set()
        for line in output.splitlines():
            name, seconds, count = line.split("\t")
            ours[name].append(float(seconds))
            if name == "filter":
                kept.add(int(count))

        db = duckdb.connect()
        db.execute("set threads = 1")
        db.register("given", table)
        db.execute("create table t as select * from given")
        theirs: dict[str, list[float]] = {"filter": [], "product": []}
        for _ in range(RUNS):
            start = time.perf_counter()
            (count,) = db.execute("select count(*) from t where a > 500000 and b = 'y'").fetchone()
            theirs["filter"].append(time.perf_counter() - start)
            if kept != {count}:
                raise SystemExit(f"the filter keeps {kept} rows and DuckDB {count}")
        for _ in range(RUNS):
            query = "explain (analyze, format json) select max(price * quantity) from t"
            ((_, profile),) = db.execute(query).fetchall()
            theirs["product"].append(sum(map(projection, json.loads(profile)["operator"])))

    slow = False
    for name in ours:
        mine, other = min(ours[name]), min(theirs[name])
        slow |= mine > 3 * other
        print(f"{name}: {mine * 1000:.1f} ms, DuckDB {duckdb.__version__} {other * 1000:.1f} ms, {mine / other:.2f} times")
    print("FAIL" if slow else "PASS")
    return slow


if __name__ == "__main__":
    sys.exit(main())
