"""The smallest program for each finding of OLAP-013.

python findings.py --binary nabedra-db --typescript <built orm/typescript>
It starts its own bucket (lab.py) and prints what each program gave us back.
"""
import argparse
import decimal
import subprocess
import uuid
import duckdb
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from nabedra import Column, Database, Model, column

import lab

parser = argparse.ArgumentParser()
parser.add_argument("--binary", type=Path, required=True)
parser.add_argument("--typescript", type=Path, required=True)
options = parser.parse_args()

folder = lab.Folder()
store = lab.Store(folder.path)
server = lab.Server(options.binary, store, "database", folder.path, "server.log")
db = Database(server.url, lab.TOKEN, mode="olap")


def show(label, work):
    try:
        print(f"{label}: {work()!r}")
    except Exception as error:
        print(f"{label}: refused, {type(error).__name__}: {error}")


def parquet(name):
    """Uploads folder.path/name and reads it through the server."""
    store.upload(folder.path / name, name)
    return db.read(f"s3://outside/{name}", format="parquet")


# F1: a duration, a period and a Spark interval are read as bare integers; the unit is lost.
(folder.path / "f1s").mkdir()
pq.write_table(pa.table({"took": pa.array([1], pa.duration("s"))}), folder.path / "f1s" / "a.parquet")
(folder.path / "f1n").mkdir()
pq.write_table(pa.table({"took": pa.array([1], pa.duration("ns"))}), folder.path / "f1n" / "a.parquet")
(folder.path / "f1p").mkdir()
pd.DataFrame({"day": pd.period_range("2026-01-01", periods=1, freq="D")}).to_parquet(folder.path / "f1p" / "a.parquet")
show("F1 duration of 1 s", lambda: parquet("f1s").collect())
show("F1 duration of 1 ns", lambda: parquet("f1n").collect())
show("F1 pandas period 2026-01-01", lambda: parquet("f1p").collect())


# F1 and F6, files of Spark.
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sql("SELECT INTERVAL '1-2' YEAR TO MONTH AS age, INTERVAL '1' DAY AS wait").coalesce(1).write.parquet(
    str(folder.path / "f1i"))
show("F1 Spark interval 1 year 2 months and 1 day", lambda: parquet("f1i").collect())

# F6: Spark's old calendar. Spark reads back what was written; we give other days, without a word.
spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "LEGACY")
spark.conf.set("spark.sql.parquet.int96RebaseModeInWrite", "LEGACY")
for name, value in (("f6a", "1000-01-01"), ("f6b", "0001-01-01")):
    spark.sql(f"SELECT DATE'{value}' AS d, TIMESTAMP'{value} 00:00:00+00:00' AS t").coalesce(1).write.parquet(
        str(folder.path / name))
    show(f"F6 written {value}, Spark reads", lambda: spark.read.parquet(str(folder.path / name)).selectExpr(
        "CAST(d AS STRING)", "CAST(t AS STRING)").collect()[0])
    show(f"F6 written {value}, we read", lambda: parquet(name).collect())
spark.stop()

# F7: DuckDB's version 2 pages with the whole range of int32 in them.
(folder.path / "f7").mkdir()
duck = duckdb.connect()
duck.execute(f"COPY (SELECT unnest([-2147483648, 2147483647]::INTEGER[]) AS i) TO '{folder.path / 'f7' / 'a.parquet'}' "
             "(FORMAT parquet, PARQUET_VERSION V2)")
show("F7 DuckDB reads its file", lambda: duck.execute(f"FROM '{folder.path / 'f7' / 'a.parquet'}'").fetchall())
show("F7 pyarrow reads it", lambda: pq.read_table(folder.path / "f7" / "a.parquet").to_pylist())
show("F7 we read it", lambda: parquet("f7").collect())


# F2: Python writes an empty record for an object that is no record, and drops unknown fields.
class Street(Model):
    name: Column[str | None] = column(default=None)


class Shop(Model, table="shop", key="k"):
    k: Column[int]
    at: Column[Street | None] = column(default=None)


class Other:
    number = 7

    def __init__(self):
        self.zzz = 1


shops = db.create_table(Shop)
show("F2 insert at=Other()", lambda: (shops.insert(Shop(k=1, at=Other())), shops.get(1).at)[1])
show("F2 insert at={'nmae': 'Main'}", lambda: (shops.insert(Shop(k=2, at={"nmae": "Main"})), shops.get(2).at)[1])
show("F2 insert at=uuid.UUID", lambda: (shops.insert(Shop(k=3, at=uuid.UUID(int=7))), shops.get(3).at)[1])


# F4: the refusal of a model for a type there is none of doesn't name the column.
def too_wide():
    class Price(Model, table="price", key="k"):
        k: Column[int]
        amount: Column[decimal.Decimal] = column(digits=39, scale=0)

    db.create_table(Price)


show("F4 python column(digits=39)", too_wide)


class Note(Model, table="note", key="k"):
    k: Column[int]
    words: Column[str]


notes = db.create_table(Note)
show("F5 python lone surrogate", lambda: notes.insert(Note(k=1, words="a\ud800")))

# F8: an item of a list of small numbers can't be looked for.
class Tags(Model, table="tags", key="k"):
    k: Column[int]


db.submit("table.create", {"name": "tags", "columns": [["k", "int"], ["n", "list(int8)"], ["f", "list(float32)"]],
                                 "key": "k", "format": "parquet"}).wait()
db.submit("table.insert_many", {"table_id": db.table("tags").describe().id, "columns": ["k", "n", "f"],
                                "values": [[1], [[1, 2]], [[0.5]]]}).wait()


class Held(Model, table="tags", key="k"):
    k: Column[int]
    n: Column[list[int]]
    f: Column[list[float]]


def held(condition):
    return db.table(Held).where(condition).collect()


show("F8 list(int8).list_contains(1)", lambda: held(Held.n.list_contains(1)))
show("F8 list(float32).list_contains(0.5)", lambda: held(Held.f.list_contains(0.5)))


# Noted, not judged: a filter and a sort put [1, empty] and [1, 2] in opposite orders.
class Order(Model, table="ordering", key="k"):
    k: Column[int]
    a: Column[list[int | None]]
    b: Column[list[int | None]]


ordering = db.create_table(Order)
ordering.insert_many([Order(k=1, a=[1, None], b=[1, 2]), Order(k=2, a=[1, 2], b=[1, None])])
show("note: keys where a < b", lambda: [row.k for row in ordering.where(Order.a < Order.b).collect()])
show("note: a in ascending order", lambda: [row.a for row in ordering.order_by(Order.a).collect()])

# F3 and F4 in TypeScript.
subprocess.run(["node", str(Path(__file__).resolve().parent / "findings.mjs"), str(options.typescript), server.url,
                lab.TOKEN], check=True)

server.kill()
store.close()
folder.close()
