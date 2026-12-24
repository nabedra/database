"""The smallest program of every finding, and of one difference that turned out not to be one, run against the server, DuckDB and PySpark.

    run.sh is not needed: with a built server and the Python that run.sh describes,
    OLAP006_BINARY=nabedra-db PYTHONPATH=orm/python/src:<this folder> python findings.py [--no-write]

--no-write leaves out the finding about a second write, which takes four minutes to answer on one server.
"""
from __future__ import annotations

import os
import sys
import tempfile
import time
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import functions as F

import engines
from nabedra import Column, Model, col, column, count, row_number, when


class T(Model, table="t", key="id"):
    id: Column[int]
    h: Column[float] = column(bits=32)
    g: Column[float]
    e: Column[int] = column(bits=8)
    n: Column[Decimal] = column(digits=7, scale=4)
    s: Column[str]
    tags: Column[list[str | None] | None]
    raw: Column[bytes]
    big: Column[Decimal] = column(digits=38, scale=10)


ROWS = [dict(id=1, h=0.1, g=1.0, e=100, n=Decimal("999.9999"), s="١٢", tags=None, raw=b"abc",
             big=Decimal("-52.8914028108")),
        dict(id=2, h=2334.0, g=2.0, e=-128, n=Decimal("1.2345"), s="straße", tags=["x"], raw=b"\xff",
             big=Decimal("1.0000000001")),
        dict(id=3, h=0.5, g=3.0, e=1, n=Decimal("2.0000"), s="a", tags=[None, "a"], raw=b"a", big=Decimal("2"))]
SCHEMA = pa.schema([("id", pa.int64()), ("h", pa.float32()), ("g", pa.float64()), ("e", pa.int8()),
                    ("n", pa.decimal128(7, 4)), ("s", pa.string()), ("tags", pa.list_(pa.string())),
                    ("raw", pa.binary()), ("big", pa.decimal128(38, 10))])


def told(work):
    try:
        return work()
    except Exception as error:  # noqa: BLE001 - an error is an answer
        return f"{type(error).__name__}: {str(error).splitlines()[0][:200]}"


def cases(t, df, con, spark_sql):
    """(finding, what ours does, DuckDB's SQL, what PySpark does)."""
    nan = float("nan")

    def ours(expression):
        return lambda: t.select(col.id, r=expression).order_by(col.id).to_arrow().column("r").to_pylist()

    def spark(expression):
        return lambda: [row[0] for row in df.orderBy("id").select(expression).collect()]

    yield ("nan-in-over", "row_number().over(order_by=col.g == float('nan'))", ours(row_number().over(order_by=col.g == nan)),
           "SELECT row_number() OVER (ORDER BY g = 'NaN'::DOUBLE) FROM t",
           spark(F.expr("row_number() OVER (ORDER BY g = double('NaN'))")))
    yield ("nan-in-over", "col.g.fill_null(float('nan')).sum().over()", ours(col.g.fill_null(nan).sum().over()),
           "SELECT sum(coalesce(g, 'NaN'::DOUBLE)) OVER () FROM t",
           spark(F.expr("sum(coalesce(g, double('NaN'))) OVER ()")))
    yield ("round-decimal", "col.n.round(2) then .distinct()",
           lambda: t.select(r=col.n.round(2)).distinct().to_arrow().column("r").to_pylist(),
           "SELECT DISTINCT round(n, 2) FROM t", lambda: [r[0] for r in df.select(F.round("n", 2)).distinct().collect()])
    yield ("round-decimal", "col.n.round(0).avg()",
           lambda: t.select(r=col.n.round(0).avg()).to_arrow().column("r").to_pylist(),
           "SELECT avg(round(n, 0)) FROM t", lambda: [r[0] for r in df.select(F.avg(F.round("n", 0))).collect()])
    yield ("round-decimal", "col.big union col.big.round(4)",
           lambda: t.select(r=col.big).union(t.select(r=col.big.round(4))).to_arrow().column("r").to_pylist(),
           "SELECT big FROM t UNION ALL SELECT CAST(round(big, 4) AS DECIMAL(38, 10)) FROM t",
           lambda: [r[0] for r in df.select("big").union(df.select(F.round("big", 4))).collect()])
    yield ("infinite-percentile", "percentile(0.5) of -inf and 2.0",
           lambda: t.where(col.id <= 2).select(r=when(col.id == 1, float("-inf")).otherwise(col.g).percentile(0.5))
           .to_arrow().column("r").to_pylist(),
           "SELECT quantile_cont(CASE WHEN id = 1 THEN '-inf'::DOUBLE ELSE g END, 0.5) FROM t WHERE id <= 2",
           lambda: [r[0] for r in df.where("id <= 2").selectExpr(
               "percentile(CASE WHEN id = 1 THEN double('-inf') ELSE g END, 0.5)").collect()])
    yield ("to-float-suffix", "col.s.replace('a', '1d').to_float(errors='null')",
           ours(col.s.replace("a", "1d").to_float(errors="null")),
           "SELECT try_cast(replace(s, 'a', '1d') AS DOUBLE) FROM t ORDER BY id",
           spark(F.expr("try_cast(replace(s, 'a', '1d') AS DOUBLE)")))
    yield ("nan-literal", "select(g=col.g.is_in([float('nan')]), n=count())",
           lambda: t.select(g=col.g.is_in([nan]), n=count()).to_arrow().to_pylist(),
           "SELECT g IN ('NaN'::DOUBLE) AS a, count(*) FROM t GROUP BY a",
           lambda: [tuple(r) for r in spark_sql("SELECT g IN (double('NaN')) AS a, count(*) FROM t GROUP BY a")])
    yield ("constant-correlation", "correlation of col.id - col.id with a column that has an infinity",
           lambda: t.select(r=(col.id - col.id).correlation(when(col.id == 1, float("inf")).otherwise(col.g)))
           .to_arrow().column("r").to_pylist(),
           "SELECT corr(id - id, CASE WHEN id = 1 THEN 'inf'::DOUBLE ELSE g END) FROM t",
           lambda: [r[0] for r in spark_sql("SELECT corr(id - id, CASE WHEN id = 1 THEN double('inf') ELSE g END) FROM t")])
    yield ("list-order", "col.tags.max(), one list with an empty value in it",
           lambda: t.select(r=col.tags.max()).to_arrow().column("r").to_pylist(), "SELECT max(tags) FROM t",
           lambda: [r[0] for r in df.agg(F.max("tags")).collect()])
    yield ("time-without-date", "col.s.replace('a', '12:30').to_timestamp(errors='null')",
           ours(col.s.replace("a", "12:30").to_timestamp(errors="null")),
           "SELECT try_cast(replace(s, 'a', '12:30') AS TIMESTAMP) FROM t ORDER BY id",
           spark(F.expr("try_cast(replace(s, 'a', '12:30') AS TIMESTAMP)")))
    yield ("round-decimal", "col.big.round() < col.big",
           ours(col.big.round() < col.big), "SELECT CAST(round(big) AS DECIMAL(38, 10)) < big FROM t ORDER BY id",
           spark(F.round("big") < F.col("big")))
    yield ("error-before-filter", "a quotient, explode(col.tags), then a filter that removes the row that divides by 0",
           lambda: t.with_columns(r=col.id / (col.id - 1)).explode(col.tags).where(col.id.to_float().ceil() > 1)
           .select(col.r).to_arrow().column("r").to_pylist(),
           "SELECT r FROM (SELECT id, id / (id - 1) AS r, unnest(tags) AS u FROM t) WHERE ceil(CAST(id AS DOUBLE)) > 1",
           lambda: [r[0] for r in df.selectExpr("id", "tags", "id / (id - 1) AS r")
                    .selectExpr("id", "r", "explode(tags) AS u").where("ceil(CAST(id AS DOUBLE)) > 1")
                    .select("r").collect()])
    # The next three are not met by the random queries: their references write a literal in the column's size,
    # as PLAN.md says. PLAN.md doesn't list what that does as a difference.
    yield ("float32-literal", "t.where(col.h == 0.1)",
           lambda: [row.id for row in t.where(col.h == 0.1).collect()],
           "SELECT id FROM t WHERE h = 0.1::DOUBLE", lambda: [r[0] for r in df.where(F.col("h") == 0.1).select("id").collect()])
    yield ("float32-literal", "col.h + 0.1", ours(col.h + 0.1), "SELECT h + 0.1::DOUBLE FROM t ORDER BY id",
           spark(F.col("h") + 0.1))
    yield ("small-int-literal", "col.e * 100", ours(col.e * 100), "SELECT e * 100 FROM t ORDER BY id",
           spark(F.col("e") * 100))
    yield ("to-decimal-digits", "col.s.to_decimal(10, 2, errors='null')", ours(col.s.to_decimal(10, 2, errors="null")),
           "SELECT try_cast(s AS DECIMAL(10, 2)) FROM t ORDER BY id", spark(F.expr("try_cast(s AS DECIMAL(10, 2))")))
    # Not a finding: PySpark's optimizer drops the upper(). Without that rule it answers as we do.
    yield ("lower-of-upper", "col.s.upper().lower()", ours(col.s.upper().lower()),
           "SELECT lower(upper(s)) FROM t ORDER BY id", spark(F.lower(F.upper("s"))))
    yield ("bytes-to-text", "col.raw.to_text()", ours(col.raw.to_text()), "SELECT CAST(raw AS VARCHAR) FROM t ORDER BY id",
           spark(F.col("raw").cast("string")))
    yield ("list-nullability", "col.tags.fill_null(col.s.split(' '))", ours(col.tags.fill_null(col.s.split(" "))),
           "SELECT coalesce(tags, string_split(s, ' ')) FROM t ORDER BY id",
           spark(F.coalesce("tags", F.split("s", " "))))


class Rec(Model):
    p: Column[str | None]
    q: Column[int]


class W(Model, table="w", key="id"):
    id: Column[int]
    v: Column[Rec | None]


def writes(db, where):
    table = db.create_table(W)
    for at in range(3):
        began = time.time()
        said = told(lambda: table.insert(W(id=at, v=None)) and None)
        print(f"  {where}: write {at + 1} of an empty record: {said or 'written'} ({time.time() - began:.0f} s)",
              flush=True)


class S(Model, table="slow", key="id"):
    id: Column[int]
    k: Column[int]


def slow(store, db, where, rows=400_000):
    """A count that takes a minute: the pairs of rows with the same one of two keys."""
    schema = pa.schema([pa.field("id", pa.int64(), False), pa.field("k", pa.int64(), False)])
    with store.fs.open_output_stream("files/slow/part-0.parquet") as sink:
        pq.write_table(pa.table({"id": pa.array(range(rows), pa.int64()),
                                 "k": pa.array([at % 2 for at in range(rows)], pa.int64())}, schema=schema), sink)
    table = db.create_table(S)
    table.load("s3://files/slow/*.parquet")
    query = db.table(S).join(db.table(S).select(j_id=col.id, j_k=col.k), on=col.k == col.j_k)
    began = time.time()
    said = told(query.count)
    print(f"  {where}: {said} ({time.time() - began:.0f} s)", flush=True)


def main():
    work = Path(tempfile.mkdtemp(prefix="t06-findings"))
    store = engines.Store()
    servers = []
    try:
        binary = os.environ["OLAP006_BINARY"]
        alone = engines.Alone(binary, store, work / "alone")
        servers.append(alone)
        cluster = engines.Cluster(binary, store, work / "cluster")
        servers.append(cluster)
        spark = engines.Spark(work)
        pq.write_table(pa.Table.from_pylist(ROWS, schema=SCHEMA), work / "t.parquet")
        df = spark.spark.read.parquet(str(work / "t.parquet"))
        df.createOrReplaceTempView("t")
        con = duckdb.connect()
        con.execute(f"CREATE TABLE t AS SELECT * FROM '{work / 't.parquet'}'")
        for where, server in (("1 worker", alone), ("3 workers", cluster)):
            table = server.db.create_table(T)
            table.insert_many([T(**row) for row in ROWS])
            print(f"== {where}")
            for finding, program, ours, duck, sparks in cases(table, df, con, lambda sql: spark.spark.sql(sql).collect()):
                print(f"{finding}: {program}")
                print(f"  ours  {told(ours)}")
                if where == "1 worker":
                    print(f"  duck  {told(lambda: [row[0] for row in con.execute(duck).fetchall()])}")
                    print(f"  spark {told(sparks)}", flush=True)
        print("time-limit: a count that takes a minute, the same on 3 workers and on 1")
        slow(store, cluster.db, "3 workers")
        slow(store, alone.db, "1 worker")
        if "--no-write" not in sys.argv:
            print("record-second-write: insert() of a row whose record is empty, three times")
            writes(cluster.db, "3 workers")
            writes(alone.db, "1 worker")
        spark.close()
    finally:
        for server in servers:
            server.stop()
        store.close()


if __name__ == "__main__":
    main()
