"""The input of every job, made with DuckDB, and what every job has to leave, made with PySpark.

    reference.py --rows N --out DIR

DIR/src/*.parquet      the table that the jobs read
DIR/old.parquet        what a table holds before a job that changes it
DIR/expected/NAME/     for each size: out-SIZE (create and replace), append-SIZE and merge-SIZE
"""
import argparse
import json
from pathlib import Path

import duckdb


def sizes(rows):
    return [1, rows // 10_000, rows // 100, rows // 10, rows]


def data(out, rows):
    (out / 'src').mkdir(parents=True)
    duck = duckdb.connect()
    for part in range(4):
        low, high = part * rows // 4, (part + 1) * rows // 4
        duck.execute(f"""COPY (SELECT range::BIGINT AS id, (hash(range) % 1000)::BIGINT AS v,
            ((hash(range, 1) % 1000000)::BIGINT::DECIMAL(18, 0) * 0.01)::DECIMAL(12, 2) AS price,
            'n' || lpad((hash(range, 2) % 100000)::VARCHAR, 5, '0') AS name,
            DATE '2000-01-01' + (hash(range, 3) % 9000)::INTEGER AS day FROM range({low}, {high}))
            TO '{out}/src/{part}.parquet' (FORMAT parquet)""")
    # Keys below zero stay after a merge, and even keys from zero are what a merge can replace.
    half = rows // 100
    duck.execute(f"""COPY (SELECT k::BIGINT AS k, -1::BIGINT AS n, (-1)::DECIMAL(38, 2) AS total, 'old' AS label,
        DATE '1999-01-01' AS day FROM (SELECT range - {half} AS k FROM range({half}) UNION ALL
        SELECT range * 2 FROM range({half}))) TO '{out}/old.parquet' (FORMAT parquet)""")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--rows', type=int, required=True)
    parser.add_argument('--out', type=Path, required=True)
    options = parser.parse_args()
    out, rows = options.out, options.rows
    data(out, rows)

    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (SparkSession.builder.master('local[4]').appName('olap-016')
             .config('spark.driver.memory', '6g').config('spark.sql.shuffle.partitions', '16')
             .config('spark.local.dir', str(out / 'spark-temp')).config('spark.ui.enabled', 'false')
             .config('spark.ui.showConsoleProgress', 'false').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    src = spark.read.parquet(str(out / 'src'))
    old = spark.read.parquet(str(out / 'old.parquet'))
    total = lambda column: column.cast('decimal(38,2)').alias('total')
    plain = [F.col('id').alias('k'), F.col('v').alias('n'), total(F.col('price')), F.col('name').alias('label'), 'day']
    totals = [F.count(F.lit(1)).alias('n'), total(F.sum('price')), F.max('name').alias('label'), F.min('day').alias('day')]
    columns = ['k', 'n', 'total', 'label', 'day']
    for size in sizes(rows):
        if size == rows:
            made = src.select(*plain)
        elif size == rows // 10:
            made = src.where(F.col('id') % 10 == 4).select(*plain)
        elif size == 1:
            made = src.agg(F.min('id').alias('k'), *totals).select(*columns)
        else:
            made = src.groupBy((F.col('id') % size).alias('k')).agg(*totals).select(*columns)
        expected = {f'out-{size}': made, f'append-{size}': old.unionByName(made),
                    f'merge-{size}': old.join(made.select('k'), 'k', 'left_anti').select(*columns).unionByName(made)}
        for name, frame in expected.items():
            frame.write.parquet(str(out / 'expected' / name))
        print('reference of size', size, 'done', flush=True)
    (out / 'spark.json').write_text(json.dumps(dict(pyspark=pyspark.__version__, duckdb=duckdb.__version__,
                                                    java=spark._jvm.java.lang.System.getProperty('java.version'))))
    spark.stop()


if __name__ == '__main__':
    main()
