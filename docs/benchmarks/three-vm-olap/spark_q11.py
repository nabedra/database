"""Run four SF10 Q11 trials on the Spark standalone cluster."""

import json
import time
import urllib.request
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

BENCH_DIR = Path("/mnt/bench")
QUERY = """SELECT ps_partkey, sum(ps_supplycost * ps_availqty) AS value
FROM partsupp, supplier, nation
WHERE ps_suppkey=s_suppkey AND s_nationkey=n_nationkey AND n_name='GERMANY'
GROUP BY ps_partkey HAVING sum(ps_supplycost * ps_availqty) > (
SELECT sum(ps_supplycost * ps_availqty) * 0.0001 FROM partsupp,supplier,nation
WHERE ps_suppkey=s_suppkey AND s_nationkey=n_nationkey AND n_name='GERMANY') ORDER BY value DESC"""


def main():
    spark = (
        SparkSession.builder.master("spark://192.168.247.11:7077")
        .appName("TPC-H SF10 Q11")
        .config("spark.driver.host", "192.168.247.11")
        .config("spark.cores.max", 4)
        .config("spark.executor.cores", 2)
        .config("spark.executor.memory", "1200m")
        .config("spark.sql.shuffle.partitions", 4)
        .config("spark.sql.ui.retainedExecutions", 10)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    for table in ("nation", "supplier", "partsupp"):
        frame = spark.read.parquet(f"file://{BENCH_DIR}/data/{table}_0.parquet")
        if table == "nation":
            frame = frame.withColumn("n_name", F.regexp_replace(F.col("n_name").cast("string"), r"[\x00 ]+$", ""))
        frame.createOrReplaceTempView(table)

    expected = json.loads((BENCH_DIR / "data/q11-oracle.json").read_text())
    samples = []
    for trial in range(1, 5):
        start = time.perf_counter_ns()
        data = spark.sql(QUERY).collect()
        elapsed = (time.perf_counter_ns() - start) / 1e9
        values = sorted([row.ps_partkey, int(row.value * 100)] for row in data)
        assert values == expected, (len(values), len(expected))
        assert all(left.value >= right.value for left, right in zip(data, data[1:]))
        samples.append(dict(trial=trial, cold=trial == 1, seconds=elapsed, rows=len(data), oracle="verified"))
        output = dict(samples=samples, spark_version=spark.version, application=spark.sparkContext.applicationId, query=QUERY)
        try:
            base = f'{spark.sparkContext.uiWebUrl}/api/v1/applications/{output["application"]}'
            with urllib.request.urlopen(base + "/executors", timeout=8) as response:
                output["executors"] = [(item["id"], item["hostPort"]) for item in json.load(response)]
            with urllib.request.urlopen(base + "/sql", timeout=8) as response:
                output["sql_executions"] = [(item["id"], item["duration"]) for item in json.load(response)]
        except (OSError, ValueError, KeyError) as error:
            output["spark_ui_error"] = str(error)
        (BENCH_DIR / "results/q11.json").write_text(json.dumps(output, indent=2))
        print(samples[-1], flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
