"""PySpark local-mode dashboard client for local and S3A Parquet scans."""

from dataclasses import dataclass
import hashlib
from importlib.metadata import version
import os
from pathlib import Path
import shutil
import tempfile
import time
from urllib.parse import urlsplit
from urllib.request import urlopen

from .workload import COLUMNS, INT_COLUMNS, query_sql


SPARK_VERSION = "4.1.3"
HADOOP_VERSION = "3.4.2"
AWS_SDK_VERSION = "2.29.52"
ACCELERATOR_VERSION = "1.2.1"
SPARK_ENGINES = {"spark-local", "spark-s3"}
MAVEN_CENTRAL = "https://repo.maven.apache.org/maven2"
# Hadoop 3.4.2 declares these S3A dependencies. The Spark distribution
# supplies the matching Hadoop client and the rest of the SQL runtime.
S3A_JARS = (
    (
        "org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar",
        "d2d24e6b715b5656b9d238bf13b6682a07e2004dd36aad74a73aeb854319f4d9",
    ),
    (
        "software/amazon/awssdk/bundle/2.29.52/bundle-2.29.52.jar",
        "62638f33045690c6bc5e496b54b0b2e89a9ad38cbedacdf6e017fea6bc85f55c",
    ),
    (
        "software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.2.1/"
        "analyticsaccelerator-s3-1.2.1.jar",
        "11029552e37408e41e689b20150f4b372e0b4f232de321ccafd0fcf443cdfb5a",
    ),
)


def sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def fetch_jars(directory):
    directory.mkdir(parents=True, exist_ok=True)
    paths = []
    for artifact, digest in S3A_JARS:
        destination = directory / Path(artifact).name
        if not destination.is_file() or sha256(destination) != digest:
            with tempfile.TemporaryDirectory(dir=directory) as incoming:
                downloaded = Path(incoming) / destination.name
                with urlopen(f"{MAVEN_CENTRAL}/{artifact}", timeout=90) as response:
                    with downloaded.open("wb") as output:
                        shutil.copyfileobj(response, output, length=1 << 20)
                if sha256(downloaded) != digest:
                    raise RuntimeError(f"SHA-256 mismatch for Spark dependency {destination.name}")
                downloaded.replace(destination)
        paths.append(str(destination.resolve()))
    return paths


@dataclass
class SparkRuntime:
    session: object
    versions: dict


def prepare(env, stack, names):
    names = SPARK_ENGINES.intersection(names)
    if not names:
        return None

    from pyspark.sql import SparkSession

    java_home = os.environ.get("JAVA_HOME")
    java_bin = Path(java_home) / "bin" / "java" if java_home else shutil.which("java")
    if java_bin is None or not os.access(java_bin, os.X_OK):
        raise RuntimeError("Install OpenJDK 17 and set JAVA_HOME or put java on PATH")
    if version("pyspark") != SPARK_VERSION:
        raise RuntimeError(f"Install the benchmark's pinned PySpark {SPARK_VERSION}")

    scratch = env.run_dir / "spark"
    scratch.mkdir(exist_ok=True)
    builder = (
        SparkSession.builder.appName("Nabedra OLAP comparison")
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.extraJavaOptions", f"-XX:ActiveProcessorCount={len(env.cpus)}")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.local.dir", str(scratch))
        .config("spark.scheduler.mode", "FIFO")
        .config("spark.sql.warehouse.dir", str(scratch / "warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
    )
    if "spark-s3" in names:
        builder.config("spark.jars", ",".join(fetch_jars(env.work_dir / "spark-jars")))

    session = builder.getOrCreate()
    stack.callback(session.stop)
    context = session.sparkContext
    context.setLogLevel("WARN")
    jvm = context._jvm
    if jvm.java.lang.System.getProperty("java.specification.version") != "17":
        raise RuntimeError("The benchmark requires an OpenJDK 17 JVM")
    actual_spark = session.version
    if actual_spark != SPARK_VERSION:
        raise RuntimeError(f"Expected Spark JVM {SPARK_VERSION}, got {actual_spark}")
    actual_hadoop = jvm.org.apache.hadoop.util.VersionInfo.getVersion()
    if actual_hadoop != HADOOP_VERSION:
        raise RuntimeError(f"Expected Spark Hadoop {HADOOP_VERSION}, got {actual_hadoop}")
    if context.master != "local[*]" or context.defaultParallelism != len(env.cpus):
        raise RuntimeError("Spark local[*] did not adopt the benchmark CPU budget")

    versions = {
        "spark": actual_spark,
        "py4j": version("py4j"),
        "hadoop": actual_hadoop,
        "hadoop_native": jvm.org.apache.hadoop.util.NativeCodeLoader.isNativeCodeLoaded(),
        "java": jvm.java.lang.System.getProperty("java.runtime.version"),
        "java_vendor": jvm.java.lang.System.getProperty("java.vendor"),
        "master": context.master,
        "scheduler": "FIFO",
        "source_binding": "shared schema and uncached global temporary view per dataset",
        "driver_heap_bytes": jvm.java.lang.Runtime.getRuntime().maxMemory(),
        "task_parallelism": context.defaultParallelism,
    }
    if "spark-s3" in names:
        settings = context._jsc.hadoopConfiguration()
        settings.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        settings.set("fs.s3a.endpoint", env.s3_endpoint)
        settings.set("fs.s3a.endpoint.region", "us-east-1")
        settings.setBoolean("fs.s3a.path.style.access", True)
        settings.setBoolean("fs.s3a.connection.ssl.enabled", urlsplit(env.s3_endpoint).scheme == "https")
        settings.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        settings.set("fs.s3a.access.key", env.s3_access_key)
        settings.set("fs.s3a.secret.key", env.s3_secret_key)
        versions.update(
            hadoop_aws=HADOOP_VERSION,
            aws_sdk=AWS_SDK_VERSION,
            s3_analytics_accelerator=ACCELERATOR_VERSION,
        )
    return SparkRuntime(session, versions)


class SparkEngine:
    def __init__(self, runtime, parquet_path, stack):
        self.runtime = runtime
        self.versions = runtime.versions
        schema = ", ".join(f"{name} " + ("BIGINT" if name in INT_COLUMNS else
                                       "DOUBLE" if name == "amount" else "STRING")
                           for name in COLUMNS)
        started = time.perf_counter()
        runtime.session.read.schema(schema).parquet(parquet_path).createGlobalTempView("events")
        self.source_prepare_seconds = time.perf_counter() - started
        stack.callback(runtime.session.catalog.dropGlobalTempView, "events")
        self.source = "global_temp.events"

    def client(self, stack):
        # Independent SQL sessions in one application use the same local
        # executor, a metadata-only view, and Spark's default FIFO scheduler.
        session = self.runtime.session.newSession()

        def execute(query_name, key):
            rows = session.sql(query_sql(query_name, self.source, key)).collect()
            return [tuple(row) for row in rows]

        return execute

    def ingest(self):
        # The dataset is read directly as Parquet.
        return None


def open_engine(name, env, dataset, stack, prepared=None):
    if name not in SPARK_ENGINES:
        raise ValueError(f"Unknown Spark benchmark engine {name}")
    runtime = prepared if prepared is not None else prepare(env, stack, (name,))
    # The dedicated directory/prefix contains only the fixture Parquet files.
    # A wildcard would make Spark log a missing-stream-metadata stack trace
    # per query when its batch reader probes the unresolved wildcard as a path.
    if name == "spark-s3":
        path = f"s3a://{env.bucket}/{dataset.s3_prefix}"
    else:
        path = str(dataset.directory.resolve())
    return SparkEngine(runtime, path, stack)
