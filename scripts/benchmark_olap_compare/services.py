"""Run the local object store and standalone Nabedra."""

from contextlib import closing
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import time
import uuid
from urllib.error import URLError
from urllib.request import ProxyHandler, build_opener

from .workload import COLUMNS, INT_COLUMNS, RESULT_COLUMNS


RUSTFS_VERSION = "1.0.7"
RUSTFS_IMAGE = "rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774"
REGION = "us-east-1"
INSERT_BATCH_ROWS = 10_000
HTTP_TIMEOUT = 30


@dataclass(frozen=True)
class Environment:
    cpus: tuple[int, ...]
    work_dir: Path
    run_dir: Path
    s3_endpoint: str
    s3_access_key: str = field(repr=False)
    s3_secret_key: str = field(repr=False)
    bucket: str = "olap-compare"


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def until_ready(check, message, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.25)
    raise RuntimeError(message)


def environment(cpus, work_dir, run_dir):
    return Environment(tuple(cpus), work_dir, run_dir, f"http://127.0.0.1:{free_port()}",
                       "bench-" + secrets.token_hex(8), secrets.token_urlsafe(30))


def open_s3(env, stack):
    import boto3
    from botocore.config import Config
    from botocore.exceptions import BotoCoreError, ClientError

    name = "olap-compare-store-" + uuid.uuid4().hex[:12]
    storage_dir = env.run_dir / "object-store"
    logs_dir = env.run_dir / "object-store-logs"
    for directory in (storage_dir, logs_dir):
        directory.mkdir()
    subprocess.run([
        "docker", "run", "--rm", "-d", "--name", name, "--network", "host",
        "--cpuset-cpus", ",".join(map(str, env.cpus)), "--user", f"{os.getuid()}:{os.getgid()}",
        "--platform", "linux/amd64", "--mount", f"type=bind,source={storage_dir},target=/data",
        "--mount", f"type=bind,source={logs_dir},target=/logs",
        "-e", "RUSTFS_ADDRESS=" + env.s3_endpoint.removeprefix("http://"),
        "-e", "RUSTFS_CONSOLE_ENABLE=false",
        "-e", "RUSTFS_REGION=" + REGION,
        "-e", "RUSTFS_ACCESS_KEY", "-e", "RUSTFS_SECRET_KEY", RUSTFS_IMAGE,
    ], env=dict(os.environ, RUSTFS_ACCESS_KEY=env.s3_access_key, RUSTFS_SECRET_KEY=env.s3_secret_key),
       check=True, capture_output=True, timeout=300)
    stack.callback(subprocess.run, ["docker", "rm", "-f", name], capture_output=True, timeout=30)

    client = boto3.session.Session().client(
        "s3", endpoint_url=env.s3_endpoint, region_name=REGION,
        aws_access_key_id=env.s3_access_key, aws_secret_access_key=env.s3_secret_key,
        config=Config(connect_timeout=3, read_timeout=HTTP_TIMEOUT, max_pool_connections=64,
                      retries={"total_max_attempts": 1}, s3={"addressing_style": "path"},
                      request_checksum_calculation="when_required",
                      response_checksum_validation="when_required",
                      proxies={}),
    )
    stack.callback(client.close)

    def reachable():
        try:
            client.list_buckets()
        except (BotoCoreError, ClientError):
            return False
        return True

    until_ready(reachable, "local RustFS did not accept signed S3 requests")
    client.create_bucket(Bucket=env.bucket)
    return client


def check_conditions(s3, bucket):
    """Verify the local store enforces both conditional PUT forms used by Nabedra."""
    from botocore.exceptions import ClientError

    key = "preflight/conditional-write"
    target = dict(Bucket=bucket, Key=key)
    original = s3.put_object(**target, Body=b"first", IfNoneMatch="*")["ETag"]
    for condition in ({"IfNoneMatch": "*"}, {"IfMatch": '"invalid"'}):
        try:
            s3.put_object(**target, Body=b"invalid", **condition)
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
        else:
            raise RuntimeError(f"local S3 accepted a PUT with a false {next(iter(condition))} condition")
    replacement = s3.put_object(**target, Body=b"second", IfMatch=original)["ETag"]
    response = s3.get_object(**target)
    with closing(response["Body"]) as body:
        if replacement == original or response["ETag"] != replacement or body.read() != b"second":
            raise RuntimeError("local S3 conditional replacement failed read-back")
    s3.delete_object(**target)


def upload(s3, bucket, dataset):
    started = time.perf_counter()
    for path in dataset.paths:
        with path.open("rb") as stream:
            s3.put_object(Bucket=bucket, Key=f"{dataset.s3_prefix}/{path.name}", Body=stream)
    elapsed = time.perf_counter() - started
    for path in dataset.paths:
        remote = s3.head_object(Bucket=bucket, Key=f"{dataset.s3_prefix}/{path.name}")
        if remote["ContentLength"] != path.stat().st_size:
            raise ValueError("uploaded object size mismatch")
    return elapsed


def _terminate(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=12)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
    if process.stdout is not None:
        process.stdout.close()


def start_nabedra(env, binary, stack, rows, task_memory_mib):
    from nabedra import Database
    from nabedra.errors import NabedraError

    directory = env.run_dir / f"nabedra-{rows}-{task_memory_mib}"
    prefix = directory.name + "/"
    directory.mkdir(mode=0o700)
    diagnostics = stack.enter_context((directory / "diagnostics.log").open("wb"))
    token = secrets.token_urlsafe(32)
    port = free_port()
    url = f"http://127.0.0.1:{port}"
    arguments = [
        str(binary), "serve", "--host", "127.0.0.1", "--port", str(port),
        "--workers", str(len(env.cpus)),
    ]
    if task_memory_mib != 512:
        resources = directory / "resources.json"
        resources.write_text(json.dumps({
            "max_threads": len(env.cpus), "memory_limit_bytes": 8 << 30,
            "task_memory_limit_bytes": task_memory_mib << 20, "control_memory_reserve_bytes": 256 << 20,
        }))
        arguments.extend(("--resources-config", str(resources)))

    # Use a clean environment with local-only credentials and no AWS profile.
    process = subprocess.Popen(arguments, env={
        "PATH": os.defpath,
        "AWS_CONFIG_FILE": os.devnull,
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_REGION": REGION,
        "AWS_ACCESS_KEY_ID": env.s3_access_key,
        "AWS_SECRET_ACCESS_KEY": env.s3_secret_key,
        "AWS_ENDPOINT_URL_S3": env.s3_endpoint,
        "NABEDRA_S3_FORCE_PATH_STYLE": "true",
        "NABEDRA_S3_BUCKET": env.bucket,
        "NABEDRA_S3_PREFIX": prefix,
        "NABEDRA_TOKEN": token,
    }, stdout=diagnostics, stderr=diagnostics)
    stack.callback(_terminate, process)
    opener = build_opener(ProxyHandler({}))

    def ready():
        if process.poll() is not None:
            raise RuntimeError(f"Nabedra serve exited at startup with status {process.returncode}")
        try:
            with opener.open(url + "/health/ready", timeout=2) as response:
                return response.status == 200
        except (URLError, TimeoutError):
            return False

    until_ready(ready, "Nabedra serve did not become ready against the local S3 endpoint")
    probes = 0
    last_error = None
    with Database(url, token=token, mode="olap", timeout=3) as database:
        def queryable():
            nonlocal probes, last_error
            probes += 1
            try:
                return database.tables() == []
            except NabedraError as error:
                last_error = type(error).__name__
                return False

        try:
            until_ready(queryable, "Nabedra empty catalog did not become queryable")
        except RuntimeError as error:
            raise RuntimeError(f"{error} ({probes} read-only probes; last error {last_error})") from None
    return url, token, probes


class NabedraEngine:
    def __init__(self, url, token, dataset, versions):
        from nabedra import Query

        self.url, self.token, self.dataset = url, token, dataset
        self.versions = versions
        self.supports_aggregates = hasattr(Query, "aggregate") and hasattr(Query, "group_by")

    def _database(self):
        from nabedra import Database

        return Database(self.url, token=self.token, mode="olap", timeout=HTTP_TIMEOUT)

    def ingest(self):
        import pyarrow.parquet as pq

        schema = {name: int if name in INT_COLUMNS else float if name == "amount" else str
                  for name in COLUMNS}
        inserted = 0
        with self._database() as database:
            started = time.perf_counter()
            try:
                table = database.create_table(self.dataset.s3_prefix, schema, key="id")
            except Exception as error:
                raise RuntimeError(f"table creation failed: {type(error).__name__}: {error}") from None
            for path in self.dataset.paths:
                for batch in pq.ParquetFile(path).iter_batches(batch_size=INSERT_BATCH_ROWS):
                    try:
                        confirmed = table.insert_many(batch.to_pylist())
                    except Exception as error:
                        raise RuntimeError(f"ingest stopped after {inserted:,} acknowledged rows: "
                                           f"{type(error).__name__}: {error}") from None
                    if confirmed != batch.num_rows:
                        raise ValueError("Nabedra inserted the wrong number of rows")
                    inserted += confirmed
            elapsed = time.perf_counter() - started
            if table.query().count() != self.dataset.rows:
                raise ValueError("Nabedra ingest verification count mismatch")
            return {"seconds": elapsed, "boundary": "ORM create + read/decode local Parquet + acknowledged inserts",
                    "batch_rows": INSERT_BATCH_ROWS}

    def client(self, stack):
        database = stack.enter_context(self._database())
        table = database.table(self.dataset.s3_prefix)
        return lambda name, key: _nabedra_query(table, name, key)


def _nabedra_query(table, name, key):
    columns = RESULT_COLUMNS[name]
    if name == "point_lookup":
        row = table.get(key)
        return [tuple(row[col] for col in columns)] if row is not None else []
    if name == "filter_count":
        return [(table.where(country="US", status="paid").count(),)]
    if name == "filter_top_n":
        rows = table.where(country="US").select(*columns).order_by("id", desc=True).limit(20).collect()
    elif name == "filter_projection":
        rows = table.where(projection_bucket=0).select(*columns).collect()
    elif name == "grouped_aggregates":
        from nabedra import agg

        rows = (table.where(status="paid").group_by("country", "device")
                .aggregate(order_count=agg.count(), total_amount=agg.sum("amount"),
                           avg_amount=agg.avg("amount"), min_quantity=agg.min("quantity"),
                           max_quantity=agg.max("quantity")).collect())
    else:
        raise KeyError(name)
    return [tuple(row[col] for col in columns) for row in rows]
