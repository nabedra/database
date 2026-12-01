"""DuckDB, Polars and ClickHouse adapters for the dashboard benchmark."""

from contextlib import closing
from dataclasses import dataclass, field
import gzip
import hashlib
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
import uuid
from xml.etree import ElementTree

from .services import REGION, free_port
from .workload import COLUMNS, INT_COLUMNS, query_sql


DUCKDB_VERSION = "2.0.1"
POLARS_VERSION = "2.2.0"
CLICKHOUSE_VERSION = "26.8.51.4"
CLICKHOUSE_IMAGE = (
    "clickhouse/clickhouse-server@"
    "sha256:a809e1bbf326ccc5fed77bf5ff3de1dbef3e7c2af9f9fbb3fbdca0a38455adc9"
)
CLICKHOUSE_MODES = ("clickhouse-mergetree", "clickhouse-s3")
HTTPFS_URL = (
    f"https://extensions.duckdb.org/v{DUCKDB_VERSION}/linux_amd64/httpfs.duckdb_extension.gz"
)
HTTPFS_ARCHIVE_SHA256 = "c88a9686336b93d2cde3ef574ad7101f1c7be5396a2af8a6eb53c9cad1db2dc2"
HTTPFS_BINARY_SHA256 = "b66f800b84197768a9cc4d65c293d824c94f37f04b3d640c970d2e79aad8f7b0"
CLICKHOUSE_SCHEMA = ", ".join(
    f"{name} " + ("Int64" if name in INT_COLUMNS else "Float64" if name == "amount" else "String")
    for name in COLUMNS
)
S3_ENV_ACCESS = "OLAP_BENCH_CLICKHOUSE_S3_ACCESS"
S3_ENV_SECRET = "OLAP_BENCH_CLICKHOUSE_S3_SECRET"


def _duckdb_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def _clickhouse_literal(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _redact(message, env):
    for credential in (env.s3_access_key, env.s3_secret_key):
        if credential:
            message = message.replace(credential, "[redacted]")
    return message


def _installed_httpfs(work_dir):
    """Fetch the signed extension for precisely the same engine ABI as the Python wheel."""
    directory = work_dir / f"duckdb-{DUCKDB_VERSION}-linux-amd64"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "httpfs.duckdb_extension"
    if path.is_file() and hashlib.sha256(path.read_bytes()).hexdigest() == HTTPFS_BINARY_SHA256:
        return path

    request = Request(HTTPFS_URL, headers={"User-Agent": "nabedra-olap-benchmark/1"})
    with urlopen(request, timeout=90) as response:
        archive = response.read()
    if hashlib.sha256(archive).hexdigest() != HTTPFS_ARCHIVE_SHA256:
        raise RuntimeError("DuckDB httpfs archive SHA-256 does not match the pinned artifact")
    data = gzip.decompress(archive)
    with tempfile.NamedTemporaryFile(dir=directory, delete=False) as download:
        temporary = Path(download.name)
    try:
        temporary.write_bytes(data)
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)
    return path


class DuckDB:
    def __init__(self, mode, env, dataset, stack, extension):
        import duckdb

        if duckdb.__version__ != DUCKDB_VERSION:
            raise RuntimeError(f"Expected DuckDB {DUCKDB_VERSION}, got {duckdb.__version__}")
        self.versions = {"duckdb": duckdb.__version__}
        self.env = env
        self.database = stack.enter_context(closing(duckdb.connect(
            config={"threads": len(env.cpus), "autoinstall_known_extensions": False}
        )))
        if mode == "duckdb-s3":
            if extension is None:
                extension = _installed_httpfs(env.work_dir)
            self.database.execute(f"LOAD {_duckdb_literal(extension)}")
            endpoint = urlsplit(env.s3_endpoint)
            try:
                for option, value in (
                    ("s3_endpoint", endpoint.netloc),
                    ("s3_region", REGION),
                    ("s3_access_key_id", env.s3_access_key),
                    ("s3_secret_access_key", env.s3_secret_key),
                    ("s3_url_style", "path"),
                    ("s3_use_ssl", endpoint.scheme == "https"),
                ):
                    self.database.execute(f"SET GLOBAL {option} = ?", [value])
            except duckdb.Error as exc:
                raise RuntimeError(_redact(str(exc), env)) from None
            self.versions["duckdb_httpfs_sha256"] = HTTPFS_BINARY_SHA256
            source = _duckdb_literal(dataset.s3_url)
        else:
            source = "[" + ", ".join(_duckdb_literal(path) for path in dataset.paths) + "]"
        self.source = f"read_parquet({source})"

    def ingest(self):
        return None

    def client(self, stack):
        import duckdb

        connection = stack.enter_context(closing(self.database.cursor()))

        def query(name, key):
            try:
                return connection.execute(query_sql(name, self.source, key)).fetchall()
            except duckdb.Error as exc:
                raise RuntimeError(_redact(str(exc), self.env)) from None

        return query


class Polars:
    def __init__(self, env, dataset):
        os.environ["POLARS_MAX_THREADS"] = str(len(env.cpus))
        import polars as pl

        if pl.__version__ != POLARS_VERSION:
            raise RuntimeError(f"Expected Polars {POLARS_VERSION}, got {pl.__version__}")
        if pl.thread_pool_size() != len(env.cpus):
            raise RuntimeError("Polars initialized a thread pool outside the benchmark CPU budget")
        self.versions = {"polars": pl.__version__}
        self.polars = pl
        self.paths = dataset.paths

    def ingest(self):
        return None

    def client(self, stack):
        return self.query

    def query(self, name, key):
        pl = self.polars
        plan = pl.scan_parquet(list(self.paths))
        country_us = pl.col("country") == "US"
        paid = pl.col("status") == "paid"
        if name == "point_lookup":
            plan = plan.filter(pl.col("id") == key).select(*COLUMNS)
        elif name == "filter_count":
            plan = plan.filter(country_us & paid).select(pl.len())
        elif name == "filter_top_n":
            plan = (
                plan.filter(country_us)
                .select("id", "amount", "country", "device")
                .sort("id", descending=True)
                .limit(20)
            )
        elif name == "filter_projection":
            plan = plan.filter(pl.col("projection_bucket") == 0).select(
                "id", "user_id", "device", "amount"
            )
        elif name == "grouped_aggregates":
            plan = plan.filter(paid).group_by("country", "device").agg(
                pl.len(),
                pl.col("amount").sum().alias("amount_sum"),
                pl.col("amount").mean().alias("amount_avg"),
                pl.col("quantity").min().alias("quantity_min"),
                pl.col("quantity").max().alias("quantity_max"),
            )
        else:
            raise ValueError(f"Unknown query {name}")
        return plan.collect().rows()


@dataclass(frozen=True)
class ClickHouseServer:
    port: int
    threads: int
    version: str


def _clickhouse_request(connection, sql, threads, *, rows=True):
    settings = {"wait_end_of_query": 1, "max_threads": threads}
    if rows:
        sql += " FORMAT JSONCompactEachRow"
        settings["output_format_json_quote_64bit_integers"] = 0
    target = "/?" + urlencode(settings)
    try:
        connection.request("POST", target, body=sql.encode())
        with connection.getresponse() as response:
            body = response.read()
            if response.status != 200:
                first_line = body.decode(errors="replace").splitlines()
                detail = first_line[0][:1000] if first_line else response.reason
                raise RuntimeError(f"ClickHouse HTTP {response.status}: {detail}")
    except (OSError, HTTPException):
        connection.close()
        raise
    return [tuple(json.loads(line)) for line in body.splitlines()] if rows else None


def _clickhouse_config(path, env, port):
    config = ElementTree.Element("clickhouse")
    ElementTree.SubElement(config, "listen_host", replace="1").text = "127.0.0.1"
    ElementTree.SubElement(config, "http_port", replace="1").text = str(port)
    ElementTree.SubElement(config, "tcp_port", remove="1")
    ElementTree.SubElement(config, "interserver_http_port", remove="1")
    s3 = ElementTree.SubElement(ElementTree.SubElement(config, "s3"), "dashboard_bench")
    ElementTree.SubElement(s3, "endpoint").text = f"{env.s3_endpoint}/{env.bucket}/"
    ElementTree.SubElement(s3, "region").text = REGION
    ElementTree.SubElement(s3, "access_key_id", from_env=S3_ENV_ACCESS)
    ElementTree.SubElement(s3, "secret_access_key", from_env=S3_ENV_SECRET)
    ElementTree.SubElement(s3, "use_environment_credentials").text = "false"
    ElementTree.ElementTree(config).write(path, encoding="utf-8", xml_declaration=True)


def _start_clickhouse(env, stack):
    port = free_port()
    config = env.run_dir / "clickhouse-benchmark.xml"
    _clickhouse_config(config, env, port)
    container = "nabedra-dashboard-clickhouse-" + uuid.uuid4().hex[:12]
    docker_env = os.environ | {
        S3_ENV_ACCESS: env.s3_access_key,
        S3_ENV_SECRET: env.s3_secret_key,
    }
    stack.callback(
        subprocess.run,
        ["docker", "rm", "-fv", container],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=30,
    )
    start = subprocess.run(
        [
            "docker", "run", "-d", "--name", container, "--platform", "linux/amd64",
            "--network", "host", "--cpuset-cpus", ",".join(map(str, env.cpus)),
            "--ulimit", "nofile=262144:262144",
            "--env", S3_ENV_ACCESS, "--env", S3_ENV_SECRET,
            "--mount", f"type=bind,src={config},dst=/etc/clickhouse-server/config.d/zzz-benchmark.xml,readonly",
            CLICKHOUSE_IMAGE,
        ],
        env=docker_env,
        capture_output=True,
        text=True,
        timeout=600,
    )
    if start.returncode:
        raise RuntimeError(_redact(start.stderr.strip(), env))
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        with closing(HTTPConnection("127.0.0.1", port, timeout=2)) as connection:
            try:
                (version,), = _clickhouse_request(connection, "SELECT version()", len(env.cpus))
            except (OSError, HTTPException, RuntimeError):
                time.sleep(0.2)
                continue
        if version != CLICKHOUSE_VERSION:
            raise RuntimeError(f"Expected ClickHouse {CLICKHOUSE_VERSION}, got {version}")
        return ClickHouseServer(port, len(env.cpus), version)
    logs = subprocess.run(
        ["docker", "logs", "--tail", "25", container], capture_output=True, text=True, timeout=10
    )
    raise RuntimeError("ClickHouse failed readiness check\n" + _redact(logs.stdout + logs.stderr, env))


class ClickHouse:
    def __init__(self, mode, env, dataset, server):
        self.versions = {
            "clickhouse": server.version,
            "clickhouse_image": CLICKHOUSE_IMAGE,
            "clickhouse_client": "Python stdlib http.client (HTTP, JSONCompactEachRow)",
        }
        self.server = server
        self.env = env
        self.dataset = dataset
        self.parquet = (
            f"s3({_clickhouse_literal(dataset.object_http_url)}, "
            f"'Parquet', {_clickhouse_literal(CLICKHOUSE_SCHEMA)})"
        )
        self.table = None if mode == "clickhouse-s3" else f"events_{dataset.rows}_{uuid.uuid4().hex[:8]}"
        self.source = self.table or self.parquet

    def ingest(self):
        if self.table is None:
            return None
        with closing(HTTPConnection("127.0.0.1", self.server.port, timeout=600)) as connection:
            start = time.perf_counter()
            self._request(
                connection,
                f"CREATE TABLE {self.table} ({CLICKHOUSE_SCHEMA}) "
                "ENGINE = MergeTree ORDER BY (id)",
                rows=False,
            )
            self._request(
                connection,
                f"INSERT INTO {self.table} SELECT {', '.join(COLUMNS)} FROM {self.parquet}",
                rows=False,
            )
            seconds = time.perf_counter() - start
            actual = self._request(connection, f"SELECT count(*) FROM {self.table}")
            if actual != [(self.dataset.rows,)]:
                raise RuntimeError(f"ClickHouse MergeTree ingest count mismatch: {actual}")
        return {
            "seconds": seconds,
            "boundary": "CREATE TABLE and synchronous INSERT SELECT from shared S3 Parquet",
        }

    def _request(self, connection, sql, *, rows=True):
        try:
            return _clickhouse_request(connection, sql, self.server.threads, rows=rows)
        except RuntimeError as exc:
            raise RuntimeError(_redact(str(exc), self.env)) from None

    def client(self, stack):
        connection = stack.enter_context(closing(
            HTTPConnection("127.0.0.1", self.server.port, timeout=120)
        ))

        def query(name, key):
            return self._request(connection, query_sql(name, self.source, key))

        return query


@dataclass
class Prepared:
    clickhouse: ClickHouseServer | None = None
    httpfs: Path | None = None
    errors: dict[str, Exception] = field(default_factory=dict)


def prepare(env, stack, names):
    result = Prepared()
    if "duckdb-s3" in names:
        try:
            result.httpfs = _installed_httpfs(env.work_dir)
        except Exception as exc:
            result.errors["duckdb-s3"] = exc
    if any(name in names for name in CLICKHOUSE_MODES):
        try:
            result.clickhouse = _start_clickhouse(env, stack)
        except Exception as exc:
            for name in CLICKHOUSE_MODES:
                result.errors[name] = exc
    return result


def open_engine(name, env, dataset, stack, prepared=None):
    if prepared is None:
        prepared = prepare(env, stack, (name,))
    if name in prepared.errors:
        raise prepared.errors[name]
    if name in ("duckdb-local", "duckdb-s3"):
        return DuckDB(name, env, dataset, stack, prepared.httpfs)
    if name == "polars-local":
        return Polars(env, dataset)
    if name in CLICKHOUSE_MODES:
        return ClickHouse(name, env, dataset, prepared.clickhouse)
    raise ValueError(f"Unknown engine {name}")
