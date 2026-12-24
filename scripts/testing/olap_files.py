"""Files in, results kept and tables out, against DuckDB and with the server killed after each write to the bucket.

    python scripts/testing/olap_files.py --binary target/release/nabedra-db --minio /path/to/minio

read     Files that DuckDB writes, with every compression and type, give the rows that DuckDB reads. Bad rows are
         told by file and line, left out, or kept.
save     The server is killed right after each write of a save() reached the bucket. The table is the old one or the
         new one, and the same job again leaves the new one, once.
load     Files are loaded once each, also when the server is killed in between and when some are added.
export   A table comes out as files that DuckDB reads, and the list has the same files.

Needs duckdb. MinIO and the server run on this machine and are gone at the end.
"""
from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import gzip
import hashlib
import hmac
import http.client
import json
import math
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "orm/python/src"))

from nabedra import Column, Database, Model  # noqa: E402
from nabedra.errors import NabedraError, NotFoundError, ValidationError  # noqa: E402

KEY, SECRET, REGION, TOKEN = "fixture-key", "fixture-secret", "us-east-1", "fixture-token"
ROWS = 20_000


class Bucket:
    """Requests to MinIO, signed as S3 wants them."""

    def __init__(self, endpoint: str) -> None:
        self.host = urllib.parse.urlsplit(endpoint).netloc

    def call(self, method: str, path: str, query: str = "", body: bytes = b"") -> bytes:
        now = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        digest = hashlib.sha256(body).hexdigest()
        heads = {"host": self.host, "x-amz-content-sha256": digest, "x-amz-date": now}
        names = ";".join(sorted(heads))
        lines = [method, path, query, *(f"{name}:{heads[name]}" for name in sorted(heads)), "", names, digest]
        scope = f"{now[:8]}/{REGION}/s3/aws4_request"
        text = "\n".join(["AWS4-HMAC-SHA256", now, scope, hashlib.sha256("\n".join(lines).encode()).hexdigest()])
        key = ("AWS4" + SECRET).encode()
        for part in (now[:8], REGION, "s3", "aws4_request"):
            key = hmac.new(key, part.encode(), hashlib.sha256).digest()
        signature = hmac.new(key, text.encode(), hashlib.sha256).hexdigest()
        heads["authorization"] = f"AWS4-HMAC-SHA256 Credential={KEY}/{scope}, SignedHeaders={names}, Signature={signature}"
        connection = http.client.HTTPConnection(self.host, timeout=60)
        connection.request(method, path + ("?" + query if query else ""), body, heads)
        answer = connection.getresponse()
        data = answer.read()
        connection.close()
        assert answer.status < 300, (method, path, answer.status, data[:300])
        return data

    def put(self, key: str, body: bytes) -> None:
        self.call("PUT", f"/outside/{key}", body=body)

    def list(self, prefix: str) -> list[str]:
        text = self.call("GET", "/outside", "list-type=2&prefix=" + urllib.parse.quote(prefix, safe="")).decode()
        return [urllib.parse.unquote(key) for key in re.findall(r"<Key>([^<]*)</Key>", text)]


class Proxy:
    """Stands between the server and the bucket. `after` sees each request that was answered, and can keep the answer.
    The answers to the requests that `slow` names wait as long as it names them."""

    def __init__(self, port: int, to: str = "127.0.0.1", listen: str = "127.0.0.1") -> None:
        self.to = to, port
        self.after: Callable[[str, str], bool] | None = None
        self.slow: Callable[[str, str], bool] = lambda method, target: False
        ready = threading.Event()

        async def serve() -> None:
            server = await asyncio.start_server(self.one, listen, 0, limit=1 << 20)
            self.port = server.sockets[0].getsockname()[1]
            ready.set()
            await server.serve_forever()

        threading.Thread(target=lambda: asyncio.run(serve()), daemon=True).start()
        ready.wait()

    @staticmethod
    async def head(reader: asyncio.StreamReader) -> tuple[bytes, str, dict[str, str]]:
        raw = await reader.readuntil(b"\r\n\r\n")
        first, *lines = raw.decode("latin1").split("\r\n")
        return raw, first, {name.lower(): value.strip() for name, _, value in (line.partition(":") for line in lines if line)}

    @staticmethod
    async def body(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, heads: dict[str, str]) -> None:
        if "chunked" in heads.get("transfer-encoding", ""):
            size = 1
            while size:
                line = await reader.readline()
                size = int(line.split(b";")[0], 16)
                writer.write(line + await reader.readexactly(size + 2))
        left = int(heads.get("content-length", 0))
        while left:
            data = await reader.read(min(left, 1 << 18))
            if not data:
                raise ConnectionError
            left -= len(data)
            writer.write(data)
            await writer.drain()
        await writer.drain()

    async def one(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        above = None
        try:
            answers, above = await asyncio.open_connection(*self.to, limit=1 << 20)
            while True:
                raw, first, heads = await self.head(reader)
                method, target, _ = first.split(" ")
                if "expect" in heads:
                    writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                    raw = b"\r\n".join(line for line in raw.split(b"\r\n") if not line.lower().startswith(b"expect:"))
                above.write(raw)
                await self.body(reader, above, heads)
                raw, first, heads = await self.head(answers)
                if self.after and self.after(method, target):
                    return
                while self.slow(method, target):
                    await asyncio.sleep(0.02)
                writer.write(raw)
                if method != "HEAD" and first.split(" ")[1] not in ("204", "304"):
                    await self.body(answers, writer, heads)
        except (ConnectionError, asyncio.IncompleteReadError, OSError):
            pass
        finally:
            for side in (writer, above):
                if side:
                    side.close()


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


class Lab:
    """MinIO, the proxy and a server that may use s3://outside/raw and s3://outside/out."""

    def __init__(self, options: argparse.Namespace, folder: Path) -> None:
        self.binary, self.folder = options.binary.resolve(), folder
        for bucket in ("database", "outside"):
            (folder / "store" / bucket).mkdir(parents=True)
        port = free_port()
        self.log = open(folder / "server.log", "a")
        self.minio = subprocess.Popen(
            [str(options.minio.resolve()), "server", str(folder / "store"), "--address", f"127.0.0.1:{port}", "--quiet"],
            env={"PATH": os.defpath, "HOME": str(folder), "MINIO_ROOT_USER": KEY, "MINIO_ROOT_PASSWORD": SECRET},
            stdout=self.log, stderr=self.log)
        self.wait(f"http://127.0.0.1:{port}/minio/health/cluster", self.minio)
        self.bucket, self.proxy = Bucket(f"http://127.0.0.1:{port}"), Proxy(port)
        self.start()

    @staticmethod
    def wait(url: str, process: subprocess.Popen[bytes]) -> None:
        for _ in range(1200):
            assert process.poll() is None, f"{process.args} ended"
            try:
                with urllib.request.urlopen(url, timeout=2):
                    return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("not ready: " + url)

    def start(self) -> Database:
        port = free_port()
        env = {"PATH": os.defpath, "HOME": str(self.folder), "AWS_ACCESS_KEY_ID": KEY, "AWS_SECRET_ACCESS_KEY": SECRET,
               "AWS_REGION": REGION, "AWS_EC2_METADATA_DISABLED": "true", "NABEDRA_TOKEN": TOKEN,
               "AWS_ENDPOINT_URL_S3": f"http://127.0.0.1:{self.proxy.port}", "NABEDRA_S3_FORCE_PATH_STYLE": "true",
               "NABEDRA_S3_BUCKET": "database", "NABEDRA_FILES": "s3://outside/raw,s3://outside/out",
               "NABEDRA_TEMP_DIR": str(self.folder)}
        self.server = subprocess.Popen([str(self.binary), "serve", "--cold-start", "--port", str(port)], env=env,
                                       stdout=self.log, stderr=self.log)
        self.wait(f"http://127.0.0.1:{port}/health/ready", self.server)
        self.db = Database(f"http://127.0.0.1:{port}", TOKEN, mode="olap", timeout=120)
        return self.db

    def kill_after(self, number: int) -> None:
        """Kills the server once this write of it, counted from 0, reached the bucket."""
        self.killed = False
        writes = 0

        def after(method: str, target: str) -> bool:
            nonlocal writes
            if method in ("GET", "HEAD") or self.killed:
                return False
            self.killed = writes == number
            writes += 1
            if self.killed:
                self.server.kill()
            return self.killed

        self.proxy.after = after

    def back(self) -> bool:
        """Starts the server again if it was killed."""
        self.proxy.after = None
        if self.killed:
            self.server.wait()
            self.start()
        return self.killed

    def close(self) -> None:
        for process in (self.server, self.minio):
            process.kill()
            process.wait()


class Item(Model, table="items", key="id"):
    id: Column[int]
    v: Column[int]


def like_items(name: str, **options: str) -> type[Model]:
    """The columns of Item in another table."""
    return type("Other", (Model,), {"__annotations__": {"id": Column[int], "v": Column[int]}}, table=name, **options)


LOADED = like_items("loaded", key="id")


def same(value: Any) -> Any:
    """A value in the form in which both sides have it."""
    if isinstance(value, dt.datetime):
        return value.replace(tzinfo=value.tzinfo or dt.timezone.utc).timestamp()
    if isinstance(value, float) and math.isnan(value):
        return "nan"
    if isinstance(value, (list, tuple)):
        return [same(item) for item in value]
    if isinstance(value, dict):
        return [same(item) for item in value.values()]
    if type(value).__name__ in ("Row", "Record"):
        return [same(item) for item in vars(value).values()]
    return value


def equal(rows: list[Any], other: duckdb.DuckDBPyRelation, what: str) -> None:
    names, ours, theirs = other.columns, [same(row) for row in rows], [same(row) for row in other.fetchall()]
    assert list(vars(rows[0])) == names, (what, list(vars(rows[0])), names)
    assert len(ours) == len(theirs), (what, len(ours), len(theirs))
    wrong = [(at, name, a, b) for at, (left, right) in enumerate(zip(ours, theirs))
             for name, a, b in zip(names, left, right) if a != b or type(a) is not type(b)]
    assert not wrong, (what, len(wrong), wrong[:3])


def read(lab: Lab) -> None:
    duck = duckdb.connect()
    duck.execute("SET TimeZone = 'UTC'")
    duck.execute(f"""CREATE TABLE flat AS SELECT range AS id, ['plain', '', 'a,b', 'say "hi"', 'two' || chr(10) || 'lines',
        'ñandú €', 'back\\slash', ' spaces ', '1', NULL][1 + (hash(range) % 10)::BIGINT] AS words,
        CASE WHEN range % 11 > 0 THEN (hash(range, 1) >> 1)::BIGINT - 4611686018427387904 END AS n,
        ((hash(range, 2) % 1000000)::DOUBLE / 7) AS real, range % 3 = 0 AS yes,
        DATE '1900-01-01' + (hash(range, 3) % 90000)::INTEGER AS day,
        TIMESTAMPTZ '2000-01-01' + to_microseconds((hash(range, 4) % 1000000000000000)::BIGINT) AS at FROM range({ROWS})""")
    duck.execute("""CREATE TABLE every AS SELECT *, (n % 1000000)::DECIMAL(12, 2) / 1 AS ratio, n::SMALLINT % 100 AS small,
        words::BLOB AS raw, [words, NULL] AS tags, {'city': words, 'zip': id} AS place
        FROM (SELECT * REPLACE (n % 30000 AS n, CASE WHEN words SIMILAR TO '[a-z ]*' THEN words END AS words) FROM flat)""")
    folder, made = lab.folder / "files", []
    folder.mkdir()
    for codec in ("uncompressed", "snappy", "gzip", "zstd"):
        made.append((f"{codec}.parquet", "every", f"FORMAT parquet, COMPRESSION {codec}, ROW_GROUP_SIZE 5000", "read_parquet"))
    for codec, end in (("uncompressed", ""), ("gzip", ".gz"), ("zstd", ".zst")):
        made.append((f"flat.csv{end}", "flat", f"FORMAT csv, HEADER, COMPRESSION {codec}", "read_csv"))
        made.append((f"flat.json{end}", "flat", f"FORMAT json, COMPRESSION {codec}", "read_json"))
    for name, table, how, function in made:
        path = folder / name
        duck.execute(f"COPY {table} TO '{path}' ({how})")
        lab.bucket.put(f"raw/{name}", path.read_bytes())
        equal(lab.db.read(f"s3://outside/raw/{name}").collect(), duck.sql(f"SELECT * FROM {function}('{path}')"), name)
    for name, columns, low in (("a", "id, words, n", 0), ("b", "n, id", 5_000), ("c", "yes, id, words", 10_000)):
        path = folder / f"several-{name}.csv"
        duck.execute(f"COPY (SELECT {columns} FROM flat WHERE id BETWEEN {low} AND {low + 4_999}) TO '{path}' (HEADER)")
        lab.bucket.put(f"raw/several/{name}.csv", path.read_bytes())
    equal(lab.db.read("s3://outside/raw/several/*.csv").collect(),
          duck.sql(f"SELECT * FROM read_csv('{folder}/several-*.csv', union_by_name = true)"), "missing and more columns")
    lines = [f"{n},{n * 2}" for n in range(ROWS)]
    bad = {997 * n: text for n, text in enumerate(("1,x", "1,2,3", "5,99999999999999999999", "9", "y,1", "7,true", "1.5,2", "3,1e40", "a", "z,z"), 1)}
    for at, text in bad.items():
        lines[at] = text
    for end, pack in (("", bytes), (".gz", gzip.compress)):
        path = f"s3://outside/raw/bad.csv{end}"
        lab.bucket.put(f"raw/bad.csv{end}", pack(("id,v\n" + "\n".join(lines)).encode()))
        try:
            lab.db.read(path, Item).collect()
            raise AssertionError("a bad row was read")
        except ValidationError as error:
            assert f"bad.csv{end}, line {min(bad) + 2}:" in str(error), error
        left = lab.db.read(path, Item, bad_rows="skip").collect()
        assert [(row.id, row.v) for row in left] == [(n, n * 2) for n in range(ROWS) if n not in bad]
        kept = [row.bad_row for row in lab.db.read(path, Item, bad_rows="keep").collect() if row.bad_row is not None]
        assert kept == [f"{path}:{at + 2}: {text}" for at, text in bad.items()], kept
    print(f"read: {len(made)} files of {ROWS} rows and 3 with other columns equal, 10 bad rows found by their lines")


def fill(lab: Lab) -> None:
    table = lab.db.create_table(Item)
    for low in range(0, ROWS, 10_000):
        table.insert_many([Item(id=n, v=n) for n in range(low, low + 10_000)])


def content(lab: Lab, name: str) -> dict[int, int] | None:
    try:
        return {row.id: row.v for row in lab.db.table(like_items(name)).collect()}
    except NotFoundError:
        return None


def save(lab: Lab) -> None:
    fill(lab)
    lab.db.create_table(like_items("keyed", key="id"))
    tables: dict[str, dict[int, int]] = {"keyed": {}}
    seen, job = {}, 0
    for mode in ("create", "append", "replace", "merge"):
        for step in range(100):
            job += 1
            name = f"made{job}" if mode == "create" else "keyed"
            old, low, more = tables.get(name), job * 137 % 10_000, job * 100_000 if mode == "append" else 0
            added = {n + more: n * job for n in range(low, low + 5_000)}
            new = {**(old or {}), **added} if mode in ("append", "merge") else added

            def run() -> int:
                rows = lab.db.table(Item).where(Item.id >= low, Item.id < low + 5_000)
                return rows.select(id=Item.id + more, v=Item.v * job).save(name, mode, job=f"job{job}")

            lab.kill_after(step)
            try:
                run()
            except NabedraError:
                pass
            killed = lab.back()
            now = content(lab, name)
            assert now in ((old, new) if killed else (new,)), (mode, step, len(now or {}))
            seen[mode, "new" if now == new else "old"] = seen.get((mode, "new" if now == new else "old"), 0) + 1
            for _ in range(2):
                assert run() == 5_000
            assert content(lab, name) == new, (mode, step)
            tables[name] = new
            if not killed:
                break
        assert seen.get((mode, "old")) and seen.get((mode, "new")), "it was never killed before or after the commit"
    print("save: killed after each write of each mode. What the table was then:", seen)


def load(lab: Lab) -> None:
    lab.db.create_table(LOADED)

    def put(low: int, high: int) -> None:
        for n in range(low, high):
            text = "id,v\n" + "".join(f"{row},{row * 3}\n" for row in range(n * 50, n * 50 + 50))
            lab.bucket.put(f"raw/load/{n:04}.csv.gz", gzip.compress(text.encode()))

    path, files, kills = "s3://outside/raw/load/*.csv.gz", 0, 0
    for step in range(100):
        put(files, files + 40)
        files += 40
        lab.kill_after(step)
        try:
            lab.db.table(LOADED).load(path)
        except NabedraError:
            pass
        killed = lab.back()
        kills += killed
        lab.db.table(LOADED).load(path)
        again = lab.db.table(LOADED).load(path)
        assert (again.files, again.rows) == (0, 0), again
        assert content(lab, "loaded") == {n: n * 3 for n in range(files * 50)}, step
        if not killed:
            break
    print(f"load: {files} files once each, with {kills} kills")


def export(lab: Lab) -> None:
    fill(lab)
    table = lab.db.table(Item)
    table.delete(5)
    assert table.export("s3://outside/out/items") == ROWS - 1
    keys = lab.bucket.list("out/items/")
    log = next(key for key in keys if key.endswith("_delta_log/00000000000000000000.json"))
    actions = [json.loads(line) for line in lab.bucket.call("GET", f"/outside/{log}").splitlines()]
    listed = sorted("out/items/" + action["add"]["path"] for action in actions if "add" in action)
    assert listed == sorted(key for key in keys if key.endswith(".parquet")), (listed, keys)
    for n, key in enumerate(listed):
        (lab.folder / f"out{n}.parquet").write_bytes(lab.bucket.call("GET", f"/outside/{key}"))
    rows = duckdb.sql(f"SELECT id, v FROM read_parquet('{lab.folder}/out*.parquet') ORDER BY id").fetchall()
    assert rows == [(n, n) for n in range(ROWS) if n != 5]
    print(f"export: {len(rows)} rows in {len(listed)} files, as the list says")


CHECKS = {"read": read, "save": save, "load": load, "export": export}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("checks", nargs="*", choices=[*CHECKS, []], help="all of them by default")
    parser.add_argument("--binary", type=Path, required=True, help="nabedra-db with the features olap and s3")
    parser.add_argument("--minio", type=Path, required=True, help="the program of MinIO")
    options = parser.parse_args()
    for name in options.checks or CHECKS:
        with tempfile.TemporaryDirectory(prefix="olap-files-") as folder:
            lab = Lab(options, Path(folder))
            try:
                CHECKS[name](lab)
            finally:
                lab.close()


if __name__ == "__main__":
    main()
