"""A small server on this machine that records each request and gives prepared answers."""
from __future__ import annotations

from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sys
from threading import Thread
from typing import Any

from nabedra import Database

TABLE = "12345678-1234-4234-8234-123456789abc"
OTHER = "22345678-1234-4234-8234-123456789abc"
SAMPLES: dict[str, list[Any]] = {
    "text": ["ES", "Añó\n"], "int": [9007199254740993, -1], "float": [1.5, "NaN"], "bool": [True, False],
    "decimal": ["10.00", "-0.05"], "date": ["2026-12-22", "0001-01-01"], "bytes": ["AP8=", ""],
    "timestamp": ["2026-12-22T10:00:00.000001Z", "1969-12-31T23:59:59.000000Z"],
}


class Refuse(Exception):
    """An answer with an error."""

    def __init__(self, status: int, code: str, message: str = "refused", outcome: str = "not_applied") -> None:
        super().__init__(code)
        self.status = status
        self.error = {"code": code, "message": message, "outcome": outcome}


class LocalServer:
    """seen has the operation and payload of each request. answer(operation, payload) gives the data, or raises Refuse."""

    def __init__(self, answer: Callable[[str, Any], Any]) -> None:
        self.answer = answer
        self.seen: list[tuple[str, Any]] = []
        self.databases: list[Database] = []
        server = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                server.seen.append((request["operation"], request["payload"]))
                status, headers = 200, {"Content-Type": "application/json"}
                try:
                    data = server.answer(request["operation"], request["payload"])
                    body = {"request_id": request["request_id"], "data": data}
                except Refuse as refusal:
                    status, body = refusal.status, {"request_id": request["request_id"], "error": refusal.error}
                    data = None
                if isinstance(data, tuple):  # Arrow, and what asks for the next part
                    raw, after = data
                    headers = {"Content-Type": "application/vnd.apache.arrow.stream", **({"X-Nabedra-Next": after} if after else {})}
                else:
                    raw = json.dumps(body).encode()
                self.send_response(status)
                for name, value in {**headers, "Content-Length": str(len(raw))}.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *_: object) -> None:
                pass

        class Server(ThreadingHTTPServer):
            request_queue_size = 128

            def handle_error(self, *asked: Any) -> None:
                if not isinstance(sys.exception(), ConnectionError):  # The program went away, as some have to.
                    super().handle_error(*asked)

        self.http = Server(("127.0.0.1", 0), Handler)
        self.http.daemon_threads = True
        self.thread = Thread(target=self.http.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()

    def database(self, mode: Any = "olap", **options: Any) -> Database:
        made = Database(f"http://127.0.0.1:{self.http.server_port}", "test", mode=mode, **options)
        self.databases.append(made)
        return made

    def close(self) -> None:
        for each in self.databases:
            each.close()
        self.http.shutdown()
        self.http.server_close()
        self.thread.join()


def table(name: str, columns: list[list[str]], key: str | None = "id", table_id: str = TABLE) -> dict[str, Any]:
    return {"id": table_id, "name": name, "columns": columns, "key": key, "format": "parquet"}


def result(columns: list[list[str]], *values: list[Any], after: str | None = None) -> dict[str, Any]:
    return {"columns": columns, "values": list(values), "next": after}


def samples(kind: str) -> list[Any]:
    """Two values of a type as the server writes it. The second one is empty when the type can be."""
    from nabedra._types import parse

    made, empty = parse(kind)
    if made.item is not None:
        inner = samples(made.item[0].wire + ("?" if made.item[1] else ""))
        found: list[Any] = [inner, []]
    elif made.fields:
        parts = {name: samples(each.wire + ("?" if can else "")) for name, each, can in made.fields}
        found = [{name: values[at] for name, values in parts.items()} for at in (0, 1)]
    else:
        found = [100, -1] if made.kind == "int" and made.bits < 64 else SAMPLES[made.kind]
    return [found[0], None] if empty else list(found)
