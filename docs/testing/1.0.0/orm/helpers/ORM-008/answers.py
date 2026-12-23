"""A local HTTP server that gives prepared answers, one list for each right program.

The same list serves the Python and the TypeScript version of a program. The answers are what a
server answers for these tables: a column that can be empty comes with "?" and has an empty value
in at least one row.
"""
from __future__ import annotations

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = 18608


def table(*columns):
    return list(columns)


ORDERS = table(("id", "text"), ("customer_id", "text"), ("country", "text"), ("price", "decimal(12,2)"),
               ("quantity", "int"), ("day", "date"), ("paid_at", "timestamp?"), ("note", "text?"),
               ("express", "bool"), ("weight", "float"), ("tags", "list(text)"),
               ("address", "record{city: text, zip: text?}?"))
CUSTOMERS = table(("id", "text"), ("name", "text"), ("country", "text"), ("joined", "date"), ("vip", "bool"),
                  ("score", "float?"))
PRODUCTS = table(("sku", "int"), ("title", "text"), ("price", "decimal(18,4)"), ("stock", "int"))
EVENTS = table(("id", "int"), ("user_id", "text"), ("kind", "text"), ("at", "timestamp"), ("payload", "bytes"),
               ("ms", "int"))
TABLES = {
    "orders": ("00000000-0000-4000-8000-000000000001", ORDERS, "id"),
    "customers": ("00000000-0000-4000-8000-000000000002", CUSTOMERS, "id"),
    "products": ("00000000-0000-4000-8000-000000000003", PRODUCTS, "sku"),
    "events": ("00000000-0000-4000-8000-000000000004", EVENTS, "id"),
    "daily": ("00000000-0000-4000-8000-000000000005", [("day", "date")], None),
}

PAID = "2026-12-01T10:00:00.000000Z"
O1 = ("o1", "c1", "ES", "25.00", 2, "2026-12-01", PAID, "gift", True, 1.5, ["a", "b"],
      {"city": "Madrid", "zip": "28001"})
O2 = ("o2", "c2", "PT", "20.00", 1, "2026-12-02", None, None, False, 2.0, [], None)
O3 = ("o3", "c1", "PT", "30.00", 3, "2026-12-03", None, None, True, 0.5, ["a"], {"city": "Porto", "zip": None})
O4 = O2[:6] + (None, "call first") + O2[8:]
O5 = O1[:7] + (None,) + O1[8:]
C1 = ("c1", "Ana", "ES", "2025-01-05", True, 0.9)
C2 = ("c2", "Bo", "PT", "2025-02-10", False, None)
P1 = (1, "Pen", "1.5000", 10)
E1 = (1, "c1", "click", PAID, "aGk=", 12)


def rows(columns, *values):
    """A part of a result, by column."""
    return ("query.collect", {
        "columns": [[name, kind] for name, kind in columns],
        "values": [[row[at] for row in values] for at in range(len(columns))],
        "next": None,
    })


def cols(text, *values):
    return rows([tuple(each.split(":", 1)) for each in text.split()], *values)


def get(columns, row):
    return ("table.get", None if row is None else {name: value for (name, _), value in zip(columns, row)})


def count(n):
    return ("query.count", n)


ANSWERS = {
    "r01": [rows(ORDERS, O1, O2, O3)],
    "r02": [rows(ORDERS, O1, O3)],
    "r03": [rows(ORDERS, O1, O2, O3)],
    "r04": [rows(ORDERS, O1, O2)],
    "r05": [rows(ORDERS, O1, O2, O3)],
    "r06": [rows(ORDERS, O1), rows(ORDERS)],
    "r07": [get(ORDERS, O1), get(ORDERS, None)],
    "r08": [count(2)],
    "r09": [],
    "r10": [("table.update", True), ("table.upsert", None), ("table.delete", True)],
    "r11": [rows(PRODUCTS, P1)],
    "r12": [rows(ORDERS, O1, O2, O3)],
    "r13": [rows(ORDERS, O1, O3)],
    "r14": [rows(ORDERS, O2, O4, O5)],
    "r15": [rows(CUSTOMERS, C1, C2)],
    "r16": [get(PRODUCTS, P1)],
    "r17": [rows(EVENTS, E1)],
    "r18": [cols("country:text", ("ES",), ("PT",))],
    "r19": [cols("country:text revenue:decimal(22,2) orders:int", ("ES", "25.00", 1), ("PT", "50.00", 2))],
    "r20": [cols("country:text revenue:decimal(22,2) orders:int", ("ES", "25.00", 1), ("PT", "50.00", 2))],
    "r21": [cols("country:text mean:decimal(16,6) mean_quantity:float lowest:decimal(12,2) latest:date units:int "
                 "heaviest:float buyers:int", ("ES", "25.000000", 2.0, "25.00", "2026-12-01", 2, 1.5, 1))],
    "r22": [cols("revenue:decimal(22,2) latest:date? orders:int", ("25.00", "2026-12-01", 1)),
            cols("revenue:decimal(22,2) latest:date? orders:int", ("0.00", None, 0))],
    "r23": [cols("id:text total:decimal(33,2) heavy:bool unit:decimal(33,23) double:int half:float whole:int "
                 "grams:float", ("o1", "50.00", True, "12.5", 4, 1.0, 1, 1500.75))],
    "r24": [cols("month:date year:int weekday:int due:date end:date label:text",
                 ("2026-12-01", 2026, 2, "2026-12-08", "2026-12-31", "2026-12"))],
    "r25": [cols("loud:text size:int start:text spanish:bool parts:list(text)", ("ES", 2, "o", True, ["o1"]))],
    "r26": [cols("note:text unpaid:bool", ("gift", False), ("none", True))],
    "r27": [cols("size:text rush:int?", ("big", 1), ("small", None))],
    "r28": [cols("text:text real:float cents:int exact:decimal(12,2) number:int? moment:timestamp",
                 ("2", 2.0, 25, "2.00", None, PAID), ("1", 1.0, 20, "1.00", 7, PAID))],
    "r29": [cols("most:int least_weight:float code:text", (2, 1.0, "ES-o1"))],
    "r30": [rows(ORDERS + [("total", "decimal(33,2)")], O1 + ("50.00",), O2 + ("20.00",))],
    "r31": [cols("country:text revenue:decimal(22,2)", ("PT", "50.00"))],
    "r32": [cols("country:text revenue:decimal(22,2)", ("PT", "50.00"))],
    "r33": [cols("month:date country:text place:int", ("2026-12-01", "PT", 1))],
    "r34": [cols("id:text before:decimal(12,2)? running:decimal(22,2) week:decimal(22,2) share:decimal(35,6)",
                 ("o1", None, "25.00", "25.00", "1.000000"), ("o3", "20.00", "50.00", "50.00", "0.600000"))],
    "r35": [cols("id:text number:int dense:int bucket:int", ("o1", 1, 2, 1))],
    "r36": [rows(ORDERS, O1, O3)],
    "r37": [cols("name:text price:decimal(12,2)", ("Ana", "25.00"))],
    "r38": [cols("name:text price:decimal(12,2)", ("Ana", "25.00"))],
    "r39": [cols("order:text name:text?", ("o1", "Ana"), ("o9", None))],
    "r40": [cols("order:text name:text", ("o1", "Ana"), ("o9", "unknown"))],
    "r41": [cols("order:text? price:decimal(12,2)? name:text", ("o1", "25.00", "Ana"), (None, None, "Zed"))],
    "r42": [cols("order:text? name:text?", ("o1", "Ana"), ("o9", None), (None, "Zed"))],
    "r43": [rows(ORDERS, O1, O2, O3)],
    "r44": [rows(ORDERS, O1)],
    "r45": [cols("country:text order:text name:text", ("ES", "o1", "Ana"))],
    "r46": [cols("name:text revenue:decimal(22,2) last:date", ("Ana", "55.00", "2026-12-03"))],
    "r47": [cols("name:text title:text price:decimal(18,4)", ("Ana", "Pen", "1.5000"))],
    "r48": [cols("first:text second:text", ("o1", "o3"))],
    "r49": [rows(ORDERS, O1, O2)],
    "r50": [rows(ORDERS[:10] + [("tags", "text"), ORDERS[11]], O1[:10] + ("a",) + O1[11:])],
    "r51": [cols("tags:text orders:int", ("a", 2), ("b", 1))],
    "r52": [rows(ORDERS, O1, O2)],
    "r53": [rows([(name, kind.rstrip("?") + "?") for name, kind in ORDERS] + [("bad_row", "text?")],
                 O1 + (None,), (None,) * 12 + ("x,y",))],
    "r54": [("table.load", {"files": 1, "rows": 3, "bad_rows": 0}), ("query.save", {"rows": 3})],
    "r55": [("query.explain", "scan orders"), rows(ORDERS, O1, O2)],
    "r56": [("query.save", {"rows": 2})],
    "r57": [],
    "r58": [cols("id:text waited:int later:timestamp? soon:date",
                 ("o1", 30, PAID, "2026-12-08"), ("o2", 29, None, "2026-12-09"))],
    "r59": [cols("country:text typical:decimal(12,2) spread:float? wide:float? tied:float? customers:int some:bool "
                 "every:bool cheapest:text dearest:text ids:list(text)",
                 ("ES", "25.00", None, None, None, 1, True, True, "o1", "o1", ["o1"]),
                 ("PT", "20.00", 0.75, 2.0, -1.0, 2, True, False, "o2", "o3", ["o2", "o3"]))],
    "r60": [cols("country:text revenue:decimal(22,2)", ("ES", "25.00")), count(2),
            cols("country:text revenue:decimal(22,2)"), count(2)],
}
_used: dict[str, int] = {}
_lock = threading.Lock()
problems: list[str] = []


def describe(name):
    table_id, columns, key = TABLES[name]
    return {"id": table_id, "name": name, "columns": [list(each) for each in columns], "key": key, "format": "parquet"}


def answer(program: str, run: str, operation: str, payload: dict):
    if operation == "table.describe":
        return describe(payload["name"])
    if operation == "table.create":
        return {**describe(payload["name"]), "columns": payload["columns"], "key": payload["key"]}
    if operation == "table.insert_many":
        return len(payload["values"][0])
    with _lock:
        at = _used.get(run, 0)
        _used[run] = at + 1
    wanted, data = ANSWERS[program][at]
    if wanted != operation:
        raise LookupError(f"prepared {wanted}, asked {operation}")
    return data


class NotPrepared(Exception):
    pass


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        _, language, program, *_rest = self.path.split("/")
        status = 200
        try:
            if program not in ANSWERS and body["operation"] != "table.describe":
                # A wrong program, run to see that the ORM refuses it. It got as far as asking.
                raise NotPrepared(f"the program was sent to the server as {body['operation']}")
            reply = {"request_id": body["request_id"],
                     "data": answer(program, f"{language}/{program}", body["operation"], body["payload"])}
        except Exception as error:  # noqa: BLE001
            if not isinstance(error, NotPrepared):
                problems.append(f"{language}/{program} {body['operation']}: {error!r}")
            status = 400
            reply = {"request_id": body["request_id"],
                     "error": {"code": "validation_error", "message": repr(error), "outcome": "not_applied"}}
        raw = json.dumps(reply, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def start():
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


if __name__ == "__main__":
    start()
    print(f"listening on {PORT}", file=sys.stderr)
    threading.Event().wait()
