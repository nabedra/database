"""Aggregate queries: builders, client-side checks, wire encoding and result decoding."""
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from nabedra import (
    LimitExceededError, ProtocolError, ValidationError, agg, col,
)
from nabedra.client import _Transport
from nabedra.table import _table_from_descriptor

TABLE_ID = "12345678-1234-4234-8234-123456789abc"
SCHEMA = {"id": "utf8", "country": "utf8", "status": "utf8", "amount": "float64", "quantity": "int64", "paid": "bool"}

# The JSON example of plans/olap-aggregates.md, "Wire contract".
DESIGN_WIRE = {
    "select": None,
    "filter": {"op": "gt", "column": "amount", "value": 0.0},
    "group_by": ["country", "status"],
    "aggregates": [
        {"name": "revenue", "fn": "sum", "column": "amount"},
        {"name": "orders", "fn": "count", "column": None},
        {"name": "avg_amount", "fn": "avg", "column": "amount"},
    ],
    "order_by": {"column": "revenue", "desc": True},
    "limit": 20,
}


class Server:
    """One local HTTP peer that records requests and answers with a fixed reply."""

    def __init__(self):
        self.seen, self.reply = [], (200, None)
        server = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                server.seen.append(request)
                status, result = server.reply
                body = {"request_id": request["request_id"], "data" if status == 200 else "error": result}
                encoded = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, *args):
                pass

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.http.server_port}"

    def close(self):
        self.http.shutdown()
        self.http.server_close()
        self.thread.join()


class AggregateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = Server()

    @classmethod
    def tearDownClass(cls):
        cls.server.close()

    def setUp(self):
        self.server.seen.clear()
        self.server.reply = (200, None)
        transport = _Transport(self.server.url, "test", timeout=5)
        self.orders = _table_from_descriptor(transport, dict(
            id=TABLE_ID, name="orders", schema=SCHEMA, key="id", format="parquet"))

    def reply(self, data, status=200):
        self.server.reply = (status, data)

    def design_query(self):
        return (self.orders.where(col("amount") > 0.0)
                .group_by("country", "status")
                .aggregate(revenue=agg.sum("amount"), orders=agg.count(), avg_amount=agg.avg("amount"))
                .order_by("revenue", desc=True)
                .limit(20))

    def test_wire_matches_the_design_example_in_forward_and_reverse_builder_order(self):
        steps = [
            lambda q: q.where(col("amount") > 0.0),
            lambda q: q.group_by("country", "status"),
            lambda q: q.aggregate(revenue=agg.sum("amount"), orders=agg.count(), avg_amount=agg.avg("amount")),
            lambda q: q.order_by("revenue", desc=True),
            lambda q: q.limit(20),
        ]
        self.reply([])
        for order in (steps, reversed(steps)):
            query = self.orders.query()
            for step in order:
                query = step(query)
            query.collect()
            request = self.server.seen[-1]
            self.assertEqual(request["operation"], "query.collect")
            self.assertEqual(request["payload"], {"table_id": TABLE_ID, "query": DESIGN_WIRE})

    def test_terminal_checks_span_builders_and_send_nothing(self):
        grouped = self.orders.group_by("country")
        aggregated = grouped.aggregate(revenue=agg.sum("amount"))
        invalid = {
            "group_by requires aggregate": grouped,
            "select cannot be combined with aggregate": aggregated.select("country"),
            "Aggregate name 'country' is also a group_by column":
                self.orders.aggregate(country=agg.count()).group_by("country"),
            "order_by column 'amount' must be a group_by column or an aggregate name": aggregated.order_by("amount"),
            "order_by column 'profit' must be a group_by column or an aggregate name": aggregated.order_by("profit"),
            "Unknown column 'revenue'": self.orders.query().order_by("revenue"),
        }
        for message, query in invalid.items():
            for terminal in (query.collect, query.count, query.explain):
                with self.subTest(message=message, terminal=terminal), self.assertRaisesRegex(ValidationError, message):
                    terminal()
        for query in (aggregated, grouped, self.orders.aggregate(orders=agg.count())):
            with self.assertRaisesRegex(ValidationError, "cannot be streamed; use collect"):
                query.stream()
            with self.assertRaisesRegex(ValidationError, "cannot be streamed; use collect"):
                query.stream_snapshot(shards=2)
        self.assertEqual(self.server.seen, [])
        self.reply('plan')
        fixed = self.orders.aggregate(country=agg.count()).group_by("country").aggregate(n=agg.count())
        fixed.explain()
        self.assertEqual(self.server.seen[-1]["payload"]["query"]["aggregates"],
                         [{"name": "n", "fn": "count", "column": None}])
        early = self.orders.query().order_by("revenue", desc=True).aggregate(revenue=agg.sum("amount"))
        for query, column, descending in (
            (aggregated.order_by("country"), "country", False),
            (aggregated.order_by("revenue"), "revenue", False),
            (early, "revenue", True),
        ):
            query.explain()
            self.assertEqual(self.server.seen[-1]["payload"]["query"]["order_by"],
                             {"column": column, "desc": descending})

    def test_grouped_rows_decode_with_exact_types(self):
        query = (self.orders.group_by("country", "paid")
                 .aggregate(orders=agg.count(), units=agg.sum("quantity"), revenue=agg.sum("amount"),
                            mean=agg.avg("quantity"), first=agg.min("id"), top=agg.max("amount")))
        row = {"country": "ES", "paid": True, "orders": 2, "units": 9223372036854775807, "revenue": 10.5,
               "mean": 4.5, "first": "o-1", "top": 7.0}
        wire_row = row | {"orders": "2"}
        self.reply([dict(reversed(wire_row.items()))])
        result = query.collect()
        self.assertEqual(result, [row])
        self.assertEqual(list(result[0]), list(row))  # Group keys, then aggregates, in request order.
        bad_rows = [
            wire_row | {"units": 9223372036854775808}, wire_row | {"orders": 2.0},
            wire_row | {"mean": 4}, wire_row | {"top": 7}, wire_row | {"first": 1}, wire_row | {"paid": 1},
            wire_row | {"mean": None}, wire_row | {"first": None}, wire_row | {"orders": None},
            {k: v for k, v in wire_row.items() if k != "top"}, wire_row | {"extra": 1},
        ]
        for bad in bad_rows:
            self.reply([bad])
            with self.subTest(row=bad), self.assertRaises(ProtocolError):
                query.collect()
        self.reply([wire_row, wire_row, wire_row])
        with self.assertRaises(ProtocolError):
            query.limit(2).collect()
        self.reply("3")
        self.assertEqual(query.count(), 3)
        self.assertEqual(self.server.seen[-1]["operation"], "query.count")
        self.assertEqual(self.server.seen[-1]["payload"]["query"], query._to_wire())
        self.reply("aggregate country, paid: count, sum, sum, avg, min, max")
        self.assertIn("aggregate", query.explain())
        self.assertEqual(self.server.seen[-1]["payload"]["query"]["aggregates"][0], {
            "name": "orders", "fn": "count", "column": None})

    def test_single_row_without_group_by(self):
        query = self.orders.aggregate(orders=agg.count(), units=agg.sum("quantity"), revenue=agg.sum("amount"),
                                      mean=agg.avg("amount"), first=agg.min("id"), top=agg.max("quantity"))
        empty = {"orders": 0, "units": 0, "revenue": 0.0, "mean": None, "first": None, "top": None}
        wire_empty = empty | {"orders": "0"}
        self.reply([wire_empty])
        self.assertEqual(query.collect(), [empty])
        null_sums = empty | {"units": None, "revenue": None}
        self.reply([null_sums | {"orders": "0"}])
        self.assertEqual(query.collect(), [null_sums])
        full = {"orders": 3, "units": -5, "revenue": 1.25, "mean": 0.5, "first": "a", "top": 9}
        self.reply([full | {"orders": "3"}])
        self.assertEqual(query.collect(), [full])
        for bad in ([], [wire_empty, wire_empty], [wire_empty | {"orders": None}],
                    [wire_empty | {"revenue": 0}], [wire_empty | {"units": 0.0}]):
            self.reply(bad)
            with self.subTest(data=bad), self.assertRaises(ProtocolError):
                query.collect()
        self.reply([])
        self.assertEqual(query.limit(0).collect(), [])
        self.reply("1")
        self.assertEqual(query.count(), 1)

    def test_server_errors_keep_their_meaning(self):
        query = self.design_query()
        self.reply({"code": "validation_error", "message": "order_by must name an aggregate output column",
                    "outcome": "not_applied"}, 400)
        with self.assertRaises(ValidationError) as caught:
            query.collect()
        self.assertEqual((caught.exception.code, caught.exception.status_code), ("validation_error", 400))
        self.reply({"code": "limit_exceeded", "message": "sum exceeds int64", "outcome": "not_applied"}, 413)
        with self.assertRaisesRegex(LimitExceededError, "sum exceeds int64"):
            query.collect()
        self.reply({"code": "validation_error", "message": "bad", "outcome": "not_applied"}, 400)
        with self.assertRaises(ValidationError):
            query.count()


if __name__ == "__main__":
    unittest.main()
