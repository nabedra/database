"""One program after another over HTTP: create a table, fill it, ask, go through the answer and save it."""
from contextlib import redirect_stdout
from datetime import date, datetime, timezone
from decimal import Decimal
import importlib.util
import io
import subprocess
import sys
import unittest
from uuid import UUID
from unittest.mock import patch

from local_server import OTHER, TABLE, LocalServer, Refuse, result, table

from nabedra import (
    Column, LimitExceededError, Loaded, Model, NabedraError, NotFoundError, ProtocolError, QueryError, Row,
    UnknownOutcomeError, ValidationError, col, column, count, rank,
)


class Order(Model, table="orders", key="id"):
    id: Column[str]
    country: Column[str]
    price: Column[Decimal] = column(digits=12, scale=2)
    at: Column[datetime]
    coupon: Column[str | None] = column(default=None)
    tags: Column[list[str]] = column(default=[])


class Place(Model):
    city: Column[str]
    zip: Column[str | None]


class Shop(Model, table="orders", key="id"):
    id: Column[str]
    at: Column[Place | None]


class Sales(Model):
    country = Order.country
    revenue = Order.price.sum()
    orders = count()


COLUMNS = [["id", "text"], ["country", "text"], ["price", "decimal(12,2)"], ["at", "timestamp"], ["coupon", "text?"],
           ["tags", "list(text)"]]
SALES = [["country", "text"], ["revenue", "decimal(38,2)"], ["orders", "int"]]
NOW = datetime(2026, 12, 22, 10, tzinfo=timezone.utc)
ONE = Order(id="a", country="ES", price=Decimal("10.5"), at=NOW)


class Journey(unittest.TestCase):
    def setUp(self):
        self.answers = {"table.create": table("orders", COLUMNS), "table.describe": table("orders", COLUMNS)}
        self.server = LocalServer(self.answer)
        self.addCleanup(self.server.close)
        self.db = self.server.database()

    def answer(self, operation, payload):
        found = self.answers[operation]
        if isinstance(found, list) and operation != "table.list":
            found = found.pop(0)
        if isinstance(found, Exception):
            raise found
        return found

    def sent(self, operation):
        self.assertEqual(self.server.seen[-1][0], operation)
        return self.server.seen[-1][1]

    def test_create_insert_ask_iterate_and_save(self):
        orders = self.db.create_table(Order)
        self.assertEqual(self.sent("table.create"),
                         {"name": "orders", "columns": COLUMNS, "key": "id", "format": "parquet"})
        self.answers["table.insert_many"] = 2
        orders.insert(ONE, Order(id="b", country="PT", price=Decimal(3), at=NOW, coupon="X", tags=["new", "gift"]))
        self.assertEqual(self.sent("table.insert_many"), {"table_id": TABLE, "columns": [name for name, _ in COLUMNS], "values": [
            ["a", "b"], ["ES", "PT"], ["10.5", "3"], ["2026-12-22T10:00:00.000000Z"] * 2, [None, "X"], [[], ["new", "gift"]]]})

        sales = orders.where(Order.price > 1).select(Sales).order_by(Sales.revenue.desc())
        self.assertEqual(len(self.server.seen), 2)  # A question is sent when it is asked, and the table is known.
        parts = [result(SALES, ["ES", "PT"], ["10.50", "3.00"], [1, 1], after="p2"), result(SALES, ["FR"], ["1.50"], [1], after="p3"),
                 result(SALES, [], [], [])]
        self.answers["query.collect"] = list(parts)
        rows = iter(sales)
        first = next(rows)
        self.assertEqual((first.country, first.revenue, first.orders), ("ES", Decimal("10.50"), 1))
        self.assertIsInstance(first, Sales)
        self.assertEqual(len(self.server.seen), 3)  # The next part is read when the first one ends.
        self.assertEqual([row.country for row in rows], ["PT", "FR"])
        self.assertEqual([payload for _, payload in self.server.seen[-2:]], [{"next": "p2"}, {"next": "p3"}])
        self.answers["query.collect"] = list(parts)
        self.assertEqual([row.revenue for row in sales.collect()], [Decimal("10.50"), Decimal("3.00"), Decimal("1.50")])

        self.answers.update({"query.save": {"rows": 3}, "query.count": "3", "query.explain": "reads 1 file"})
        self.assertEqual(sales.save("sales", mode="merge", job="2026-12-22"), 3)
        saved = self.sent("query.save")
        self.assertEqual({name: saved[name] for name in ("name", "mode", "job")},
                         {"name": "sales", "mode": "merge", "job": "2026-12-22"})
        self.assertEqual(sales.count(), 3)
        self.assertEqual(self.sent("query.count")["plan"], saved["plan"])
        self.assertEqual(sales.explain(), "reads 1 file")

        self.answers["query.collect"] = result(SALES, ["ES"], ["10.50"], [1])
        shown = io.StringIO()
        with redirect_stdout(shown):
            sales.show()
        self.assertEqual(shown.getvalue(), "country  revenue  orders\n-------  -------  ------\nES         10.50       1\n")
        self.answers["query.collect"] = result(SALES, [], [], [])
        self.assertIsNone(sales.first())
        self.assertEqual(self.sent("query.collect")["plan"]["steps"][-1], {"do": "limit", "rows": 1})

    def test_rows_by_key_files_and_columns(self):
        orders = self.db.table(Order)
        self.assertEqual(self.server.seen, [])
        wire = {"id": "a", "country": "ES", "price": "10.50", "at": "2026-12-22T10:00:00.000000Z", "coupon": None, "tags": []}
        self.answers["table.get"] = wire
        found = orders.get("a")
        self.assertEqual((found, found.coupon, found.at), (ONE, None, NOW))
        self.assertEqual([operation for operation, _ in self.server.seen], ["table.describe", "table.get"])
        self.answers.update({"table.get": None, "table.update": True, "table.upsert": None, "table.delete": False,
                             "table.load": {"files": 2, "rows": 90, "bad_rows": 1}, "table.export": {"files": 1, "rows": 90}, "table.drop": None})
        self.assertIsNone(orders.get("b"))
        self.assertTrue(orders.update("a", {"price": Decimal("7.25"), "coupon": None}))
        self.assertEqual(self.sent("table.update"), {"table_id": TABLE, "key": "a", "values": {"price": "7.25", "coupon": None}})
        orders.upsert(ONE)
        self.assertEqual(self.sent("table.upsert")["row"], {**wire, "price": "10.5"})
        self.assertFalse(orders.delete("b"))
        self.assertEqual(orders.load("s3://raw/*.csv", bad_rows="skip"), Loaded(files=2, rows=90, bad_rows=1))
        self.assertEqual(self.sent("table.load"),
                         {"table_id": TABLE, "files": "s3://raw/*.csv", "format": "csv", "bad_rows": "skip"})
        self.assertEqual(orders.export("s3://lake/orders"), 90)
        self.assertEqual(self.sent("table.export"), {"table_id": TABLE, "path": "s3://lake/orders"})
        self.answers["table.add_column"] = table("orders", COLUMNS)
        orders.add_column(Order.coupon)
        self.assertEqual(self.sent("table.add_column"), {"table_id": TABLE, "column": ["coupon", "text?"]})
        orders.drop()
        self.assertEqual(self.sent("table.drop"), {"table_id": TABLE})

    def test_tables_and_files_without_a_model(self):
        self.answers["query.collect"] = result(COLUMNS[:3], ["a"], ["ES"], ["10.50"])
        orders = self.db.table("orders")
        found = orders.describe()
        self.assertEqual((found.id, found.key, found.columns["price"]), (TABLE, "id", "decimal(12,2)"))
        with self.assertRaisesRegex(QueryError, "Order.price is not in this step, because the table was opened without a "
                                                "model. Write col.price."):
            orders.where(Order.price > 5)
        row = orders.select(col.id, col.country, col.price).collect()[0]
        self.assertIsInstance(row, Row)
        self.assertEqual((row.price, row["country"]), (Decimal("10.50"), "ES"))
        with self.assertRaisesRegex(AttributeError, 'This row has no "contry". Did you mean "country"?'):
            row.contry
        self.answers["table.insert_many"] = 1
        orders.insert(Row({"id": "a", "country": "ES", "price": Decimal(1), "at": NOW, "tags": []}))
        self.answers["files.describe"] = {"columns": [["country", "text?"], ["day", "date"]]}
        self.answers["query.collect"] = result([["country", "text?"], ["n", "int"], ["place", "int"]], ["ES", None], [2, 1], [1, 2])
        days = self.db.read("s3://raw/*.jsonl")
        self.assertEqual(self.sent("files.describe"), {"files": "s3://raw/*.jsonl", "format": "json"})
        counted = days.select(col.country, n=count()).with_columns(place=rank().over(order_by=col.n.desc())).collect()
        self.assertEqual([(each.country, each.place) for each in counted], [("ES", 1), (None, 2)])
        self.assertEqual(self.sent("query.collect")["plan"]["from"], {
            "files": "s3://raw/*.jsonl", "format": "json", "columns": {"country": "text?", "day": "date"}, "bad_rows": "stop"})

    def test_a_table_created_again_or_changed_by_others(self):
        orders = self.db.table(Order)
        gone = Refuse(404, "not_found", "no such table")
        self.answers["query.count"] = 1
        orders.count()
        self.answers.update({"table.describe": table("orders", COLUMNS, table_id=OTHER), "query.count": [gone, 7]})
        self.assertEqual(orders.count(), 7)  # The known id is gone, so the name is looked up once more.
        self.assertEqual(self.sent("query.count")["plan"]["from"], {"table": OTHER, "columns": [name for name, _ in COLUMNS]})
        self.answers["query.count"] = [gone, gone]
        with self.assertRaises(NotFoundError):
            orders.count()

        orders.stream()  # A stream isn't sent twice, so it looks the name up before it starts.
        self.assertEqual(self.server.seen[-1], ("table.describe", {"name": "orders"}))

        self.answers["query.count"] = 1
        extra = [["note", "text?"], *reversed(COLUMNS)]
        self.answers["table.describe"] = table("orders", extra)
        self.server.database().table(Order).count()
        self.assertEqual(self.sent("query.count")["plan"]["from"]["columns"], [name for name, _ in COLUMNS])
        self.assertEqual(self.sent("query.count")["plan"]["steps"], [])
        for columns, message in (
                (COLUMNS[:-1], 'The table "orders" has no column "tags", and Order does.'),
                ([["id", "int"], *COLUMNS[1:]], '"id" is an int in the table "orders", and text in Order.'),
                ([COLUMNS[0], ["country", "text?"], *COLUMNS[2:]], '"country" can be empty in the table "orders"')):
            self.answers["table.describe"] = table("orders", columns)
            with self.subTest(message), self.assertRaisesRegex(ValidationError, message):
                self.server.database().table(Order).count()

    def test_values_that_do_not_fit_are_refused_before_anything_is_sent(self):
        orders = self.db.create_table(Order)
        before = len(self.server.seen)
        for change, message in (
                ({"price": 1.5}, r'"price" is a decimal, and row 1 has 1.5 \(float\). Give it a Decimal.'),
                ({"price": Decimal("1.555")}, r'"price" is decimal\(12,2\), and 1.555 doesn\'t fit.'),
                ({"country": None}, '"country" can\'t be empty in row 1.'),
                ({"at": datetime(2026, 1, 1)}, "without a time zone"),
                ({"tags": "new"}, '"tags" is a list')):
            with self.subTest(message), self.assertRaisesRegex(ValidationError, message):
                orders.insert(Order(**{**vars(ONE), **change}))
        with self.assertRaisesRegex(ValidationError, '"country" has a text with half a character in it in row 2, which can\'t be saved'):
            orders.insert_many([ONE, Order(**{**vars(ONE), "country": "a\ud800"})])
        for at, message in (
                (object(), '"at" is a record, and one row has object. Give it a model or a dict.'),
                (UUID(int=7), '"at" is a record, and one row has UUID. Give it a model or a dict.'),
                ({"city": "Vigo", "zipp": "1"}, '"at" has no field "zipp". Did you mean "zip"?')):
            with self.subTest(message), self.assertRaises(ValidationError) as refused:
                self.db.table(Shop).insert(Shop(id="a", at=at))
            self.assertEqual(str(refused.exception), message)
        with self.assertRaises(LimitExceededError):
            orders.insert_many([ONE] * 10_001)
        self.assertEqual(orders.insert_many([]), 0)
        self.assertEqual(len(self.server.seen), before)
        self.answers["table.insert_many"] = 5
        with self.assertRaises(UnknownOutcomeError):
            orders.insert(ONE)

    def test_answers_that_break_the_contract_are_refused(self):
        query = self.db.table(Order).select(Order.id, Order.price)
        good = [["id", "text"], ["price", "decimal(12,2)"]]
        for answer in (None, {}, {"columns": good}, result(good[:1], ["a"]), result([["x", "text"], good[1]], ["a"], ["1"]),
                       result(good, ["a"], ["1", "2"]), result(good, ["a"], [None]), result(good, ["a"], ["x"]), result(good, ["a"], [1]),
                       result(good, ["a"], ["NaN"]), result([good[0], ["price", "what"]], ["a"], ["1"]), {**result(good, [], []), "next": 1}):
            self.answers["query.collect"] = answer
            with self.subTest(answer=answer), self.assertRaises(ProtocolError):
                query.collect()

    def test_oltp_takes_the_same_steps_as_far_as_they_go(self):
        class User(Model, table="users", key="id"):
            id: Column[str]
            age: Column[int]

        columns = [["id", "text"], ["age", "int"]]
        self.answers.update({"table.create": table("users", columns), "query.collect": result(columns, ["a"], [36])})
        db = self.server.database("oltp")
        users = db.create_table(User)
        self.assertEqual(users.where(User.age > 18).order_by(User.age.desc()).limit(5).collect(), [User(id="a", age=36)])
        before = len(self.server.seen)
        for ask in (lambda: users.select(total=User.age.sum()), lambda: users.distinct(), lambda: db.create_table(Order)):
            with self.assertRaisesRegex(QueryError, "OLAP"):
                ask()
        self.assertEqual(len(self.server.seen), before)

    def test_to_other_libraries_says_what_to_install(self):
        query = self.db.table(Order).select(Order.id, Order.price, Order.at)
        for name in ("pandas", "polars", "pyarrow"):
            method = "to_" + name.removeprefix("py")
            with self.subTest(method), patch.dict(sys.modules, {name: None}):
                with self.assertRaises(NabedraError) as caught:
                    getattr(query, method)()
                self.assertEqual(str(caught.exception), f"{method}() needs {name}, which isn't installed. Run: pip install {name}")
        self.assertEqual(self.server.seen, [])

    def test_to_other_libraries(self):
        query = self.db.table(Order).select(Order.id, Order.price, Order.at, Order.coupon, n=Order.id.length())
        columns = [COLUMNS[0], COLUMNS[2], COLUMNS[3], COLUMNS[4], ["n", "int"]]
        first = result(columns, ["a"], ["10.50"], ["2026-12-22T10:00:00.000000Z"], [None], [1], after="p2")
        second = result(columns, ["bc"], ["3.00"], ["2026-12-22T10:00:00.000000Z"], ["X"], [2])
        rows = [("a", Decimal("10.50"), NOW, None, 1), ("bc", Decimal("3.00"), NOW, "X", 2)]
        if importlib.util.find_spec("pandas"):
            self.answers["query.collect"] = [first, second]
            frame = query.to_pandas()
            self.assertEqual([tuple(each) for each in frame.itertuples(index=False)], rows)
            self.assertEqual(str(frame.dtypes["n"]), "int64")
        if importlib.util.find_spec("polars"):
            self.answers["query.collect"] = [first, second]
            self.assertEqual(query.to_polars().rows(), rows)
        if importlib.util.find_spec("pyarrow"):
            import pyarrow

            def part(at):
                batch = pyarrow.table({name: [rows[at][where]] for where, (name, _) in enumerate(columns)}, schema=pyarrow.schema([
                    ("id", pyarrow.string()), ("price", pyarrow.decimal128(12, 2)), ("at", pyarrow.timestamp("us", "UTC")),
                    ("coupon", pyarrow.string()), ("n", pyarrow.int64())]))
                sink = pyarrow.BufferOutputStream()
                with pyarrow.ipc.new_stream(sink, batch.schema) as writer:
                    writer.write_table(batch)
                return sink.getvalue().to_pybytes()

            self.answers["query.collect"] = [(part(0), "p2"), (part(1), None)]
            self.assertEqual([tuple(row.values()) for row in query.to_arrow().to_pylist()], rows)
            self.assertEqual(self.server.seen[-2][1]["format"], "arrow")
            self.assertEqual(self.server.seen[-1][1], {"next": "p2"})
            self.answers["query.collect"] = first
            with self.assertRaises(ProtocolError):
                query.to_arrow()

    def test_a_model_inside_a_function_that_imports_what_it_needs(self):
        space = {}
        exec(compile("from __future__ import annotations\n"
                     "def made():\n"
                     "    from nabedra import Column, Model\n"
                     "    class Inside(Model, table='inside', key='id'):\n"
                     "        id: Column[str]\n"
                     "    return Inside\n", "program.py", "exec"), space)
        self.assertEqual(list(space["made"]().__columns__), ["id"])

    def test_importing_nabedra_brings_no_other_package(self):
        code = ("import sys, nabedra, nabedra._rows; "
                "print(sorted({'pandas', 'polars', 'pyarrow', 'numpy', 'httpx', 'boto3'} & set(sys.modules)))")
        self.assertEqual(subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout, "[]\n")


if __name__ == "__main__":
    unittest.main()
