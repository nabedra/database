"""The programs in the README and the reference run as they are written, against a server with sample answers."""
from contextlib import redirect_stdout
import io
from pathlib import Path
import re
import unittest
from unittest.mock import patch

from local_server import TABLE, LocalServer, result, samples, table

from nabedra import Model, QueryError
from nabedra.query import _Steps
from nabedra.table import wire_columns

DOCS = Path(__file__).resolve().parents[1]
# These need something else than a database: a cache, a certificate, a receipt, an environment variable.
OTHERS = ("Cache", "ca_file", "submit(")


class Docs(unittest.TestCase):
    def setUp(self):
        self.space = {}
        self.columns = []
        server = LocalServer(self.answer)
        self.addCleanup(server.close)
        self.url = f"http://127.0.0.1:{server.http.server_port}"
        ask = _Steps._ask

        def asked(query, operation, decode, **more):
            self.columns = [[slot.name, slot.type.wire + ("?" if slot.empty is not None else "")] for slot in query._scope.slots]
            return ask(query, operation, decode, **more)

        for change in (patch.object(_Steps, "_ask", asked), patch.dict("os.environ", {"NABEDRA_TOKEN": "test"})):
            change.start()
            self.addCleanup(change.stop)

    def answer(self, operation, payload):
        if operation == "table.create":
            return table(payload["name"], payload["columns"], payload["key"])
        if operation == "table.describe":
            model = next(each for each in self.space.values() if isinstance(each, type) and issubclass(each, Model)
                         and each.__table__ == payload["name"])
            return table(payload["name"], wire_columns(model), model.__key__)
        if operation == "table.insert_many":
            return len(payload["values"][0])
        if operation == "query.collect":
            return result(self.columns, *(samples(kind) for _, kind in self.columns))
        return {
            "table.describe_id": table("orders", [["id", "text"]]), "files.describe": {"columns": [["page", "text"]]},
            "table.list_page": {"entries": [{"name": "orders", "table_id": TABLE}], "next": None},
            "query.count": 2, "query.explain": "reads 1 file", "query.save": {"rows": 1}, "table.get": None, "table.upsert": None,
            "table.update": True, "table.delete": True, "table.load": {"files": 1, "rows": 1, "bad_rows": 0},
            "table.export": {"files": 1, "rows": 1}}[operation]

    def programs(self, name):
        text = (DOCS / name).read_text(encoding="utf-8")
        self.space.clear()
        for found in re.finditer(r"```python\n(.*?)```\n(?:\n```text\n(.*?)```)?", text, re.S):
            code, shown = found[1], found[2]
            if any(word in code for word in OTHERS):
                continue
            line = text[:found.start()].count("\n") + 1
            program = compile("\n" * line + code.replace("http://127.0.0.1:8000", self.url), name, "exec")
            with self.subTest(name, line=line):
                if shown is not None and "Error" in shown:
                    with self.assertRaises(QueryError) as caught:
                        exec(program, self.space)
                    self.assertIn(f"QueryError: {caught.exception}\n", shown)
                else:
                    with redirect_stdout(io.StringIO()):
                        exec(program, self.space)
                yield

    def test_readme(self):
        self.assertEqual(len(list(self.programs("README.md"))), 11)

    def test_reference(self):
        self.assertEqual(len(list(self.programs("docs/reference.md"))), 6)


if __name__ == "__main__":
    unittest.main()
