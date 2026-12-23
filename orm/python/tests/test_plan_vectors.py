"""orm/contract/olap/plan-vectors.json over HTTP: each question sends its plan and reads its answer, and each mistake
sends nothing and says its message on the line that has it."""
from datetime import date, datetime
from decimal import Decimal
import json
from pathlib import Path
import unittest

import plan_mistakes
import plan_queries
import plan_tpch
import plan_vectors
from local_server import LocalServer, Refuse, result, samples

from nabedra import Model, QueryError, Row

CONTRACT = Path(__file__).resolve().parents[2] / "contract" / "olap"
VECTORS = json.loads((CONTRACT / "plan-vectors.json").read_text(encoding="utf-8"))
PYTHON = {"text": str, "int": int, "float": float, "bool": bool, "decimal": Decimal, "date": date, "timestamp": datetime,
          "bytes": bytes, "list": list}


def words(value):
    if isinstance(value, list):
        if value and isinstance(value[0], str):
            yield value[0]
        for each in value:
            yield from words(each)
    elif isinstance(value, dict):
        for each in value.values():
            yield from words(each)


class PlanVectors(unittest.TestCase):
    def setUp(self):
        self.answers = None
        self.prefix = ""
        self.server = LocalServer(self.answer)
        self.addCleanup(self.server.close)

    def answer(self, operation, payload):
        if operation == "table.describe":
            found = VECTORS["tables"].get(self.prefix + payload["name"])
            if found is None:
                raise Refuse(404, "not_found")
            return {**{name: found[name] for name in ("id", "name", "columns", "key")}, "format": "parquet"}
        return result(self.answers, *(samples(kind) for _, kind in self.answers))

    def test_each_question_sends_its_plan_and_reads_its_answer(self):
        cases = {case["name"]: case for case in VECTORS["queries"]}
        for module in (plan_queries, plan_tpch):
            self.prefix = "tpch " if module is plan_tpch else ""
            databases = {mode: self.server.database(mode) for mode in ("olap", "oltp")}
            for name, ask in plan_vectors.functions(module):
                case = cases.pop(name.replace("_", " ") if module is plan_queries else f"tpch {name}")
                with self.subTest(case["name"]):
                    self.answers = case["result"]
                    query = ask(databases[case.get("engine", "olap")])
                    self.server.seen.clear()
                    rows = query.collect()
                    operation, payload = self.server.seen[-1]
                    self.assertEqual((operation, payload), ("query.collect", {"plan": case["plan"]}))
                    self.assertEqual({each for each, _ in self.server.seen[:-1]} - {"table.describe"}, set())
                    self.assertEqual(len(rows), 2)
                    for row, at in zip(rows, (0, 1)):
                        self.assertIsInstance(row, Model | Row)
                        self.assertEqual(list(vars(row)), [column for column, _ in self.answers])
                        for (_, kind), value in zip(self.answers, vars(row).values()):
                            if kind.endswith("?") and at:
                                self.assertIsNone(value)
                            else:
                                wanted = PYTHON.get(kind.rstrip("?").split("(")[0].split("<")[0])
                                if wanted:
                                    self.assertIs(type(value), wanted)
        self.assertEqual(cases, {})

    def test_the_questions_use_every_function(self):
        functions = json.loads((CONTRACT / "functions.json").read_text(encoding="utf-8"))
        names = {each[0] for title, group in functions.items() if isinstance(group, list) and title != "columns" for each in group}
        self.assertEqual(len(names), 119)
        self.assertEqual(names - set(words([case["plan"] for case in VECTORS["queries"]])), set())

    def test_each_mistake_is_found_before_anything_is_sent_on_the_line_that_has_it(self):
        cases = {case["name"]: case for case in VECTORS["mistakes"]}
        databases = {mode: self.server.database(mode) for mode in ("olap", "oltp")}
        source = Path(plan_mistakes.__file__).read_text(encoding="utf-8").splitlines()
        for name, ask in plan_vectors.functions(plan_mistakes):
            case = cases.pop(name.replace("_", " "), None)
            if case is None or case.get("only") == "typescript":
                continue
            with self.subTest(name):
                with self.assertRaises(QueryError) as caught:
                    ask(databases[case.get("engine", "olap")])
                error = caught.exception
                message = case["message"].format(*(python for python, _ in case.get("names", ())))
                self.assertEqual(str(error), message)
                self.assertEqual(Path(error.filename).name, "plan_mistakes.py")
                self.assertIn(f"plan_mistakes.py, line {error.lineno}: {source[error.lineno - 1].strip()}", error.__notes__[0])
                inside = [frame for frame in self.frames(error) if "/src/nabedra/" in frame]
                self.assertLessEqual(len(inside), 1, inside)
        self.assertEqual({name for name, case in cases.items() if case.get("only") != "typescript"}, set())
        self.assertEqual(self.server.seen, [])

    @staticmethod
    def frames(error):
        at = error.__traceback__
        while at is not None:
            yield at.tb_frame.f_code.co_filename
            at = at.tb_next

    def test_the_file_is_what_this_orm_writes(self):
        self.assertEqual(plan_vectors.FILE.read_text(encoding="utf-8"), plan_vectors.written())


if __name__ == "__main__":
    unittest.main()
