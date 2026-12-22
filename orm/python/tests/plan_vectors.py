"""Keep orm/contract/olap/plan-vectors.json: the plan of each right question and the message of each wrong one.

    python plan_vectors.py write     after a change on purpose
    python plan_vectors.py           compare, and fail with the first difference
"""
import inspect
import json
from pathlib import Path
import sys
import textwrap
from types import ModuleType
from typing import Any
from uuid import UUID

import plan_mistakes
import plan_queries
import plan_tpch

from nabedra import Database, Model, QueryError
from nabedra.table import Described, model_scope, wire_columns

FILE = Path(__file__).resolve().parents[2] / "contract" / "olap" / "plan-vectors.json"
ABOUT = ("Questions with the exact plan both ORMs must send, and mistakes with the message both must give. "
         "The format is described in orm/contract/README.md.")


def tables() -> dict[str, dict[str, Any]]:
    made: dict[str, dict[str, Any]] = {}
    for module in (plan_queries, plan_tpch):
        for model in vars(module).values():
            if isinstance(model, type) and issubclass(model, Model) and model.__table__:
                made[f"{'tpch ' if module is plan_tpch else ''}{model.__table__}"] = {
                    "name": model.__table__, "model": model.__name__, "id": str(UUID(int=len(made) + 1)), "columns": wire_columns(model),
                    "key": model.__key__}
    return made


def offline(known: dict[str, dict[str, Any]], module: ModuleType, mode: Any) -> Database:
    """A database that already knows the tables, and that nobody listens for."""
    db = Database("http://127.0.0.1:9", "none", mode=mode)
    for model in vars(module).values():
        if isinstance(model, type) and issubclass(model, Model) and model.__table__:
            table = known[f"{'tpch ' if module is plan_tpch else ''}{model.__table__}"]
            db._tables[model.__table__] = Described(table["id"], model.__table__, model_scope(model).slots, table["key"])
    return db


def functions(module: ModuleType) -> list[tuple[str, Any]]:
    return [(name, made) for name, made in vars(module).items()
            if inspect.isfunction(made) and made.__module__ == module.__name__ and not name.startswith("_") and name != "wrong"]


def source(function: Any) -> str:
    lines = inspect.getsource(function).split("\n")
    first = next(at for at, line in enumerate(lines) if line.startswith("def ") and line.rstrip().endswith(":"))
    return textwrap.dedent("\n".join(lines[first + 1:])).strip()


def right(known: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    cases = []
    for module in (plan_queries, plan_tpch):
        for name, ask in functions(module):
            mode = "oltp" if name.startswith("oltp") else "olap"
            query = ask(offline(known, module, mode))
            cases.append({
                "name": name.replace("_", " ") if module is plan_queries else f"tpch {name}",
                **({"engine": "oltp"} if mode == "oltp" else {}), "python": source(ask), "plan": query._plan(),
                "result": [[slot.name, slot.type.wire + ("?" if slot.empty is not None else "")]
                           for slot in query._scope.slots],
            })
    return cases


def wrong(known: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    cases = []
    for name, ask in functions(plan_mistakes):
        mistake = ask.mistake
        try:
            ask(offline(known, plan_queries, "oltp" if name.startswith("oltp") else "olap"))
        except QueryError as error:
            message = str(error)
        else:
            raise SystemExit(f"{name} gave no error")
        expected = mistake["message"].format(*(python for python, _ in mistake["names"]))
        if message != expected:
            raise SystemExit(f"{name}\n  said     {message}\n  expected {expected}")
        cases.append({
            "name": name.replace("_", " "), **({"engine": "oltp"} if name.startswith("oltp") else {}),
            **({"only": "python"} if mistake["only"] else {}), "python": source(ask), "message": mistake["message"],
            **({"names": [list(pair) for pair in mistake["names"]]} if mistake["names"] else {}),
        })
    return cases


def flat(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False)


def written() -> str:
    """The whole file, one line for each step, column and case, so that a difference is easy to read."""
    known = tables()
    out = ["{", f'  "about": {flat(ABOUT)},', '  "tables": {']
    out.append(",\n".join(f"    {flat(name)}: {flat(table)}" for name, table in known.items()))
    out.append('  },\n  "queries": [')
    blocks = []
    for case in right(known):
        plan = case.pop("plan")
        head = "".join(f"      {flat(key)}: {flat(value)},\n" for key, value in case.items() if key != "result")
        steps = ",\n".join(f"          {flat(step)}" for step in plan["steps"])
        steps = f"[\n{steps}\n        ]" if steps else "[]"
        blocks.append(f'    {{\n{head}      "plan": {{\n        "version": 2,\n        "from": {flat(plan["from"])},\n'
                      f'        "steps": {steps}\n      }},\n      "result": {flat(case["result"])}\n    }}')
    out.append(",\n".join(blocks))
    out.append('  ],\n  "mistakes": [')
    out.append(",\n".join("    {\n" + ",\n".join(f"      {flat(key)}: {flat(value)}" for key, value in case.items())
                          + "\n    }" for case in wrong(known)))
    out.append("  ]\n}\n")
    return "\n".join(out)


if __name__ == "__main__":
    text = written()
    json.loads(text)
    if sys.argv[1:] == ["write"]:
        FILE.write_text(text, encoding="utf-8")
        print(f"wrote {FILE}")
    elif FILE.read_text(encoding="utf-8") != text:
        raise SystemExit("plan-vectors.json is not what this ORM sends. Look at the difference with: "
                         "python plan_vectors.py write && git diff")
