"""ORM-008 (5): time each checker on a project with 100 models and on one with 1, three times each.

    python3 scale.py WORK_DIR

Each model has its own module with the table, an answer class and a function that filters, joins,
adds up and reads rows. Run it alone: the times are wall time.
"""
from __future__ import annotations

import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

PYTHON = '''from datetime import date
from decimal import Decimal

from nabedra import Column, Database, Model, column, count


class Thing{n}(Model, table="thing_{n}", key="id"):
    id: Column[str]
    owner_id: Column[str]
    name: Column[str]
    price: Column[Decimal] = column(digits=12, scale=2)
    quantity: Column[int]
    weight: Column[float]
    day: Column[date]
    active: Column[bool]
    note: Column[str | None] = column(default=None)


class Report{n}(Model):
    owner = Thing{n}.owner_id
    revenue = (Thing{n}.price * Thing{n}.quantity).sum()
    mean = Thing{n}.weight.avg()
    latest = Thing{n}.day.max()
    rows = count()


class Pair{n}(Model):
    first = Thing{n}.id
    name = Thing{n}.name.upper()
    month = Thing{n}.day.trunc("month")


def report_{n}(db: Database) -> Decimal:
    things = db.table(Thing{n})
    things.insert(Thing{n}(id="a", owner_id="b", name="c", price=Decimal("1.00"), quantity=1, weight=1.0,
                           day=date(2026, 1, 1), active=True))
    total = Decimal(0)
    query = things.where(Thing{n}.quantity > 1, Thing{n}.active).select(Report{n})
    for row in query.order_by(Report{n}.revenue.desc()).limit(10):
        print(row.owner, row.mean, row.latest.year, row.rows + 1)
        total += row.revenue
    Other = Thing{n}.alias()
    pairs = things.join(db.table(Other), on=Thing{n}.owner_id == Other.id).select(Pair{n})
    for pair in pairs.collect():
        print(pair.first, pair.name, pair.month.month)
    for thing in things.where(Thing{n}.price > 10).order_by(Thing{n}.day):
        print(thing.name.lower(), thing.price + 1, thing.note)
    return total
'''

TYPESCRIPT = '''import {{ alias, bool, count, date, decimal, float, int, model, shape, text, type Database }} from "nabedra"

export const things{n} = model("thing_{n}", {{
  id: text(),
  owner_id: text(),
  name: text(),
  price: decimal(12, 2),
  quantity: int(),
  weight: float(),
  day: date(),
  active: bool(),
  note: text().optional(),
}}, {{ key: "id" }})

const Report = shape({{
  owner: things{n}.owner_id,
  revenue: things{n}.price.mul(things{n}.quantity).sum(),
  mean: things{n}.weight.avg(),
  latest: things{n}.day.max(),
  rows: count(),
}})

const Pair = shape({{
  first: things{n}.id,
  name: things{n}.name.upper(),
  month: things{n}.day.trunc("month"),
}})

export async function report{n}(db: Database): Promise<string> {{
  const things = db.table(things{n})
  await things.insert({{ id: "a", owner_id: "b", name: "c", price: "1.00", quantity: 1n, weight: 1.0,
    day: "2026-01-01", active: true }})
  let total = ""
  const query = things.where(things{n}.quantity.gt(1), things{n}.active).select(Report)
  for await (const row of query.orderBy(Report.revenue.desc()).limit(10)) {{
    console.log(row.owner, row.mean, row.latest, row.rows + 1n)
    total += row.revenue
  }}
  const other = alias(things{n})
  const pairs = things.join(db.table(other), things{n}.owner_id.eq(other.id)).select(Pair)
  for (const pair of await pairs.collect()) {{
    console.log(pair.first, pair.name, pair.month)
  }}
  for await (const thing of things.where(things{n}.price.gt(10)).orderBy(things{n}.day)) {{
    console.log(thing.name.toLowerCase(), thing.price, thing.note)
  }}
  return total
}}
'''


def project(work: Path, root: Path, language: str, models: int) -> Path:
    folder = root / f"{language}-{models}"
    folder.mkdir(parents=True)
    for n in range(models):
        name = f"{n:03d}"
        if language == "python":
            (folder / f"thing_{name}.py").write_text(PYTHON.format(n=name))
        else:
            (folder / f"thing_{name}.ts").write_text(TYPESCRIPT.format(n=name))
    if language == "python":
        (folder / "pyrightconfig.json").write_text(json.dumps({"typeCheckingMode": "strict", "include": ["."]}))
    else:
        (folder / "package.json").write_text('{ "type": "module" }\n')
        (folder / "tsconfig.json").write_text(json.dumps({"compilerOptions": {
            "strict": True, "noEmit": True, "module": "nodenext", "target": "es2023", "types": ["node"]},
            "include": ["*.ts"]}))
        os.symlink(work / "ts" / "node_modules", folder / "node_modules")
    return folder


def main() -> None:
    work = Path(sys.argv[1]).resolve()
    root = work / "scale"
    shutil.rmtree(root, ignore_errors=True)
    commands = {
        "mypy": ("python", [work / "venv/bin/mypy", "--strict", "--no-incremental", "--cache-dir=/dev/null", "."]),
        "pyright": ("python", [work / "node/node_modules/.bin/pyright", "--pythonpath", work / "venv/bin/python"]),
        "tsc": ("typescript", [work / "ts/node_modules/.bin/tsc", "-p", "tsconfig.json"]),
    }
    folders = {(language, models): project(work, root, language, models)
               for language in ("python", "typescript") for models in (1, 100)}
    results = {"cpus": os.cpu_count(), "checkers": {}}
    for name, (language, command) in commands.items():
        times: dict[int, list[float]] = {1: [], 100: []}
        loads = []
        for _ in range(3):
            for models in (1, 100):
                loads.append(round(os.getloadavg()[0], 1))
                start = time.perf_counter()
                done = subprocess.run([str(each) for each in command], cwd=folders[language, models],
                                      capture_output=True, text=True)
                times[models].append(round(time.perf_counter() - start, 3))
                assert done.returncode == 0, (name, models, done.stdout[-3000:], done.stderr[-3000:])
        one, hundred = statistics.median(times[1]), statistics.median(times[100])
        results["checkers"][name] = {"seconds_1": times[1], "seconds_100": times[100], "median_1": one,
                                     "median_100": hundred, "added": round(hundred - one, 3), "load_before": loads}
        print(f"{name}: 1 model {times[1]} median {one}; 100 models {times[100]} median {hundred}; "
              f"added {hundred - one:.2f} s (limit 10); load {loads}")
    (work / "scale.json").write_text(json.dumps(results, indent=1) + "\n")


if __name__ == "__main__":
    main()
