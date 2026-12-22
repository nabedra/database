"""Compare the answers of tpch.py with DuckDB's own TPC-H queries. Needs: pip install duckdb pytz"""
import sys
from decimal import Decimal

import duckdb

import tpch
from sketch import Database, Value


class DuckDB:
    def __init__(self) -> None:
        self.db = duckdb.connect()
        self.db.execute("INSTALL tpch; LOAD tpch; CALL dbgen(sf=0.1)")
        for (table,) in self.db.execute("SHOW TABLES").fetchall():
            columns = [row[0] for row in self.db.execute(f"DESCRIBE {table}").fetchall()]
            names = ", ".join(f'{c} AS "{c.split("_", 1)[1]}"' for c in columns)
            self.db.execute(f"CREATE VIEW {table}_ AS SELECT {names} FROM {table}")

    def run(self, sql: str) -> tuple[list[str], list[tuple[Value, ...]]]:
        done = self.db.execute(sql)
        return [column[0] for column in done.description or []], done.fetchall()


def comparable(rows: list[tuple[Value, ...]]) -> list[tuple[object, ...]]:
    return [tuple(round(float(v), 2) if isinstance(v, int | float | Decimal) else v for v in row) for row in rows]


engine = DuckDB()
database = Database(engine)
wrong = 0
for number, reference in engine.db.execute("SELECT query_nr, query FROM tpch_queries()").fetchall():
    try:
        mine = comparable(engine.run(getattr(tpch, f"q{number}")(database).sql())[1])
        right = comparable(engine.run(reference)[1])
        same = mine == right
        note = f"{len(right)} rows" if same else f"DIFFERENT\n  mine  {mine[:2]}\n  right {right[:2]}"
    except Exception as error:
        same, note = False, f"{type(error).__name__}: {str(error)[:600]}"
    wrong += not same
    print(f"Q{number}: {note}")
print("all 22 equal" if not wrong else f"{wrong} wrong")
sys.exit(bool(wrong))
