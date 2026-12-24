"""How check.py asks a question, here and in a container beside the three machines.

    client.py save FILES_PREFIX            loads the files into tables, one JSON line for each
    client.py await FILES_PREFIX TABLE ROWS  waits until the table holds ROWS rows, and prints one JSON line
    client.py ask FILES_PREFIX SF KIND N   asks question N of the files or the tables, and prints one JSON line
"""
import datetime
import json
import os
import sys
import time
from decimal import Decimal

from nabedra import Database

import queries


def plain(value):
    """A value of a row as text, the same for both ORMs and for PySpark."""
    if value is None:
        return ""
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, float):
        return repr(value)
    return str(value)


def source(db, prefix, kind):
    """t(model) of queries.py: the files under the prefix, or the tables of the database."""
    if kind == "files":
        return lambda model: db.read(f"{prefix}/{model.__table__}/*.parquet", model)
    return lambda model: db.table(model)


def ask(query_function, t, sf):
    began = time.perf_counter()
    try:
        rows = query_function(t, sf).collect()
    except Exception as error:  # noqa: BLE001 - every failure is an observation
        return {"seconds": time.perf_counter() - began, "error": f"{type(error).__name__}: {error}"[:1500]}
    seconds = time.perf_counter() - began
    return {"seconds": seconds, "rows": [{name: plain(value) for name, value in vars(row).items()} for row in rows]}


def save_table(db, prefix, model):
    began = time.perf_counter()
    try:
        rows = db.read(f"{prefix}/{model.__table__}/*.parquet", model).save(model.__table__)
    except Exception as error:  # noqa: BLE001
        return {"seconds": round(time.perf_counter() - began, 1), "error": f"{type(error).__name__}: {error}"[:1500]}
    return {"seconds": round(time.perf_counter() - began, 1), "rows": rows}


def await_table(db, model, rows, limit=900):
    """A write whose answer is lost may still commit. Looks until the table holds the rows, or gives up."""
    began, last = time.perf_counter(), None
    while True:
        try:
            found = db.table(model).count()
        except Exception as error:  # noqa: BLE001
            last = f"{type(error).__name__}: {error}"[:300]
        else:
            if found == rows:
                return {"seconds": round(time.perf_counter() - began, 1), "rows": found, "before_that": last}
            last = f"{found} rows"
        if time.perf_counter() - began > limit:
            return {"seconds": round(time.perf_counter() - began, 1), "error": f"not {rows} rows: {last}"}
        time.sleep(2)


def main():
    action, prefix = sys.argv[1], sys.argv[2]
    db = Database("http://127.0.0.1:8000", os.environ["NABEDRA_TOKEN"], mode="olap", timeout=1800)
    if action == "await":
        model = next(each for each in queries.MODELS if each.__table__ == sys.argv[3])
        print(json.dumps(await_table(db, model, int(sys.argv[4]))))
        return
    if action == "save":
        for model in queries.MODELS:
            print(json.dumps({"table": model.__table__, **save_table(db, prefix, model)}), flush=True)
        return
    sf, kind, n = Decimal(sys.argv[3]), sys.argv[4], int(sys.argv[5])
    print(json.dumps(ask(queries.QUERIES[n - 1], source(db, prefix, kind), sf)))


if __name__ == "__main__":
    main()
