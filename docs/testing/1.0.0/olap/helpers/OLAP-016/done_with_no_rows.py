"""A save that has to fail is answered "done, 0 rows" when somebody else uses the table. Counts how often.

A keyed table has 2,000 rows. A save appends a result of --rows rows in which one key is in the table already, so it
has to end in ConflictError. It is run five times with nobody else using the table, five times while one program asks
for count() and five times while one program changes another row, and each time the same job is sent twice. Then the
same with load() of a file of 1,000 rows with one clashing key.

    python done_with_no_rows.py --binary nabedra-db --typescript orm/typescript/dist --out DIR

It needs what check.py needs: Docker, Java, and a Python with pyspark, duckdb and boto3.
"""
import argparse
import sys
import threading
import time
from collections import Counter
from datetime import date
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import duckdb  # noqa: E402

import check  # noqa: E402
import job  # noqa: E402
from nabedra import Column, Model, col, column  # noqa: E402

TRIALS = 5


def keyed(table):
    fields = dict(k=Column[int], n=Column[int], total=Column[Decimal], label=Column[str], day=Column[date])
    return type('Old', (Model,), dict(__annotations__=fields, total=column(digits=38, scale=2)), table=table, key='k')


def said(call):
    try:
        return repr(call())
    except Exception as error:  # what the program is told is the observation
        return type(error).__name__


def while_used(cluster, table, who, work):
    """Runs `work` while another program, on another server, reads or changes the table."""
    stop = threading.Event()

    def other():
        db, at = cluster.db(cluster.machines[1]), 5_000_000
        while not stop.is_set():
            try:
                if who == 'one reader':
                    db.table(table).count()
                else:
                    at += 1
                    db.table(keyed(table)).upsert(keyed(table)(k=at, n=0, total=Decimal(0), label='w',
                                                               day=date(2000, 1, 1)))
            except Exception:
                time.sleep(0.05)

    thread = threading.Thread(target=other)
    if who != 'nobody':
        thread.start()
        time.sleep(0.3)
    try:
        return work()
    finally:
        stop.set()
        if who != 'nobody':
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--typescript', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--rows', type=int, default=100_000)
    options = parser.parse_args()
    options.control, options.seed, options.cpus, options.memory = options.binary, 16, '2', '4g'
    world = check.World(options)
    try:
        world.reference()
        world.start_store()
        cluster = world.cluster('db', options.binary, options.rows)
        world.put('raw/old.parquet', world.data / 'old.parquet')
        world.load_source(cluster, world.data / 'src', 'src')
        db = cluster.db()
        clash = world.work / 'clash.parquet'
        duckdb.execute(f"""COPY (SELECT (CASE WHEN range = 999 THEN 0 ELSE range + 2000000000 END)::BIGINT AS k,
            1::BIGINT AS n, 1::DECIMAL(38, 2) AS total, 'x' AS label, DATE '2001-01-01' AS day FROM range(1000))
            TO '{clash}' (FORMAT parquet)""")
        world.put('raw/clash.parquet', clash)
        query = job.query(db.table(job.Src), dict(kind='fail-key', size=options.rows), options.rows)
        for who in ('nobody', 'one reader', 'one writer'):
            answers = []
            for trial in range(TRIALS):
                table = f'save_{who[-6:].strip()}_{trial}'
                check.make_old(cluster, table, 'append', 'fail-key')
                two = while_used(cluster, table, who, lambda: tuple(
                    said(lambda: query.save(table, 'append', job=table)) for _ in range(2)))
                answers.append(two + (db.table(table).where(col.k >= 1_000_000_000).count(),))
            show('save', who, answers)
        for who in ('nobody', 'one reader'):
            answers = []
            for trial in range(TRIALS):
                table = f'load_{who[-6:].strip()}_{trial}'
                check.make_old(cluster, table, 'append', 'fail-key')
                two = while_used(cluster, table, who, lambda: tuple(
                    said(lambda: db.table(keyed(table)).load('s3://outside/raw/clash.parquet')) for _ in range(2)))
                answers.append(two + (db.table(table).count() - 2000,))
            show('load', who, answers)
    finally:
        world.close()


def show(what, who, answers):
    print(f'{what} with a key that clashes, while {who} uses the table: (answer, the same again, rows added)')
    for answer, count in Counter(answers).items():
        print(f'    {count} x {answer}')
    wrong = sum(any(a != 'ConflictError' for a in answer[:2]) for answer in answers)
    print(f'    told anything but ConflictError: {wrong} of {len(answers)}', flush=True)


if __name__ == '__main__':
    main()
