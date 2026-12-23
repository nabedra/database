"""The client of the OLAP-040 check. It runs in a container that shares one machine's network, so it
talks to the server on 127.0.0.1 as a program on that machine would. It uses the Python ORM with its
defaults, which send nothing again on their own."""
import json
import random
import sys
import threading
import time
from pathlib import Path

from nabedra import Database, agg, col

URL = 'http://127.0.0.1:8000'


def database():
    return Database(url=URL, token=Path('/tmp/token').read_text().strip(), mode='olap')


def out(**record):
    print(json.dumps(record), flush=True)


def group_sums(rows):
    sums = {}
    for i in range(rows):
        sums[f'g{i % 10}'] = sums.get(f'g{i % 10}', 0) + i % 1000
    return sums


def load(name, rows):
    table = database().create_table(name, {'id': int, 'g': str, 'v': int, 'pad': str}, key='id')
    for first in range(0, rows, 10_000):
        table.insert_many([{'id': i, 'g': f'g{i % 10}', 'v': i % 1000, 'pad': f'{i:06d}' * 16}
                           for i in range(first, min(rows, first + 10_000))])
    out(loaded=name, rows=rows, table_id=table.id)


class Questions:
    def __init__(self, name, rows):
        self.table = database().table(name)
        self.rows = rows
        self.sums = group_sums(rows)
        self.high = sum(1 for i in range(rows) if i % 1000 >= 995)

    def ask(self, kind):
        if kind == 'group':
            found = self.table.group_by('g').aggregate(total=agg.sum('v')).collect()
            got = {row['g']: row['total'] for row in found}
            assert got == self.sums, f'wrong sums: {got}'
        elif kind == 'filter':
            got = self.table.where(col('v') >= 995).count()
            assert got == self.high, f'wrong count: {got} instead of {self.high}'
        else:
            key = random.randrange(self.rows)
            got = self.table.where(col('id') == key).select('id', 'v').collect()
            assert got == [{'id': key, 'v': key % 1000}], f'wrong row: {got}'


def run(name, rows, threads, pause, stop):
    """Asks questions until the stop file appears. One line for each answer."""
    def one(number):
        questions = None
        turn = number
        while not Path(stop).exists():
            kind = ('group', 'filter', 'group', 'point')[turn % 4]
            turn += 1
            start = time.time()
            error = None
            try:
                questions = questions or Questions(name, rows)
                questions.ask(kind)
            except Exception as failure:  # every failure is an observation
                error = f'{type(failure).__name__}: {failure}'[:600]
            out(s=start, e=time.time(), q=kind, error=error)
            time.sleep(pause if error is None else max(pause, 0.2))

    workers = [threading.Thread(target=one, args=(n,)) for n in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()


def once(name, rows):
    try:
        Questions(name, rows).ask('group')
        out(error=None)
    except Exception as failure:
        out(error=f'{type(failure).__name__}: {failure}'[:600])


def submit(name, count):
    """Has the server accept queries, and says their receipts."""
    db = database()
    table = db.table(name)
    wire = table.group_by('g').aggregate(total=agg.sum('v'))._to_wire()
    for _ in range(count):
        try:
            receipt = db.submit('query.collect', {'table_id': table.id, 'query': wire})
            out(run_id=receipt.run_id, request_id=receipt.request_id, state=receipt.state, at=time.time())
        except Exception as failure:
            out(not_accepted=f'{type(failure).__name__}: {failure}'[:600], at=time.time())


def poll(rows, wait):
    """Follows the receipts on standard input to their end, or says their state now."""
    db = database()
    expected = group_sums(rows)
    end = time.time() + wait
    for line in sys.stdin:
        receipt = json.loads(line)
        record = dict(request_id=receipt['request_id'])
        try:
            while True:
                found = db.receipt(receipt['run_id'], receipt['request_id'])
                if found.terminal or time.time() >= end:
                    break
                time.sleep(0.2)
            record['state'] = found.state
            record['error'] = found.error
            if found.state == 'succeeded':
                record['right'] = {r['g']: int(r['total']) for r in found.result} == expected
        except Exception as failure:
            record['state'] = 'unknown'
            record['error'] = f'{type(failure).__name__}: {failure}'[:600]
        out(**record)


if __name__ == '__main__':
    command, *args = sys.argv[1:]
    if command == 'load':
        load(args[0], int(args[1]))
    elif command == 'run':
        run(args[0], int(args[1]), int(args[2]), float(args[3]), args[4])
    elif command == 'once':
        once(args[0], int(args[1]))
    elif command == 'submit':
        submit(args[0], int(args[1]))
    elif command == 'poll':
        poll(int(args[0]), float(args[1]))
