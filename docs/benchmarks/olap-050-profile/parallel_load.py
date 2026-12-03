import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

from benchmark_three_vm import SCHEMA, equal, fixture, oracle
from nabedra import Database, agg, NabedraError


root = Path('/mnt/bench')
auth = Path('/home/ubuntu/nb-test')
token = json.loads((auth / 'auth').read_bytes())['data_token']


def connection():
    return Database('https://192.168.247.11:8040', token=token, mode='olap',
                    timeout=90, ca_file=str(auth / 'ca.pem'))


def write_batch_range(table, batches):
    results = []
    for batch in batches:
        try:
            results.append({'ack': table.insert_many(batch)})
        except NabedraError as error:
            results.append({'code': error.code, 'outcome': error.outcome})
            break
    return results


def run(clients, repeat, batches, expected):
    with ExitStack() as stack:
        dbs = [stack.enter_context(connection()) for _ in range(clients)]
        name = f'parallel_{uuid.uuid4().hex[:12]}'
        table = dbs[0].create_table(name, SCHEMA, key='id')
        handles = [table, *(db.table(name) for db in dbs[1:])]
        with ThreadPoolExecutor(max_workers=clients) as workers:
            start = time.perf_counter_ns()
            jobs = [workers.submit(write_batch_range, handle, batches[i::clients])
                    for i, handle in enumerate(handles)]
            receipts = [result for job in jobs for result in job.result()]
            elapsed = time.perf_counter_ns() - start
        ack = sum(r.get('ack', 0) for r in receipts)
        errors = [r for r in receipts if 'code' in r]
        visible = table.query().count()
        complete = not errors and ack == visible == 99000
        if complete:
            result = table.group_by('nation').aggregate(n=agg.count(), total=agg.sum('cents')).collect()
            equal(sorted((r['nation'], r['n'], r['total']) for r in result), expected)
            for batch in batches:
                equal(table.get(batch[-1]['id']), batch[-1])
        report = dict(clients=clients, repeat=repeat, elapsed_ns=elapsed, ack=ack, visible=visible,
                      batches=len(receipts), errors=errors, verified=complete)
        table.drop()
        print(json.dumps(report), flush=True)
        return complete


rows, nations, digest = fixture(99000, 1000, root/'data/supplier.jsonl', root/'data/nation.jsonl')
equal(digest, json.loads((root/'results/count-candidate-spark.json').read_bytes())['fixture']['sha256'])
rows = rows[:99000]
batches = [rows[start:start+5000] for start in range(0, len(rows), 5000)]
expected = oracle(rows, nations, rows[0]['nation'])['grouped_aggregation']
for repeat, order in enumerate(((1, 2, 4), (4, 2, 1)), 1):
    for clients in order:
        run(clients, repeat, batches, expected)
