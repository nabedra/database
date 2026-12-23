"""Time one public native grouped join per call on the original supplier fixtures."""
from argparse import ArgumentParser
import json
from pathlib import Path
from statistics import median
from time import monotonic, perf_counter_ns, sleep

from benchmark_three_vm import equal, fixture, oracle
from nabedra import Cluster, Database, NabedraError, col, count


parser = ArgumentParser(description=__doc__)
parser.add_argument('revision')
parser.add_argument('--arm', choices=('first', 'second'))
args = parser.parse_args()
root = Path('/mnt/bench')
revision = args.revision
paired = json.loads((root / 'results/count-candidate-spark.json').read_bytes())
supplement = json.loads((root / 'results/count-candidate-sdk-join.json').read_bytes())
equal(supplement['paired_run'], paired['run'])
rows, nations, digest = fixture(99000, 1000, root / 'data/supplier.jsonl', root / 'data/nation.jsonl')
equal(digest, paired['fixture']['sha256'])
expected = oracle(rows, nations, paired['fixture']['filter_nation'])['keyed_join']
url, ca_file = 'https://192.168.247.11:8040', '/home/ubuntu/nb-test/ca.pem'
auth = json.loads(Path('/home/ubuntu/nb-test/auth').read_bytes())
cluster = Cluster(url, auth['admin_token'], timeout=120, ca_file=ca_file)
samples = []
with Database(url, auth['data_token'], mode='olap', timeout=120, ca_file=ca_file) as database:
    deadline = monotonic() + 90
    while True:
        try:
            status = cluster.status()
            if sum(node['state'] == 'ready' for node in status['nodes']) != 2 or not status['controller']['active']:
                raise RuntimeError('Nabedra needs an active supervisor and exactly two ready workers')
            dimension = database.table(supplement['dimension_table'])
            break
        except (NabedraError, RuntimeError):
            if monotonic() >= deadline:
                raise
            sleep(1)
    for trial in range(1, 4):
        fact = database.table(f"{paired['run']}_{trial}")
        for repeat in range(5):
            start = perf_counter_ns()
            grouped = (fact.join(dimension, on='nation')
                       .select(col.name, n=count(), total=col.cents.sum()).collect())
            result = sorted((row.name, row.n, row.total) for row in grouped)
            elapsed = perf_counter_ns() - start
            equal(result, expected)
            samples.append(dict(trial=trial, repeat=repeat, elapsed_ns=elapsed))
        print(f'trial {trial} verified', flush=True)
assert len(samples) == 15
report = dict(server_revision=revision, paired_run=paired['run'], input_digest=digest,
              oracle_groups=len(expected), status='verified', samples=samples,
              median_ms=median(s['elapsed_ns'] for s in samples) / 1e6)
suffix = f'-{args.arm}' if args.arm else ''
out = root / 'results' / f'native-supplier-{revision[:12]}{suffix}.json'
out.write_text(json.dumps(report, indent=2) + '\n')
print(report['status'], report['median_ms'], len(samples), flush=True)
