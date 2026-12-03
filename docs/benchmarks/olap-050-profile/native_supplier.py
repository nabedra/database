"""Time one public native grouped join per call on the original supplier fixtures."""
from argparse import Namespace
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns

from benchmark_three_vm import NabedraBackend, equal, fixture, oracle


root = Path('/mnt/bench')
revision = sys.argv[1]
paired = json.loads((root / 'results/count-candidate-spark.json').read_bytes())
supplement = json.loads((root / 'results/count-candidate-sdk-join.json').read_bytes())
equal(supplement['paired_run'], paired['run'])
rows, nations, digest = fixture(99000, 1000, root / 'data/supplier.jsonl', root / 'data/nation.jsonl')
equal(digest, paired['fixture']['sha256'])
expected = oracle(rows, nations, paired['fixture']['filter_nation'])['keyed_join']
params = Namespace(nabedra_url='https://192.168.247.11:8040', timeout=120, batch_size=5000,
                   nabedra_auth_file=Path('/home/ubuntu/nb-test/auth'),
                   nabedra_ca_file=Path('/home/ubuntu/nb-test/ca.pem'))
backend = NabedraBackend(params)
samples = []
try:
    backend.topology()
    dimension = backend.database.table(supplement['dimension_table'])
    for trial in range(1, 4):
        fact = backend.database.table(f"{paired['run']}_{trial}")
        for repeat in range(5):
            start = perf_counter_ns()
            grouped = fact.inner_join(
                dimension, left_on='nation', right_on='nation',
                group_by=[('right', 'name')],
                aggregates={'n': ('count',), 'total': ('sum', 'left', 'cents')},
            ).collect()
            result = sorted((row['key'][0], row['values']['n'], row['values']['total'])
                            for row in grouped)
            elapsed = perf_counter_ns() - start
            equal(result, expected)
            samples.append(dict(trial=trial, repeat=repeat, elapsed_ns=elapsed))
finally:
    backend.close()
assert len(samples) == 15
report = dict(server_revision=revision, paired_run=paired['run'], input_digest=digest,
              oracle_groups=len(expected), status='verified', samples=samples,
              median_ms=median(s['elapsed_ns'] for s in samples) / 1e6)
out = root / 'results' / f'native-supplier-{revision[:12]}.json'
out.write_text(json.dumps(report, indent=2) + '\n')
print(report['status'], report['median_ms'], len(samples), flush=True)
