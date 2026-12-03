"""Repeat the original Spark join alone on the same three committed fixtures."""
from argparse import Namespace
import json
from pathlib import Path
from statistics import median
from time import perf_counter_ns

from benchmark_three_vm import SparkBackend, equal, fixture, oracle


root = Path('/mnt/bench')
paired = json.loads((root / 'results/count-candidate-spark.json').read_bytes())
rows, nations, digest = fixture(99000, 1000, root / 'data/supplier.jsonl', root / 'data/nation.jsonl')
equal(digest, paired['fixture']['sha256'])
expected = oracle(rows, nations, paired['fixture']['filter_nation'])['keyed_join']
params = Namespace(spark_master='spark://192.168.247.11:7077',
                   spark_master_ui='http://192.168.247.11:8080', timeout=60,
                   spark_conf=[('spark.driver.host', '192.168.247.11'),
                               ('spark.executor.memory', '1200m')], spark_jars=None,
                   spark_output_root=paired['settings']['spark_output_root'])
backend = SparkBackend(params, nations, paired['run'])
samples = []
try:
    topology = backend.topology()
    for trial in range(1, 4):
        backend.start_trial(f"{paired['run']}_{trial}")
        for repeat in range(5):
            start = perf_counter_ns()
            grouped = backend.keyed_join()
            elapsed = perf_counter_ns() - start
            equal(grouped, expected)
            samples.append(dict(trial=trial, repeat=repeat, elapsed_ns=elapsed))
        print(f'trial {trial} verified', flush=True)
finally:
    backend.close()
assert len(samples) == 15
report = dict(spark_version=topology['spark_version'], workers=topology['executor_hostnames'],
              paired_run=paired['run'], input_digest=digest, oracle_groups=len(expected),
              samples=samples, median_ms=median(s['elapsed_ns'] for s in samples) / 1e6)
(root / 'results/spark-supplier-join-only.json').write_text(json.dumps(report, indent=2) + '\n')
print('verified', report['median_ms'], len(samples), flush=True)
