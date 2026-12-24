#!/usr/bin/env python3
"""OLAP-007, "Sums, counts and averages are exact or an error".

    check.py --bins DIR --ts DIR --out DIR [--only sets,counts,large,control] [--sets N] [--large-rows N]

DIR of --bins holds `real`, `hooks` and `control` (see run.sh), and DIR of --ts has the TypeScript package
installed. Every "machine" is a process of the server with its own folder, key and port, and its own way to a
local S3 bucket. Which machine read which file is what shows that the work of a query was divided.
"""
import argparse
import hashlib
import json
import os
import secrets
import shutil
import sys
import tempfile
import time
import traceback
from pathlib import Path

import reference as R
import counts
import gallery
import large
import suite
from cluster import Cluster, Store

SENTENCES = {
    '1': 'Integer and decimal results equal a calculation with unlimited precision',
    '2': "Every overflow is an error with the column's name",
    '3': 'Float sums are the same bytes on 1, 2 and 3 workers and within 1 part in 10^12 of the exact value',
    '4': 'Counts above 2^53 are right in both ORMs',
    'control': 'A build that adds partial sums in the order of arrival gives different bytes between runs and fails (3)',
}
# Small partitions, so that a small table has several files.
PARTITION = '8 KiB'


def options():
    parser = argparse.ArgumentParser()
    parser.add_argument('--bins', required=True, type=Path)
    parser.add_argument('--ts', required=True, type=Path)
    parser.add_argument('--out', required=True, type=Path)
    parser.add_argument('--only', default='counts,sets,large,control')
    parser.add_argument('--sets', type=int, default=1000, help='how many of the 1,000 data sets, spread over all')
    parser.add_argument('--large-rows', type=int, default=10_000_000)
    parser.add_argument('--seed', type=int, default=7)
    return parser.parse_args()


def control(cluster, seed, chosen, results):
    """The build that adds in the order of arrival must fail (3) by the same comparisons."""
    report = suite.Report()
    run = suite.Suite(cluster, report, seed, chosen)
    run.reads, run.files = {}, {}
    run.load()
    cluster.restart()
    run.ask(1)
    cluster.grow()
    cluster.grow()
    cluster.restart()
    run.ask(3)
    for repeat in range(1, 6):
        run.ask(3, repeat=repeat)
    differing = run.between_runs()

    def groups_of(repeat, index):
        return run.answers[(3, repeat, index)]

    between = [found['index'] for found in run.sets
               if len({json.dumps({name: both for name, both in groups_of(repeat, found['index']).items() if name != 'over'},
                                  sort_keys=True) for repeat in range(6)}) > 1]
    results['control'] = dict(data_sets=len(chosen), differ_between_runs_on_3_machines=len(between),
                              differ_between_1_and_3_machines_or_runs=len(differing),
                              problems=dict(report.problems), division=run.division(3),
                              examples={k: v[:3] for k, v in report.examples.items() if k.startswith(('3', 'rule'))})
    return bool(between) and any(key.startswith('3:') for key in report.problems)


def main():
    began = time.time()
    args = options()
    args.out.mkdir(parents=True, exist_ok=True)
    logs = args.out / 'logs'
    logs.mkdir(exist_ok=True)
    only = set(args.only.split(','))
    work = Path(tempfile.mkdtemp(prefix='t07-'))
    store = Store('t07key' + secrets.token_hex(4), secrets.token_hex(20))
    report = suite.Report()
    results = dict(seed=args.seed, sentences=SENTENCES, processors=os.cpu_count(),
                   binaries={name: hashlib.sha256((args.bins / name).read_bytes()).hexdigest()
                             for name in ('real', 'hooks', 'control')})
    ran, errors, clusters = set(), [], []

    def save():
        results.update(counts=dict(report.counts), problems=dict(report.problems), examples=report.examples,
                       errors=errors)
        (args.out / 'results.json').write_text(json.dumps(results, indent=1, default=str))

    def part(name, sentences, work_of):
        if name not in only:
            return
        start = time.time()
        print('==', name, flush=True)
        try:
            work_of()
            ran.update(sentences)
        except Exception:
            errors.append(dict(part=name, error=traceback.format_exc()[-3000:]))
            print(traceback.format_exc(), flush=True)
        finally:
            while clusters:
                clusters.pop().stop()
            results[f'{name}_total_s'] = round(time.time() - start, 1)
            save()

    def cluster(label, binary, partition, env=None):
        made = Cluster(label, args.bins / binary, store, work, logs, partition, env)
        clusters.append(made)
        made.start()
        return made

    hooks = {'NABEDRA_TEST_OLAP_PIECE_BYTES': '1'}
    total = len(R.plan())
    chosen = [index * total // args.sets for index in range(args.sets)]
    float_sets = []

    def of_counts():
        counts.run(cluster('counts', 'real', '64 MiB'), report, store, args.ts, results)

    def of_sets():
        made = cluster('sets', 'hooks', PARTITION, hooks)
        first = {'loaded': True}

        def at_each(workers):
            gallery.run(made, report, workers, first.pop('loaded', False))

        run = suite.run(made, report, args.seed, chosen, results, at_each=at_each)
        kinds = {}
        for found in run.sets:
            name = f"{found['kind'][0]}{found['kind'][1] if found['kind'][0] != 'dec' else ''} {found['how']}"
            kinds[name] = kinds.get(name, 0) + 1
        results['data_sets'] = dict(count=len(run.sets), rows=sum(len(s['rows']) for s in run.sets),
                                    largest=max(len(s['rows']) for s in run.sets), by_kind=kinds,
                                    tables=len(run.files))
        float_sets.extend(found['index'] for found in run.sets
                          if found['kind'][0] == 'float' and found['how'] in ('mixed', 'money', 'lose', 'cancel', 'wide')
                          and run.files.get(f"d{found['index']}", 0) >= 3)

    def of_large():
        large.run(cluster('large', 'real', '4 MiB'), report, store, args.large_rows, results, args.seed)

    def of_control():
        # Data sets of several files, whose partial sums lose digits when they are added as floats.
        picked = float_sets[:40] or [index for index in chosen if R.plan()[index][0] == 'float'
                                     and len(R.data_set(args.seed, index)['rows']) > 1000][:40]
        ok = control(cluster('control', 'control', PARTITION, hooks), args.seed, picked, results)
        if not ok:
            report.wrong('control', 'the control did not fail (3)', results.get('control'))

    try:
        store.start()
        part('counts', ['4'], of_counts)
        part('sets', ['1', '2', '3'], of_sets)
        part('large', ['1', '2', '3'], of_large)
        part('control', ['control'], of_control)
    finally:
        for one in clusters:
            one.stop()
        store.stop()
        shutil.rmtree(work, ignore_errors=True)
    for log in logs.glob('*.log'):
        if log.stat().st_size > 200_000:
            log.write_bytes(log.read_bytes()[-200_000:])

    failed = {key.split(':')[0] for key in report.problems} - {'rule'}
    verdicts = {key: 'FAILED' if key in failed else 'held' if key in ran else 'not run' for key in SENTENCES}
    results['verdicts'] = verdicts
    save()
    print(json.dumps(dict(verdicts=verdicts, counts=report.counts, problems=report.problems,
                          errors=errors), indent=1, default=str))
    bad = sum(v != 'held' for v in verdicts.values()) + len(errors) + ('setup' in failed)
    print(f'Ran {len(SENTENCES)} tests in {time.time() - began:.1f}s')
    print()
    print(f'FAILED (failures={bad})' if bad else 'OK')
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
