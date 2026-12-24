#!/usr/bin/env python3
"""Queries larger than memory, with small ones beside them, on one server in a container.

The data, the queries and the right answers are those of the check of OLAP-015. This journey has other
steps, named with --steps:

  load      the 20 GB table in one load, on the server with little memory
  alone     each query of --queries by itself, with 20 small queries per second beside it
  four      the same queries, 4 at once
  errors    a query that can't fit says what ran out, how much it had and what would change that
  little    a sort, a group and a join of 2 GB with 64 MiB for each task
  leave     a client that is killed takes its query with it, and a new server clears the old files

Results go to <out>/results.json as they come. With --reuse, a second run on the same --work starts from
the loaded tables.
"""
import argparse
import json
import re
import shutil
import subprocess
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'docs/testing/1.0.0/olap/helpers/OLAP-015'))

import check as tester  # noqa: E402
import data  # noqa: E402
import nabedra  # noqa: E402
import queries as Q  # noqa: E402
from nabedra import col, count  # noqa: E402

GIB, MIB = 1 << 30, 1 << 20
KINDS = {'s': 'sort', 'g': 'group', 'j': 'join', 'w': 'window'}
NINE = 's14,g05,g13,g14,g16,j07,j08,w18,w19'
SIZE = r'[\d.,]+ [kMGT]?B'
log = tester.log


class Context(tester.Context):
    def __init__(self, args):
        args.kind, args.part, args.pilot, args.no_container = 'all', 'all', False, False
        super().__init__(args)
        # A server without a configuration file is the one of `nabedra-db serve`.
        resources = json.loads(args.resources) if args.resources else None
        base = {'max_threads': 4, 'memory_limit_bytes': 3 * GIB, 'control_memory_reserve_bytes': 256 * MIB}
        self.profiles = {'test': (args.memory, resources),
                         'little': (args.memory, {**base, 'task_memory_limit_bytes': 64 * MIB})}
        self.results['profiles'] = self.profiles
        self.ready = self.work / 'ready.json'

    def problem(self, text):
        log('PROBLEM', text)
        self.results['problems'].append(text)
        self.save()


class Store(tester.Store):
    """The same object store, on a folder that can have the tables of an earlier run."""
    def __init__(self, work, again):
        if again:
            (work / 'store').rename(work / 'kept')
        real = tester.sh

        def start(*command, **more):
            if again and command[:2] == ('docker', 'run'):
                (work / 'store').rmdir()
                (work / 'kept').rename(work / 'store')
            return real(*command, **more)
        tester.sh = start
        try:
            super().__init__(work)
        finally:
            tester.sh = real


def found(ids, rows, huge):
    every = {q.id: q for kind in KINDS.values() for q in Q.queries(kind, rows, huge)}
    if ids in KINDS.values():
        return [q for q in every.values() if KINDS[q.id[0]] == ids]
    return [every[one] for one in ids.split(',') if one]


def prepare(ctx):
    args = ctx.args
    if args.reuse and ctx.ready.exists():
        saved = json.loads(ctx.ready.read_text())
        ctx.expected, ctx.points = saved['expected'], saved['points']
        ctx.small = {int(g): row for g, row in saved['small'].items()}
        missing = [q.id for q in ctx.queries if q.id not in ctx.expected]
        assert not missing, f'no right answer kept for {missing}'
        ctx.store = Store(ctx.work, True)
        return
    tester.prepare(ctx)
    ctx.store = Store(ctx.work, False)
    ctx.store.upload(ctx.work / 'data', 'raw')
    shutil.rmtree(ctx.work / 'data')
    ctx.loads = ['t']
    server = tester.Server(ctx, 'test').start()
    try:
        tester.load(ctx, server)
        peak = server.peak
        ctx.results['load']['peak'] = dict(peak)
        log('load, all tables', peak)
        if server.killed_for_memory():
            ctx.problem('the load killed the server')
    finally:
        server.stop()
    ctx.ready.write_text(json.dumps({'expected': ctx.expected, 'small': ctx.small, 'points': ctx.points}))


def judge(ctx, name):
    for qid, record in ctx.results['phases'].get(name, {}).items():
        if record['outcome'] != 'ok' or 'server_died' in record:
            said = record.get('message', record.get('difference', ''))
            ctx.problem(f'{name} {qid}: {record["outcome"]} {said[:300]}')
    small = ctx.results['small'].get(name, {})
    if small.get('success', 1) < .99:
        ctx.problem(f'{name}: {small["success"]:.1%} of the small queries succeeded')


def large(ctx, name, groups, profile='test', small=True):
    server = tester.Server(ctx, profile, env=ctx.env).start()
    beside, records = {}, ctx.results['phases'].setdefault(name, {})
    try:
        for group in groups:
            since = time.time()
            fresh = tester.phase(ctx, name, server, [group], lambda q: ctx.args.limit, small=small)
            beside['+'.join(q.id for q in group)] = ctx.results['small'].get(name, {})
            traced = trace(server, since) if server is fresh else None
            for query in group if traced else ():
                records[query.id]['trace'] = traced
            server = fresh
    finally:
        server.stop()
    sent, ok = (sum(one.get(key, 0) for one in beside.values()) for key in ('sent', 'ok'))
    ctx.results['small'][name] = {'sent': sent, 'ok': ok, 'success': round(ok / sent, 4), 'beside': beside} \
        if sent else {}
    judge(ctx, name)


def trace(server, since):
    """The most of each number that a build with a trace wrote, in MiB."""
    if 'NABEDRA_MEMORY_TRACE' not in server.env:
        return None
    text = tester.sh('docker', 'logs', '--since', f'{since:.3f}', server.name, check=False).stderr
    found = re.findall(r'most held (\d+) charged (\d+) gap (\d+) rss (\d+) kept (\d+)', text)
    names = ('held', 'charged', 'gap', 'rss', 'kept')
    return dict(zip(names, (max(map(int, one)) for one in zip(*found)))) if found else None


def fails(ctx, name, plan, *wanted, env=None):
    """A query that has to fail alone, with an error that has each of `wanted`."""
    server = tester.Server(ctx, 'test', env={**ctx.env, **(env or {})}).start()
    record = ctx.results.setdefault('errors', {})[name] = {}
    try:
        began = time.monotonic()
        try:
            plan(tester.tables(tester.database(ctx.args.limit))).collect()
            record['outcome'] = 'it finished'
        except nabedra.NabedraError as error:
            record.update(tester.failed(error), seconds=round(time.monotonic() - began, 1))
            said = record['message']
            missing = [one for one in wanted if not re.search(one, said)]
            record['outcome'] = 'as wanted' if not missing else f'without {missing}'
            sizes = re.search(rf'needs at least ({SIZE}) .*?gives? it ({SIZE})', said)
            if sizes and tester.parsed_size(sizes[1]) < tester.parsed_size(sizes[2]):
                record['outcome'] = 'it needs less than it had'
        if not server.alive():
            record['outcome'] = f'the server died: {server.death()}'
        else:
            tester.tables(tester.database(30))['s'].select(n=count()).collect()
    finally:
        server.stop()
    log('error', name, record)
    if record['outcome'] != 'as wanted':
        ctx.problem(f'errors {name}: {record["outcome"]} {record.get("message", "")}')
    ctx.save()


def errors(ctx):
    disk = (r'temporary disk', rf'needs at least {SIZE} of temporary disk and this worker gives it {SIZE}',
            r'NABEDRA_TEMP_BYTES')
    fails(ctx, 'disk', lambda t: t['t'].select(Q.T.id, Q.T.price, Q.T.pad).order_by(Q.T.price, Q.T.id)
          .limit(10, skip=ctx.args.rows // 2), *disk, env={'NABEDRA_TEMP_BYTES': str(100 * 10 ** 6)})
    # Half of all the texts are in one list, which can't be divided.
    fails(ctx, 'memory', lambda t: t['t'].select(Q.T.hot, texts=Q.T.pad.to_list())
          .select(col.hot, k=col.texts.list_length(), a=col.texts.list_contains('x')).order_by(col.k.desc(), col.hot)
          .limit(20), r'of memory', rf'needs at least {SIZE} of memory and this worker gives it {SIZE}',
          r'task_memory_limit_bytes')


def little(ctx):
    """2 GB of rows with 64 MiB for each task: what doesn't fit goes to disk in several rounds."""
    n = ctx.args.rows
    part = min(n, 5_500_000)
    few = Q.T.id < part
    made = [
        Q.Q('sort', 'a sort of 2 GB', lambda t: t['t'].where(few).select(Q.T.id, Q.T.price, Q.T.pad)
            .order_by(Q.T.pad, Q.T.id).limit(10, skip=part // 2)),
        Q.Q('group', 'a group by a long text', lambda t: t['t'].where(few).select(Q.T.pad, n=count())
            .select(groups=count(), rows=col.n.sum())),
        Q.Q('join', 'a join with long texts on both sides', lambda t: t['t'].where(few)
            .join(t['o'].where(Q.O.id < part), on=Q.T.id == Q.O.id)
            .select(k=count(), same=nabedra.when(Q.T.pad == Q.O.pad, 1).otherwise(0).sum())),
    ]
    # The rows of a group and a join follow from how the data is made. Those of the sort are the ones that
    # the server with more memory gives.
    server = tester.Server(ctx, 'test', env=ctx.env).start()
    try:
        rows = tester.answer_of(made[0].orm(tester.tables(tester.database(ctx.args.limit))).collect())
    finally:
        server.stop()
    ctx.expected.update(sort=rows, group=[[part, part]], join=[[part, part]])
    large(ctx, 'little', [[one] for one in made], profile='little', small=False)
    for name, record in ctx.results['phases']['little'].items():
        used = tester.parsed_size(record.get('memory', '0'))
        if used > 4 * 64 * MIB:
            ctx.problem(f'little {name}: used {record["memory"]} with 64 MiB for each of 4 tasks')


def leave(ctx):
    record = ctx.results['leave'] = {}
    server = tester.Server(ctx, 'test', env=ctx.env).start()
    try:
        for mode in ('collect', 'stream'):
            process = subprocess.Popen([sys.executable, str(Path(tester.__file__)), '--client', mode])
            held = tester.wait_for_disk(server, 50 * MIB)
            process.kill()
            process.wait()
            killed = time.monotonic()
            while server.temp_open()[0] and time.monotonic() - killed < 60:
                time.sleep(.1)
            took = round(time.monotonic() - killed, 1)
            record[mode] = {'bytes_when_killed': held, 'seconds_until_no_file': took}
            log('leave', mode, record[mode])
            if held < 50 * MIB or took > 10:
                ctx.problem(f'leave {mode}: {record[mode]}')
        folder = next(Path(server.spill).glob('nabedra-queries-*'))
        server.kill()
        planted = [folder / 'columnar-1-999999.arrow', folder / 'columnar-77-1.arrow', folder / 'of-something-else']
        for one in planted:
            one.write_bytes(b'left')
        server = server.restart()
        still = [one.name for one in planted if one.exists()]
        record['still_there_after_a_new_start'] = still
        log('leave', 'after a new start', still)
        if still:
            ctx.problem(f'leave: {still} survived a new start')
    finally:
        server.stop()


def run(ctx):
    args = ctx.args
    ctx.env = dict(one.split('=', 1) for one in args.env)
    ctx.queries = found(args.queries, args.rows, args.huge)
    ctx.results['queries'] = [{'id': q.id, 'text': q.text} for q in ctx.queries]
    steps = args.steps.split(',')
    try:
        prepare(ctx)
        if 'alone' in steps:
            large(ctx, 'alone', [[q] for q in ctx.queries])
        if 'four' in steps:
            groups = [[] for _ in range(-(-len(ctx.queries) // 4))]
            for number, query in enumerate(sorted(ctx.queries, key=lambda q: not q.wide)):
                groups[number % len(groups)].append(query)
            large(ctx, 'four', groups)
        for name, step in (('errors', errors), ('little', little), ('leave', leave)):
            if name in steps:
                step(ctx)
    except Exception:
        ctx.problem(traceback.format_exc())
    finally:
        if hasattr(ctx, 'store'):
            ctx.store.remove()
        ctx.save()


def table(ctx):
    for name, records in ctx.results['phases'].items():
        print(f'\n{name}: query, seconds, counted memory, most anonymous memory, temporary disk, outcome')
        for qid, one in records.items():
            print(f'  {qid:6} {one.get("seconds")!s:>8} {one.get("memory")!s:>10} '
                  f'{one.get("server_anon", 0) / MIB:8.0f} MiB {one.get("server_temp", 0) / 1e9:6.2f} GB '
                  f'{one["outcome"]} {one.get("trace", "")} {one.get("message", "")[:200]}')
        small = ctx.results['small'].get(name) or {}
        print('  small queries:', small.get('success'), *small.get('beside', {}).items(), sep='\n    ')
    print('\nservers:', *ctx.results['servers'], sep='\n  ')


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--work', required=True)
    parser.add_argument('--out', required=True)
    parser.add_argument('--steps', default='load,alone')
    parser.add_argument('--queries', default=NINE, help='ids with commas between them, or a kind')
    parser.add_argument('--rows', type=int, default=40_000_000)
    parser.add_argument('--huge', type=int, default=5_000)
    parser.add_argument('--memory', default='4g', help='what the container may have')
    parser.add_argument('--resources', help='JSON for --resources-config')
    parser.add_argument('--limit', type=int, default=1800, help='seconds for one query')
    parser.add_argument('--budget', type=int, default=18_000)
    parser.add_argument('--env', action='append', default=[])
    parser.add_argument('--reuse', action='store_true')
    ctx = Context(parser.parse_args())
    run(ctx)
    table(ctx)
    problems = ctx.results['problems']
    print(f'\n{len(problems)} problems', *problems, sep='\n  ', flush=True)
    return bool(problems)


if __name__ == '__main__':
    sys.exit(main())
