"""TPC-H on two builds of the server, in turns on one machine: how much slower or faster the new one is.

    python scripts/testing/olap_speed_ab.py --old nabedra-db.old --new nabedra-db --work DIR --out DIR --scale 1

The store, the server and the 22 questions are those of the check of OLAP-012. The tables are written once,
by the old build. In each turn a new server answers all questions once without counting, and then three times.
Fails when a build answers a question in another way than the other, or when the new one takes more than 5%
longer. Needs Docker, duckdb and boto3.
"""
import argparse
import json
import statistics
import sys
import traceback
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'docs/testing/1.0.0/olap/helpers/OLAP-012'))
import check as tpch  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--old', type=Path, required=True)
    parser.add_argument('--new', type=Path, required=True)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--scale', type=float, default=1)
    parser.add_argument('--turns', type=int, default=5)
    parser.add_argument('--most', type=float, default=1.05)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    builds = {name: SimpleNamespace(binary=getattr(args, name).resolve(), work=args.work, logs=args.out)
              for name in ('old', 'new')}
    runs = {(name, kind): [] for name in builds for kind in ('files', 'tables')}
    peaks, answers, problems = {name: [] for name in builds}, {}, []
    try:
        store = tpch.Store(args.work / 'store')
        tpch.generate(args.work / 'small', args.scale, 1)
        store.upload(args.work / 'small', 'small')
        server = tpch.Server(builds['old'], store)
        saved = tpch.save_tables(server.db, tpch.Result(args.out))
        server.close()
        problems += [f'saving {table}: {one["error"]}' for table, one in saved.items() if 'error' in one]
        for turn in range(args.turns):
            for name in ('old', 'new') if turn % 2 == 0 else ('new', 'old'):
                server = tpch.Server(builds[name], store)
                for round_ in range(4):
                    for kind in ('files', 'tables'):
                        took = []
                        for number, question in enumerate(tpch.queries.QUERIES, 1):
                            got = tpch.ask(question, tpch.source(server.db, tpch.SMALL, kind), args.scale)
                            took.append(got['seconds'])
                            rows = got.get('error') or got['rows']
                            if 'error' in got or answers.setdefault(number, rows) != rows:
                                problems.append(f'q{number:02} {name} {kind}: {str(rows)[:300]}')
                        if round_:
                            runs[name, kind].append(took)
                peaks[name].append(server.peak())
                server.close()
                tpch.say(turn, name, *(f'{kind} {statistics.median(map(sum, runs[name, kind])):.2f} s'
                                       for kind in ('files', 'tables')), 'peak', peaks[name][-1])
    except Exception:
        problems.append(traceback.format_exc())
    finally:
        tpch.clean()
    ratios = {}
    for kind in ('files', 'tables'):
        if not runs['new', kind] or not runs['old', kind]:
            continue
        old, new = (statistics.median(map(sum, runs[name, kind])) for name in ('old', 'new'))
        ratios[kind] = new / old
        print(f'\n{kind}: old {old:.2f} s, new {new:.2f} s, {new / old:.3f} times. Each question, old and new:')
        for number in range(22):
            a, b = (statistics.median(one[number] for one in runs[name, kind]) for name in ('old', 'new'))
            print(f'  q{number + 1:02} {a:6.3f} {b:6.3f} {b / a:5.2f}')
        if new / old > args.most:
            problems.append(f'{kind}: the new build takes {new / old:.3f} times as long')
    print('\npeak memory:', peaks)
    (args.out / 'speed.json').write_text(json.dumps({
        'scale': args.scale, 'ratios': ratios, 'peaks': peaks, 'problems': problems,
        'runs': {f'{name} {kind}': each for (name, kind), each in runs.items()}}, indent=1))
    print(f'\n{len(problems)} problems', *problems, sep='\n  ')
    sys.exit(bool(problems))


if __name__ == '__main__':
    main()
