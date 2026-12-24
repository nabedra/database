"""The comparisons of plans with DuckDB, on a server with its defaults and on one with little memory.

    python scripts/testing/olap_plans_with_little.py --binary nabedra-db --work DIR --out DIR

Runs olap_plans_against_duckdb.py: the plan vectors, random plans, and TPC-H at scale 0.1. The second server has
4 threads with 16 MiB for each task, so that the larger questions use temporary disk. Needs Docker, duckdb and
boto3.
"""
import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'docs/testing/1.0.0/olap/helpers/OLAP-012'))
import check as tpch  # noqa: E402

MIB = 1 << 20
LITTLE = {'max_threads': 4, 'memory_limit_bytes': 2048 * MIB, 'task_memory_limit_bytes': 16 * MIB,
          'control_memory_reserve_bytes': 256 * MIB}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    resources = args.work / 'little.json'
    resources.write_text(json.dumps(LITTLE))
    little = args.work / 'little.sh'
    little.write_text(f'#!/bin/sh\nexec "{args.binary.resolve()}" "$@" --resources-config "{resources}"\n')
    little.chmod(0o755)
    plans = ROOT / 'scripts/testing/olap_plans_against_duckdb.py'
    asked = (['vectors'], ['random', '--seed', '7', '--queries', '400'], ['tpch', '--scale', '0.1'])
    failed = []
    for name, binary in (('defaults', args.binary.resolve()), ('little', little)):
        work = args.work / name
        try:
            # TPC-H keeps its tables, including orders, which the vectors also create.
            store = tpch.Store(work / 'store')
            server = tpch.Server(SimpleNamespace(binary=binary, work=work, logs=args.out), store)
            for what in asked:
                larger = ['--little', '--rows', '60000', '--queries', '150']
                more = larger if name == 'little' and what[0] == 'random' else []
                done = subprocess.run([sys.executable, str(plans), *what, *more, '--url', server.url],
                                      env={**os.environ, 'NABEDRA_TOKEN': tpch.TOKEN}, capture_output=True, text=True)
                tpch.say(name, *what, 'ended with', done.returncode, '\n' + (done.stdout + done.stderr)[-1500:])
                if done.returncode or server.process.poll() is not None:
                    failed.append(f'{name} {" ".join(what)}')
            tpch.say(name, 'peak', server.peak())
            server.close()
        finally:
            tpch.clean()
    print('failed:', failed or 'none')
    sys.exit(bool(failed))


if __name__ == '__main__':
    main()
