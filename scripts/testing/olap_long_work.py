#!/usr/bin/env python3
"""Saves, loads, exports and queries that take long, on three machines in containers.

Every program reaches its machine through a proxy that cuts a connection on which nothing has travelled for 30 s.
The machines share a local bucket, whose answers the journey can hold back. What a job leaves is compared with
DuckDB, row by row.

    python scripts/testing/olap_long_work.py --binary nabedra-db --typescript orm/typescript/dist --rows 10000000

jobs      20 saves: every row, a tenth of them, and 100,000, 1,000 and 1 groups, each as create, replace, append and
          merge. The machine that does the work of --killed of them dies in the middle, and the program gets its answer.
long      A query, a save and an export that take longer than any limit of a connection.
together  Two programs send one job at the same moment, and one sends a job that is already running.
clash     A save and a load that have to fail do so while others use the table, and never say "done".
others    While one save waits for the bucket, other tables answer.

Needs Docker, Node, and a Python with duckdb. Containers and the network are called ndb-lw-* and are gone at the end.
"""
import argparse
import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
from decimal import Decimal
import json
from pathlib import Path
import random
import re
import secrets
import subprocess
import sys
import tempfile
import threading
import time

import duckdb

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'orm/python/src'))

from nabedra import Column, Database, Model, column, count, when  # noqa: E402
from olap_files import KEY, REGION, SECRET, Bucket, Proxy  # noqa: E402
from olap_machines import IMAGE, RUSTFS, run  # noqa: E402

PREFIX = f'ndb-lw-{secrets.token_hex(2)}-'
# As long as the load balancers of the clouds wait, and less than the proxies that people run.
IDLE_SECONDS = 30
MODES = ('create', 'replace', 'append', 'merge')
DATA = re.compile(r'/tables/[0-9a-f-]{36}/[^?]+\.parquet')

# The program of a user in TypeScript. It gets one job and says what it got.
PROGRAM = r'''
const spec = JSON.parse(process.argv[2])
const { Database, alias, model, int, decimal, text, date, count } = await import(spec.orm)
const Src = model("src", { id: int(), v: int(), price: decimal(12, 2), name: text(), day: date() })
const Pair = model("pairs", { id: int(), k: int() })
const db = new Database(spec.url, spec.token, { mode: "olap", timeout: spec.timeout })
function save() {
  const src = db.table(Src), same = { total: Src.price, label: Src.name, day: Src.day }
  if (spec.size === spec.rows) return src.select({ k: Src.id, n: Src.v, ...same })
  if (spec.size === spec.rows / 10) return src.where(Src.id.mod(10).eq(4)).select({ k: Src.id, n: Src.v, ...same })
  const totals = [count(), Src.price.sum(), Src.name.max(), Src.day.min()]
  const [n, total, label, day] = spec.size === 1 ? [totals[0], ...totals.slice(1).map(one => one.optional())] : totals
  return src.select({ k: spec.size === 1 ? Src.id.min().optional() : Src.id.mod(spec.size), n, total, label, day })
}
let said
try {
  if (spec.what === "save") said = { rows: Number(await save().save(spec.table, spec.mode, { job: spec.job })) }
  else if (spec.what === "pairs") {
    const Other = alias(Pair)
    said = { rows: Number(await db.table(Pair).join(db.table(Other), Pair.k.eq(Other.k)).select({ k: Pair.k }).count()) }
  }
} catch (error) {
  said = { error: error?.constructor?.name, message: String(error?.message) }
}
process.stdout.write(JSON.stringify(said) + "\n")
'''


class Src(Model, table='src'):
    id: Column[int]
    v: Column[int]
    price: Column[Decimal] = column(digits=12, scale=2)
    name: Column[str]
    day: Column[dt.date]


class Pair(Model, table='pairs'):
    id: Column[int]
    k: Column[int]


def out(name, **options):
    """The model of a table that the jobs write."""
    fields = dict(k=Column[int], n=Column[int], total=Column[Decimal], label=Column[str], day=Column[dt.date])
    return type('Out', (Model,), dict(__annotations__=fields, total=column(digits=38, scale=2)), table=name, **options)


def question(db, rows, size):
    """The rows of one job: every row of src, a tenth of them, or groups."""
    src, same = db.table(Src), dict(total=Src.price, label=Src.name, day=Src.day)
    if size == rows:
        return src.select(k=Src.id, n=Src.v, **same)
    if size == rows // 10:
        return src.where(Src.id % 10 == 4).select(k=Src.id, n=Src.v, **same)
    totals = dict(total=Src.price.sum(), label=Src.name.max(), day=Src.day.min())
    if size == 1:
        # There are no totals of no rows.
        return src.select(k=Src.id.min().optional(), n=count(), **{name: one.optional() for name, one in totals.items()})
    return src.select(k=Src.id % size, n=count(), **totals)


def expected(folder, rows, size, mode):
    """The same in DuckDB, with what the table held before."""
    src = f"read_parquet('{folder}/src-*.parquet')"
    if size in (rows, rows // 10):
        where = '' if size == rows else 'WHERE id % 10 = 4'
        new = f'SELECT id AS k, v AS n, price::DECIMAL(38, 2) AS total, name AS label, day FROM {src} {where}'
    else:
        key, group = ('min(id)', '') if size == 1 else (f'id % {size}', 'GROUP BY 1')
        new = (f'SELECT {key} AS k, count(*) AS n, sum(price)::DECIMAL(38, 2) AS total, max(name) AS label, '
               f'min(day) AS day FROM {src} {group}')
    old = f"SELECT * FROM read_parquet('{folder}/old.parquet')"
    if mode == 'append':
        return f'{new} UNION ALL {old}'
    if mode == 'merge':
        return f'WITH new AS ({new}) SELECT * FROM new UNION ALL {old} WHERE k NOT IN (SELECT k FROM new)'
    return new


def wait_for(what, condition, timeout=120, step=0.2):
    end = time.time() + timeout
    while not (value := condition()):
        if time.time() > end:
            raise TimeoutError(f'{what}: not within {timeout} s')
        time.sleep(step)
    return value


def said(call):
    """What a program is told, and after how long."""
    began = time.time()
    try:
        answer = dict(rows=call())
    except Exception as error:
        answer = dict(error=type(error).__name__, message=str(error)[:300])
    return dict(answer, seconds=round(time.time() - began, 1))


class Cutter:
    """What stands between the programs and a machine. It cuts a connection on which nothing travels."""

    def __init__(self, to):
        self.to, self.cuts = to, 0
        ready = threading.Event()

        async def serve():
            server = await asyncio.start_server(self.one, '127.0.0.1', 0)
            self.port = server.sockets[0].getsockname()[1]
            ready.set()
            await server.serve_forever()

        threading.Thread(target=lambda: asyncio.run(serve()), daemon=True).start()
        ready.wait()

    async def one(self, reader, writer):
        try:
            above, below = await asyncio.open_connection(*self.to)
        except OSError:
            writer.close()
            return
        last, open_ = time.monotonic(), True

        async def pipe(source, sink):
            nonlocal last, open_
            try:
                while data := await source.read(1 << 16):
                    last = time.monotonic()
                    sink.write(data)
                    await sink.drain()
            except OSError:
                pass
            open_ = False

        pipes = [asyncio.create_task(pipe(reader, below)), asyncio.create_task(pipe(above, writer))]
        while open_:
            await asyncio.sleep(0.05)
            if time.monotonic() - last > IDLE_SECONDS:
                self.cuts += 1
                break
        for side in (writer, below):
            side.close()
        for one in pipes:
            one.cancel()


class Machine:
    def __init__(self, world, name):
        self.world, self.name = world, PREFIX + name
        run('docker', 'run', '-d', '--init', '--name', self.name, '--network', PREFIX + 'net', '--cpus', '2',
            '--memory', world.options.memory, '-w', '/data', '-v', f'{world.options.binary.resolve()}:/usr/local/bin/nabedra-db:ro',
            '-v', f'{ROOT}/orm/python/src/nabedra:/opt/nabedra/nabedra:ro', '-e', 'PYTHONPATH=/opt/nabedra',
            '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'NABEDRA_SERVER_BINARY=/usr/local/bin/nabedra-db',
            '-e', f'AWS_ENDPOINT_URL_S3=http://{world.gateway}:{world.proxy.port}', '-e', f'AWS_REGION={REGION}',
            '-e', f'AWS_ACCESS_KEY_ID={KEY}', '-e', f'AWS_SECRET_ACCESS_KEY={SECRET}', '-e', 'AWS_EC2_METADATA_DISABLED=true',
            '-e', 'NABEDRA_S3_FORCE_PATH_STYLE=true', '-e', 'NABEDRA_FILES=s3://outside/raw,s3://outside/out',
            IMAGE, 'sleep', 'infinity')
        self.address = run('docker', 'inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}',
                           self.name).stdout.strip()
        # A server without a certificate answers its own machine only.
        subprocess.run(['docker', 'exec', '-i', self.name, 'sh', '-c', 'cat > /forward.py'], input=FORWARD, text=True, check=True)
        run('docker', 'exec', '-d', self.name, 'python3', '/forward.py')
        self.cutter = Cutter((self.address, 9000))
        self.url = f'http://127.0.0.1:{self.cutter.port}'

    def shell(self, line, check=True, timeout=120, text=None):
        given = dict(input=text) if text else {}
        return run('docker', 'exec', '-i', self.name, 'sh', '-c', line, check=check, timeout=timeout, **given)

    def serve(self):
        run('docker', 'exec', '-d', self.name, 'sh', '-c', 'echo $$ > /tmp/pid; exec nabedra-db machine serve >> /data/serve.log 2>&1')

    def kill(self):
        self.shell('kill -9 $(cat /tmp/pid)', check=False)

    def ready(self):
        return self.shell('python3 -c "import urllib.request as r; r.urlopen(\'http://127.0.0.1:8000/health/ready\', timeout=3)"',
                          check=False).returncode == 0

    def db(self, timeout=60):
        return Database(self.url, self.world.token, mode='olap', timeout=timeout)


FORWARD = '''
import asyncio
async def pipe(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    writer.close()
async def one(reader, writer):
    try:
        above, below = await asyncio.open_connection('127.0.0.1', 8000)
    except OSError:
        return writer.close()
    await asyncio.gather(pipe(reader, below), pipe(above, writer))
async def main():
    await (await asyncio.start_server(one, '0.0.0.0', 9000)).serve_forever()
asyncio.run(main())
'''


class World:
    def __init__(self, options, folder):
        self.options, self.folder, self.results, self.failures = options, folder, [], []
        self.random = random.Random(options.seed)
        self.duck = duckdb.connect()
        self.duck.execute(f"SET temp_directory = '{folder}/duck'; SET memory_limit = '3GB'")
        (folder / 'program.mjs').write_text(PROGRAM)

    def record(self, name, passed, **facts):
        self.results.append(dict(name=name, passed=bool(passed), **facts))
        if not passed:
            self.failures.append(name)
        print(time.strftime('%H:%M:%S'), 'PASS' if passed else 'FAIL', name, json.dumps(facts, default=str), flush=True)
        if self.options.out:
            self.options.out.mkdir(parents=True, exist_ok=True)
            (self.options.out / 'results.json').write_text(json.dumps(self.results, indent=1, default=str))

    def data(self):
        rows, folder = self.options.rows, self.folder
        for part in range(4):
            self.duck.execute(f"""COPY (SELECT range::BIGINT AS id, (hash(range) % 1000)::BIGINT AS v,
                ((hash(range, 1) % 1000000)::BIGINT::DECIMAL(18, 0) * 0.01)::DECIMAL(12, 2) AS price,
                'n' || lpad((hash(range, 2) % 100000)::VARCHAR, 5, '0') AS name,
                DATE '2000-01-01' + (hash(range, 3) % 9000)::INTEGER AS day
                FROM range({part * rows // 4}, {(part + 1) * rows // 4})) TO '{folder}/src-{part}.parquet'""")
        # Keys below zero stay after a merge, and a merge can replace the others.
        half = rows // 100
        self.duck.execute(f"""COPY (SELECT k::BIGINT AS k, -1::BIGINT AS n, (-1)::DECIMAL(38, 2) AS total, 'old' AS label,
            DATE '1999-01-01' AS day FROM (SELECT range - {half} AS k FROM range({half}) UNION ALL
            SELECT range * 2 FROM range({half}))) TO '{folder}/old.parquet'""")
        self.duck.execute(f"COPY (SELECT range::BIGINT AS id, range % 2 AS k FROM range({self.options.pairs})) "
                          f"TO '{folder}/pairs.parquet'")
        # One row of the last thousand has a key that the table has already.
        self.duck.execute(f"""COPY (SELECT CASE WHEN range = 999 THEN 0 ELSE range + 2000000000 END::BIGINT AS k,
            1::BIGINT AS n, 1::DECIMAL(38, 2) AS total, 'x' AS label, DATE '2001-01-01' AS day FROM range(1000))
            TO '{folder}/clash.parquet'""")

    def start(self):
        run('docker', 'network', 'create', PREFIX + 'net')
        self.gateway = run('docker', 'network', 'inspect', '-f', '{{(index .IPAM.Config 0).Gateway}}', PREFIX + 'net').stdout.strip()
        run('docker', 'run', '-d', '--name', PREFIX + 'store', '--network', PREFIX + 'net', '-e', 'RUSTFS_ADDRESS=0.0.0.0:9000',
            '-e', 'RUSTFS_CONSOLE_ENABLE=false', '-e', f'RUSTFS_REGION={REGION}', '-e', f'RUSTFS_ACCESS_KEY={KEY}',
            '-e', f'RUSTFS_SECRET_KEY={SECRET}', RUSTFS, timeout=600)
        store = run('docker', 'inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}', PREFIX + 'store').stdout.strip()
        self.bucket, self.proxy = Bucket(f'http://{store}:9000'), Proxy(9000, to=store, listen='0.0.0.0')

        def made():
            try:
                for name in ('database', 'outside'):
                    self.bucket.call('PUT', f'/{name}')
                return True
            except (OSError, AssertionError):
                return False
        wait_for('the bucket', made, 60)
        self.data()
        for path in self.folder.glob('*.parquet'):
            self.bucket.put(f'raw/{path.name}', path.read_bytes())
        first = Machine(self, 'm1')
        first.shell('python3 -m nabedra.cli database init --storage s3://database/work')
        first.serve()
        wait_for('the first machine', first.ready)
        self.token = json.loads(first.shell('cat nabedra-database.auth.json').stdout)['data_token']
        until = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)).strftime('%Y-%m-%dT%H:%MZ')
        invited = first.shell(f'nabedra-db machine invite --reusable --until {until}').stdout
        self.machines = [first]
        for name in ('m2', 'm3'):
            machine = Machine(self, name)
            machine.shell(f'nabedra-db machine join {first.address}:8000 --token-stdin',
                          text=re.search(r'nabedra-join-[0-9a-f]+', invited)[0])
            machine.serve()
            self.machines.append(machine)
        for machine in self.machines:
            wait_for('a machine', machine.ready)
        self.all_work()
        db = self.machines[0].db(600)
        for name, model in (('src', Src), ('pairs', Pair)):
            answer = said(lambda: db.read(f's3://outside/raw/{name}{"-*" if name == "src" else ""}.parquet', model).save(name))
            wanted = self.options.rows if name == 'src' else self.options.pairs
            if answer.get('rows') != wanted:
                # It can still be running.
                wait_for('the source', lambda: said(db.table(name).count).get('rows') == wanted, 600, 2)
            self.record(f'the source {name} is saved', answer.get('rows') == wanted, **answer)

    def all_work(self):
        def working():
            listed = self.machines[0].shell('nabedra-db machine machines --json', check=False).stdout
            try:
                return [one['state'] for one in json.loads(listed)['machines']] == ['works'] * 3
            except (ValueError, KeyError):
                return False
        wait_for('three machines work', working, 180, 1)

    def leader(self):
        """The machine that does the saves, as the bucket says."""
        control = json.loads(self.bucket.call('GET', '/database/work/cluster/control.json'))
        listed = json.loads(self.bucket.call('GET', '/database/work/cluster/machines.json'))
        chosen = control['scheduler']['coordinator_node']
        address = next(one['address'] for one in listed['machines'] if one['id'] == chosen)
        return next(one for one in self.machines if address.startswith(one.address + ':'))

    def typescript(self, machine, timeout=60, **spec):
        spec = dict(spec, url=machine.url, token=self.token, rows=self.options.rows, timeout=timeout,
                    orm=(self.options.typescript.resolve() / 'index.js').as_uri())
        began = time.time()
        ended = subprocess.run(['node', str(self.folder / 'program.mjs'), json.dumps(spec)], capture_output=True, text=True,
                               timeout=self.options.patience)
        answer = json.loads(ended.stdout) if ended.stdout else dict(error='ended', message=ended.stderr[-500:])
        return dict(answer, seconds=round(time.time() - began, 1))

    def before(self, name, mode, keyed=None):
        """What a table holds before a job."""
        if mode == 'create':
            return
        db, old = self.machines[0].db(600), 's3://outside/raw/old.parquet'
        if mode in ('replace', 'merge') if keyed is None else keyed:
            db.create_table(out(name, key='k'))
            db.table(out(name, key='k')).load(old)
        else:
            db.read(old, out(name)).save(name)

    def compare(self, name, wanted):
        """Every row of a table against the same in DuckDB."""
        folder = self.folder / secrets.token_hex(4)
        exported = said(lambda: self.machines[1].db().table(name).export(f's3://outside/out/{folder.name}'))
        if 'error' in exported:
            return dict(equal=False, **exported)
        folder.mkdir()
        for at, key in enumerate(one for one in self.bucket.list(f'out/{folder.name}/') if one.endswith('.parquet')):
            (folder / f'{at}.parquet').write_bytes(self.bucket.call('GET', f'/outside/{key}'))
        columns = 'k::BIGINT AS k, n::BIGINT AS n, total::DECIMAL(38, 2) AS total, label, day'
        self.duck.execute(f"CREATE OR REPLACE TEMP TABLE ours AS SELECT {columns} FROM read_parquet('{folder}/*.parquet')")
        self.duck.execute(f'CREATE OR REPLACE TEMP TABLE theirs AS SELECT {columns} FROM ({wanted})')
        rows, more, less = self.duck.execute(
            'SELECT (SELECT count(*) FROM ours), (SELECT count(*) FROM (FROM ours EXCEPT ALL FROM theirs)), '
            '(SELECT count(*) FROM (FROM theirs EXCEPT ALL FROM ours))').fetchone()
        for path in folder.iterdir():
            path.unlink()
        return dict(equal=not more and not less and rows == exported['rows'], rows_there=rows, only_here=more,
                    only_in_duckdb=less, export_seconds=exported['seconds'])

    # --- the journeys ----------------------------------------------------------------------------

    def watched(self, name):
        """Counts a table all the time on every machine while a job changes it, and ends with what was seen."""
        stop, seen = threading.Event(), Counter()

        def watch(machine):
            db = machine.db()
            while not stop.is_set():
                try:
                    seen[db.table(name).count()] += 1
                except Exception as error:
                    seen[type(error).__name__] += 1
                    time.sleep(0.05)
        watchers = [threading.Thread(target=watch, args=(machine,)) for machine in self.machines]
        [one.start() for one in watchers]

        def end():
            stop.set()
            [one.join() for one in watchers]
            return seen
        return end

    def jobs(self):
        rows = self.options.rows
        cases = [(size, mode) for size in (rows, rows // 10, rows // 100, rows // 10_000, 1) for mode in MODES]
        killed = set(self.random.sample(cases, self.options.killed))
        for at, (size, mode) in enumerate(cases):
            name, machine = f'{mode}_{size}', self.machines[at % 3]
            self.before(name, mode)
            leader, dies = self.leader(), (size, mode) in killed
            if dies:
                # The answer to its first file is kept, so it dies with a part of the work done.
                began = threading.Event()

                def die(method, target):
                    if method in ('PUT', 'POST') and DATA.search(target) and not began.is_set():
                        began.set()
                        leader.kill()
                    return False
                self.proxy.after = die
                threading.Thread(target=lambda: (began.wait(600), time.sleep(5), leader.serve()), daemon=True).start()
                machine = next(one for one in self.machines if one is not leader)
            held = None if mode == 'create' else self.machines[0].db().table(name).count()
            seen = self.watched(name)
            try:
                if at % 2:
                    answer = self.typescript(machine, what='save', size=size, table=name, mode=mode, job='one')
                else:
                    answer = said(lambda: question(machine.db(), rows, size).save(name, mode, job='one'))
            finally:
                seen = seen()
            self.proxy.after = None
            if dies:
                wait_for('the machine is back', leader.ready, 180)
                self.all_work()
            written = duckdb_count(self.duck, expected(self.folder, rows, size, 'create'))
            again = said(lambda: question(self.machines[2].db(), rows, size).save(name, mode, job='one'))
            found = self.compare(name, expected(self.folder, rows, size, mode))
            # A table that isn't there yet and a machine that is dead can't answer. Nothing else may go wrong.
            fine = {held, found.get('rows_there')} | ({'NotFoundError'} if mode == 'create' else set())
            fine |= {one for one in seen if isinstance(one, str)} if dies else set()
            wrong = {str(one): times for one, times in seen.items() if one not in fine}
            self.record(f'{name}{" with a machine that dies" if dies else ""}',
                        answer.get('rows') == again.get('rows') == written and found['equal'] and not wrong, **answer,
                        counted=sum(seen.values()), counted_wrong=wrong,
                        language='TypeScript' if at % 2 else 'Python', again=again, **{**found, 'rows_there': found.get('rows_there')})

    def long(self):
        wanted = 2 * (self.options.pairs // 2) ** 2

        def pairs(db):
            Other = Pair.alias()
            return db.table(Pair).join(db.table(Other), on=Pair.k == Other.k)
        answer = said(pairs(self.machines[1].db()).count)
        self.record('a long query in Python', answer.get('rows') == wanted, **answer)
        answer = self.typescript(self.machines[2], what='pairs')
        self.record('a long query in TypeScript', answer.get('rows') == wanted, **answer)
        db = self.machines[1].db()
        answer = said(lambda: pairs(db).select(k=Pair.k.sum(), n=count()).save('pairs_total', job='pairs'))
        total = said(lambda: db.table('pairs_total').collect()[0].n)
        self.record('a long save', answer.get('rows') == 1 and total.get('rows') == wanted, **answer, total=total)

    def together(self):
        rows, size = self.options.rows, self.options.rows // 10
        for trial in range(self.options.trials):
            for mode in MODES:
                name = f'together_{mode}_{trial}'
                self.before(name, mode)
                start, writes = threading.Barrier(2), []
                self.proxy.after = lambda method, target: bool(DATA.search(target) and writes.append(target)) and False

                def one(machine):
                    question_ = question(machine.db(), rows, size)
                    start.wait()
                    return said(lambda: question_.save(name, mode, job='one'))
                with ThreadPoolExecutor(2) as pool:
                    answers = list(pool.map(one, self.random.sample(self.machines, 2)))
                self.proxy.after = None
                found = self.compare(name, expected(self.folder, rows, size, mode))
                self.record(f'two programs send one job, {mode}', [one.get('rows') for one in answers] == [size] * 2 and found['equal'],
                            answers=answers, **found)
        # A machine that repeats the work writes its files again.
        for mode in MODES:
            name, held, writes = f'running_{mode}', threading.Event(), []
            self.before(name, mode)

            def after(method, target):
                if method in ('PUT', 'POST') and DATA.search(target):
                    writes.append(target.split('?')[0])
                    held.set()
                return False
            self.proxy.after = after
            self.proxy.slow = lambda method, target: held.is_set() and method in ('PUT', 'POST') and bool(DATA.search(target))
            with ThreadPoolExecutor(2) as pool:
                first = pool.submit(said, lambda: question(self.machines[0].db(), rows, size).save(name, mode, job='one'))
                held.wait(120)
                second = pool.submit(said, lambda: question(self.machines[1].db(), rows, size).save(name, mode, job='one'))
                time.sleep(8)
                during = len(set(writes))
                self.proxy.slow = lambda method, target: False
                answers = [first.result(), second.result()]
            time.sleep(1)
            self.proxy.after = None
            # What the save of that size writes when nobody else asks for it.
            alone, name_ = [], f'{name}_alone'
            self.before(name_, mode)
            self.proxy.after = lambda method, target: bool(
                method in ('PUT', 'POST') and DATA.search(target) and alone.append(target.split('?')[0])) and False
            question(self.machines[0].db(), rows, size).save(name_, mode, job='one')
            self.proxy.after = None
            found = self.compare(name, expected(self.folder, rows, size, mode))
            self.record(f'a program sends a job that is running, {mode}',
                        [one.get('rows') for one in answers] == [size] * 2 and len(set(writes)) <= len(set(alone)) and found['equal'],
                        answers=answers, files=len(set(writes)), files_during=during, files_alone=len(set(alone)), **found)

    def clash(self):
        last = self.options.rows - 1
        answers = {what: [] for what in ('append', 'load')}
        for what in answers:
            name = f'clash_{what}'
            self.before(name, 'append', keyed=True)
            there, stop, row = self.machines[0].db().table(name).count(), threading.Event(), out(name, key='k')

            def use(machine):
                table, at = machine.db().table(row), 0
                while not stop.is_set():
                    at += 1
                    try:
                        table.count()
                        if machine is self.machines[2]:
                            table.upsert(row(k=-1, n=at, total=Decimal(0), label='w', day=dt.date(2000, 1, 1)))
                    except Exception:
                        time.sleep(0.05)
            users = [threading.Thread(target=use, args=(machine,)) for machine in self.machines[1:]]
            [one.start() for one in users]
            try:
                for trial in range(self.options.clashes):
                    db = self.machines[trial % 3].db()
                    if what == 'load':
                        table = db.table(out(name, key='k'))
                        answers[what].append(said(lambda: table.load('s3://outside/raw/clash.parquet').rows))
                    else:
                        some = db.table(Src).where(Src.id >= last - 99_999).select(
                            k=when(Src.id == last, 0).otherwise(Src.id + 1_000_000_000), n=Src.v, total=Src.price,
                            label=Src.name, day=Src.day)
                        # The same job each second time, as a program that was told of a problem does.
                        answers[what].append(said(lambda: some.save(name, 'append', job=f'job{trial // 2}')))
            finally:
                stop.set()
                [one.join() for one in users]
            counted = Counter(one.get('error', f'done, {one.get("rows")} rows') for one in answers[what])
            now = self.machines[0].db().table(name).count()
            self.record(f'{what} with a key that clashes', counted == {'ConflictError': self.options.clashes} and now == there,
                        told=dict(counted), rows_added=now - there, message=answers[what][0].get('message'),
                        slowest=max(one['seconds'] for one in answers[what]))

    def others(self):
        rows, waiting = self.options.rows, threading.Event()
        source = f'/tables/{self.machines[0].db().table("src").describe().id}/'

        def slow(method, target):
            if method == 'GET' and source in target:
                waiting.set()
                return not done.is_set()
            return False
        done = threading.Event()
        # Machines that never read the source ask the bucket for it.
        for machine in self.machines:
            machine.kill()
        for machine in self.machines:
            machine.serve()
        for machine in self.machines:
            wait_for('a machine', machine.ready)
        self.all_work()
        [machine.db().table('pairs').count() for machine in self.machines]
        self.proxy.slow = slow
        with ThreadPoolExecutor(1) as pool:
            save = pool.submit(said, lambda: question(self.machines[0].db(), rows, rows).save('others', job='one'))
            waited = waiting.wait(60)
            asked = []
            for _ in range(5):
                for machine in self.machines:
                    db = machine.db(10)
                    asked.append(said(db.table('pairs').count))
                    asked.append(said(lambda: len(db.tables())))
                time.sleep(7)
            done.set()
            answer = save.result()
        self.proxy.slow = lambda method, target: False
        self.record('other tables answer while a save waits for the bucket',
                    waited and answer.get('rows') == rows and all('error' not in one and one['seconds'] < 5 for one in asked), **answer,
                    slowest=max(one['seconds'] for one in asked), errors=[one for one in asked if 'error' in one][:4])

    def close(self):
        if self.options.out:
            for machine in getattr(self, 'machines', []):
                (self.options.out / f'{machine.name}.log').write_text(
                    re.sub(r'nabedra-join-[0-9a-f]+', 'nabedra-join-*', machine.shell('cat serve.log', check=False).stdout[-200_000:]))
        names = run('docker', 'ps', '-aq', '--filter', f'name=^{PREFIX}').stdout.split()
        if names:
            run('docker', 'rm', '-f', '-v', *names, timeout=300)
        run('docker', 'network', 'rm', PREFIX + 'net', check=False)


def duckdb_count(duck, wanted):
    return duck.execute(f'SELECT count(*) FROM ({wanted})').fetchone()[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--typescript', type=Path, required=True, help='the built ORM')
    parser.add_argument('--rows', type=int, default=10_000_000)
    parser.add_argument('--pairs', type=int, default=300_000, help='rows of the table that the long query joins with itself')
    parser.add_argument('--killed', type=int, default=2)
    parser.add_argument('--trials', type=int, default=3)
    parser.add_argument('--clashes', type=int, default=50)
    parser.add_argument('--memory', default='4g')
    parser.add_argument('--patience', type=int, default=1800)
    parser.add_argument('--seed', type=int, default=16)
    parser.add_argument('--steps', default='jobs,long,together,clash,others')
    parser.add_argument('--out', type=Path)
    options = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix=PREFIX) as folder:
        world = World(options, Path(folder))
        try:
            world.start()
            for step in options.steps.split(','):
                try:
                    getattr(world, step)()
                except Exception as error:
                    world.record(step, False, error=f'{type(error).__name__}: {error}'[:1000])
                    world.proxy.after, world.proxy.slow = None, lambda method, target: False
        finally:
            world.close()
    print(f'{len(world.results) - len(world.failures)} passed, {len(world.failures)} failed', *world.failures, sep='\n')
    sys.exit(bool(world.failures))


if __name__ == '__main__':
    main()
