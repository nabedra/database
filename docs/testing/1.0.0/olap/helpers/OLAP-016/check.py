#!/usr/bin/env python3
"""OLAP-016, "I can write the result of a query to a table".

Three servers, each in a container, one database in a local S3 bucket. Jobs written with both ORMs read
10,000,000 rows of the table src and write 1 to 10,000,000 rows to another table, in the modes create,
replace, append and merge. PySpark ran the same jobs on the same files before. Each program that saves is a
process of its own, and every byte the server sends to it is counted. While a job runs, a reader for each
machine asks for a checksum of the table all the time.

A save over a cluster that takes more than 25 s answers UnknownOutcomeError while it goes on. The check does
then what the user is told to do: it waits and repeats the job with the same ID. How often this happens, and
after how long, is counted.

    reference    DuckDB makes the input, PySpark what each job has to leave
    plain        each job once, and once more with the same job ID
    killed       20 jobs, a server killed at a random moment, and the job repeated
    again        a finished job repeated after the table changed, and after every server restarted
    together     two programs that send one job at the same moment
    client       the program that saves is killed, and another one repeats its job
    failed       jobs that fail a check, and jobs whose servers are all killed and that nobody repeats
    cleanup      what is in the bucket, then the same after the server's clock says the files are old
    control      a build that writes before it finishes the checks, on the failed jobs

    check.py --binary B --control C --typescript DIST --out DIR [--rows N] [--only a,b] [--seed N]
"""
import argparse
import json
import os
import random
import re
import secrets
import shutil
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.request
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[5]
sys.path.insert(0, str(ROOT / 'orm/python/src'))

import boto3  # noqa: E402
import duckdb  # noqa: E402
from botocore.config import Config  # noqa: E402
import job as user_job  # noqa: E402
from nabedra import Column, Database, Model, col, column, count  # noqa: E402
from nabedra.errors import NotFoundError, UnknownOutcomeError  # noqa: E402

STORE_IMAGE = 'rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774'
BASE_IMAGE = 'python:3.11-slim-trixie'
RUN = secrets.token_hex(3)
P = f't16-{RUN}-'
MODES = ('create', 'replace', 'append', 'merge')
LIMIT_BYTES = 100_000
AGE_HOURS = 19
DATA = re.compile(r'tables/[0-9a-f-]{36}/.+\.parquet$')
OTHER_FILE = re.compile(r'tables/[0-9a-f-]{36}/(index|index-keys|loaded)/')
SENTENCES = {
    '1': 'The table equals the same job in PySpark',
    '2': 'Readers see the old table or the new one, never a mixture',
    '3': 'A repeated job with the same ID changes nothing',
    '4': 'A failed job leaves no visible rows and its files are removed within 24 hours',
    '5': 'The client receives less than 100 KB',
    'control': 'A build that writes before it finishes the checks leaves part of a result after a failure '
               'and fails (2)',
}


def say(*parts):
    print(time.strftime('%H:%M:%S'), ' '.join(str(p) for p in parts), flush=True)


def sh(*command, input=None, check=True, timeout=180):
    piped = dict(input=input) if input is not None else dict(stdin=subprocess.DEVNULL)
    done = subprocess.run(command, capture_output=True, text=True, errors='replace', timeout=timeout, **piped)
    if check and done.returncode:
        raise RuntimeError(f'{" ".join(command[:8])}: {done.returncode}: {done.stderr[-2000:]}{done.stdout[-500:]}')
    return done


def wait_for(what, condition, timeout, step=0.2):
    end = time.time() + timeout
    while True:
        value = condition()
        if value:
            return value
        if time.time() >= end:
            raise TimeoutError(f'{what}: not within {timeout} s')
        time.sleep(step)


def free_port():
    with socket.socket() as probe:
        probe.bind(('0.0.0.0', 0))
        return probe.getsockname()[1]


class Result:
    """What was observed, sentence by sentence, and each job by itself."""

    def __init__(self, out, about):
        self.out, self.about = out, about
        self.observed = {key: [] for key in SENTENCES}
        self.runs = []
        self.notes = []
        self.most_bytes, self.programs = 0, 0
        self.unknown, self.longest_answered = [], 0
        self.lock = threading.Lock()

    def see(self, sentence, name, ok, detail=None):
        with self.lock:
            self.observed[sentence].append(dict(name=name, ok=None if ok is None else bool(ok), detail=detail))
        say(f'[{sentence}]', {True: 'ok ', False: 'NOT', None: 'note'}[None if ok is None else bool(ok)],
            name, '' if detail is None else json.dumps(detail, default=str)[:1500])
        self.save()

    def note(self, text):
        self.notes.append(text)
        say('note:', text)
        self.save()

    def verdict(self, sentence):
        judged = [o['ok'] for o in self.observed[sentence] if o['ok'] is not None]
        return 'not run' if not judged else 'held' if all(judged) else 'FAILED'

    def save(self):
        with self.lock:
            text = json.dumps(dict(
                about=self.about, sentences=SENTENCES, verdicts={k: self.verdict(k) for k in SENTENCES},
                counted={k: dict(held=sum(o['ok'] is True for o in v), failed=sum(o['ok'] is False for o in v))
                         for k, v in self.observed.items()},
                programs=self.programs, most_bytes_received=self.most_bytes, notes=self.notes, runs=self.runs,
                longest_save_that_was_answered_seconds=self.longest_answered,
                unknown_outcomes=dict(count=len(self.unknown), first=self.unknown[:12]),
                observed=self.observed), indent=1, default=str)
            (self.out / 'results.json').write_text(text)


class Meter:
    """Stands between one program and a server and counts what the program receives."""

    def __init__(self, to):
        meter = self
        self.received, self.sent, self.connections = 0, 0, 0
        lock = threading.Lock()

        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                try:
                    up = socket.create_connection(to, timeout=10)
                    for side in (up, self.request):
                        side.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError:
                    return
                up.settimeout(None)
                with lock:
                    meter.connections += 1

                def pipe(source, sink, down):
                    try:
                        while data := source.recv(65536):
                            with lock:
                                if down:
                                    meter.received += len(data)
                                else:
                                    meter.sent += len(data)
                            sink.sendall(data)
                    except OSError:
                        pass
                    for side in (source, sink):
                        try:
                            side.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass

                other = threading.Thread(target=pipe, args=(up, self.request, True), daemon=True)
                other.start()
                pipe(self.request, up, False)
                other.join()
                up.close()

        self.server = socketserver.ThreadingTCPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.port = self.server.server_address[1]

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class Job:
    """One program of a user that saves once."""

    def __init__(self, cluster, lang, entry, job, table, mode, job_id):
        world = cluster.world
        self.world, self.lang, self.entry, self.table = world, lang, entry, table
        self.meter = Meter((entry.ip, 9000))
        spec = dict(url=f'http://127.0.0.1:{self.meter.port}', token=cluster.token, rows=cluster.rows, job=job,
                    table=table, mode=mode, id=job_id, timeout=300, dist=str(world.dist))
        command = ([sys.executable, '-u', str(HERE / 'job.py')] if lang == 'python'
                   else ['node', str(HERE / 'job.mjs')])
        self.errors = tempfile.TemporaryFile(mode='w+')
        self.process = subprocess.Popen([*command, json.dumps(spec)], stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=self.errors, text=True)
        first = self.process.stdout.readline()
        if first.strip() != 'ready':
            self.errors.seek(0)
            raise RuntimeError(f'the {lang} program did not start: {first} {self.errors.read()[-1500:]}')
        self.said, self.started, self.ended = None, None, None

    def go(self):
        self.started = time.time()
        self.process.stdin.write('\n')
        self.process.stdin.flush()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        line = self.process.stdout.readline()
        self.ended = time.time()
        if line:
            self.said = json.loads(line)

    def answered(self):
        return self.said is not None

    def kill(self):
        self.process.kill()

    def result(self, timeout=330):
        self.reader.join(timeout)
        late = self.reader.is_alive()
        if late:
            self.process.kill()
            self.reader.join(10)
        try:
            self.process.wait(30)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        said = dict(self.said) if self.said else None
        if said is None:
            self.errors.seek(0)
            said = dict(ok=False, error='NoAnswer' if late else 'ProgramEnded', message=self.errors.read()[-600:])
        self.meter.close()
        self.errors.close()
        said.update(lang=self.lang, entry=self.entry.short, received=self.meter.received,
                    seconds=round((self.ended or time.time()) - self.started, 2))
        r = self.world.result
        r.programs += 1
        r.most_bytes = max(r.most_bytes, self.meter.received)
        if said['ok']:
            r.longest_answered = max(r.longest_answered, said['seconds'])
        elif said.get('error') == 'UnknownOutcomeError':
            r.unknown.append(dict(said, table=self.table, killed_or_not=None))
        return said


class Machine:
    def __init__(self, cluster, short):
        world = cluster.world
        self.cluster, self.short, self.name = cluster, short, P + cluster.name + '-' + short
        environment = dict(
            AWS_ACCESS_KEY_ID=world.key, AWS_SECRET_ACCESS_KEY=world.secret, AWS_REGION='us-east-1',
            AWS_ENDPOINT_URL_S3=f'http://{world.gateway}:{cluster.proxy_port}', AWS_EC2_METADATA_DISABLED='true',
            NABEDRA_S3_FORCE_PATH_STYLE='true', NABEDRA_FILES='s3://outside/raw,s3://outside/out',
            NABEDRA_SERVER_BINARY='/usr/local/bin/nabedra-db', PYTHONPATH='/orm')
        arguments = ['docker', 'run', '-d', '--init', '--name', self.name, '--hostname', f'{cluster.name}-{short}',
                     '--label', f't16.run={RUN}', '--network', world.network, '--cpus', world.options.cpus,
                     '--memory', world.options.memory, '-w', '/data',
                     '-v', f'{cluster.binary}:/usr/local/bin/nabedra-db:ro', '-v', f'{ROOT}/orm/python/src:/orm:ro',
                     '-v', f'{HERE}/forward.py:/forward.py:ro']
        for key, value in environment.items():
            arguments += ['-e', f'{key}={value}']
        sh(*arguments, BASE_IMAGE, 'sleep', 'infinity')
        self.ip = sh('docker', 'inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}',
                     self.name).stdout.strip()
        sh('docker', 'exec', '-d', self.name, 'python3', '/forward.py')
        self.url = f'http://{self.ip}:9000'
        self.starts, self.kills = 0, 0

    def run(self, line, check=True, timeout=120, input=None):
        return sh('docker', 'exec', '-i', self.name, 'sh', '-c', line, check=check, timeout=timeout, input=input)

    def serve(self):
        sh('docker', 'exec', '-d', self.name, 'sh', '-c',
           'echo $$ > /tmp/pid; exec nabedra-db machine serve >> /data/serve.log 2>&1')
        self.starts += 1

    def alive(self):
        return self.run('s=$(cat /proc/$(cat /tmp/pid)/status 2>/dev/null | grep ^State); '
                        'case "$s" in ""|*Z*) exit 1;; esac', check=False).returncode == 0

    def kill(self):
        self.run('kill -9 $(cat /tmp/pid)', check=False)
        self.kills += 1
        wait_for(f'{self.short} dies', lambda: not self.alive(), 30, 0.05)

    def ready(self):
        try:
            with urllib.request.urlopen(f'{self.url}/health/ready', timeout=3) as answer:
                return answer.status == 200
        except OSError:
            return False

    def log(self):
        return self.run('cat /data/serve.log 2>/dev/null', check=False, timeout=60).stdout


class Cluster:
    """Three machines of one database."""

    def __init__(self, world, name, binary, rows, ages):
        self.world, self.name, self.binary, self.rows = world, name, binary, rows
        self.proxy_port = free_port()
        self.log = world.work / f'{name}-s3.jsonl'
        self.age = world.work / f'{name}-age' if ages else None
        self.hold = world.work / f'{name}-hold'
        command = [sys.executable, str(HERE / 's3proxy.py'), '--listen', str(self.proxy_port),
                   '--upstream', f'{world.store_ip}:9000', '--log', str(self.log), '--hold', str(self.hold)]
        if self.age:
            self.age.write_text('0')
            command += ['--age', str(self.age)]
        self.proxy = subprocess.Popen(command)
        self.machines, self.token = [], None

    def start(self):
        first = Machine(self, 'm1')
        self.machines.append(first)
        first.run(f'python3 -m nabedra.cli database init --storage s3://database/{self.name}')
        first.serve()
        wait_for('the first machine is ready', first.ready, 120)
        self.token = json.loads(first.run('cat /data/nabedra-database.auth.json').stdout)['data_token']
        until = (datetime.now(timezone.utc) + timedelta(days=2)).strftime('%Y-%m-%dT%H:%MZ')
        invited = first.run(f'nabedra-db machine invite --reusable --until {until}', timeout=90)
        join_token = re.search(r'nabedra-join-[0-9a-f]+', invited.stdout)[0]
        for short in ('m2', 'm3'):
            machine = Machine(self, short)
            self.machines.append(machine)
            machine.run(f'nabedra-db machine join {first.ip}:8000 --token-stdin', input=join_token, timeout=90)
            machine.serve()
            wait_for(f'{short} is ready', machine.ready, 120)

        def working():
            said = first.run('nabedra-db machine machines --json', check=False, timeout=60).stdout
            try:
                return [m['state'] for m in json.loads(said)['machines']] == ['works'] * 3
            except (ValueError, KeyError):
                return False

        wait_for('three machines work', working, 120, 1)
        say(self.name, 'three machines work')

    def db(self, machine=None, timeout=600):
        machine = machine or next((m for m in self.machines if m.alive()), self.machines[0])
        return Database(machine.url, self.token, mode='olap', timeout=timeout)

    def ensure(self):
        """Every machine runs and answers."""
        for machine in self.machines:
            if not machine.alive():
                machine.serve()
        try:
            for machine in self.machines:
                wait_for(f'{machine.short} is ready', machine.ready, 120)
            wait_for('the database answers', self.answers, 180, 1)
        except TimeoutError as error:
            self.world.result.note(f'{self.name}: {error}; every server is killed and started again')
            self.restart()

    def answers(self):
        try:
            for machine in self.machines:
                self.db(machine, timeout=30).tables()
            return True
        except Exception:  # not yet
            return False

    def restart(self):
        for machine in self.machines:
            machine.kill()
        for machine in self.machines:
            machine.serve()
        for machine in self.machines:
            wait_for(f'{machine.short} is ready', machine.ready, 180)
        wait_for('the database answers', self.answers, 240, 1)

    def leader(self):
        """Which machine leads, as the bucket says. For the notes only."""
        try:
            control = json.loads(self.world.get(f'{self.name}/cluster/control.json'))
            listed = json.loads(self.world.get(f'{self.name}/cluster/machines.json'))
            chosen = control['scheduler']['coordinator_node']
            address = next(m['address'] for m in listed['machines'] if m['id'] == chosen)
            return next(m.short for m in self.machines if address.startswith(m.ip + ':'))
        except Exception:  # the layout is the product's
            return None

    def close(self, out):
        self.save_logs(out)
        self.proxy.kill()

    def save_logs(self, out):
        for machine in self.machines:
            text = machine.log()
            text = re.sub(r'nabedra-join-[0-9a-f]+', 'nabedra-join-REDACTED', text)
            (out / 'logs' / f'{self.name}-{machine.short}.log').write_text(text[-20_000:])


class World:
    def __init__(self, options):
        self.options = options
        self.out = options.out.resolve()
        (self.out / 'logs').mkdir(parents=True, exist_ok=True)
        self.work = Path(tempfile.mkdtemp(prefix=P))
        self.work.chmod(0o755)
        self.dist = options.typescript.resolve()
        self.data = self.work / 'data'
        self.key, self.secret = 'T16K' + secrets.token_hex(8).upper(), secrets.token_urlsafe(30)
        self.network = P + 'net'
        self.clusters, self.sequence = [], 0
        self.result = Result(self.out, dict(
            rows=options.rows, seed=options.seed, cpus=options.cpus, memory=options.memory,
            binary=sh('sha256sum', str(options.binary)).stdout.split()[0],
            control=sh('sha256sum', str(options.control)).stdout.split()[0],
            commit=sh('git', '-C', str(ROOT), 'rev-parse', 'HEAD').stdout.strip(),
            host=sh('uname', '-srm').stdout.strip(), processors=os.cpu_count(),
            started=datetime.now(timezone.utc).isoformat(timespec='seconds')))

    # --- setup ---------------------------------------------------------------------------------

    def reference(self):
        began = time.time()
        subprocess.run([sys.executable, '-u', str(HERE / 'reference.py'), '--rows', str(self.options.rows),
                        '--out', str(self.data)], check=True, timeout=3600)
        self.result.about.update(json.loads((self.data / 'spark.json').read_text()))
        say(f'reference made in {time.time() - began:.0f} s')

    def start_store(self):
        sh('docker', 'network', 'create', self.network)
        self.gateway = sh('docker', 'network', 'inspect', '-f', '{{(index .IPAM.Config 0).Gateway}}',
                          self.network).stdout.strip()
        sh('docker', 'run', '-d', '--name', P + 'store', '--label', f't16.run={RUN}', '--network', self.network,
           '-e', f'RUSTFS_ACCESS_KEY={self.key}', '-e', f'RUSTFS_SECRET_KEY={self.secret}', STORE_IMAGE,
           timeout=600)
        self.store_ip = sh('docker', 'inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}',
                           P + 'store').stdout.strip()
        self.s3 = boto3.client('s3', endpoint_url=f'http://{self.store_ip}:9000', aws_access_key_id=self.key,
                               aws_secret_access_key=self.secret, region_name='us-east-1',
                               config=Config(s3={'addressing_style': 'path'}, retries={'max_attempts': 5}))

        def made():
            try:
                for bucket in ('database', 'outside'):
                    if bucket not in [b['Name'] for b in self.s3.list_buckets().get('Buckets', [])]:
                        self.s3.create_bucket(Bucket=bucket)
                return True
            except Exception:  # not up yet
                return False

        wait_for('the bucket', made, 90, 1)

    def put(self, key, path):
        self.s3.upload_file(str(path), 'outside', key)

    def get(self, key, bucket='database'):
        return self.s3.get_object(Bucket=bucket, Key=key)['Body'].read()

    def keys(self, prefix='', bucket='database'):
        found = []
        for page in self.s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix):
            found += [one['Key'] for one in page.get('Contents', [])]
        return set(found)

    def cluster(self, name, binary, rows, ages=False):
        cluster = Cluster(self, name, binary.resolve(), rows, ages)
        self.clusters.append(cluster)
        cluster.start()
        return cluster

    def load_source(self, cluster, folder, prefix):
        """The table src, saved from files in the bucket, and checked against them."""
        for path in sorted(folder.glob('*.parquet')):
            self.put(f'raw/{prefix}/{path.name}', path)

        class Src(Model, table='src'):
            id: Column[int]
            v: Column[int]
            price: Column[Decimal] = column(digits=12, scale=2)
            name: Column[str]
            day: Column[date]

        db = cluster.db()

        def there_is_src():
            try:
                return db.table('src').count() == cluster.rows
            except Exception:  # not yet
                return False

        rows = patiently(cluster, lambda: db.read(f's3://outside/raw/{prefix}/*.parquet', Src).save(
            'src', 'create', job='src'), there_is_src)
        there = db.table('src').select(c=count(), i=col.id.sum(), v=col.v.sum(), p=col.price.sum()).first()
        made = duckdb.sql(f"SELECT count(*), sum(id), sum(v), sum(price) FROM read_parquet('{folder}/*.parquet')"
                          ).fetchall()[0]
        same = (there.c, int(there.i), int(there.v), Decimal(there.p)) == (
            made[0], int(made[1]), int(made[2]), made[3])
        assert rows == cluster.rows and same, ('src', rows, there, made)

    def close(self):
        for cluster in self.clusters:
            try:
                cluster.close(self.out)
            except Exception:
                traceback.print_exc()
        ids = sh('docker', 'ps', '-aq', '--filter', f'label=t16.run={RUN}', check=False).stdout.split()
        if ids:
            sh('docker', 'rm', '-f', '-v', *ids, check=False, timeout=600)
        sh('docker', 'network', 'rm', self.network, check=False)
        # Spark and the containers write as other users than this one.
        shutil.rmtree(self.work, ignore_errors=True)


# --- what a table holds -----------------------------------------------------------------------------

def normal(c, k, n, t, a, b):
    whole = lambda x: None if x is None else int(x)
    return (int(c), whole(k), whole(n), None if t is None else f'{Decimal(t):.2f}', a, b)


def checksum(db, table):
    """One question for the whole table, or "absent"."""
    try:
        one = db.table(table).select(c=count(), k=col.k.sum(), n=col.n.sum(), t=col.total.sum(),
                                     a=col.label.min(), b=col.label.max()).first()
    except NotFoundError:
        return 'absent'
    return normal(one.c, one.k, one.n, one.t, one.a, one.b)


def expected_sum(world, name):
    path = world.data / name
    files = f'{path}/*.parquet' if path.is_dir() else str(path)
    return normal(*duckdb.sql(f"SELECT count(*), sum(k), sum(n), sum(total::DECIMAL(38,2)), min(label), "
                              f"max(label) FROM read_parquet('{files}')").fetchall()[0])


def expected_name(mode, size):
    return f'expected/{"out" if mode in ("create", "replace") else mode}-{size}'


def compare(cluster, table, expected):
    """Every row of the table, as an export of it, against what PySpark made."""
    world = cluster.world
    world.sequence += 1
    folder = f'out/{cluster.name}-{table}-{world.sequence}'
    local = world.work / 'export' / str(world.sequence)
    local.mkdir(parents=True)
    def listed():
        return any('_delta_log/' in key for key in world.keys(folder + '/', 'outside'))

    try:
        exported = patiently(cluster, lambda: cluster.db().table(table).export(f's3://outside/{folder}'), listed)
    except NotFoundError:
        return dict(table='absent', equal=False)
    except Exception as error:  # the case is judged, and the table stays unread
        return dict(error=f'{type(error).__name__}: {error}'[:300], equal=False)
    files = [key for key in world.keys(folder + '/', 'outside') if key.endswith('.parquet')]
    for at, key in enumerate(sorted(files)):
        world.s3.download_file('outside', key, str(local / f'{at:05}.parquet'))
    duck = duckdb.connect()
    duck.execute(f"SET temp_directory = '{world.work}/duck'")
    # The servers run on the same machine.
    duck.execute("SET memory_limit = '3GB'")
    columns = 'k::BIGINT AS k, n::BIGINT AS n, total::DECIMAL(38,2) AS total, label::VARCHAR AS label, day::DATE AS day'
    ours = f"SELECT {columns} FROM read_parquet('{local}/*.parquet')"
    theirs = f"SELECT {columns} FROM read_parquet('{world.data / expected}/*.parquet')"
    if not files:
        ours = f'{theirs} WHERE false'
    a, b, only_ours, only_theirs = duck.execute(
        f'SELECT (SELECT count(*) FROM ({ours})), (SELECT count(*) FROM ({theirs})), '
        f'(SELECT count(*) FROM (({ours}) EXCEPT ALL ({theirs}))), '
        f'(SELECT count(*) FROM (({theirs}) EXCEPT ALL ({ours})))').fetchone()
    shutil.rmtree(local)
    for key in world.keys(folder + '/', 'outside'):
        world.s3.delete_object(Bucket='outside', Key=key)
    return dict(rows=a, rows_in_pyspark=b, only_here=only_ours, only_in_pyspark=only_theirs, exported=exported,
                equal=a == b == exported and only_ours == 0 and only_theirs == 0)


def make_old(cluster, table, mode, kind=None):
    """What the table holds before the job: nothing for create, and the rows of old.parquet otherwise."""
    if mode == 'create':
        return 'absent'
    keyed = mode in ('replace', 'merge') or kind == 'fail-key'
    fields = dict(k=Column[int], n=Column[int], total=Column[Decimal], label=Column[str], day=Column[date])
    model = type('Old', (Model,), dict(__annotations__=fields, total=column(digits=38, scale=2)), table=table,
                 **(dict(key='k') if keyed else {}))
    db = cluster.db()
    if keyed:
        patiently(cluster, lambda: db.create_table(model))
        patiently(cluster, lambda: db.table(model).load('s3://outside/raw/old.parquet'))
    else:
        patiently(cluster, lambda: db.read('s3://outside/raw/old.parquet', model).save(
            table, 'create', job=f'old-{table}'))
    old = expected_sum(cluster.world, 'old.parquet')
    now = checksum(db, table)
    assert now == old, ('old state', table, now, old)
    return old


class Readers:
    """One program for each machine that asks for the checksum of a table all the time."""

    def __init__(self, cluster, table, old, new):
        self.table, self.old, self.new = table, old, new
        self.done = threading.Event()
        self.lock = threading.Lock()
        self.seen = dict(old=0, new=0, mixture=0, old_after_new=0)
        self.samples, self.errors = [], {}
        self.first = [threading.Event() for _ in cluster.machines]
        self.latest = [None] * len(cluster.machines)
        self.new_at = None
        self.threads = [threading.Thread(target=self.read, args=(cluster, at, machine), daemon=True)
                        for at, machine in enumerate(cluster.machines)]
        for thread in self.threads:
            thread.start()
        for event in self.first:
            event.wait(60)

    def read(self, cluster, at, machine):
        db, saw_new = cluster.db(machine, timeout=60), False
        while not self.done.is_set():
            began = time.time()
            try:
                now = checksum(db, self.table)
            except Exception as error:  # a server that was killed, or one that is busy
                with self.lock:
                    name = type(error).__name__
                    count_, _ = self.errors.get(name, (0, ''))
                    self.errors[name] = (count_ + 1, str(error)[:200])
                time.sleep(0.1)
                continue
            with self.lock:
                if now == self.new:
                    self.seen['new'] += 1
                    self.new_at = self.new_at or time.time()
                    saw_new = True
                elif now == self.old:
                    self.seen['old'] += 1
                    self.seen['old_after_new'] += saw_new
                else:
                    self.seen['mixture'] += 1
                    if len(self.samples) < 5:
                        self.samples.append(now)
                self.latest[at] = (began, now)
            self.first[at].set()
            time.sleep(0.02)

    def stop(self):
        """After every reader asked once more."""
        after = time.time()
        end = after + 30
        while time.time() < end and not all(one and one[0] > after for one in self.latest):
            time.sleep(0.05)
        self.done.set()
        for thread in self.threads:
            thread.join(70)
        return dict(self.seen, mixtures=self.samples,
                    errors={name: dict(count=n, last=text) for name, (n, text) in self.errors.items()})

    def clean(self, stats):
        return stats['mixture'] == 0 and stats['old_after_new'] == 0


def settled(cluster, quiet=12, timeout=180):
    """Waits until no file is added to the database any more, and returns the names of all."""
    world = cluster.world
    last, since, end = world.keys(cluster.name + '/tables/'), time.time(), time.time() + timeout
    while time.time() - since < quiet and time.time() < end:
        time.sleep(1)
        now = world.keys(cluster.name + '/tables/')
        if now != last:
            last, since = now, time.time()
    return last


def wait_after(cluster, said, table=None, before=None, patience=120):
    """What a program does between an answer and the repeat of its job."""
    if said.get('error') != 'UnknownOutcomeError':
        time.sleep(2)
        return
    if before is None:
        settled(cluster, quiet=20, timeout=240)
        return
    # The server goes on with a job that it took, and a repeat while it runs does the work a second time next to
    # it. So the program first looks whether the rows are there.
    end = time.time() + patience
    while time.time() < end:
        try:
            if checksum(cluster.db(timeout=60), table) != before:
                return
        except Exception:  # not now
            pass
        time.sleep(3)


def repeat_until_done(cluster, rng, lang, job, table, mode, job_id, before=None, timeout=600):
    """What a user does after an error: runs the program again, with the same job ID, each time later."""
    said, end, patience = [], time.time() + timeout, 120
    while True:
        entry = rng.choice([m for m in cluster.machines if m.alive()])
        one = Job(cluster, lang, entry, job, table, mode, job_id)
        one.go()
        said.append(one.result())
        if said[-1]['ok'] or time.time() > end:
            return said
        wait_after(cluster, said[-1], table, before, patience)
        patience *= 2


def told(cluster, rng, lang, job, table, mode, job_id, first, before=None, timeout=600):
    """The answers of one job until it says that it was done."""
    if first['ok']:
        return [first]
    wait_after(cluster, first, table, before)
    return [first, *repeat_until_done(cluster, rng, lang, job, table, mode, job_id, before, timeout)]


def patiently(cluster, call, done=None):
    """A call of the check itself, repeated while its answer is that nobody knows."""
    end = time.time() + 900
    while True:
        try:
            return call()
        except UnknownOutcomeError:
            if time.time() > end:
                raise
            if done:
                wait_for('the write ends', done, 600, 2)
            else:
                settled(cluster, quiet=20, timeout=300)


def rows_of(world, size):
    """How many rows the job of a size writes."""
    return duckdb.sql(f"SELECT count(*) FROM read_parquet('{world.data}/expected/out-{size}/*.parquet')"
                      ).fetchall()[0][0]


def sizes(rows):
    return [1, rows // 10_000, rows // 100, rows // 10, rows]


def good_sizes(state, mode, rows):
    """The sizes of this mode that a job without any failure was done with. Those that were not are recorded as
    such by the first two phases; repeating a job or sending it twice can only be seen with one that is done."""
    return [size for size in sizes(rows) if (mode, size) in state['done']]


def out_of_time(r, state, sentence, label):
    """The clean-up and the control have to fit in the time of the run. A case not run is not observed."""
    if time.time() < state['deadline']:
        return False
    r.see(sentence, f'{label}: not run, the time of the run was used up', False)
    return True


# --- the scenarios ------------------------------------------------------------------------------------

def plain(world, cluster, state):
    """Each mode and size once without a failure, in the language that the killed run of it doesn't use."""
    r = world.result
    for m, mode in enumerate(MODES):
        for s, size in enumerate(sizes(cluster.rows)):
            if state['cases'] and (mode, size) not in state['cases']:
                continue
            lang = 'typescript' if (m + s) % 2 == 0 else 'python'
            table, job_id = f'plain_{mode}_{size}', f'plain-{mode}-{size}'
            job = dict(kind='size', size=size)
            label = f'{mode}, {rows_of(world, size)} rows written, {lang}'
            if out_of_time(r, state, '1', label):
                continue
            try:
                old = make_old(cluster, table, mode)
                new = expected_sum(world, expected_name(mode, size))
                readers = Readers(cluster, table, old, new)
                one = Job(cluster, lang, cluster.machines[(m + s) % 3], job, table, mode, job_id)
                one.go()
                # A job like these is done in seconds. One that is not done after minutes is recorded and left.
                answers = told(cluster, state['rng'], lang, job, table, mode, job_id, one.result(), old, timeout=140)
                first = answers[-1]
                seen = readers.stop()
                if readers.new_at:
                    state['seconds'][mode, size] = round(readers.new_at - one.started, 2)
                if not first['ok']:
                    cluster.restart()
                equal = compare(cluster, table, expected_name(mode, size))
                r.see('1', f'{label}: the table equals PySpark',
                      first['ok'] and first.get('rows') == rows_of(world, size) and equal['equal'],
                      dict(answers=answers, new_after_seconds=state['seconds'].get((mode, size)), compared=equal))
                r.see('2', f'{label}, no failure', readers.clean(seen), seen)
                again = Job(cluster, 'python' if lang == 'typescript' else 'typescript', cluster.machines[(m + s + 1) % 3],
                            job, table, mode, job_id)
                again.go()
                second = again.result()
                same = checksum(cluster.db(), table) == new
                r.see('3', f'{label}: repeated after it succeeded, in the other language',
                      second['ok'] and second.get('rows') == first.get('rows') and same,
                      dict(answer=second, table_unchanged=same))
                if first['ok']:
                    state['done'][mode, size] = (table, job, job_id, lang)
                else:
                    cluster.restart()  # so that what may still run of it does not slow the next cases
                    if size in sizes(cluster.rows)[:2]:  # a result that a program can read whole
                        began = time.time()
                        try:
                            query = user_job.query(cluster.db(timeout=300).table(user_job.Src), job, cluster.rows)
                            answer = f'{len(query.collect())} rows'
                        except Exception as error:
                            answer = f'{type(error).__name__}: {error}'[:200]
                        r.see('1', f'{label}: the same query, read by the program and not saved', None,
                              dict(answer=answer, seconds=round(time.time() - began, 1)))
                        cluster.restart()
            except Exception as error:
                traceback.print_exc()
                r.see('1', f'{label}: the case finishes', False, f'{type(error).__name__}: {error}'[:900])
                cluster.ensure()


def alone(world, cluster, state):
    """For diagnosis, not part of the record: a job with nothing else to do for the servers, which is not sent
    again until its rows are there."""
    r = world.result
    rows = cluster.rows
    for mode, size in (('create', 1), ('create', rows // 10_000), ('replace', rows // 100), ('merge', rows // 10),
                       ('create', rows // 10), ('merge', rows), ('create', rows)):
        if state['cases'] and (mode, size) not in state['cases']:
            continue
        cluster.restart()
        table, job_id, job = f'alone_{mode}_{size}', f'alone-{mode}-{size}', dict(kind='size', size=size)
        old = make_old(cluster, table, mode)
        one = Job(cluster, 'python', cluster.machines[0], job, table, mode, job_id)
        one.go()
        said = one.result()
        shown, load = None, []
        while shown is None and time.time() - one.started < 600:
            try:
                if checksum(cluster.db(timeout=60), table) != old:
                    shown = round(time.time() - one.started, 1)
                    break
            except Exception as error:
                load.append(f'{type(error).__name__}: {error}'[:200])
            load.append(sh('docker', 'stats', '--no-stream', '--format', '{{.Name}} {{.CPUPerc}} {{.MemUsage}}',
                           *[m.name for m in cluster.machines], check=False).stdout.replace(P, '').strip())
            time.sleep(20)
        again = Job(cluster, 'python', cluster.machines[1], job, table, mode, job_id)
        again.go()
        r.see('1', f'{mode}, {rows_of(world, size)} rows written, alone', None,
              dict(first=said, rows_there_after_seconds=shown, repeat=again.result(), load=load[::3][:8]))


def killed(world, cluster, state):
    """20 runs: a server is killed at a random moment of the job, and the job is repeated."""
    r, rng = world.result, state['rng']
    runs = [(s, size, m, mode) for s, size in enumerate(sizes(cluster.rows)) for m, mode in enumerate(MODES)]
    # The jobs that are done without a failure come first, so that the time of the run goes to them.
    for s, size, m, mode in sorted(runs, key=lambda x: (x[3], x[1]) not in state['done']):
            number = s * len(MODES) + m + 1
            if state['cases'] and (mode, size) not in state['cases']:
                continue
            patience = 600 if (mode, size) in state['done'] or not state['done'] else 200
            lang = 'python' if (m + s) % 2 == 0 else 'typescript'
            table, job_id, job = f'kill_{number}', f'kill-{number}', dict(kind='size', size=size)
            label = f'run {number}: {mode}, {rows_of(world, size)} rows written, {lang}'
            if out_of_time(r, state, '1', label):
                continue
            try:
                cluster.ensure()
                old = make_old(cluster, table, mode)
                new = expected_sum(world, expected_name(mode, size))
                readers = Readers(cluster, table, old, new)
                entry, victim = rng.choice(cluster.machines), rng.choice(cluster.machines)
                usual = state['seconds'].get((mode, size)) or 30
                moment = rng.uniform(0, usual)
                leader = cluster.leader()
                one = Job(cluster, lang, entry, job, table, mode, job_id)
                one.go()
                time.sleep(moment)
                answered = one.answered()
                victim.kill()
                first = one.result()
                survivor = next(m_ for m_ in cluster.machines if m_ is not victim)
                between = None
                end = time.time() + 45
                while between is None and time.time() < end:
                    try:
                        now = checksum(cluster.db(survivor, timeout=30), table)
                        between = 'old' if now == old else 'new' if now == new else f'MIXTURE {now}'
                    except Exception:  # the others have not noticed yet
                        time.sleep(1)
                restart_first = number % 2 == 0
                if restart_first:
                    victim.serve()
                    wait_for(f'{victim.short} is back', victim.ready, 180)
                repeats = repeat_until_done(cluster, rng, lang, job, table, mode, job_id, old, patience)
                if not restart_first:
                    victim.serve()
                    wait_for(f'{victim.short} is back', victim.ready, 180)
                cluster.ensure()
                seen = readers.stop()
                if not repeats[-1]['ok']:
                    cluster.restart()
                equal = compare(cluster, table, expected_name(mode, size))
                last = Job(cluster, lang, rng.choice(cluster.machines), job, table, mode, job_id)
                last.go()
                third = told(cluster, rng, lang, job, table, mode, job_id, last.result(), None,
                             patience if repeats[-1]['ok'] else 0)[-1]
                same = checksum(cluster.db(), table) == new
                run = dict(run=number, mode=mode, size=size, rows_written=rows_of(world, size), lang=lang,
                           sent_to=entry.short, killed=victim.short, leader=leader, after_seconds=round(moment, 2),
                           job_usually_takes=usual, answered_before_the_kill=answered, first=first,
                           table_right_after=between, restarted_before_the_repeat=restart_first,
                           repeats=repeats, compared=equal, readers=seen, repeated_again=third)
                r.runs.append(run)
                r.see('1', f'{label}: after the kill and the repeat the table equals PySpark',
                      repeats[-1]['ok'] and equal['equal'],
                      dict(killed=victim.short, leader=leader, after=round(moment, 2), first=first, compared=equal,
                           repeats=len(repeats), errors=[x for x in repeats if not x['ok']][:3]))
                r.see('2', f'{label}', readers.clean(seen) and not str(between).startswith('MIXTURE'),
                      dict(seen, right_after_the_kill=between))
                r.see('3', f'{label}: repeated once more', third['ok'] and third.get('rows') == rows_of(world, size)
                      and same and repeats[-1].get('rows') == rows_of(world, size),
                      dict(repeat=repeats[-1], again=third, table_unchanged=same))
                if not third['ok']:
                    cluster.restart()
            except Exception as error:
                traceback.print_exc()
                r.see('1', f'{label}: the run finishes', False, f'{type(error).__name__}: {error}'[:900])
                cluster.ensure()


def again(world, cluster, state):
    """A finished job is repeated after somebody else changed the table, and after every server restarted."""
    r, rng = world.result, state['rng']
    held = []
    for mode in MODES:
        good = good_sizes(state, mode, cluster.rows)
        if not good:
            r.see('3', f'{mode}: no job of this mode was done, so none can be repeated later', False)
            continue
        size = good[0]
        table, job, job_id, lang = state['done'][mode, size]
        before = checksum(cluster.db(), table)
        if mode == 'replace':
            # The table has a key. The other program deletes one row of it.
            keyed = type('Old', (Model,), dict(__annotations__=dict(
                k=Column[int], n=Column[int], total=Column[Decimal], label=Column[str], day=Column[date]),
                total=column(digits=38, scale=2)), table=table, key='k')
            deleted = patiently(cluster, lambda: cluster.db().table(keyed).delete(0))
            changed = dict(ok=bool(deleted), how='one row deleted')
        else:
            second = dict(kind='other', size=cluster.rows)
            other = Job(cluster, 'python', cluster.machines[0], second, table, 'replace', f'other-{table}')
            other.go()
            changed = told(cluster, rng, 'python', second, table, 'replace', f'other-{table}', other.result())[-1]
        now = checksum(cluster.db(), table)
        said = Job(cluster, lang, rng.choice(cluster.machines), job, table, mode, job_id)
        said.go()
        answer = told(cluster, rng, lang, job, table, mode, job_id, said.result())[-1]
        same = checksum(cluster.db(), table) == now
        r.see('3', f'{mode}: a job repeated after somebody else changed the table changes nothing',
              changed['ok'] and now != before and answer['ok'] and same,
              dict(other=changed, answer=answer, table_unchanged=same))
        held.append((mode, table, job, job_id, lang, now))
    cluster.restart()
    for mode, table, job, job_id, lang, now in held:
        said = Job(cluster, lang, rng.choice(cluster.machines), job, table, mode, job_id)
        said.go()
        answer = told(cluster, rng, lang, job, table, mode, job_id, said.result())[-1]
        same = checksum(cluster.db(), table) == now
        r.see('3', f'{mode}: and after every server was killed and started again', answer['ok'] and same,
              dict(answer=answer, table_unchanged=same))


def together(world, cluster, state):
    """Two programs, one in each language, send the same job at the same moment."""
    r, rng = world.result, state['rng']
    rows = cluster.rows
    for mode in MODES:
        good = good_sizes(state, mode, rows) if state['done'] else [rows // 100, rows]
        for trial, size in enumerate((good[0], good[0], good[-1], good[-1]) if good else (rows // 10,)):
            table, job_id, job = f'two_{mode}_{trial}', f'two-{mode}-{trial}', dict(kind='size', size=size)
            label = f'{mode}, {rows_of(world, size)} rows written, trial {trial + 1}'
            if out_of_time(r, state, '3', label):
                continue
            try:
                cluster.ensure()
                old = make_old(cluster, table, mode)
                new = expected_sum(world, expected_name(mode, size))
                readers = Readers(cluster, table, old, new)
                first_entry = rng.choice(cluster.machines)
                second_entry = first_entry if trial % 2 else rng.choice(
                    [m for m in cluster.machines if m is not first_entry])
                programs = [Job(cluster, 'python', first_entry, job, table, mode, job_id),
                            Job(cluster, 'typescript', second_entry, job, table, mode, job_id)]
                for program in programs:
                    program.go()
                said = [program.result() for program in programs]
                done = any(x['ok'] for x in said) or told(
                    cluster, rng, 'python', job, table, mode, job_id, said[0], old, 300)[-1]['ok']
                settled(cluster)
                seen = readers.stop()
                once = checksum(cluster.db(), table) == new
                equal = compare(cluster, table, expected_name(mode, size)) if trial >= 2 else None
                r.see('3', f'{label}: two programs at once, the job happens once',
                      once and done and (equal is None or equal['equal']),
                      dict(answers=said, table_has_it_once=once, compared=equal))
                r.see('3', f'{label}: what the two programs were told', None,
                      dict(both_done=all(x['ok'] and x.get('rows') == rows_of(world, size) for x in said),
                           answers=[x.get('error') or x.get('rows') for x in said]))
                r.see('2', f'{label}, two programs', readers.clean(seen), seen)
            except Exception as error:
                traceback.print_exc()
                r.see('3', f'{label}: the trial finishes', False, f'{type(error).__name__}: {error}'[:900])


def client(world, cluster, state):
    """The program that saves is killed at a random moment, and another one repeats its job."""
    r, rng = world.result, state['rng']
    rows = cluster.rows
    number = 0
    for mode in MODES:
        good = good_sizes(state, mode, rows) if state['done'] else [rows // 10, rows]
        for size in good[-2:] or [rows // 10]:
            number += 1
            lang, other = ('python', 'typescript') if number % 2 else ('typescript', 'python')
            table, job_id, job = f'client_{number}', f'client-{number}', dict(kind='size', size=size)
            label = f'{mode}, {rows_of(world, size)} rows written, the {lang} program killed'
            if out_of_time(r, state, '3', label):
                continue
            try:
                cluster.ensure()
                old = make_old(cluster, table, mode)
                new = expected_sum(world, expected_name(mode, size))
                readers = Readers(cluster, table, old, new)
                usual = state['seconds'].get((mode, size)) or 30
                moment = rng.uniform(0, usual)
                one = Job(cluster, lang, rng.choice(cluster.machines), job, table, mode, job_id)
                one.go()
                time.sleep(moment)
                answered = one.answered()
                one.kill()
                first = one.result()
                repeats = repeat_until_done(cluster, rng, other, job, table, mode, job_id, old)
                # The server may still work on the job of the program that is gone.
                settled(cluster)
                seen = readers.stop()
                equal = compare(cluster, table, expected_name(mode, size))
                r.see('3', f'{label} and repeated by another: it happens once',
                      repeats[-1]['ok'] and repeats[-1].get('rows') == rows_of(world, size) and equal['equal'],
                      dict(killed_after=round(moment, 2), answered_before=answered, repeats=repeats,
                           compared=equal))
                r.see('2', f'{label}', readers.clean(seen), seen)
            except Exception as error:
                traceback.print_exc()
                r.see('3', f'{label}: the trial finishes', False, f'{type(error).__name__}: {error}'[:900])


FAILING = (('create', 'fail-zero'), ('replace', 'fail-zero'), ('append', 'fail-zero'), ('append', 'fail-key'),
           ('merge', 'fail-zero'), ('merge', 'fail-twice'))


def failed(world, cluster, state):
    """Jobs that fail a check late, and jobs whose servers are all killed and that nobody repeats."""
    r, rng = world.result, state['rng']
    rows = cluster.rows
    number = 0
    for mode, kind in FAILING:
        for lang in ('python', 'typescript'):
            number += 1
            table, job_id, job = f'failed_{number}', f'failed-{number}', dict(kind=kind, size=rows)
            label = f'{mode}, {kind}, {lang}'
            try:
                cluster.ensure()
                old = make_old(cluster, table, mode, kind)
                before = settled(cluster)
                readers = Readers(cluster, table, old, None)
                said = []
                for _ in range(2):
                    one = Job(cluster, lang, rng.choice(cluster.machines), job, table, mode, job_id)
                    one.go()
                    said.append(one.result())
                    if said[-1].get('error') == 'UnknownOutcomeError':
                        settled(cluster, quiet=30, timeout=300)
                seen = readers.stop()
                after = settled(cluster)
                now = checksum(cluster.db(), table)
                listed = mode == 'create' and any(t.describe().name == table for t in cluster.db().tables())
                left = sorted(after - before)
                state['failed_files'].append(dict(job=label, keys=left))
                r.see('4', f'{label}: it shows no rows', now == old and not listed and seen['mixture'] == 0,
                      dict(answers=said, table='as before' if now == old else now, readers=seen,
                           data_files_left=sum(bool(DATA.search(k)) for k in left),
                           other_files_left=sum(bool(OTHER_FILE.search(k)) for k in left)))
                done = [x for x in said if x['ok']]
                if done:
                    # PySpark has no keys: a job that it says it did has its rows in the table.
                    r.see('1', f'{label}: a job that was answered "done" has its rows in the table', now != old,
                          dict(answers=said, table_as_before=now == old, rows_of_the_job=rows))
                else:
                    r.see('4', f'{label}: the program is told that it failed', None,
                          [x.get('message') for x in said])
                r.see('2', f'{label}: a job that fails', seen['mixture'] == 0, seen)
            except Exception as error:
                traceback.print_exc()
                r.see('4', f'{label}: the job can be run', False, f'{type(error).__name__}: {error}'[:900])

    for at, mode in enumerate(MODES):
        lang = ('python', 'typescript')[at % 2]
        label = f'{mode}, every server killed while the files are written, {lang}'
        try:
            for attempt in range(1, 4):
                cluster.ensure()
                table, job_id = f'cut_{mode}_{attempt}', f'cut-{mode}-{attempt}'
                old = make_old(cluster, table, mode)
                before = settled(cluster)
                one = Job(cluster, lang, rng.choice(cluster.machines), dict(kind='size', size=rows), table, mode,
                          job_id)
                # The bucket is slow to answer a write of the job, so the kill lands among the writes. In half of the
                # cases it is a data file, in the other half a page of the index, which is written after the data.
                slow = (DATA, OTHER_FILE)[at // 2 % 2]
                cluster.hold.write_text(slow.pattern)
                try:
                    one.go()
                    wait_for('a file of the job', lambda: any(
                        slow.search(k) for k in world.keys(cluster.name + '/tables/') - before), 200, 0.05)
                    for machine in cluster.machines:
                        machine.kill()
                finally:
                    cluster.hold.unlink()
                said = one.result()
                cluster.restart()
                after = settled(cluster, quiet=20)
                now = checksum(cluster.db(), table)
                if now == old:
                    break
                r.note(f'{label}: attempt {attempt} had committed already, tried again')
            new = expected_sum(world, expected_name(mode, rows))
            if now == new:
                r.see('4', f'{label}: the job could not be cut before it committed', None, dict(answer=said))
                continue
            left = sorted(after - before)
            state['failed_files'].append(dict(job=label, keys=left))
            r.see('4', f'{label}: it shows no rows', now == old,
                  dict(answer=said, table='as before' if now == old else now,
                       data_files_left=sum(bool(DATA.search(k)) for k in left),
                       other_files_left=sum(bool(OTHER_FILE.search(k)) for k in left)))
        except Exception as error:
            traceback.print_exc()
            r.see('4', f'{label}: the case finishes', False, f'{type(error).__name__}: {error}'[:900])
            cluster.ensure()


def read_all(cluster):
    """Reads every row of every table after a restart, and returns the sums and the data files that were read."""
    cluster.restart()
    seen = len(cluster.log.read_text().splitlines())
    db = cluster.db()
    sums = {}
    for table in db.tables():
        name = table.describe().name
        if name == 'src':
            one = db.table(name).select(c=count(), i=col.id.sum(), v=col.v.sum(), p=col.price.sum(),
                                        a=col.name.max(), d=col.day.max()).first()
        else:
            one = db.table(name).select(c=count(), k=col.k.sum(), n=col.n.sum(), t=col.total.sum(),
                                        a=col.label.max(), d=col.day.max()).first()
        sums[name] = [str(value) for value in vars(one).values()]
    read = set()
    for line in cluster.log.read_text().splitlines()[seen:]:
        _, method, target, status = json.loads(line)
        path = urllib.request.unquote(target.split('?')[0])
        if method == 'GET' and status < 300 and path.startswith('/database/') and DATA.search(path):
            read.add(path[len('/database/'):])
    return sums, read


def cleanup(world, cluster, state, meanwhile):
    r = world.result
    cluster.restart()  # so that nothing of an earlier job still runs
    settled(cluster, quiet=20)
    sums, named = read_all(cluster)
    keys = world.keys(cluster.name + '/tables/')
    data = {k for k in keys if DATA.search(k)}
    of_failed = {k for one in state['failed_files'] for k in one['keys']}
    failed_data = {k for k in of_failed if DATA.search(k)}
    failed_other = {k for k in of_failed if OTHER_FILE.search(k)}
    garbage = data - named
    r.see('4', 'no file of a failed job is one that a table reads', not (failed_data & named),
          dict(tables=len(sums), data_files=len(data), read_by_the_tables=len(named & data),
               read_by_no_table=len(garbage), data_files_of_failed_jobs=len(failed_data),
               index_and_other_files_of_failed_jobs=len(failed_other)))
    r.see('4', 'before the clock is moved, the files of failed jobs are still there', None,
          dict(data_files=len(failed_data & keys), other=len(failed_other & keys)))
    cluster.age.write_text(str(AGE_HOURS))
    cluster.restart()
    moved = time.time()
    r.note(f'the clock of the clean-up moved by {AGE_HOURS} hours and every server restarted')
    history = []

    def look():
        now = world.keys(cluster.name + '/tables/')
        history.append(dict(minutes=round((time.time() - moved) / 60, 1), data_read_by_no_table=len(garbage & now),
                            data_of_failed_jobs=len(failed_data & now), other_of_failed_jobs=len(failed_other & now)))
        say('cleanup', history[-1])
        return now

    look()
    meanwhile()
    end = moved + world.options.cleanup_minutes * 60
    now = look()
    while (garbage | failed_data) & now and time.time() < end:
        time.sleep(60)
        now = look()
    time.sleep(90)
    now = look()
    cluster.age.write_text('0')
    r.see('4', 'the data files of failed jobs are removed', not (failed_data & now),
          dict(files=len(failed_data), left=len(failed_data & now), removed_by_minute=next(
              (h['minutes'] for h in history if h['data_of_failed_jobs'] == 0), None),
              clock_moved_hours=AGE_HOURS, history=history[:2] + history[-6:]))
    r.see('4', 'every data file that no table reads is removed', not (garbage & now),
          dict(files=len(garbage), left=sorted(garbage & now)[:10], left_count=len(garbage & now)))
    left_other = sorted(failed_other & now)
    r.see('4', 'the other files that failed jobs wrote under tables/ are removed', not left_other,
          dict(files=len(failed_other), left=len(left_other), examples=left_other[:5],
               bytes=sum(world.s3.head_object(Bucket='database', Key=k)['ContentLength'] for k in left_other),
               jobs_that_left_one=sum(bool(set(one['keys']) & set(left_other)) for one in state['failed_files'])))
    later, still = read_all(cluster)
    r.see('4', 'after the clean-up every table reads as before, so no file in use was removed', later == sums,
          dict(tables=len(later), differing=sorted(k for k in set(later) | set(sums) if later.get(k) != sums.get(k))))


def control(world, real_rows):
    """The build that writes before it finishes the checks, on the failing jobs that the real one passed."""
    r = world.result
    # A result of one batch fails before any of it is written, so the control's rows are many batches.
    rows = max(real_rows // 10, 1_000_000)
    folder = world.work / 'control-src'
    folder.mkdir()
    # In several files: the row that fails is in the last one, so rows of the result come before it.
    for part in range(4):
        duckdb.execute(f"""COPY (SELECT range::BIGINT AS id, (hash(range) % 1000)::BIGINT AS v,
            ((hash(range, 1) % 1000000)::BIGINT::DECIMAL(18, 0) * 0.01)::DECIMAL(12, 2) AS price,
            'n' || lpad((hash(range, 2) % 100000)::VARCHAR, 5, '0') AS name,
            DATE '2000-01-01' + (hash(range, 3) % 9000)::INTEGER AS day
            FROM range({part * rows // 4}, {(part + 1) * rows // 4}))
            TO '{folder}/{part}.parquet' (FORMAT parquet)""")
    cluster = world.cluster('control', world.options.control, rows)
    world.load_source(cluster, folder, 'control-src')
    partial, mixtures, cases = 0, 0, []
    for at, mode in enumerate(('append', 'replace', 'create')):
        lang = ('python', 'typescript')[at % 2]
        table = f'control_{mode}'
        old = make_old(cluster, table, mode)
        readers = Readers(cluster, table, old, None)
        one = Job(cluster, lang, cluster.machines[at % 3], dict(kind='fail-zero', size=rows), table, mode,
                  f'control-{mode}')
        one.go()
        said = one.result()
        if said.get('error') == 'UnknownOutcomeError':
            settled(cluster, quiet=30, timeout=300)
        seen = readers.stop()
        now = checksum(cluster.db(), table)
        part = now != old and now != 'absent' and now[0] > (0 if old == 'absent' else 0)
        partial += bool(not said['ok'] and part)
        mixtures += bool(seen['mixture'])
        cases.append(dict(mode=mode, lang=lang, answer=said, rows_of_the_job=rows,
                          rows_before=0 if old == 'absent' else old[0],
                          rows_after=0 if now == 'absent' else now[0], readers=seen))
    r.note(f'control done')
    r.see('control', 'the build that writes first leaves part of a result after a failure, and readers see it',
          partial > 0 and mixtures > 0, dict(left_a_part=partial, readers_saw_a_mixture=mixtures, cases=cases))
    for machine in cluster.machines:
        machine.kill()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--control', type=Path, required=True)
    parser.add_argument('--typescript', type=Path, required=True, help='dist/ of the built TypeScript ORM')
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--rows', type=int, default=int(os.environ.get('OLAP016_ROWS', 10_000_000)))
    parser.add_argument('--seed', type=int, default=16)
    parser.add_argument('--only', default='plain,killed,again,together,client,failed,cleanup,control')
    parser.add_argument('--cases', default='', help='mode:size,... for plain and killed, in a trial')
    parser.add_argument('--cpus', default='2')
    parser.add_argument('--memory', default='4g')
    parser.add_argument('--cleanup-minutes', type=int, default=90)
    parser.add_argument('--budget-minutes', type=int, default=215, help='no new case of 1 to 3 starts after it')
    options = parser.parse_args()
    began = time.time()
    world = World(options)
    r = world.result
    only = set(options.only.split(','))
    state = dict(rng=random.Random(options.seed), seconds={}, done={}, failed_files=[],
                 deadline=began + options.budget_minutes * 60,
                 cases={(x.split(':')[0], int(x.split(':')[1])) for x in options.cases.split(',') if x})
    try:
        world.reference()
        world.start_store()
        cluster = world.cluster('db', options.binary, options.rows, ages=True)
        for path in ('old.parquet',):
            world.put(f'raw/{path}', world.data / path)
        world.load_source(cluster, world.data / 'src', 'src')
        say(f'src loaded after {time.time() - began:.0f} s')
        for name, phase in (('alone', alone), ('plain', plain), ('failed', failed), ('killed', killed),
                            ('again', again), ('together', together), ('client', client)):
            if name in only:
                say('=== ', name)
                try:
                    cluster.ensure()
                    phase(world, cluster, state)
                except Exception as error:
                    traceback.print_exc()
                    r.note(f'{name} stopped: {type(error).__name__}: {error}'[:900])
                    r.see('1' if name in ('plain', 'killed') else '4' if name == 'failed' else '3',
                          f'the phase {name} finishes', False, f'{type(error).__name__}: {error}'[:900])
                r.note(f'{name} done at minute {(time.time() - began) / 60:.0f}')
                cluster.save_logs(world.out)

        def meanwhile():
            if 'control' not in only:
                return
            say('=== control')
            try:
                control(world, options.rows)
            except Exception as error:
                traceback.print_exc()
                r.see('control', 'the negative control can be run', False,
                      f'{type(error).__name__}: {error}'[:900])

        if 'cleanup' in only:
            say('=== cleanup')
            try:
                cleanup(world, cluster, state, meanwhile)
            except Exception as error:
                traceback.print_exc()
                r.see('4', 'the clean-up finishes', False, f'{type(error).__name__}: {error}'[:900])
        else:
            meanwhile()
        if r.unknown:
            r.note(f'{len(r.unknown)} programs were answered UnknownOutcomeError; the longest save that was '
                   f'answered took {r.longest_answered} s')
        if r.programs:
            r.see('5', 'no program that saved received 100 KB or more', r.most_bytes < LIMIT_BYTES,
                  dict(programs=r.programs, most_bytes=r.most_bytes, limit=LIMIT_BYTES))
    finally:
        r.about['minutes'] = round((time.time() - began) / 60, 1)
        r.save()
        world.close()
    verdicts = {key: r.verdict(key) for key in SENTENCES}
    say(json.dumps(verdicts))
    bad = sum(v != 'held' for v in verdicts.values())
    print(f'Ran {len(verdicts)} tests in {time.time() - began:.0f}s\n')
    print(f'FAILED (failures={bad})' if bad else 'OK')
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
