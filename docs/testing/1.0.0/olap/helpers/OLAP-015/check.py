#!/usr/bin/env python3
"""OLAP-015: a query larger than memory finishes or fails alone.

One run checks one kind of query (sort, group, join or window): 20 of them on a server with more memory
(the time to compare with), then on a server with 1 GiB for each task in a container with a memory
limit, alone and 4 at once, with 20 small queries per second beside them; then with 1 GB of temporary
disk, and what is left on the disk after an end, an error, a cancel and a kill. DuckDB over the same
files gives the right answers. Results go to <out>/results.json as they come.
"""
import argparse
import hashlib
import json
import math
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import nabedra
import pyarrow.parquet as pq
from nabedra import col, count, row_number

import data
import queries as Q

STORE_IMAGE = 'rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774'
SERVER_IMAGE = 'ubuntu:24.04'
BUCKET = 'olap015'
TOKEN = 'olap015token'
KEY, SECRET = 'olap015key', 'olap015secretkey0123456789'
STORE_PORT, PORT = 19015, 18015
GIB, MIB = 1 << 30, 1 << 20
ONE_GB = 10 ** 9
SIZE = re.compile(r'needs at least ([\d.,]+ ?[A-Za-z]*) of temporary disk and this worker gives it ([\d.,]+ ?[A-Za-z]*)')
REPORT = re.compile(r'The last time it ran, it took (.+?), with at most (.+?) of memory and (.+?) of temporary disk')
RUN = f'{os.getpid()}'


def log(*parts):
    print(f'[{time.strftime("%H:%M:%S")}]', *parts, flush=True)


def sh(*command, check=True, timeout=600, **more):
    done = subprocess.run(command, capture_output=True, text=True, timeout=timeout, **more)
    if check and done.returncode:
        raise RuntimeError(f'{command} gave {done.returncode}: {done.stderr[-2000:]}')
    return done


def parsed_size(text):
    """'1.2 GB' and the like as bytes."""
    found = re.match(r'\s*([\d.,]+)\s*([A-Za-z]*)', text)
    if not found:
        return None
    unit = found[2].lower()
    scale = {'': 1, 'b': 1, 'bytes': 1, 'byte': 1, 'kb': 10 ** 3, 'mb': 10 ** 6, 'gb': 10 ** 9, 'tb': 10 ** 12,
             'kib': 1 << 10, 'mib': 1 << 20, 'gib': 1 << 30}
    return float(found[1].replace(',', '')) * scale.get(unit, float('nan'))


# Answers -------------------------------------------------------------------------------------------

def plain(value):
    """A value of either side in one form that goes into JSON."""
    if isinstance(value, str) and len(value) > 200:
        return f'sha256:{hashlib.sha256(value.encode()).hexdigest()}:{len(value)}'
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, Decimal):
        return {'d': str(value)}
    if isinstance(value, (list, tuple)):
        return [plain(one) for one in value]
    return value


def same_value(want, got, tolerance):
    if want is None or got is None:
        return want is got
    numbers = []
    for one in (want, got):
        if isinstance(one, dict):
            numbers.append(Decimal(one['d']))
        elif isinstance(one, (int, float)) and not isinstance(one, bool):
            numbers.append(one)
        else:
            return want == got
    a, b = numbers
    if isinstance(a, float) or isinstance(b, float) or tolerance:
        return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=tolerance or 1e-9)
    return a == b


def difference(want, got, tolerance=0.0):
    """Nothing when the two answers are the same, and otherwise the first place where they are not."""
    if len(want) != len(got):
        return f'{len(got)} rows instead of {len(want)}'
    for number, (a, b) in enumerate(zip(want, got)):
        if len(a) != len(b):
            return f'row {number}: {len(b)} values instead of {len(a)}'
        for place, (x, y) in enumerate(zip(a, b)):
            if not same_value(x, y, tolerance):
                return f'row {number}, column {place}: {str(y)[:120]} instead of {str(x)[:120]}'
    return None


def answer_of(rows):
    return [[plain(value) for value in vars(row).values()] for row in rows]


# The object store and the server --------------------------------------------------------------------

class Store:
    def __init__(self, work):
        self.name = f't15-store-{RUN}'
        folder = work / 'store'
        folder.mkdir()
        sh('docker', 'run', '-d', '--name', self.name, '--network', 'host', '--user', '0', '-v', f'{folder}:/data',
           '-e', f'RUSTFS_ADDRESS=127.0.0.1:{STORE_PORT}', '-e', 'RUSTFS_CONSOLE_ENABLE=false',
           '-e', 'RUSTFS_REGION=us-east-1', '-e', f'RUSTFS_ACCESS_KEY={KEY}', '-e', f'RUSTFS_SECRET_KEY={SECRET}',
           STORE_IMAGE, timeout=900)
        import boto3
        from botocore.config import Config
        self.s3 = boto3.client('s3', endpoint_url=f'http://127.0.0.1:{STORE_PORT}', aws_access_key_id=KEY,
                               aws_secret_access_key=SECRET, region_name='us-east-1',
                               config=Config(s3={'addressing_style': 'path'}))
        for attempt in range(60):
            try:
                self.s3.create_bucket(Bucket=BUCKET)
                return
            except Exception:
                if attempt == 59:
                    raise
                time.sleep(1)

    def upload(self, folder, prefix):
        files = sorted(folder.rglob('*.parquet'))
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda f: self.s3.upload_file(str(f), BUCKET, f'{prefix}/{f.relative_to(folder)}'), files))

    def objects(self, prefix):
        for page in self.s3.get_paginator('list_objects_v2').paginate(Bucket=BUCKET, Prefix=prefix):
            yield from page.get('Contents', [])

    def size(self, prefix):
        return sum(one['Size'] for one in self.objects(prefix))

    def delete(self, prefix):
        keys = [{'Key': one['Key']} for one in self.objects(prefix)]
        for at in range(0, len(keys), 1000):
            self.s3.delete_objects(Bucket=BUCKET, Delete={'Objects': keys[at:at + 1000]})

    def remove(self):
        sh('docker', 'rm', '-f', self.name, check=False)


class Server:
    """One server in a container with a memory limit, and what it was seen to use."""
    count = 0

    def __init__(self, ctx, profile, binary=None, spill=None, env=None):
        Server.count += 1
        self.ctx, self.profile, self.binary = ctx, profile, binary or ctx.args.binary
        self.spill = spill or ctx.spill
        self.env = env or {}
        self.name = f't15-server-{RUN}-{Server.count}'
        self.peak = {'rss_hwm': 0, 'anon': 0, 'cgroup': 0, 'temp': 0}
        self.window = dict.fromkeys(self.peak, 0)
        self.process = None
        self.stopping = threading.Event()
        self.sampler = None
        self.pid = None
        self.cgroup = None

    def start(self):
        limit, resources = self.ctx.profiles[self.profile]
        environment = {
            'NABEDRA_S3_BUCKET': BUCKET, 'NABEDRA_TOKEN': TOKEN, 'NABEDRA_S3_PREFIX': 'database/',
            'NABEDRA_FILES': f's3://{BUCKET}/raw', 'AWS_ACCESS_KEY_ID': KEY, 'AWS_SECRET_ACCESS_KEY': SECRET,
            'AWS_REGION': 'us-east-1', 'AWS_ENDPOINT_URL_S3': f'http://127.0.0.1:{STORE_PORT}',
            'NABEDRA_S3_FORCE_PATH_STYLE': 'true', **self.env}
        arguments = ['serve', '--host', '127.0.0.1', '--port', str(PORT), '--cold-start']
        config = None
        if resources:
            config = self.ctx.work / f'resources-{self.profile}.json'
            config.write_text(json.dumps(resources))
        if self.ctx.args.no_container:
            environment['NABEDRA_TEMP_DIR'] = str(self.spill)
            if config:
                arguments += ['--resources-config', str(config)]
            self.logfile = open(self.ctx.out / f'{self.name}.log', 'w')
            self.process = subprocess.Popen([self.binary, *arguments], env={**os.environ, **environment},
                                            stdout=self.logfile, stderr=subprocess.STDOUT)
            self.pid, self.temp_path = self.process.pid, str(self.spill)
        else:
            environment['NABEDRA_TEMP_DIR'] = environment['TMPDIR'] = self.temp_path = '/spill'
            command = ['docker', 'run', '-d', '--name', self.name, '--network', 'host', '--memory', limit,
                       '--memory-swap', limit, '--user', f'{os.getuid()}:{os.getgid()}',
                       '-v', f'{self.binary}:/usr/local/bin/nabedra-db:ro', '-v', '/etc/ssl/certs:/etc/ssl/certs:ro',
                       '-v', f'{self.spill}:/spill']
            if config:
                command += ['-v', f'{config}:/resources.json:ro']
                arguments += ['--resources-config', '/resources.json']
            for key, value in environment.items():
                command += ['-e', f'{key}={value}']
            sh(*command, SERVER_IMAGE, 'nabedra-db', *arguments, timeout=900)
            self.pid = int(sh('docker', 'inspect', '-f', '{{.State.Pid}}', self.name).stdout)
            try:
                path = Path(f'/proc/{self.pid}/cgroup').read_text().strip().split('::')[-1]
                self.cgroup = Path('/sys/fs/cgroup' + path)
            except OSError:
                self.cgroup = None
        started = time.monotonic()
        import urllib.request
        while True:
            try:
                urllib.request.urlopen(f'http://127.0.0.1:{PORT}/health/ready', timeout=10).read()
                break
            except Exception as error:
                if not self.alive() or time.monotonic() - started > 180:
                    raise RuntimeError(f'the {self.profile} server did not start: {error}\n{self.logs()[-3000:]}')
                time.sleep(0.3)
        self.stopping.clear()
        self.sampler = threading.Thread(target=self.sample, daemon=True)
        self.sampler.start()
        return self

    def alive(self):
        if self.process:
            return self.process.poll() is None
        return sh('docker', 'inspect', '-f', '{{.State.Status}}', self.name, check=False).stdout.strip() == 'running'

    def logs(self):
        if self.process:
            return Path(self.logfile.name).read_text(errors='replace')
        done = sh('docker', 'logs', '--tail', '80', self.name, check=False)
        return done.stdout + done.stderr

    def temp_open(self):
        """The temporary files the server has open: how many and how many bytes. The server takes their
        names away at once, so they are seen only here."""
        found, total = 0, 0
        try:
            entries = os.listdir(f'/proc/{self.pid}/fd')
        except PermissionError:
            done = sh('sudo', '-n', 'sh', '-c', f'for f in /proc/{self.pid}/fd/*; do case "$(readlink $f)" in '
                      f'{self.temp_path}/*) stat -L -c %s $f;; esac; done', check=False)
            sizes = [int(one) for one in done.stdout.split()]
            return len(sizes), sum(sizes)
        except OSError:
            return 0, 0
        for entry in entries:
            path = f'/proc/{self.pid}/fd/{entry}'
            try:
                if os.readlink(path).startswith(self.temp_path + '/'):
                    total += os.stat(path).st_size
                    found += 1
            except OSError:
                pass
        return found, total

    def measure(self):
        now = {}
        try:
            status = Path(f'/proc/{self.pid}/status').read_text()
            now['rss_hwm'] = int(re.search(r'VmHWM:\s+(\d+)', status)[1]) * 1024
        except (OSError, TypeError):
            pass
        if self.cgroup:
            try:
                stat = (self.cgroup / 'memory.stat').read_text()
                now['anon'] = int(re.search(r'^anon (\d+)', stat, re.M)[1])
                now['cgroup'] = int((self.cgroup / 'memory.current').read_text())
            except (OSError, TypeError):
                pass
        now['temp'] = self.temp_open()[1]
        for key, value in now.items():
            self.peak[key] = max(self.peak[key], value)
            self.window[key] = max(self.window[key], value)

    def sample(self):
        while not self.stopping.wait(0.2):
            try:
                self.measure()
            except Exception:
                pass

    def killed_for_memory(self):
        if self.process:
            return False
        state = sh('docker', 'inspect', '-f', '{{.State.OOMKilled}}', self.name, check=False).stdout.strip()
        kills = 0
        try:
            events = (self.cgroup / 'memory.events').read_text()
            kills = int(re.search(r'^oom_kill (\d+)', events, re.M)[1])
        except (OSError, TypeError, AttributeError):
            pass
        return state == 'true' or kills > 0

    def death(self):
        code = self.process.poll() if self.process else \
            sh('docker', 'inspect', '-f', '{{.State.ExitCode}}', self.name, check=False).stdout.strip()
        return {'exit': code, 'killed_for_memory': self.killed_for_memory(), 'log': self.logs()[-1500:]}

    def kill(self):
        if self.process:
            self.process.kill()
            self.process.wait()
        else:
            sh('docker', 'kill', '-s', 'KILL', self.name, check=False)

    def stop(self):
        if self.sampler is None:
            return
        killed = self.killed_for_memory()
        self.stopping.set()
        self.sampler.join()
        self.sampler = None
        record = {'profile': self.profile, 'limit': self.ctx.profiles[self.profile][0],
                  'binary': Path(self.binary).name, 'killed_for_memory': killed, **self.peak}
        self.ctx.results['servers'].append(record)
        if self.process:
            if self.process.poll() is None:
                self.process.send_signal(signal.SIGTERM)
                try:
                    self.process.wait(60)
                except subprocess.TimeoutExpired:
                    self.process.kill()
            self.logfile.close()
        else:
            sh('docker', 'stop', '-t', '30', self.name, check=False)
            sh('docker', 'rm', '-f', self.name, check=False)

    def restart(self):
        self.stop()
        fresh = Server(self.ctx, self.profile, self.binary, self.spill, self.env)
        return fresh.start()


# The clients ---------------------------------------------------------------------------------------

def database(timeout):
    return nabedra.Database(f'http://127.0.0.1:{PORT}', TOKEN, mode='olap', timeout=timeout)


def tables(db):
    return {'t': db.table(Q.T), 'o': db.table(Q.O), 'd': db.table(Q.D), 'h': db.table(Q.H),
            'n': db.table(Q.Names), 's': db.table(Q.S)}


def failed(error):
    return {'error': type(error).__name__, 'message': str(error)[:600]}


def run_query(ctx, query, timeout):
    """Runs one large query, sending it again while the server says it has no place for it."""
    started = time.monotonic()
    record = {'retries': 0}
    while True:
        left = timeout - (time.monotonic() - started)
        try:
            plan = query.orm(tables(database(max(left, 5))))
            got = answer_of(plan.collect())
            record['seconds'] = round(time.monotonic() - started, 2)
            wrong = difference(ctx.expected[query.id], got, query.tolerance)
            record['outcome'] = 'wrong' if wrong else 'ok'
            if wrong:
                record['difference'] = wrong
            break
        except nabedra.OverloadedError as error:
            if time.monotonic() - started < timeout - 2:
                record['retries'] += 1
                time.sleep(1)
                continue
            record.update(failed(error), outcome='error', seconds=round(time.monotonic() - started, 2))
            return record
        except Exception as error:
            record.update(failed(error), outcome='error', seconds=round(time.monotonic() - started, 2))
            if isinstance(error, nabedra.TransportError) and time.monotonic() - started >= timeout - 2:
                record['outcome'] = 'timeout'
            return record
    try:
        text = query.orm(tables(database(60))).explain()
        found = REPORT.search(text)
        if found:
            record['server_took'], record['memory'], record['disk'] = found[1], found[2], found[3]
    except Exception as error:
        record['explain_failed'] = str(error)[:200]
    return record


class SmallLoad:
    """20 small queries per second, sent on time whether or not the earlier ones answered. One succeeds
    when the right answer comes within 30 s of when it was due, the ORM's usual timeout."""
    RATE, TIMEOUT = 20, 30.0

    def __init__(self, ctx):
        self.ctx = ctx
        # One client for all of them, so that each small query is one request.
        self.db = database(self.TIMEOUT)
        self.tables = tables(self.db)
        for name in ('t', 's'):
            try:
                self.tables[name].describe()
            except Exception:
                pass
        self.stopping = threading.Event()
        self.results = []
        self.pool = ThreadPoolExecutor(256)
        self.thread = threading.Thread(target=self.schedule, daemon=True)
        self.thread.start()

    def schedule(self):
        start = time.monotonic()
        number = 0
        while not self.stopping.is_set():
            due = start + number / self.RATE
            delay = due - time.monotonic()
            if delay > 0 and self.stopping.wait(delay):
                break
            self.pool.submit(self.one, number, due)
            number += 1

    def one(self, number, due):
        # One that waited its whole time for a free sender has failed, and sending it would only
        # keep the check busy after the load stopped.
        if time.monotonic() - due > self.TIMEOUT:
            self.results.append(('late', time.monotonic() - due))
            return
        try:
            if number % 2:
                key = self.ctx.points[number // 2 % len(self.ctx.points)]
                row = self.tables['t'].get(key[0])
                got = None if row is None else [[plain(v) for v in vars(row).values()]]
                wrong = got is None or difference([key], got) is not None
            else:
                group = number // 2 % 50
                rows = self.tables['s'].where(Q.S.g == group).select(n=count(), v=Q.S.v.sum()).collect()
                wrong = difference([self.ctx.small[group]], answer_of(rows)) is not None
            outcome = 'wrong' if wrong else 'ok'
        except Exception as error:
            outcome = type(error).__name__
        took = time.monotonic() - due
        if outcome == 'ok' and took > self.TIMEOUT:
            outcome = 'late'
        self.results.append((outcome, took))

    def stop(self):
        self.stopping.set()
        self.thread.join()
        self.pool.shutdown(wait=True)
        return self.results


def summed(results):
    took = sorted(one[1] for one in results)
    outcomes = {}
    for outcome, _ in results:
        outcomes[outcome] = outcomes.get(outcome, 0) + 1
    if not took:
        return {'sent': 0}
    return {'sent': len(took), 'ok': outcomes.get('ok', 0),
            'success': round(outcomes.get('ok', 0) / len(took), 4), 'outcomes': outcomes,
            'p50': round(took[len(took) // 2], 3), 'p99': round(took[int(len(took) * .99)], 3),
            'max': round(took[-1], 3)}


# Phases ---------------------------------------------------------------------------------------------

class Context:
    def __init__(self, args):
        self.args = args
        self.work = Path(args.work).resolve()
        self.out = Path(args.out).resolve()
        self.out.mkdir(parents=True, exist_ok=True)
        self.spill = self.work / 'spill'
        self.spill.mkdir(parents=True, exist_ok=True)
        self.started = time.monotonic()
        self.results = {'kind': args.kind, 'part': args.part, 'rows': args.rows, 'huge_rows': args.huge, 'servers': [], 'phases': {},
                        'small': {}, 'leftovers': [], 'problems': []}
        roomy = {'max_threads': 4, 'memory_limit_bytes': 8 * GIB, 'task_memory_limit_bytes': GIB,
                 'control_memory_reserve_bytes': 256 * MIB}
        if args.pilot:
            self.profiles = {
                'base': ('12g', {**roomy, 'task_memory_limit_bytes': 2 * GIB}),
                'test': ('3g', {**roomy, 'memory_limit_bytes': 2304 * MIB, 'task_memory_limit_bytes': 100 * MIB}),
                'roomy': ('5g', {**roomy, 'memory_limit_bytes': 4 * GIB, 'task_memory_limit_bytes': 100 * MIB})}
        else:
            # The test server has no configuration file: `nabedra-db serve` gives an OLAP worker 4
            # threads, 3 GiB of memory and 1 GiB for each task. The container allows it 4 GiB, the
            # smallest host that the guide names.
            self.profiles = {
                'base': ('14g', {**roomy, 'memory_limit_bytes': 12 * GIB, 'task_memory_limit_bytes': 3 * GIB}),
                'test': ('4g', None), 'roomy': ('9g', roomy)}
        self.results['profiles'] = self.profiles

    def save(self):
        self.results['elapsed_s'] = round(time.monotonic() - self.started)
        temporary = self.out / 'results.json.new'
        temporary.write_text(json.dumps(self.results, indent=1, default=str))
        temporary.replace(self.out / 'results.json')

    def out_of_time(self):
        return time.monotonic() - self.started > self.args.budget


def leftovers(ctx, server, after, wait=10):
    """What is on the temporary disk `wait` seconds after something ended."""
    time.sleep(wait)
    files = [str(f.relative_to(server.spill)) for f in Path(server.spill).rglob('*')
             if not f.is_dir() and 'lost+found' not in f.parts]
    held, held_bytes = server.temp_open() if server.alive() else (0, 0)
    record = {'after': after, 'files': files[:20], 'file_count': len(files), 'open': held, 'open_bytes': held_bytes,
              'clean': not files and not held}
    ctx.results['leftovers'].append(record)
    if not record['clean']:
        log('LEFT ON DISK', record)
    return record


def cpu_seconds(pid):
    try:
        fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK')
    except (OSError, IndexError):
        return 0.0


def watch(server, seconds):
    """After the client gave up: whether the query ends by itself, what it does until then, and whether
    the server still answers a small query. A sample is (seconds, temporary files open, their bytes,
    CPU seconds used since the client gave up)."""
    started, first = time.monotonic(), cpu_seconds(server.pid)
    samples = []
    while server.alive():
        since = round(time.monotonic() - started)
        held, size = server.temp_open()
        samples.append((since, held, size, round(cpu_seconds(server.pid) - first, 1)))
        if (not held and since >= 30) or since >= seconds:
            break
        time.sleep(15)
    probe = time.monotonic()
    try:
        tables(database(30))['s'].where(Q.S.g == 0).select(n=count()).collect()
        answered = f'answered in {time.monotonic() - probe:.1f} s'
    except Exception as error:
        answered = f'{type(error).__name__} after {time.monotonic() - probe:.1f} s: {str(error)[:200]}'
    return {'watched_s': samples[-1][0] if samples else 0, 'samples': samples, 'a_small_query_then': answered,
            'still_open': samples[-1][1] if samples else None}


def phase(ctx, name, server, groups, limit_of, small=True, check_disk=True, watch_for=0):
    """Runs groups of queries, the queries of a group at once. Gives the server, which is a new one when
    the old one died or had to be stopped."""
    records = ctx.results['phases'].setdefault(name, {})
    loads = []
    for group in groups:
        if ctx.out_of_time():
            for query in group:
                records[query.id] = {'outcome': 'not-run'}
            continue
        load = SmallLoad(ctx) if small else None
        server.window = dict.fromkeys(server.window, 0)
        with ThreadPoolExecutor(len(group)) as pool:
            running = {q.id: pool.submit(run_query, ctx, q, limit_of(q)) for q in group}
            done = {qid: future.result() for qid, future in running.items()}
        if load:
            loads.extend(load.stop())
        server.measure()
        alive = server.alive()
        for qid, record in done.items():
            record.update({f'server_{key}': value for key, value in server.window.items()})
            record['with'] = [q.id for q in group if q.id != qid]
            if not alive:
                record['server_died'] = server.death()
            records[qid] = record
            log(name, qid, record['outcome'], record.get('seconds'), 'disk', record.get('disk'), 'memory',
                record.get('memory'), record.get('message', record.get('difference', ''))[:200])
        ctx.results['small'][name] = summed(loads)
        gave_up = [qid for qid, record in done.items() if record['outcome'] == 'timeout']
        if gave_up and alive and watch_for:
            seen = watch(server, watch_for)
            for qid in gave_up:
                records[qid]['after_giving_up'] = seen
            log(name, gave_up, 'after giving up:', seen)
        if not alive:
            log(name, 'THE SERVER DIED', records[group[0].id]['server_died'])
        if check_disk and alive and not gave_up:
            leftovers(ctx, server, f'{name} {"+".join(q.id for q in group)}')
        if not alive or any(record['outcome'] == 'timeout' for record in done.values()):
            server = server.restart()
        if check_disk and not alive:
            leftovers(ctx, server, f'{name} {"+".join(q.id for q in group)}, the server killed, and a new start')
        ctx.save()
    if small:
        log(name, 'small queries', ctx.results['small'].get(name))
    return server


def fours(found):
    """Five groups of 4, the wide queries spread over them."""
    groups = [[] for _ in range(5)]
    for number, query in enumerate(sorted(found, key=lambda q: not q.wide)):
        groups[number % 5].append(query)
    return groups


# Temporary files after an error, a cancel and a kill ------------------------------------------------

def heavy_sort(db):
    """A sort of all rows that writes much to disk before its first row."""
    t = db.table(Q.T)
    return t.select(Q.T.id, Q.T.price, Q.T.pad).order_by(Q.T.price, Q.T.id)


def client(mode):
    """A program of its own, so that the check can kill it in the middle of its query."""
    db = database(3600)
    if mode == 'stream':
        with heavy_sort(db).stream(batch_rows=64) as stream:
            for _ in stream:
                time.sleep(600)
    else:
        heavy_sort(db).limit(10, skip=1000000).collect()


def wait_for_disk(server, at_least, within=900):
    started = time.monotonic()
    while time.monotonic() - started < within:
        held = server.temp_open()[1]
        if held >= at_least:
            return held
        time.sleep(0.1)
    return server.temp_open()[1]


def scenarios(ctx, server):
    found = ctx.results['scenarios'] = {}
    rows = ctx.args.rows
    enough = 50 * MIB if ctx.args.pilot else 500 * MIB

    def step(name, work):
        nonlocal server
        if ctx.out_of_time():
            found[name] = {'outcome': 'not-run'}
            return
        try:
            if not server.alive():
                server = server.restart()
            server.window = dict.fromkeys(server.window, 0)
            record = found[name] = {}
            work(record)
        except Exception as error:
            found.setdefault(name, {}).update(failed(error), trace=traceback.format_exc()[-1500:])
        log('scenario', name, found.get(name))
        ctx.save()

    def after_error(record):
        def plan(db):
            t = db.table(Q.T)
            numbered = t.with_columns(r=row_number().over(order_by=[Q.T.price, Q.T.id]))
            return numbered.select(x=(Q.T.id / (col.r - rows // 2)).sum())
        try:
            record['rows'] = len(plan(database(1800)).collect())
        except Exception as error:
            record.update(failed(error))
        record['temp_peak'] = server.window['temp']
        record['leftovers'] = leftovers(ctx, server, 'an error after it had written to disk')

    def cancel_stream(record):
        t = database(1800).table(Q.T)
        with t.select(Q.T.id, Q.T.price, Q.T.pad).order_by(Q.T.price, Q.T.id).stream(batch_rows=64,
                                                                                    prefetch_batches=0) as stream:
            for batch in stream:
                record['first_batch_rows'] = len(batch)
                record['open_at_cancel'], record['bytes_at_cancel'] = server.temp_open()
                break
        record['leftovers'] = leftovers(ctx, server, 'a stream closed after its first batch')

    def killed_client(mode):
        def work(record):
            process = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), '--client', mode])
            record['bytes_when_killed'] = wait_for_disk(server, enough)
            process.kill()
            process.wait()
            killed = time.monotonic()
            record['leftovers'] = leftovers(ctx, server, f'10 s after the client of a {mode} was killed')
            while server.temp_open()[0] and time.monotonic() - killed < 900:
                time.sleep(1)
            record['seconds_until_no_temporary_file'] = round(time.monotonic() - killed, 1)
            record['open_at_end'] = server.temp_open()[0]
        return work

    def abandoned_page(record):
        t = database(1800).table(Q.T)
        pages = t.select(Q.T.id, Q.T.price, Q.T.name).order_by(Q.T.price, Q.T.id)._pages()
        record['first_page_rows'] = len(next(pages))
        time.sleep(10)
        record['open_10_s_after_first_page'], record['bytes_10_s_after_first_page'] = server.temp_open()
        started = time.monotonic()
        while server.temp_open()[0] and time.monotonic() - started < 420:
            time.sleep(5)
        record['seconds_more_until_no_temporary_file'] = round(time.monotonic() - started)

    def kill_server(record):
        nonlocal server

        def run():
            try:
                heavy_sort(database(1800)).limit(10, skip=rows // 2).collect()
            except Exception as error:
                record['client_saw'] = type(error).__name__

        thread = threading.Thread(target=run)
        thread.start()
        record['bytes_when_killed'] = wait_for_disk(server, enough)
        server.kill()
        thread.join()
        record['names_on_disk_after_kill'] = [f.name for f in Path(server.spill).rglob('*') if f.is_file()]
        server = server.restart()
        record['leftovers'] = leftovers(ctx, server, '10 s after kill -9 and a new start')

    def planted(record):
        # What a kill between the two calls that make a file and take its name away would leave. In a
        # container the server is process 1, and so was the one that was killed.
        nonlocal server
        number = server.pid if ctx.args.no_container else 1
        folder = next(Path(server.spill).glob('nabedra-queries-*'))
        left = folder / f'columnar-{number}-999999.arrow'
        left.write_bytes(b'')
        server.kill()
        server = server.restart()
        time.sleep(10)
        record['planted'] = left.name
        record['still_there_after_new_start'] = left.exists()
        left.unlink(missing_ok=True)

    step('after an error', after_error)
    step('a cancelled stream', cancel_stream)
    step('a killed stream client', killed_client('stream'))
    step('a killed collect client', killed_client('collect'))
    step('an abandoned paged result', abandoned_page)
    step('kill -9 of the server', kill_server)
    step('a file left between its two calls', planted)
    return server


# The whole run ---------------------------------------------------------------------------------------

def prepare(ctx):
    args = ctx.args
    began = time.monotonic()
    data.generate(ctx.work, args.rows, args.huge)
    ctx.results['generate_s'] = round(time.monotonic() - began)
    parquet = sum(f.stat().st_size for f in (ctx.work / 'data').rglob('*.parquet'))
    log('made the data in', ctx.results['generate_s'], 's:', parquet, 'bytes of Parquet')
    # No server runs yet, so DuckDB may use most of the machine.
    con = data.connect(ctx.work, '12GB')
    data.views(con, ctx.work)
    big = con.execute('SELECT sum(strlen(big)) / count(*) FROM t').fetchone()[0]
    ctx.results['data'] = {'decoded_bytes': int(data.decoded_bytes(con)), 'parquet_bytes_all_tables': parquet,
                           'average_big_bytes': int(big)}
    log('data', ctx.results['data'])
    ctx.results['duckdb_s'] = {}
    ctx.expected = {}
    for query in ctx.queries:
        began = time.monotonic()
        if query.expect:
            rows = query.expect()
        else:
            try:
                rows = con.execute(query.sql).fetchall()
            except duckdb.OutOfMemoryException:
                log('duckdb', query.id, 'again with one thread')
                con.execute('SET threads=1')
                rows = con.execute(query.sql).fetchall()
                con.execute('RESET threads')
        ctx.expected[query.id] = [[plain(v) for v in row] for row in rows]
        ctx.results['duckdb_s'][query.id] = round(time.monotonic() - began, 1)
        log('duckdb', query.id, ctx.results['duckdb_s'][query.id], 's', len(rows), 'rows')
    ctx.small = {g: [plain(v) for v in (n, total)] for g, n, total in
                 con.execute('SELECT g, count(*), sum(v)::BIGINT FROM s GROUP BY g').fetchall()}
    # The rows that the small queries read by their key have no huge text, which would make them large.
    picked = [one for one in random.Random(1).sample(range(args.rows), 400)
              if not data.is_huge(one, args.rows, args.huge)]
    listed = ','.join(map(str, picked[:200]))
    ctx.points = [[plain(v) for v in row] for row in con.execute(
        f'SELECT id, u, hot, g, amount, price, ts, name, pad, big FROM t WHERE id IN ({listed}) ORDER BY id').fetchall()]
    con.close()
    shutil.rmtree(ctx.work / 'duckdb-temp', ignore_errors=True)
    (ctx.out / 'expected.json').write_text(json.dumps(ctx.expected))
    ctx.save()


def batches(folder, most):
    """Moves the files of the large table into folders of about `most` decoded bytes each. One load of
    all of them got the server killed for memory (a finding), so the check loads them a folder at a time."""
    groups, size = [[]], 0
    for file in sorted(folder.glob('*.parquet')):
        meta = pq.read_metadata(file)
        decoded = sum(meta.row_group(g).column(c).total_uncompressed_size
                      for g in range(meta.num_row_groups) for c in range(meta.num_columns))
        if groups[-1] and size + decoded > most:
            groups.append([])
            size = 0
        groups[-1].append(file)
        size += decoded
    for number, files in enumerate(groups):
        (folder / f'b{number:03}').mkdir()
        for file in files:
            file.rename(folder / f'b{number:03}' / file.name)
    return [f't/b{number:03}' for number in range(len(groups))]


def load(ctx, server):
    db = database(7200)
    ctx.results['load'] = {}
    for model, name in ((Q.T, 't'), (Q.D, 'd'), (Q.H, 'h'), (Q.Names, 'n'), (Q.S, 's')):
        began = time.monotonic()
        table = db.create_table(model)
        rows, loads = 0, ctx.loads if name == 't' else [name]
        for prefix in loads:
            rows += table.load(f's3://{BUCKET}/raw/{prefix}/*.parquet').rows
            server.measure()
        ctx.results['load'][name] = {'rows': rows, 'seconds': round(time.monotonic() - began), 'loads': len(loads),
                                     'server_rss_hwm_so_far': server.peak['rss_hwm']}
        log('loaded', name, ctx.results['load'][name])
        ctx.save()
    ctx.store.delete('raw/')
    ctx.results['data']['bytes_in_the_bucket'] = ctx.store.size('database/')


def tiny_disk(ctx):
    """A real file system of 1 GB."""
    image, folder = ctx.work / 'tiny.img', ctx.work / 'tiny'
    folder.mkdir(exist_ok=True)
    sh('truncate', '-s', str(ONE_GB), str(image))
    sh('mkfs.ext4', '-q', '-F', '-m', '0', str(image))
    sh('sudo', '-n', 'mount', '-o', 'loop', str(image), str(folder))
    sh('sudo', '-n', 'chown', f'{os.getuid()}:{os.getgid()}', str(folder))
    return folder


def disk_outcomes(records):
    """Sorts what happened with little disk into: right answer, an error that says the size, anything else."""
    for record in records.values():
        if record['outcome'] == 'error':
            found = SIZE.search(record.get('message', ''))
            if record.get('error') == 'LimitExceededError' and found:
                record['outcome'] = 'needed'
                record['needed'], record['given'] = parsed_size(found[1]), parsed_size(found[2])


def run(ctx):
    args = ctx.args
    ctx.queries = Q.queries(args.kind, args.rows, args.huge)
    if args.only:
        ctx.queries = [q for q in ctx.queries if q.id in args.only.split(',')]
    ctx.results['queries'] = [{'id': q.id, 'text': q.text, 'sql': q.sql, 'wide': q.wide, 'note': q.note}
                              for q in ctx.queries]
    prepare(ctx)
    ctx.store = Store(ctx.work)
    server = None
    try:
        ctx.loads = batches(ctx.work / 'data' / 't', 1200 * MIB)
        ctx.store.upload(ctx.work / 'data', 'raw')
        shutil.rmtree(ctx.work / 'data')
        server = Server(ctx, 'base').start()
        load(ctx, server)
        server = server.restart()
        ceiling = 180 if args.pilot else 1500
        server = phase(ctx, 'base', server, [[q] for q in ctx.queries], lambda q: ceiling, check_disk=False)
        server = phase(ctx, 'base_four', server, fours(ctx.queries), lambda q: ceiling, check_disk=False)
        server.stop()

        def limit(q, of='base', most=None):
            record = ctx.results['phases'][of].get(q.id, {})
            took = record.get('seconds') if record.get('outcome') == 'ok' else None
            # Past 10 times the time with enough memory the sentence is false, so it need not run for long.
            low, high = (90, 300) if args.pilot else (240, 1800)
            high = min(high, most or high)
            return max(low, min(high, 12 * took)) if took else high

        watched = 90 if args.pilot else 300

        if args.part != 'disk':
            memory_part(ctx, limit, watched)
        if args.part != 'memory':
            disk_part(ctx, limit)
    finally:
        if server:
            server.stop()
        ctx.store.remove()
        ctx.save()


def memory_part(ctx, limit, watched):
    """Sentences 1 to 3, 5 and the negative control: enough temporary disk."""
    args = ctx.args
    server = Server(ctx, 'test').start()
    try:
        server = phase(ctx, 'alone', server, [[q] for q in ctx.queries], limit, watch_for=watched)
        server = phase(ctx, 'four', server, fours(ctx.queries), lambda q: limit(q, 'base_four'), watch_for=watched)
        if args.kind == 'sort':
            server = scenarios(ctx, server)
        server.stop()

        if args.control:
            ctx.results['control'] = {}
            for query in [q for q in Q.queries('sort', args.rows, args.huge) if q.id in ('s12', 's20')]:
                if ctx.out_of_time():
                    break
                average = str(ctx.results['data']['average_big_bytes'])
                server = Server(ctx, 'test', binary=args.control,
                                env={'NABEDRA_CONTROL_TEXT_AVERAGE': average}).start()
                record = run_query(ctx, query, 600 if args.pilot else 1800)
                time.sleep(1)
                record['server_alive'] = server.alive()
                record['killed_for_memory'] = server.killed_for_memory()
                record.update({f'server_{key}': value for key, value in server.peak.items()})
                if not record['server_alive']:
                    record['death'] = server.death()
                ctx.results['control'][query.id] = record
                log('control', query.id, record)
                server.stop()
                ctx.save()
    finally:
        server.stop()


def disk_part(ctx, limit):
    """Sentence 4: 1 GB of temporary disk, as a file system and as the setting."""
    args = ctx.args
    server = None
    try:
        if not args.no_container:
            tiny = tiny_disk(ctx)
            try:
                server = Server(ctx, 'test', spill=tiny).start()
                server = phase(ctx, 'disk', server, [[q] for q in ctx.queries], lambda q: limit(q, most=900))
                disk_outcomes(ctx.results['phases']['disk'])
                server = phase(ctx, 'disk_four', server, fours(ctx.queries), lambda q: limit(q, 'base_four', 900))
                disk_outcomes(ctx.results['phases']['disk_four'])
                server.stop()
            finally:
                sh('sudo', '-n', 'umount', str(tiny), check=False)
        server = Server(ctx, 'test', env={'NABEDRA_TEMP_BYTES': str(ONE_GB)}).start()
        server = phase(ctx, 'setting', server, [[q] for q in ctx.queries], lambda q: limit(q, most=900))
        disk_outcomes(ctx.results['phases']['setting'])
        server.stop()

        # Beside the record: whether a worker with more memory for the same tasks serves better.
        server = Server(ctx, 'roomy').start()
        server = phase(ctx, 'roomy_four', server, fours(ctx.queries)[:2], lambda q: limit(q, 'base_four', 900))
    finally:
        if server:
            server.stop()


def verdicts(ctx):
    phases, base = ctx.results['phases'], ctx.results['phases'].get('base', {})
    found = {}
    asked = [q['id'] for q in ctx.results.get('queries', [])]

    def missing(*names):
        return [f'{name}: {len(left)} queries did not run' for name in names
                for left in [[q for q in asked if phases.get(name, {}).get(q, {}).get('outcome', 'not-run')
                              == 'not-run']] if left or not asked]

    memory, disk = ctx.args.part != 'disk', ctx.args.part != 'memory'
    mine = (['alone', 'four'] if memory else []) + (['disk', 'disk_four', 'setting'] if disk else [])
    slow, bad, ratios = [], [], {}
    for name, enough in (('alone', 'base'), ('four', 'base_four'), ('four', 'base')):
        label = name if enough != 'base' or name == 'alone' else 'four_against_one_alone'
        ratios[label] = {}
        judged = label != 'four_against_one_alone'
        compared = phases.get(enough, {})
        for qid, record in phases.get(name, {}).items():
            if record['outcome'] != 'ok':
                if judged:
                    bad.append(f'{name} {qid}: {record["outcome"]}')
                continue
            other = compared.get(qid, {})
            if other.get('outcome') != 'ok':
                other = base.get(qid, {})
            if other.get('outcome') == 'ok':
                ratio = record['seconds'] / max(other['seconds'], 0.01)
                ratios[label][qid] = round(ratio, 2)
                if ratio > 10 and judged:
                    slow.append(f'{name} {qid}: {ratio:.1f} times')
            elif judged:
                bad.append(f'{name} {qid}: no time with enough memory to compare with')
    ctx.results['ratios'] = ratios
    if memory:
        found['1 all finish right, at most 10 times slower'] = missing('base', 'alone', 'four') + bad + slow

    killed = [f'{s["profile"]} server' for s in ctx.results['servers']
              if s['killed_for_memory'] and 'control' not in s['binary'] and s['profile'] == 'test']
    died = [f'{name} {qid}' for name, records in phases.items() if name in mine
            for qid, record in records.items() if 'server_died' in record]
    found['2 no process is killed for memory'] = missing(*mine) + killed + died

    found['3 small queries keep 99% success'] = missing(*mine) + [
        f'{name}: {stats.get("success")}' for name, stats in ctx.results['small'].items()
        if name not in ('base', 'base_four', 'roomy_four') and stats.get('success', 0) < .99]

    wrong = [f'{name} {qid}: {record["outcome"]} {record.get("message", "")[:80]}'
             for name in ('disk', 'disk_four', 'setting') for qid, record in phases.get(name, {}).items()
             if record['outcome'] not in ('ok', 'needed')]
    if not any(record['outcome'] == 'needed' for record in phases.get('disk', {}).values()):
        wrong.append('no query failed with the size it needed on the disk of 1 GB')
    if disk:
        found['4 with 1 GB of disk they fail with the size'] = missing('disk', 'disk_four', 'setting') + wrong

    done = ctx.results.get('scenarios', {})
    unseen = [f'{name}: not observed' for name in ('after an error', 'a cancelled stream', 'kill -9 of the server')
              if memory and ctx.args.kind == 'sort' and 'leftovers' not in done.get(name, {})]
    found['5 no temporary file is left'] = unseen + [f'{one["after"]}: {one["file_count"]} files, {one["open"]} open'
                                            for one in ctx.results['leftovers']
                                            if not one['clean'] and 'the client of a' not in one['after']
                                            and not one['after'].startswith('roomy')]
    if 'control' in ctx.results:
        found['control: the average-length build runs out of memory'] = [] if any(
            one['killed_for_memory'] for one in ctx.results['control'].values()) else ['no query was killed']
    ctx.results['verdicts'] = found
    ctx.save()
    for name, problems in found.items():
        log('FAILED' if problems else 'held', name, f'({len(problems)})', problems[:12])
    failures = sum(bool(problems) for problems in found.values())
    print(f'Ran {len(found)} tests', flush=True)
    print(f'FAILED (failures={failures})' if failures else 'OK', flush=True)
    return 1 if failures else 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--client', choices=('stream', 'collect'))
    parser.add_argument('--kind', choices=('sort', 'group', 'join', 'window'))
    parser.add_argument('--part', choices=('memory', 'disk', 'all'), default='all',
                        help='enough temporary disk, or 1 GB of it')
    parser.add_argument('--binary')
    parser.add_argument('--control', help='the build that estimates text by its average length')
    parser.add_argument('--out')
    parser.add_argument('--work')
    parser.add_argument('--rows', type=int, default=40_000_000)
    parser.add_argument('--huge', type=int, default=5_000)
    parser.add_argument('--pilot', action='store_true', help='100 MiB for each task and a tenth of the data')
    parser.add_argument('--budget', type=int, default=18_000, help='seconds after which no new query starts')
    parser.add_argument('--only', help='query ids, to correct the check')
    parser.add_argument('--no-container', action='store_true', help='without a memory limit, to correct the check')
    args = parser.parse_args()
    if args.client:
        client(args.client)
        return 0
    ctx = Context(args)
    try:
        run(ctx)
    except Exception:
        ctx.results['problems'].append(traceback.format_exc())
        ctx.save()
        traceback.print_exc()
        verdicts(ctx)
        print('the check itself did not finish', flush=True)
        return 1
    return verdicts(ctx)


if __name__ == '__main__':
    sys.exit(main())
