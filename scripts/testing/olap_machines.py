#!/usr/bin/env python3
"""One machine becomes five with the commands it prints, in real containers with a local S3 bucket.

Each container has the server binary, the CLI and access to the bucket, and nothing else. Queries
run all the time from the first machine, and none may fail. Needs Docker and a nabedra-db built with
the feature test-hooks.
Containers and the network are called ndb-1e-*, or what NABEDRA_TEST_CONTAINERS says, and are gone at the end.
"""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import datetime
import hashlib
import itertools
import json
import os
from pathlib import Path
import random
import re
import secrets
import shlex
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
IMAGE = 'python:3.13-slim-trixie'
RUSTFS = 'rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774'
PREFIX = os.environ.get('NABEDRA_TEST_CONTAINERS', 'ndb-1e-')
NETWORK = PREFIX + 'net'
# The bucket has a network of its own, so that what a machine reads from it can be told apart.
BUCKET_NETWORK = PREFIX + 'z-bucket'
STORE_KEY, STORE_SECRET = 'fixture' + secrets.token_hex(6), secrets.token_hex(20)
BUCKET = 'machines'
CONFIG = 'nabedra-database.json'
FILES = (CONFIG, 'nabedra-database.auth.json', 'nabedra-database.key')
# Where a machine keeps the parts of files that it read. One that did a part of a query has some.
KEPT = '/root/nabedra-database.data/*/files'

# Runs in the first machine. It never retries, so a query that fails is seen.
QUERIES = r'''
import json, os, sys, time
from nabedra import Column, Database, Model, count
token = json.load(open('nabedra-database.auth.json'))['data_token']
db = Database(url='http://127.0.0.1:8000', token=token, mode='olap')
class Part(Model, table='rows', key='id'):
    id: Column[int]
    part: Column[int]
    text: Column[str]
if sys.argv[1] == 'load':
    import random
    table = db.create_table(Part)
    # So many files that each of 25 machines is the home of some.
    for first in range(0, 48_000, 200):
        table.insert_many([Part(id=n, part=n // 3_000, text=random.randbytes(192).hex()) for n in range(first, first + 200)])
    print('loaded')
    sys.exit()
table = db.table(Part)
expected = {'rows': 48_000, 'parts': sum(range(16)) * 3_000}
number = 0
stop = sys.argv[2] if len(sys.argv) > 2 else '/tmp/stop-queries'
while not os.path.exists(stop):
    began = time.time()
    # A new filter each time, so that no result can be a stored one.
    number += 1
    try:
        got = [vars(row) for row in table.where(Part.text > '!' + str(number)).select(rows=count(), parts=Part.part.sum()).collect()]
        error = None if got == [expected] else 'wrong answer: ' + repr(got)
    except Exception as failure:
        error = type(failure).__name__ + ': ' + str(failure)
    print(json.dumps({'at': began, 'ms': round((time.time() - began) * 1000), 'error': error}), flush=True)
    time.sleep(0.1)
'''

# Four readers and two writers on one machine, with the settings the ORM has by itself.
WORK = r'''
import json, os, sys, threading, time
from nabedra import Column, Database, Model, count
token = json.load(open('nabedra-database.auth.json'))['data_token']
db = Database(url='http://127.0.0.1:8000', token=token, mode='olap')
class Part(Model, table='rows', key='id'):
    id: Column[int]
    part: Column[int]
    text: Column[str]
class Ledger(Model, table='ledger', key='id'):
    id: Column[int]
if sys.argv[1] == 'make':
    db.create_table(Ledger)
    sys.exit()
if sys.argv[1] == 'read':
    print(json.dumps([row.id for row in db.table(Ledger).order_by(Ledger.id).collect()]))
    sys.exit()
stop, first = sys.argv[2], int(sys.argv[3])
ledger = db.table(Ledger).describe().id
said = threading.Lock()
def outcome(values, request_id):
    """Asks for the outcome of a write by its identity, as a client does after an UnknownOutcomeError."""
    end = time.time() + 30
    while time.time() < end:
        try:
            receipt = db.submit('table.insert_many', {'table_id': ledger, **values}, request_id=request_id)
            receipt = receipt.wait(timeout=max(end - time.time(), 0.1))
            if receipt.state == 'succeeded':
                return 'applied', None
            if receipt.state == 'failed' and receipt.error['outcome'] == 'not_applied':
                return 'refused', receipt.error['message']
        except Exception as failure:
            if getattr(failure, 'outcome', None) == 'not_applied' and type(failure).__name__ == 'NotFoundError':
                return 'refused', str(failure)
        time.sleep(0.2)
    return 'unknown', 'no outcome within 30 s'
def work(thread):
    writes, number = thread >= 4, 0
    table = db.table(Ledger if writes else Part)
    while not os.path.exists(stop):
        number += 1
        began, error, row, ends = time.time(), None, None, None
        try:
            if writes:
                row = first + thread * 100_000 + number
                try:
                    table.insert(Ledger(id=row))
                    ends = 'applied'
                except Exception as failure:
                    if getattr(failure, 'outcome', None) == 'not_applied':
                        ends = 'refused'
                        raise
                    ends, error = outcome({'columns': ['id'], 'values': [[row]]}, failure.request_id)
            else:
                got = [vars(row) for row in table.where(Part.text > f'!{thread}-{number}').select(rows=count()).collect()]
                error = None if got == [{'rows': 48_000}] else 'wrong answer: ' + repr(got)
        except Exception as failure:
            error = type(failure).__name__ + ': ' + str(failure)
        with said:
            print(json.dumps({'at': began, 'ms': round((time.time() - began) * 1000), 'error': error, 'row': row, 'ends': ends}), flush=True)
        time.sleep(0.1)
threads = [threading.Thread(target=work, args=(n,)) for n in range(6)]
[thread.start() for thread in threads]
[thread.join() for thread in threads]
'''

# Saves a query in a table, or says what a table holds.
SAVE = r'''
import json, sys, time
from nabedra import Column, Database, Model, concat
from nabedra.errors import NotFoundError
token = json.load(open('nabedra-database.auth.json'))['data_token']
db = Database(url='http://127.0.0.1:8000', token=token, mode='olap')
class Part(Model, table='rows', key='id'):
    id: Column[int]
    part: Column[int]
    text: Column[str]
def saved(name, **options):
    class Saved(Model, table=name, **options):
        id: Column[int]
        part: Column[int]
        text: Column[str]
    return Saved
Wide = saved('wide')
def ask(name, mode, low, count, more, job):
    model = Wide if name == 'saved_wide' else Part
    rows = db.table(model).where(model.id >= low, model.id < low + count)
    return rows.select(id=model.id + more, part=model.part * job, text=model.text).save(name, mode, job=f'job{job}')
what, name, *rest = sys.argv[1:]
if what == 'content':
    model = saved(name)
    try:
        rows = db.table(model).select(id=model.id, part=model.part).collect()
    except NotFoundError:
        rows = []
    print(json.dumps(sorted((row.id, row.part) for row in rows)))
elif what == 'keyed':
    db.create_table(saved(name, key='id'))
elif what == 'wide':
    db.table(Part).select(id=Part.id, part=Part.part, text=concat(*[Part.text] * 10)).save('wide', 'create')
else:
    mode, *numbers = rest
    print('asks', flush=True)
    began = time.time()
    try:
        ends = {'rows': ask(name, mode, *map(int, numbers))}
    except Exception as failure:
        ends = {'error': type(failure).__name__ + ': ' + str(failure)}
    print(json.dumps({**ends, 'ms': round((time.time() - began) * 1000)}), flush=True)
'''

# Runs next to a machine and looks for secrets in what goes over its network and in the process list.
WATCH = r'''
import glob, os, socket, sys, threading, time
found, kept = set(), {}
def wanted():
    try:
        return [s.encode() for s in open('/tmp/secrets').read().split()]
    except OSError:
        return []
def processes():
    while True:
        for path in glob.glob('/proc/[0-9]*/cmdline'):
            try:
                line = open(path, 'rb').read()
            except OSError:
                continue
            for secret in wanted():
                if secret in line and int(path.split('/')[2]) != os.getpid():
                    found.add('process list')
        time.sleep(0.02)
threading.Thread(target=processes, daemon=True).start()
line = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
line.bind(('eth0', 0))  # The network between the machines.
line.settimeout(0.5)
packets = 0
last, read = [], 0
while not os.path.exists('/tmp/stop-watch'):
    if time.time() - read > 0.5:
        last, read = wanted(), time.time()
    try:
        data = line.recv(65535)
    except socket.timeout:
        continue
    packets += 1
    for secret in last:
        if secret in data:
            found.add('network')
print(packets, sorted(found))
'''

# The clock of the server of one machine is set apart from the others by the milliseconds in a file.
CLOCK = r'''
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdlib.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
int clock_gettime(clockid_t which, struct timespec *now) {
    int done = syscall(SYS_clock_gettime, which, now), file;
    char text[32] = {0};
    if (done || which != CLOCK_REALTIME || (file = open("/tmp/clock-off", O_RDONLY)) < 0) return done;
    if (read(file, text, sizeof text - 1) > 0) {
        long long all = now->tv_sec * 1000000000LL + now->tv_nsec + atoll(text) * 1000000LL;
        now->tv_sec = all / 1000000000LL;
        now->tv_nsec = all % 1000000000LL;
    }
    close(file);
    return 0;
}
'''

# Runs next to a machine and counts what it asks the bucket: every request begins a packet.
COUNT = r'''
import ctypes, json, os, re, socket, struct, sys, time
line = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
# The kernel gives it only what goes out and has more than a header, so that none is lost when much comes in.
rules = [(0x28, 0, 0, 0xfffff004), (0x15, 0, 3, 4), (0x80, 0, 0, 0), (0x25, 0, 1, 90), (6, 0, 0, 65535), (6, 0, 0, 0)]
rules = ctypes.create_string_buffer(b''.join(struct.pack('HBBI', *rule) for rule in rules))
line.setsockopt(socket.SOL_SOCKET, 26, struct.pack('HL', 6, ctypes.addressof(rules)))
line.bind(('eth1', 0))  # The network of the bucket.
line.settimeout(0.5)
began, seen = time.time(), []
open(sys.argv[1] + '.began', 'w').close()
while not os.path.exists(sys.argv[1]):
    try:
        data, (_, _, kind, *_) = line.recvfrom(65535)
    except socket.timeout:
        continue
    if kind != socket.PACKET_OUTGOING or data[12:14] != b'\x08\x00' or data[23] != 6:
        continue
    tcp = 14 + (data[14] & 15) * 4
    text = data[tcp + (data[tcp + 12] >> 4) * 4:][:400]
    asked = re.match(rb'(GET|PUT|HEAD|POST|DELETE) (\S+)', text)
    if asked:
        seen.append([round(time.time() - began, 1), asked[1].decode(), asked[2].decode()])
print(json.dumps(seen))
'''


def run(*command, timeout=120, check=True, **kwargs):
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, **kwargs)
    if check and result.returncode:
        raise RuntimeError(f'{command[:4]} failed: {result.stdout[-2000:]} {result.stderr[-2000:]}')
    return result


def changed(token, start, stop):
    """The token with other bytes there, and a checksum that fits them."""
    body = bytearray(bytes.fromhex(token.removeprefix('nabedra-join-')))[:-4]
    for index in range(start, stop):
        body[index] ^= 0x55
    return 'nabedra-join-' + (bytes(body) + hashlib.sha256(bytes(body)).digest()[:4]).hex()


def address_of(container, network):
    return run('docker', 'inspect', '-f', '{{(index .NetworkSettings.Networks "' + network + '").IPAddress}}',
               container).stdout.strip()


class Machine:
    made = itertools.count(10)
    subnet = None
    # What goes before the command that starts a server.
    serve = ''
    clock = None
    # What else docker is told about each machine.
    more = ()

    def __init__(self, name, binary, *, access=True, tells=()):
        self.name = PREFIX + name
        # A machine that comes back has the address it had, also when others are away as well.
        address = f'{Machine.subnet}.{next(Machine.made)}'
        secret = STORE_SECRET if access else 'x' * 40
        run('docker', 'run', '-d', '--init', '--name', self.name, '--network', NETWORK, '--ip', address,
            '--memory', '3g', '--cpus', '2',
            '-v', f'{binary}:/usr/local/bin/nabedra-db:ro',
            '-v', f'{ROOT}/orm/python/src/nabedra:/opt/nabedra/nabedra:ro',
            *(('-v', f'{Machine.clock}:/opt/clock.so:ro') if Machine.clock else ()), *Machine.more,
            '-w', '/root', '-e', 'PYTHONPATH=/opt/nabedra', '-e', 'PYTHONDONTWRITEBYTECODE=1',
            '-e', f'AWS_ENDPOINT_URL=http://{PREFIX}store:9000', '-e', 'AWS_REGION=us-east-1',
            '-e', f'AWS_ACCESS_KEY_ID={STORE_KEY}', '-e', f'AWS_SECRET_ACCESS_KEY={secret}',
            # Only the test-hooks build sends a table this small to other machines, a megabyte in each job.
            '-e', 'NABEDRA_TEST_OLAP_PIECE_BYTES=1000000',
            *(part for name, value in dict(tells).items() for part in ('-e', f'{name}={value}')),
            '-e', 'AWS_EC2_METADATA_DISABLED=true', '-e', 'NABEDRA_S3_FORCE_PATH_STYLE=true', IMAGE, 'sleep', 'infinity')
        run('docker', 'network', 'connect', BUCKET_NETWORK, self.name)
        self.shell('printf \'#!/bin/sh\\nexec python3 -m nabedra.cli "$@"\\n\' > /usr/local/bin/nabedra; '
                   'chmod +x /usr/local/bin/nabedra')
        self.address = address_of(self.name, NETWORK)

    def shell(self, command, *, check=True, timeout=120):
        return run('docker', 'exec', self.name, 'sh', '-c', command, check=check, timeout=timeout)

    def background(self, command, log):
        run('docker', 'exec', '-d', self.name, 'sh', '-c', f'{{ {command}; echo "exit $?"; }} >> {log} 2>&1')

    def python(self, source, *arguments, log=None):
        """Runs a script without its text in the process list."""
        path = f'/tmp/{hashlib.sha256(source.encode()).hexdigest()[:8]}.py'
        subprocess.run(['docker', 'exec', '-i', self.name, 'sh', '-c', f'cat > {path}'], input=source, text=True,
                       check=True, timeout=30)
        command = ' '.join(['python3', path, *arguments])
        return self.background(command, log) if log else self.shell(command, timeout=600)

    def log(self, name='serve.log'):
        return self.shell(f'cat {name} 2>/dev/null', check=False).stdout

    def files(self):
        return set(self.shell('ls -A').stdout.split()) & set(FILES)


class Journey:
    def __init__(self, options, stack):
        self.options, self.stack, self.failures, self.results = options, stack, [], {}
        self.secrets = {STORE_SECRET}
        self.crashed = self.recovered = None

    def record(self, name, passed, **facts):
        self.results[name] = dict(passed=passed, **facts)
        if not passed:
            self.failures.append(name)
        print(('PASS ' if passed else 'FAIL ') + name, json.dumps(facts), flush=True)

    def machine(self, name, **kwargs):
        return Machine(name, self.options.binary.resolve(), **kwargs)

    def share_secrets(self, *machines):
        for machine in machines:
            subprocess.run(['docker', 'exec', '-i', machine.name, 'sh', '-c', 'cat > /tmp/new; mv /tmp/new /tmp/secrets'],
                           input='\n'.join(self.secrets), text=True, check=True, timeout=30)

    def invite(self, *flags):
        """The two lines the first machine prints, and the name of the token."""
        result = self.first.shell(shlex.join(['nabedra', 'database', 'invite', *flags]))
        lines = result.stdout.splitlines()
        assert len(lines) == 2, result.stdout
        token = re.search(r"'(nabedra-join-[^']+)'", lines[0]).group(1)
        self.secrets.add(token)
        self.secrets.add(token.removeprefix('nabedra-join-')[2:66])
        self.share_secrets(self.first)
        return lines, token, re.search(r'--revoke (\S+)', result.stderr).group(1)

    def enter(self, machine, lines):
        """Runs both lines. The first one goes in by the standard input, as somebody would type it."""
        began = time.time()
        joined = subprocess.run(['docker', 'exec', '-i', machine.name, 'sh'], input=lines[0] + '\n', text=True,
                                capture_output=True, timeout=90)
        seconds = time.time() - began
        if joined.returncode == 0:
            machine.background(Machine.serve + lines[1], 'serve.log')
        return joined, seconds

    def works(self, machine, began, within=30):
        """Seconds until the machine has done a part of a query."""
        machine.shell(f'rm -f {KEPT}/*')
        while time.time() - began < within + 15:
            if machine.shell(f'ls {KEPT}', check=False).stdout.strip():
                return round(time.time() - began, 1)
            time.sleep(0.2)
        return None

    def members(self):
        listed = json.loads(self.first.shell('nabedra database machines --json').stdout)['machines']
        return {machine['address'].rpartition(':')[0]: machine for machine in listed}

    def answers(self):
        """What the queries said until now."""
        return [json.loads(line) for line in self.first.log('queries.log').splitlines() if line.startswith('{')]

    def start(self):
        for _ in range(20):
            Machine.subnet = f'10.{200 + secrets.randbelow(50)}.{secrets.randbelow(250)}'
            made = run('docker', 'network', 'create', '--subnet', Machine.subnet + '.0/24', NETWORK, check=False)
            if made.returncode == 0:
                break
        else:
            raise RuntimeError('no free network: ' + made.stderr)
        run('docker', 'network', 'create', BUCKET_NETWORK)
        # The files of the bucket are in memory, so that a busy disk does not decide what we measure.
        run('docker', 'run', '-d', '--name', PREFIX + 'store', '--network', BUCKET_NETWORK, '--user', '0',
            '--tmpfs', '/data:size=2g', '-e', 'RUSTFS_ADDRESS=0.0.0.0:9000',
            '-e', 'RUSTFS_CONSOLE_ENABLE=false', '-e', 'RUSTFS_REGION=us-east-1', '-e', f'RUSTFS_ACCESS_KEY={STORE_KEY}',
            '-e', f'RUSTFS_SECRET_KEY={STORE_SECRET}', RUSTFS)
        self.store = store = address_of(PREFIX + 'store', BUCKET_NETWORK)
        for _ in range(100):
            made = run('curl', '-sf', '-X', 'PUT', '--aws-sigv4', 'aws:amz:us-east-1:s3', '--user',
                       f'{STORE_KEY}:{STORE_SECRET}', f'http://{store}:9000/{BUCKET}', check=False)
            if made.returncode == 0:
                break
            time.sleep(0.2)
        else:
            raise RuntimeError('the local bucket did not start')
        self.first = self.machine('m1')
        self.first.shell(f'nabedra database init --storage s3://{BUCKET}/journey')
        began = time.time()
        self.first.background(Machine.serve + 'nabedra database serve', 'serve.log')
        while self.first.shell('python3 -c "import urllib.request as r; r.urlopen(\'http://127.0.0.1:8000/health/ready\')"',
                               check=False).returncode:
            assert time.time() - began < 60, 'the first machine never got ready: ' + self.first.log()
            time.sleep(0.2)
        self.record('first machine is ready', True, seconds=round(time.time() - began, 1))
        self.secrets |= set(json.loads(self.first.shell('cat nabedra-database.auth.json').stdout).values())
        self.share_secrets(self.first)
        self.load()
        self.first.python(WATCH, log='watch.log')
        self.first.python(QUERIES, 'query', log='queries.log')

    def load(self):
        self.first.python(QUERIES, 'load')

    def grow(self):
        self.machines, self.used = [self.first], None
        for number in range(2, self.options.machines + 1):
            machine = self.machine(f'm{number}')
            lines, token, _ = self.invite()
            began = time.time()
            joined, seconds = self.enter(machine, lines)
            took = self.works(machine, began) if joined.returncode == 0 else None
            self.record(f'machine {number} joins and works', took is not None and took <= 30, join_seconds=round(seconds, 1),
                        works_after_seconds=took, said=(joined.stdout + joined.stderr).strip()[:300])
            self.used = self.used or lines
            self.machines.append(machine)
        states = [machine['state'] for machine in self.members().values()]
        self.record(f'{self.options.machines} machines work', states == ['works'] * self.options.machines, states=states)

    def counted(self, during):
        """What each machine asked the bucket meanwhile."""
        stop = f'/tmp/stop-count-{secrets.token_hex(4)}'
        log = stop.replace('/tmp/stop-', '') + '.log'
        for machine in self.machines:
            machine.python(COUNT, stop, log=log)
        for machine in self.machines:
            while machine.shell(f'ls {stop}.began', check=False).returncode:
                time.sleep(0.1)
        during()
        for machine in self.machines:
            machine.shell(f'touch {stop}')
        time.sleep(2)
        return [json.loads(next(row for row in machine.log(log).splitlines() if row.startswith('[')))
                for machine in self.machines]

    def one_answer(self):
        """A query that is asked now. The counter has to see what it reads."""
        stop, log = f'/tmp/stop-one-{secrets.token_hex(4)}', f'one-{secrets.token_hex(4)}.log'
        self.first.python(QUERIES, 'query', stop, log=log)
        rows, began = [], time.time()
        while not rows and time.time() - began < 60:
            time.sleep(0.2)
            rows = [json.loads(row) for row in self.first.log(log).splitlines() if row.startswith('{')]
        self.first.shell(f'touch {stop}')
        return rows

    def idle(self):
        """Nobody asks for anything. The machines stay a cluster and leave the bucket alone."""
        self.first.shell('touch /tmp/stop-queries')
        seconds = self.options.idle_seconds
        for machine in self.machines:
            machine.shell(f'rm -f {KEPT}/*')
        asked = self.counted(self.one_answer)
        self.record('the counter sees what a query reads', sum(map(len, asked)) >= 16, requests=[len(a) for a in asked])
        # The machine that led gives the lease back when it has cleaned up.
        time.sleep(self.options.settle_seconds)
        asked = self.counted(lambda: time.sleep(seconds))
        writes = [row for machine in asked for row in machine if row[1] not in ('GET', 'HEAD')]
        an_hour = [round(len(a) * 3600 / seconds, 1) for a in asked]
        self.record('an idle machine asks the bucket at most 60 times an hour', max(an_hour) <= 60, seconds=seconds,
                    requests=[len(a) for a in asked], an_hour=an_hour, first=[a[:12] for a in asked])
        self.record('an idle cluster writes nothing to the bucket', not writes, writes=writes[:12])
        states = [machine['state'] for machine in self.members().values()]
        self.record('all machines still work after the rest', states == ['works'] * len(self.machines), states=states)
        rows = self.one_answer()
        self.record('a query after the rest is answered', bool(rows) and not rows[0]['error'], answer=rows[:1])
        self.first.shell('rm -f /tmp/stop-queries')
        self.first.python(QUERIES, 'query', log='queries.log')

    def impostor(self):
        """The negative control: a server that does not check who it talks to joins the wrong machine."""
        lines, token, _ = self.invite()
        lines[0] = lines[0].replace(token, changed(token, 34, 37))
        for trusts in (False, True):
            machine = self.machine(f'i{int(trusts)}', tells={'NABEDRA_TEST_TRUST_ANY_MACHINE': 1} if trusts else {})
            joined, _ = self.enter(machine, lines)
            name = 'a server that trusts any machine is caught' if trusts else 'the same server that checks is refused'
            self.record(name, (joined.returncode == 0) == trusts, said=(joined.stdout + joined.stderr).strip()[:300])

    def refuse(self):
        def line(token, address=None):
            return [f"printf %s '{token}' | nabedra database join {address or self.first.address + ':8000'} --token-stdin", '']

        fresh, token, _ = self.invite()
        ended, _, _ = self.invite('--until', (datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=4))
                                  .strftime('%Y-%m-%dT%H:%M:%SZ'))
        revoked, _, name = self.invite()
        self.first.shell(f'nabedra database invite --revoke {name}')
        typed = token[:40] + ('0' if token[40] != '0' else '1') + token[41:]
        cases = {
            'a used token': (self.used, 'used', {}),
            'an expired token': (ended, 'ended|expired', {}),
            'a revoked token': (revoked, 'revoked|not know|no longer', {}),
            'a token with a typing error': (line(typed), 'token', {}),
            'a token with another secret': (line(changed(token, 1, 4)), 'token', {}),
            'a token of another machine': (line(changed(token, 34, 37)), 'not the one', {}),
            'the address of another machine': (line(token, self.machines[1].address + ':8000'), 'not the one', {}),
            'an address where nobody is': (line(token, self.first.address.rpartition('.')[0] + '.250:8000'), 'answers', {}),
            'a machine without access to the bucket': (fresh, 'may not|access', {'access': False}),
            'another version': (fresh, 'has 0.0.1. Install', {'tells': {'NABEDRA_TEST_VERSION': '0.0.1'}}),
        }
        time.sleep(4)
        before = set(self.members())

        def attempt(item):
            number, (what, (lines, expected, how)) = item
            machine = self.machine(f'x{number}', **how)
            result, seconds = self.enter(machine, lines)
            return what, result, seconds, expected, machine.files()
        with ThreadPoolExecutor(3) as pool:
            for what, result, seconds, expected, left in pool.map(attempt, enumerate(cases.items())):
                said = (result.stdout + result.stderr).strip()
                self.record('refuses ' + what, result.returncode != 0 and seconds < 10 and not left
                            and re.search(expected, said) is not None, seconds=round(seconds, 1), said=said[:400],
                            left=sorted(left))
        self.record('refusals change nothing', set(self.members()) == before)
        # The token itself was good all the time.
        machine = self.machine('x99')
        joined, _ = self.enter(machine, fresh)
        self.record('the same token works where it should', joined.returncode == 0)
        time.sleep(3)
        gone = machine.shell('nabedra database leave', check=False, timeout=200)
        self.record('a machine that has just come can leave', gone.returncode == 0, said=(gone.stdout + gone.stderr)[-300:])

    def restart(self):
        # The server gets no chance to say goodbye: this is a crash, twice.
        machine = self.machines[2]
        self.crashed = time.time()
        run('docker', 'restart', '-t', '30', machine.name)
        time.sleep(1)
        began = time.time()
        machine.background(Machine.serve + 'nabedra database serve', 'serve.log')
        took = self.works(machine, began)
        self.record('a machine that restarts is back', took is not None and took <= 30, works_after_seconds=took)
        run('docker', 'kill', machine.name)
        run('docker', 'start', machine.name)
        began = time.time()
        machine.background(Machine.serve + 'nabedra database serve', 'serve.log')
        took = self.works(machine, began)
        self.record('a machine that was killed is back', took is not None and took <= 30, works_after_seconds=took)
        # The next step starts when a query that began after the crash has its answer.
        back = time.time()
        answered = False
        while not answered and time.time() - back < 60:
            time.sleep(0.5)
            answered = any(row['at'] > back and not row['error'] for row in self.answers())
        self.recovered = time.time()
        rows = [row for row in self.answers() if self.in_crash(row)]
        errors = [row['error'] for row in rows if row['error']]
        self.record('no answer is wrong while a machine is killed',
                    answered and not any('wrong answer' in error for error in errors), queries=len(rows), told_to_try_again=errors[:5], slowest_ms=max((row['ms'] for row in rows), default=None))

    def in_crash(self, row):
        return self.crashed is not None and row['at'] + row['ms'] / 1000 >= self.crashed and row['at'] <= self.recovered

    def crashes(self):
        """Two machines crash within seconds, again and again. Reads run on a third and none may fail.

        Every pair has its turn, so the coordinator and the machine that leads the cluster are
        among them. In the first half both come back at once, in the second they stay away until
        the others have gone on without them.
        """
        self.first.shell('touch /tmp/stop-queries')
        # What watches the network does not survive the first machine.
        self.secrets_stay('before the crashes')
        pairs = list(itertools.combinations(range(len(self.machines)), 2))
        rounds, slowest, failed = [], 0, []
        for number in range(self.options.crashes):
            one, two = (self.machines[n] for n in pairs[number % len(pairs)])
            witness = next(m for m in self.machines[number % 5:] + self.machines if m not in (one, two))
            stays_away = number * 2 >= self.options.crashes
            log, stop = f'crash-{number}.log', f'/tmp/stop-crash-{number}'
            witness.python(QUERIES, 'query', stop, log=log)

            def answers():
                return [json.loads(line) for line in witness.log(log).splitlines() if line.startswith('{')]

            def answered_after(moment, within):
                while time.time() < moment + within:
                    if any(row['at'] > moment for row in answers()):
                        return True
                    time.sleep(0.5)
                return False
            answered_after(time.time(), 30)
            gap = (number % 4) * 1.0
            began = time.time()
            run('docker', 'kill', one.name)
            time.sleep(gap)
            run('docker', 'kill', two.name)

            def back():
                for machine in (one, two):
                    run('docker', 'start', machine.name)
                    machine.background(Machine.serve + 'nabedra database serve', 'serve.log')
            if stays_away:
                answered_after(time.time(), 60)
            back()
            here = {machine.address for machine in self.machines}
            ready, since = False, time.time()
            while not ready and time.time() - since < 120:
                listed = witness.shell('nabedra database machines --json', check=False).stdout
                listed = json.loads(listed)['machines'] if listed.startswith('{') else []
                ready = {m['address'].rpartition(':')[0] for m in listed if m['state'] == 'works'} >= here
                time.sleep(0 if ready else 1)
            answered_after(time.time(), 30)
            witness.shell(f'touch {stop}')
            rows = answers()
            errors = [dict(row, after=round(row['at'] - began, 1)) for row in rows if row['error']]
            slow = max(row['ms'] for row in rows)
            slowest = max(slowest, slow)
            failed += [dict(error, round=number) for error in errors]
            rounds.append(number)
            print(f'     crash {number}: {one.name} and {two.name} {gap} s apart, '
                  f'{"stay away" if stays_away else "back at once"}, {len(rows)} reads, {len(errors)} failed, '
                  f'slowest {slow} ms, all back: {ready}', flush=True)
            if not ready:
                failed.append({'round': number, 'error': 'not all machines came back'})
        self.record('no read fails when two machines crash', not failed, rounds=len(rounds), slowest_ms=slowest,
                    failed=len(failed), errors=failed[:8])
        self.first.shell('rm -f /tmp/stop-queries /tmp/stop-watch')
        self.first.python(WATCH, log='watch.log')
        self.first.python(QUERIES, 'query', log='queries.log')
        # What watches the network needs something to see before the next step or the end.
        time.sleep(20)

    def one_crash(self):
        """Any one machine dies, each in its turn, and the others go on within 10 s."""
        self.first.shell('touch /tmp/stop-queries')
        # What watches the network does not survive the first machine.
        self.secrets_stay('before the crashes')
        self.first.python(WORK, 'make')
        rounds = []
        for number in range(self.options.one_crashes):
            dies = self.machines[number % len(self.machines)]
            witness = self.machines[(number + 1 + number // len(self.machines)) % len(self.machines)]
            log, stop = f'one-crash-{number}.log', f'/tmp/stop-one-crash-{number}'
            witness.python(WORK, 'work', stop, str((number + 1) * 1_000_000), log=log)
            time.sleep(10)
            killed = time.time()
            run('docker', 'kill', dies.name)
            stays_away = number * 2 >= self.options.one_crashes
            time.sleep(45 if stays_away else 1)
            run('docker', 'start', dies.name)
            dies.background(Machine.serve + 'nabedra database serve', 'serve.log')
            time.sleep(15 if stays_away else 45)
            witness.shell(f'touch {stop}')
            ended = time.time()
            while 'exit ' not in witness.log(log) and time.time() < ended + 60:
                time.sleep(0.5)
            rows = [json.loads(row) for row in witness.log(log).splitlines() if row.startswith('{')]

            def gap(writes):
                done = [killed, *sorted(row['at'] + row['ms'] / 1000 for row in rows
                                        if (row['row'] is not None) == writes and not row['error']), ended]
                done = [moment for moment in done if killed <= moment <= ended]
                return round(max(after - before for before, after in itertools.pairwise(done)), 1)
            errors = [row for row in rows if row['error']]
            rounds.append(dict(dies=dies.name, away=stays_away, reads=sum(row['row'] is None for row in rows),
                               writes=sum(row['row'] is not None for row in rows), read_gap=gap(False), write_gap=gap(True),
                               slowest_ms=max(row['ms'] for row in rows), errors=[row['error'] for row in errors][:3],
                               failed_reads=sum(row['row'] is None for row in errors),
                               **{ends: {row['row'] for row in rows if row['row'] is not None and row['ends'] == ends}
                                  for ends in ('applied', 'refused', 'unknown')}))
            print(f'     {number}:', {name: value for name, value in rounds[-1].items()
                                     if not isinstance(value, set)}, flush=True)
        facts = dict(rounds=len(rounds), reads=sum(r['reads'] for r in rounds), writes=sum(r['writes'] for r in rounds))
        self.record('no gap without a read is longer than 10 s', max(r['read_gap'] for r in rounds) <= 10,
                    longest=max(r['read_gap'] for r in rounds), **facts)
        self.record('no gap without a write is longer than 15 s', max(r['write_gap'] for r in rounds) <= 15,
                    longest=max(r['write_gap'] for r in rounds), **facts)
        failed = sum(r['failed_reads'] for r in rounds)
        self.record('at least 99% of the reads succeed', failed * 100 <= facts['reads'], failed=failed, **facts)
        found = json.loads(self.first.python(WORK, 'read').stdout)
        applied, refused, unknown = (set().union(*(r[ends] for r in rounds)) for ends in ('applied', 'refused', 'unknown'))
        self.record('every applied write is there once and no refused one', len(found) == len(set(found))
                    and applied <= set(found) <= applied | unknown and not refused & set(found),
                    applied=len(applied), refused=len(refused), unknown=len(unknown), found=len(found))
        self.record("every write's outcome is known within 30 s", not unknown
                    and max(r['slowest_ms'] for r in rounds) <= 30_000, unknown=len(unknown),
                    slowest_ms=max(r['slowest_ms'] for r in rounds))
        self.first.shell('rm -f /tmp/stop-queries /tmp/stop-watch')
        self.first.python(WATCH, log='watch.log')
        self.first.python(QUERIES, 'query', log='queries.log')
        time.sleep(20)

    def tpch(self):
        """The questions of TPC-H at scale 0.1 through the first machine, against DuckDB. The client has its own memory."""
        self.first.shell('touch /tmp/stop-queries')
        token = json.loads(self.first.shell('cat nabedra-database.auth.json').stdout)['data_token']
        script = 'olap_plans_against_duckdb.py tpch --url http://127.0.0.1:8000 --scale 0.1'
        asked = run('docker', 'run', '--name', PREFIX + 'client', '--network', f'container:{self.first.name}',
                    '-v', f'{ROOT}/orm:/opt/repo/orm:ro', '-v', f'{ROOT}/scripts:/opt/repo/scripts:ro',
                    '-e', 'NABEDRA_TOKEN', '-e', 'PYTHONDONTWRITEBYTECODE=1', IMAGE, 'sh', '-ec',
                    f'pip install -q --root-user-action=ignore duckdb==2.0.1; python3 /opt/repo/scripts/testing/{script}',
                    check=False, timeout=1500, env={**os.environ, 'NABEDRA_TOKEN': token})
        said = asked.stdout.splitlines()
        print(asked.stdout, asked.stderr[-3000:], flush=True)
        equal = [line for line in said if line.endswith('rows equal')]
        self.record('the 22 questions of TPC-H have the answers of DuckDB', asked.returncode == 0 and len(equal) == 22,
                    equal=len(equal), others=[line for line in said if line.startswith('Q') and line not in equal][:5])
        self.first.shell('rm -f /tmp/stop-queries')
        self.first.python(QUERIES, 'query', log='queries.log')

    def saves(self):
        """A machine dies while another one is asked to save a query. The table is the old or the new one, and the same
        job again leaves the new one, once."""
        self.first.shell('touch /tmp/stop-queries')
        self.secrets_stay('before the saves')
        chance, count, times, bad = random.Random(7), 16_000, [], []
        seen = dict(old=0, new=0, unanswered=0, coordinator=0)

        def content(machine, name):
            began = time.time()
            while True:
                asked = machine.shell(f'python3 {path} content {name}', check=False)
                if asked.returncode == 0:
                    return dict(json.loads(asked.stdout.splitlines()[-1])), round(time.time() - began, 1)
                if time.time() - began > 60:
                    return {'error': asked.stderr[-300:]}, None
                time.sleep(0.5)

        def save(machine, *arguments):
            return json.loads(machine.python(SAVE, 'save', *map(str, arguments)).stdout.splitlines()[-1])
        path = f'/tmp/{hashlib.sha256(SAVE.encode()).hexdigest()[:8]}.py'
        for machine in self.machines:
            machine.python(SAVE, 'content', 'nothing')
        calm = save(self.first, 'saved_calm', 'create', 0, count, 0, 1)
        found, _ = content(self.machines[1], 'saved_calm')
        self.record('a save while all machines work', calm.get('rows') == count
                    and found == {n: n // 3_000 for n in range(count)}, said=calm, rows=len(found))
        if 'rows' not in calm:
            return
        # 180 MB of rows, more than a machine of 3 GB has beside a job, so they wait on its disk for those of the table.
        everything = 48_000
        self.first.python(SAVE, 'wide', 'nothing')
        self.first.python(SAVE, 'keyed', 'saved_wide')
        whole = [save(self.first, 'saved_wide', mode, 0, everything, 0, job) for mode, job in (('append', 1), ('merge', 2))]
        found, _ = content(self.machines[1], 'saved_wide')
        self.record('a save of more rows than fit in memory meets a table with a key',
                    all(one.get('rows') == everything for one in whole)
                    and found == {n: n // 3_000 * 2 for n in range(everything)}, said=whole, rows=len(found))
        for number in range(self.options.saves):
            job, mode, name = number + 2, ('create', 'append', 'replace', 'merge')[number % 4], f'saved_{number}'
            dies = self.machines[number % len(self.machines)]
            asked = self.machines[(number + 1 + number // len(self.machines)) % len(self.machines)]
            other = asked if asked is not dies else self.machines[(number + 1) % len(self.machines)]
            old = {}
            if mode != 'create':
                asked.python(SAVE, 'keyed', name)
                first = save(asked, name, 'append', 0, count, 0, 1_000 + number)
                if first.get('rows') != count:
                    bad.append({'round': number, 'error': f'the first save: {first}'})
                    continue
                times.append(first['ms'])
                old = {n: n // 3_000 * (1_000 + number) for n in range(count)}
            more = 1_000_000 if mode == 'append' else 0
            added = {n + more: n // 3_000 * job for n in range(8_000, 8_000 + count)}
            new = {**old, **added} if mode in ('append', 'merge') else added
            asked.shell(f'rm -f save-{number}.log')
            seen['coordinator'] += self.coordinator() is dies
            asked.python(SAVE, 'save', name, mode, '8000', str(count), str(more), str(job), log=f'save-{number}.log')
            while 'asks' not in asked.log(f'save-{number}.log'):
                time.sleep(0.02)
            time.sleep(chance.random() * (max(times, default=1_500) / 1000))
            run('docker', 'kill', dies.name)
            ended, killed = {'error': 'its machine died'}, time.time()
            while asked is not dies and time.time() - killed < 90:
                said = asked.log(f'save-{number}.log')
                if 'exit ' in said:
                    ended = json.loads(next(line for line in said.splitlines() if line.startswith('{')))
                    break
                time.sleep(0.2)
            seen['unanswered'] += 'error' in ended
            found, waited = content(other, name)
            seen['new' if found == new else 'old'] += 1
            wrong = found not in ((old, new) if 'error' in ended else (new,))
            tries, again = 0, {}
            while again.get('rows') != count and tries < 4:
                again, tries = save(other, name, mode, 8_000, count, more, job), tries + 1
            after, _ = content(other, name)
            fine = not wrong and again.get('rows') == count and after == new
            line = dict(round=number, mode=mode, dies=dies.name, asked=asked.name, ended=ended, then='new' if found == new
                        else 'old' if found == old else str(found)[:200], read_after=waited, again=again, tries=tries, right=fine)
            print('    ', json.dumps(line), flush=True)
            bad += [] if fine else [line]
            run('docker', 'start', dies.name)
            dies.background(Machine.serve + 'nabedra database serve', 'serve.log')
            back = time.time()
            while time.time() - back < 90:
                listed = other.shell('nabedra database machines --json', check=False).stdout
                if listed and [m['state'] for m in json.loads(listed)['machines']] == ['works'] * len(self.machines):
                    break
                time.sleep(1)
            else:
                bad.append({'round': number, 'error': 'not all machines came back'})
        self.record('a save with a killed machine leaves the old table or the new one, and again the new one', not bad,
                    rounds=self.options.saves, **seen, usual_ms=times, bad=bad[:4])
        self.record('machines died before and after the commit', seen['old'] > 0 and seen['new'] > 0, **seen)
        self.first.shell('rm -f /tmp/stop-queries /tmp/stop-watch')
        self.first.python(WATCH, log='watch.log')
        self.first.python(QUERIES, 'query', log='queries.log')
        time.sleep(20)

    def coordinator(self):
        """The machine that runs the changes now, by what the bucket says."""
        root = json.loads(run('curl', '-sf', '--aws-sigv4', 'aws:amz:us-east-1:s3', '--user', f'{STORE_KEY}:{STORE_SECRET}',
                              f'http://{self.store}:9000/{BUCKET}/journey/cluster/control.json').stdout)
        named = root['scheduler'].get('coordinator_node')
        address = next((n['endpoint'] for n in root['nodes'] if n['node_id'] == named), '')
        return next((m for m in self.machines if f'//{m.address}:' in address), None)

    def clock(self):
        """One machine's clock is 5 s off, the coordinator's first. It says so and does without, and the others go on."""
        self.first.shell('touch /tmp/stop-queries')
        self.first.python(WORK, 'make')
        for number, off in enumerate((5_000, -5_000)):
            wrong = self.coordinator() if number == 0 else next(m for m in self.machines if m is not self.coordinator())
            witness = next(m for m in self.machines if m is not wrong)
            what = f'{"the coordinator" if number == 0 else "another machine"} is {off / 1000:+.0f} s off'
            log, stop = f'clock-{number}.log', f'/tmp/stop-clock-{number}'
            witness.python(WORK, 'work', stop, str((900 + number) * 1_000_000), log=log)
            time.sleep(5)
            wrong.shell(f'echo {off} > /tmp/clock-off')
            began, shown = time.time(), None

            def aheads():
                listed = json.loads(witness.shell('nabedra database machines --json').stdout)['machines']
                return {m['address'].rpartition(':')[0]: m['clock_ahead_ms'] for m in listed}
            asked = f'/tmp/stop-asked-{number}'
            wrong.python(QUERIES, 'query', asked, log=f'asked-{number}.log')
            while shown is None and time.time() - began < 60:
                time.sleep(1)
                told = {address for address, ahead in aheads().items() if ahead is not None}
                shown = round(time.time() - began, 1) if told else None
            time.sleep(15)
            said = aheads()
            self.record(f'{what}, and only it is named', shown is not None
                        and [a for a, ahead in said.items() if ahead is not None] == [wrong.address]
                        and abs(said[wrong.address] - off) < 1_500, after_seconds=shown, clock_ahead_ms=said)
            text = witness.shell('nabedra database machines').stdout
            self.record(f'{what}: the list and its log say what to do', 'timedatectl set-ntp true' in text
                        and 'timedatectl set-ntp true' in wrong.log(), said=text[-300:])
            mine = [json.loads(row) for row in wrong.log(f'asked-{number}.log').splitlines() if row.startswith('{')]
            late = [row for row in mine if row['at'] > began + 5]
            self.record(f'{what} and refuses queries with the reason', bool(late)
                        and all('clock' in (row['error'] or '') for row in late), queries=len(late),
                        errors=sorted({(row['error'] or 'answered')[:300] for row in late})[:3])
            runs = self.coordinator()
            self.record(f'{what} and does not run the changes', runs is not None and runs is not wrong,
                        coordinator=runs and runs.name)
            wrong.shell('rm /tmp/clock-off')
            right = time.time()
            answered = False
            while not answered and time.time() - right < 60:
                time.sleep(0.5)
                rows = [json.loads(row) for row in wrong.log(f'asked-{number}.log').splitlines() if row.startswith('{')]
                answered = any(row['at'] > right and not row['error'] for row in rows)
            self.record(f'{what} until it is right, and then answers', answered, after_seconds=round(time.time() - right, 1))
            wrong.shell(f'touch {asked}')
            time.sleep(5)
            witness.shell(f'touch {stop}')
            ended = time.time()
            while 'exit ' not in witness.log(log) and time.time() < ended + 60:
                time.sleep(0.5)
            rows = [json.loads(row) for row in witness.log(log).splitlines() if row.startswith('{')]
            # Another machine takes over the changes. One that ran then is told that it was not applied.
            told = [row for row in rows if row['ends'] == 'refused']
            errors = [row['error'] for row in rows if row['error'] and row['ends'] != 'refused']
            self.record(f'{what} and the others go on', len(rows) > 50 and not errors and len(told) <= (2 if number == 0 else 0)
                        and max(row['ms'] for row in rows) <= 10_000,
                        asked=len(rows), errors=errors[:5], told_not_applied=[round(row['at'] - began, 1) for row in told],
                        slowest_ms=max(row['ms'] for row in rows))
        self.first.shell('rm -f /tmp/stop-queries')
        self.first.python(QUERIES, 'query', log='queries.log')
        time.sleep(5)

    def leave(self):
        # The coordinator has the most to hand over.
        machine = self.machines[3]
        machine.shell('cp nabedra-database.key /tmp/key')
        began = time.time()
        left = machine.shell('nabedra database leave', check=False, timeout=200)
        self.record('a machine leaves', left.returncode == 0 and machine.address not in self.members(),
                    seconds=round(time.time() - began, 1), said=(left.stdout + left.stderr).strip()[:400])
        self.record('it leaves no data on its disk', machine.shell('ls -d *.data', check=False).returncode != 0)
        self.record('its server has ended', machine.log().rstrip().endswith('exit 0'), log=machine.log()[-300:])
        machine.shell('cp /tmp/key nabedra-database.key')
        back = machine.shell('timeout 10 nabedra database serve', check=False)
        self.record('a machine that was removed is refused', back.returncode == 1 and 'taken out' in back.stderr,
                    said=back.stderr.strip()[:300])

    def first_leaves(self):
        """The first machine is not special: it hands over and leaves like the others."""
        self.first.shell('touch /tmp/stop-queries')
        left = self.first.shell('nabedra database leave', check=False, timeout=200)
        self.record('the first machine leaves', left.returncode == 0, said=(left.stdout + left.stderr).strip()[:300])
        second = self.machines[1]
        second.python(QUERIES, 'query', log='queries.log')
        rows, began = [], time.time()
        while len(rows) <= 3 and time.time() - began < 60:
            time.sleep(0.5)
            rows = [json.loads(line) for line in second.log('queries.log').splitlines() if line.startswith('{')]
        second.shell('touch /tmp/stop-queries')
        self.record('the others go on without it', len(rows) > 3 and not any(row['error'] for row in rows),
                    queries=len(rows), errors=[row['error'] for row in rows if row['error']][:3])

    def many(self, count):
        until = (datetime.datetime.now(datetime.UTC) + datetime.timedelta(hours=1)).strftime('%Y-%m-%dT%H:%MZ')
        lines, _, name = self.invite('--reusable', '--until', until)
        with ThreadPoolExecutor(10) as pool:
            machines = list(pool.map(lambda n: self.machine(f'n{n}'), range(count)))
        with ThreadPoolExecutor(count) as pool:
            began = time.time()
            joined = list(pool.map(lambda machine: self.enter(machine, lines), machines))
        ok = [result.returncode == 0 for result, _ in joined]
        self.record(f'{count} machines join at once', all(ok), slowest_seconds=round(max(s for _, s in joined), 1),
                    said=[(r.stdout + r.stderr)[-300:] for r, _ in joined if r.returncode][:3])
        expected = {machine.address for machine in machines}
        while time.time() - began < 240:
            states = {address: machine['state'] for address, machine in self.members().items()}
            if all(states.get(address) == 'works' for address in expected):
                break
            time.sleep(1)
        self.record(f'{count} machines are ready', all(states.get(a) == 'works' for a in expected),
                    seconds=round(time.time() - began, 1))
        with ThreadPoolExecutor(count) as pool:
            took = list(pool.map(lambda machine: self.works(machine, began, 240), machines))
        self.record(f'{count} machines work', all(took), slowest_seconds=max((t for t in took if t), default=None),
                    idle=took.count(None))

    def finish(self):
        rows = [row for row in self.answers() if not self.in_crash(row)]
        errors = [row for row in rows if row['error']]
        self.record('no query failed', len(rows) > 5 and not errors, queries=len(rows), failed=len(errors),
                    slowest_ms=max((row['ms'] for row in rows), default=None), errors=errors[:5])

    def secrets_stay(self, when=''):
        self.first.shell('touch /tmp/stop-watch')
        # The watcher ends with one line of what it saw, and the shell adds how it ended.
        for _ in range(20):
            time.sleep(0.5)
            if 'exit ' in self.first.log('watch.log'):
                break
        packets, _, found = self.first.log('watch.log').splitlines()[-2].partition(' ')
        logs = ''.join(machine.log() for machine in self.machines)
        keys = [machine.shell('cat nabedra-database.key 2>/dev/null | base64 -w0', check=False).stdout for machine in self.machines]
        in_logs = [secret for secret in self.secrets | {k for k in keys if k} if secret in logs]
        self.record(f'no secret in the network, the process list or a log {when}'.strip(),
                    found == '[]' and int(packets) > 1000 and not in_logs, packets=int(packets), found=found,
                    in_logs=len(in_logs))

    def run(self):
        steps = self.options.steps.split(',')
        if 'clock' in steps:
            Machine.clock = Path(tempfile.mkdtemp()) / 'clock.so'
            run('cc', '-shared', '-fPIC', '-O1', '-xc', '-o', str(Machine.clock), '-', input=CLOCK)
            Machine.serve = 'LD_PRELOAD=/opt/clock.so '
        self.start()
        steps.insert(steps.index('many') if 'many' in steps else len(steps), 'impostor')
        for step in steps:
            if step == 'many':
                self.many(self.options.many)
            else:
                getattr(self, step)()
            self.finish() if step in ('grow', 'leave', 'many') else None
        if 'secrets_stay' not in self.options.steps:
            self.secrets_stay()

    def logs(self, directory):
        directory.mkdir(parents=True, exist_ok=True)
        names = run('docker', 'ps', '-a', '--filter', f'name=^{PREFIX}', '--format', '{{.Names}}').stdout.split()
        for name in names:
            if name != PREFIX + 'store':
                for log in ('serve.log', 'queries.log', *(f'crash-{n}.log' for n in range(self.options.crashes)),
                            *(f'one-crash-{n}.log' for n in range(self.options.one_crashes))):
                    text = run('docker', 'exec', name, 'sh', '-c', f'cat /root/{log}', check=False).stdout
                    if text:
                        (directory / f'{name}-{log}').write_text(text)
        (directory / 'results.json').write_text(json.dumps(self.results, indent=1))


def clean():
    names = run('docker', 'ps', '-aq', '--filter', f'name=^{PREFIX}').stdout.split()
    if names:
        run('docker', 'rm', '-f', '-v', *names, timeout=300)
    for network in (NETWORK, BUCKET_NETWORK):
        run('docker', 'network', 'rm', network, check=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=ROOT / 'server/target/release/nabedra-db',
                        help='a nabedra-db with the feature test-hooks')
    parser.add_argument('--steps', default='grow,refuse,restart,crashes,leave,many,secrets_stay,first_leaves')
    parser.add_argument('--machines', type=int, default=5, help='how many machines there are after the step grow')
    parser.add_argument('--idle-seconds', type=int, default=600)
    parser.add_argument('--settle-seconds', type=int, default=120, help='how long after the last query the step idle begins')
    parser.add_argument('--many', type=int, default=20)
    parser.add_argument('--crashes', type=int, default=20, help='how often two machines crash')
    parser.add_argument('--one-crashes', type=int, default=10, help='how often one machine crashes in the step one_crash')
    parser.add_argument('--saves', type=int, default=18, help='how often a machine dies in the step saves')
    parser.add_argument('--logs', type=Path, default=ROOT / 'target/testing-logs/olap-machines')
    parser.add_argument('--keep', action='store_true', help='leave the containers for a look')
    options = parser.parse_args()
    clean()
    journey = Journey(options, None)
    try:
        journey.run()
    except Exception as error:
        journey.record('the journey ran to its end', False, error=f'{type(error).__name__}: {error}'[-1500:])
    finally:
        journey.logs(options.logs)
        if not options.keep:
            clean()
    print(f'{len(journey.results) - len(journey.failures)} passed, {len(journey.failures)} failed')
    return 1 if journey.failures else 0


if __name__ == '__main__':
    sys.exit(main())
