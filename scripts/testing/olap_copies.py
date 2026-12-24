#!/usr/bin/env python3
"""What accepted work and the files of tables cost a cluster, in real containers with a local S3 bucket.

    python scripts/testing/olap_copies.py --steps accept   # bytes and time of a write with 3, 6 and 20 machines
    python scripts/testing/olap_copies.py --steps homes    # TPC-H on 3 machines: what a second reading asks the bucket
    python scripts/testing/olap_copies.py --steps room     # a query that needs the disk which copies of files fill

It uses the containers of olap_machines.py, and nothing else can run them at the same time. A build without a cache or
with a copy on every machine fails here, and its numbers are printed all the same. Needs Docker and a nabedra-db built
with the feature test-hooks.
"""
import argparse
from collections import Counter
import datetime
import json
import os
from pathlib import Path
import re
import secrets
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import olap_machines
from olap_machines import (BUCKET, IMAGE, KEPT, PREFIX, ROOT, SAVE, STORE_KEY, STORE_SECRET, Journey, clean, run)

FILES = f's3://{BUCKET}/files/'

# One writer whose writes are timed one by one, then eight at once, each in its own table or all in one.
WRITES = r'''
import json, os, sys, threading, time
from nabedra import Column, Database, Model
from nabedra.errors import OverloadedError
token = json.load(open('nabedra-database.auth.json'))['data_token']
db = Database(url='http://127.0.0.1:8000', token=token, mode='olap')
def note(which):
    class Note(Model, table=f'notes{which}', key='id'):
        id: Column[int]
        text: Column[str]
    return Note
if sys.argv[1] == 'make':
    [db.create_table(note(which)) for which in range(8)]
    sys.exit()
first, count, writers, tables = map(int, sys.argv[2:])
tables = [db.table(note(which)).describe().id for which in range(tables)]
said, times, refused = threading.Lock(), [], []
def write(table, number):
    # Ten rows of a kilobyte that can't be made smaller.
    values = [[number * 10 + n for n in range(10)], [os.urandom(512).hex() for _ in range(10)]]
    began = time.perf_counter()
    while True:
        try:
            receipt = db.submit('table.insert_many', {'table_id': table, 'columns': ['id', 'text'], 'values': values})
            break
        except OverloadedError:
            refused.append(number)
            time.sleep(0.05)
    accepted = time.perf_counter() - began
    receipt = receipt.wait(timeout=600, poll_interval=0.005)
    assert receipt.state == 'succeeded', receipt
    with said:
        times.append([accepted * 1000, (time.perf_counter() - began) * 1000])
def writer(which):
    for number in range(which, count, writers):
        write(tables[which % len(tables)], first + number)
began = time.perf_counter()
threads = [threading.Thread(target=writer, args=(n,)) for n in range(writers)]
[thread.start() for thread in threads]
[thread.join() for thread in threads]
took = time.perf_counter() - began
assert len(times) == count, f'{len(times)} of {count} writes'
def at(which, share):
    row = sorted(time[which] for time in times)
    return round(row[min(int(len(row) * share), len(row) - 1)], 1)
print(json.dumps(dict(writes=count, told_to_wait=len(refused), seconds=round(took, 1), a_second=round(count / took, 1), accept_p50_ms=at(0, .5),
                      accept_p99_ms=at(0, .99), done_p50_ms=at(1, .5), done_p99_ms=at(1, .99))))
'''

# In a container with DuckDB beside the first machine: loads TPC-H, or asks its questions once.
QUESTIONS = r'''
import json, os, sys, time
sys.path.insert(0, '/opt/repo/scripts/testing')
import duckdb, olap_plans_against_duckdb as plans, plan_tpch
from nabedra import Database
from nabedra.errors import OverloadedError, UnknownOutcomeError
from nabedra.table import Table
db = Database('http://127.0.0.1:8000', os.environ['NABEDRA_TOKEN'], mode='olap', timeout=600)
duck = duckdb.connect('/tmp/tpch.duck')
if sys.argv[1] == 'load':
    # The tables get their rows from files in the bucket, because millions of rows through the ORM take an hour.
    duck.execute(f'INSTALL tpch; LOAD tpch; INSTALL httpfs; LOAD httpfs; CALL dbgen(sf={float(sys.argv[2])})')
    duck.execute(f"""CREATE SECRET (TYPE s3, KEY_ID '{os.environ['STORE_KEY']}', SECRET '{os.environ['STORE_SECRET']}',
        ENDPOINT '{os.environ['STORE']}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")
    insert, Table.insert_many = Table.insert_many, lambda self, rows: None
    plans.tpch_tables(db, duck)
    Table.insert_many = insert
    order = {'lineitem': 'l_orderkey, l_linenumber', 'partsupp': 'ps_partkey, ps_suppkey'}
    for name in sorted(table.name for table in db.tables()):
        prefix = duck.execute(f'DESCRIBE {name}').fetchall()[0][0].split('_')[0]
        table = db.table(name)
        picked = ', '.join(f'row_number() OVER (ORDER BY {order[name]}) - 1 AS id' if slot.name == 'id' and name in order
                           else f'{prefix}_{slot.name} AS "{slot.name}"' for slot in table._scope.slots)
        duck.execute(f'CREATE OR REPLACE TEMP TABLE part AS SELECT {picked} FROM {name}')
        rows, step, loaded = duck.execute('SELECT count(*) FROM part').fetchone()[0], 600_000, 0
        for first in range(0, rows, step):
            path = f"{os.environ['STORE_FILES']}{name}/{first}.parquet"
            duck.execute(f"COPY (SELECT * FROM part LIMIT {step} OFFSET {first}) TO '{path}' (FORMAT parquet)")
            while True:
                try:
                    table.load(path)
                    break
                except (OverloadedError, UnknownOutcomeError) as error:  # A file is loaded once, however often it is asked.
                    print(name, first, error, file=sys.stderr)
                    time.sleep(1)
        assert table.count() == rows, name
    sys.exit()
duck.execute('LOAD tpch')
took, wrong = {}, {}
for number, reference in duck.execute('SELECT query_nr, query FROM tpch_queries()').fetchall():
    query = getattr(plan_tpch, f'q{number}')(db)
    right = duck.execute(reference).fetchall()
    began = time.time()
    try:
        found = plans.same_to_the_cent(plans.values(query, query.collect()), right)
    except Exception as error:
        found = f'{type(error).__name__}: {error}'
    took[f'q{number}'] = round(time.time() - began, 3)
    if found:
        wrong[f'q{number}'] = found[:300]
print(json.dumps(dict(seconds=round(sum(took.values()), 2), took=took, wrong=wrong)))
'''

# Bytes that others can't have made smaller, and a query that reads them all.
FILL = r'''
import json, os, sys
from nabedra import Column, Database, Model, count
token = json.load(open('nabedra-database.auth.json'))['data_token']
db = Database(url='http://127.0.0.1:8000', token=token, mode='olap')
class Fill(Model, table='fill', key='id'):
    id: Column[int]
    text: Column[str]
if sys.argv[1] == 'load':
    table = db.create_table(Fill)
    for part in range(int(sys.argv[2])):
        table.insert_many([Fill(id=part * 1000 + n, text=os.urandom(2048).hex()) for n in range(1000)])
print([row.rows for row in db.table(Fill).where(Fill.text > '0').select(rows=count()).collect()])
'''

# What is used on a disk and how much of it are copies of files, until the file of the first argument is there.
ROOM = r'''
import json, os, sys, time
seen = []
while not os.path.exists(sys.argv[1]):
    disk, copies = os.statvfs('/small'), 0
    for place, _, names in os.walk('/small/data'):
        for name in names if place.endswith('/files') else ():
            try:
                copies += os.stat(os.path.join(place, name)).st_blocks * 512
            except FileNotFoundError:
                pass
    seen.append([(disk.f_blocks - disk.f_bfree) * disk.f_frsize, copies])
    time.sleep(0.05)
print(json.dumps(seen))
'''

SENT_AND_WRITTEN = r'''
import glob, json, time
sent = next(int(line.split(':')[1].split()[8]) for line in open('/proc/net/dev') if 'eth0:' in line)
written = 0
for place in glob.glob('/proc/[0-9]*'):
    try:
        if open(place + '/comm').read().strip() == 'nabedra-db':
            written += int(next(line.split()[1] for line in open(place + '/io') if line.startswith('write_bytes')))
    except OSError:
        pass
print(json.dumps([time.time(), sent, written]))
'''


class Copies(Journey):
    more = {}

    def machine(self, name, **kwargs):
        return super().machine(name, **{'tells': self.more, **kwargs})

    def load(self):
        if 'room' in self.options.steps:
            super().load()

    def join(self, count):
        """New machines until there are so many, and all work."""
        until = (datetime.datetime.now(datetime.UTC) + datetime.timedelta(hours=1)).strftime('%Y-%m-%dT%H:%MZ')
        lines, _, _ = self.invite('--reusable', '--until', until)
        numbers = range(len(self.machines) + 1, count + 1)
        with ThreadPoolExecutor(8) as pool:
            new = list(pool.map(lambda number: self.machine(f'm{number}'), numbers))
            joined = list(pool.map(lambda machine: self.enter(machine, lines)[0], new))
        self.machines += new
        assert not any(result.returncode for result in joined), [result.stderr[-300:] for result in joined][:3]
        self.ready()
        return new

    def ready(self):
        began = time.time()
        while time.time() - began < 180:
            listed = self.first.shell('nabedra database machines --json', check=False).stdout
            if listed.startswith('{'):
                works = {m['address'].rpartition(':')[0] for m in json.loads(listed)['machines'] if m['state'] == 'works'}
                if works >= {machine.address for machine in self.machines}:
                    return round(time.time() - began, 1)
            time.sleep(0.5)
        raise RuntimeError('not all machines work: ' + listed[-500:])

    # What an accepted write costs

    def cost(self):
        """Seconds, bytes sent to other machines and bytes written to a disk until now, of all machines."""
        with ThreadPoolExecutor(20) as pool:
            all_ = list(pool.map(lambda m: json.loads(m.python(SENT_AND_WRITTEN).stdout), self.machines))
        return [sum(column) / (len(all_) if at == 0 else 1) for at, column in enumerate(zip(*all_))]

    def accept(self):
        self.first.python(WRITES, 'make')
        found, first = {}, 1
        for count in map(int, self.options.counts.split(',')):
            self.join(count)
            time.sleep(10)
            one = self.cost()
            time.sleep(20)
            two = self.cost()
            quiet = [(b - a) / (two[0] - one[0]) for a, b in zip(one[1:], two[1:])]
            self.first.python(WRITES, 'write', str(first), '20', '1', '1')  # The first ones open connections.
            before = self.cost()
            alone = json.loads(self.first.python(WRITES, 'write', str(first + 20), '300', '1', '1').stdout)
            after = self.cost()
            many = json.loads(self.first.python(WRITES, 'write', str(first + 320), '800', '8', '8').stdout)
            same = json.loads(self.first.python(WRITES, 'write', str(first + 1_120), '80', '8', '1').stdout)
            first += 2_000
            cost = [round(((b - a) - rest * (after[0] - before[0])) / alone['writes'])
                    for a, b, rest in zip(before[1:], after[1:], quiet)]
            found[count] = dict(sent=cost[0], written=cost[1], sent_a_second_at_rest=round(quiet[0]), alone=alone, eight=many, eight_in_one_table=same)
            self.record(f'{count} machines take writes', True, **found[count])
        least, most = found[min(found)], found[max(found)]
        for what in ('sent', 'written'):
            self.record(f'the bytes {what} for a write do not grow with the machines', most[what] <= 1.3 * least[what],
                        **{str(count): one[what] for count, one in found.items()})

    # What reading the same files again costs

    def client(self):
        token = json.loads(self.first.shell('cat nabedra-database.auth.json').stdout)['data_token']
        run('docker', 'run', '-d', '--init', '--name', PREFIX + 'client', '--network', f'container:{self.first.name}',
            '-v', f'{ROOT}/orm:/opt/repo/orm:ro', '-v', f'{ROOT}/scripts:/opt/repo/scripts:ro', '-e', 'NABEDRA_TOKEN',
            '-e', 'STORE', '-e', 'STORE_KEY', '-e', 'STORE_SECRET', '-e', 'STORE_FILES',
            '-e', 'PYTHONPATH=/opt/repo/orm/python/src', '-e', 'PYTHONDONTWRITEBYTECODE=1', IMAGE, 'sleep', 'infinity',
            env={**os.environ, 'NABEDRA_TOKEN': token, 'STORE': f'{self.store}:9000', 'STORE_KEY': STORE_KEY,
                 'STORE_SECRET': STORE_SECRET, 'STORE_FILES': FILES})
        run('docker', 'exec', PREFIX + 'client', 'pip', 'install', '-q', '--root-user-action=ignore', 'duckdb==2.0.1', timeout=300)
        run('docker', 'exec', '-i', PREFIX + 'client', 'sh', '-c', 'cat > /tmp/questions.py', input=QUESTIONS)

    def questions(self, *arguments, timeout=1800):
        return run('docker', 'exec', PREFIX + 'client', 'python3', '/tmp/questions.py', *arguments, timeout=timeout).stdout

    def asked(self, name, **more):
        """All questions once, and what they asked the bucket for."""
        said = []
        requests = self.counted(lambda: said.append(json.loads(self.questions('ask').splitlines()[-1])))
        kinds = Counter()
        for method, path in ((row[1], row[2].partition('?')[0]) for machine in requests for row in machine):
            path = re.sub(r'[0-9a-f]{8}-[0-9a-f-]{27}|[0-9a-f]{16,}|\d+', '*', path.partition(f'{BUCKET}/')[2])
            kinds[f'{method} {path}'] += 1
        data = [sum(row[1] == 'GET' and '.parquet' in row[2] for row in machine) for machine in requests]
        found = dict(seconds=said[0]['seconds'], requests=sum(map(len, requests)), data=sum(data), data_of_each=data)
        self.record(f'{name}: the answers are those of DuckDB', not said[0]['wrong'], **found, wrong=said[0]['wrong'],
                    took=said[0]['took'], kinds=dict(kinds.most_common(12)), **more)
        return found

    def stop_servers(self, machines=None):
        for machine in machines or self.machines:
            machine.shell('pkill -9 nabedra-db || for p in /proc/[0-9]*; do [ "$(cat $p/comm 2>/dev/null)" = nabedra-db ] '
                          '&& kill -9 ${p#/proc/}; done; true', check=False)

    def serve(self, machines=None):
        for machine in machines or self.machines:
            machine.background('nabedra database serve', 'serve.log')
        self.ready()

    def kept(self):
        """The files of which each machine has a part on its disk."""
        return [{name.split('-')[0] for name in machine.shell(f'ls {KEPT} 2>/dev/null', check=False).stdout.split()
                 if re.fullmatch(r'[0-9a-f]{32}-\d+-\d+', name)} for machine in self.machines]

    def homes(self):
        self.join(3)
        self.client()
        began = time.time()
        self.questions('load', str(self.options.scale))
        print(f'     loaded in {time.time() - began:.0f} s', flush=True)
        self.settled()
        self.stop_servers()
        for machine in self.machines:
            machine.shell(f'rm -rf {KEPT}')
        self.serve()
        cold = self.asked('nothing is on a disk yet')
        warm = self.asked('the same questions again')
        self.record('the same questions again ask the bucket for no data', cold['data'] > 0 and warm['data'] == 0,
                    cold=cold['data'], warm=warm['data'])
        self.stop_servers()
        self.serve()
        again = self.asked('after all servers were killed')
        self.record('what is on the disk is there after a restart', again['data'] <= cold['data'] * 0.02,
                    cold=cold['data'], after=again['data'])

        old = set().union(*self.kept())
        self.join(4)
        first = self.asked('with a fourth machine')
        kept = self.kept()
        moved = len(kept[3] & old) / max(len(old), 1)
        rate = 1 - first['data'] / max(cold['data'], 1)
        self.record('a fourth machine takes about a quarter of the files', bool(old) and 0.1 <= moved <= 0.4,
                    files=len(old), share=round(moved, 3), each=[len(one) for one in kept])
        self.record('and most of the rest is still on a disk', rate >= 0.6, hit_rate=round(rate, 3), data=first['data'])
        second = self.asked('with a fourth machine, again')
        self.record('and then all is', cold['data'] > 0 and second['data'] == 0, data=second['data'])

        # Every second copy gets another byte in its middle and the others lose their end.
        hurt = 0
        for machine in self.machines:
            done = machine.python(r"""
import glob, os
paths = glob.glob('%s/*-*-*')
for at, path in enumerate(paths):
    size = os.path.getsize(path)
    with open(path, 'r+b') as file:
        if at % 2:
            file.truncate(size * 2 // 3)
        else:
            file.seek(size // 2)
            byte = file.read(1)
            file.seek(size // 2)
            file.write(bytes([byte[0] ^ 1]))
print(len(paths))
""" % KEPT)
            hurt += int(done.stdout)
        damaged = self.asked('with damage in every copy', hurt=hurt)
        healed = self.asked('after the damage')
        self.record('a damaged copy is read from the bucket again, once', hurt > 0 and damaged['data'] > 0
                    and healed['data'] == 0, hurt=hurt, data=damaged['data'], after=healed['data'])

        # A server is killed while it fills its disk.
        for machine in self.machines:
            machine.shell(f'rm -rf {KEPT}/*')
        with ThreadPoolExecutor(1) as pool:
            asking = pool.submit(self.questions, 'ask')
            time.sleep(4)
            self.stop_servers(self.machines[1:2])
            asking.result()
        self.serve(self.machines[1:2])
        self.asked('after a server was killed while it read')
        left = [machine.shell(f'ls {KEPT} | grep -c unfinished', check=False).stdout.strip() for machine in self.machines]
        self.record('it left nothing half done', left == ['0'] * len(self.machines), left=left)

    def settled(self):
        """Waits until the machines have done what follows a load, such as making small files one."""
        for _ in range(20):
            requests = self.counted(lambda: time.sleep(15))
            writes = sum(row[1] != 'GET' for machine in requests for row in machine)
            print(f'     {writes} writes to the bucket in 15 s', flush=True)
            if writes <= 3:
                return

    # Copies of files make room for the rows of queries

    def room(self):
        self.first.python(FILL, 'load', '45')
        self.first.python(FILL, 'read')
        time.sleep(1)
        watch = lambda stop: self.first.python(ROOM, stop, log='room.log')
        watch('/tmp/stop-room')
        time.sleep(1)
        said = [json.loads(self.first.python(SAVE, *arguments).stdout.splitlines()[-1]) if arguments[0] == 'save'
                else self.first.python(SAVE, *arguments).stdout for arguments in (
                    ('wide', 'nothing'), ('keyed', 'saved_wide'),
                    ('save', 'saved_wide', 'append', '0', '48000', '0', '1'),
                    ('save', 'saved_wide', 'merge', '0', '48000', '0', '2'))][2:]
        self.first.shell('touch /tmp/stop-room')
        time.sleep(1)
        seen = json.loads(next(row for row in self.first.log('room.log').splitlines() if row.startswith('[')))
        size = int(self.first.shell('df -B1 --output=size /small | tail -1').stdout)
        used, copies = max(seen, key=lambda one: one[0] - one[1])
        before = seen[0]
        self.record('a query has the room that copies of files took', all(one.get('rows') == 48_000 for one in said)
                    and used - copies > size - before[0] and copies < before[1], said=said, disk=size,
                    copies_before=before[1], free_before=size - before[0], most_rows_on_disk=used - copies, copies_then=copies)
        self.record('copies take no more than three quarters', max(one[1] for one in seen) * 4 <= size * 3,
                    most=max(one[1] for one in seen))
        # Another program fills the disk.
        filled = self.first.shell(f'dd if=/dev/zero of=/small/other bs=1M count={size * 8 // 10 >> 20} oflag=dsync '
                                  '&& rm /small/other', check=False, timeout=300)
        self.record('another program gets it too', filled.returncode == 0, said=filled.stderr[-200:])

    def run(self):
        steps = self.options.steps.split(',')
        if 'homes' in steps:
            self.more = {'NABEDRA_TEST_OLAP_PIECE_BYTES': '', 'NABEDRA_FILES': FILES}  # The tables are large enough to be divided.
        if 'room' in steps:
            assert steps == ['room'], 'the step room has a cluster of its own'
            self.more = {'NABEDRA_DATA_DIR': '/small/data', 'NABEDRA_TEMP_DIR': '/small/temp'}
            olap_machines.Machine.more = ('--tmpfs', f'/small:size={self.options.disk}')
        self.start()
        self.machines = [self.first]
        self.first.shell('touch /tmp/stop-queries /tmp/stop-watch')
        for step in steps:
            getattr(self, step)()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--binary', type=Path, default=ROOT / 'server/target/release/nabedra-db')
    parser.add_argument('--steps', default='accept')
    parser.add_argument('--counts', default='3,6,20', help='with how many machines the step accept measures')
    parser.add_argument('--scale', type=float, default=1, help='of the TPC-H data in the step homes')
    parser.add_argument('--disk', default='260m', help='of the one machine in the step room')
    parser.add_argument('--logs', type=Path, default=ROOT / 'target/testing-logs/olap-copies')
    parser.add_argument('--keep', action='store_true', help='leave the containers for a look')
    options = parser.parse_args()
    options.crashes = options.one_crashes = 0
    clean()
    journey = Copies(options, None)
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
