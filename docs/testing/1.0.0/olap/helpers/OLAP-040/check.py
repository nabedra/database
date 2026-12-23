#!/usr/bin/env python3
"""OLAP-040, "I add a machine with one command", observed in real containers.

Each machine is a container that holds only the program and its own access to a local S3 bucket. The
machines talk on one network and reach the bucket on another, so everything captured on the first one
went from machine to machine. What a new machine types is exactly what `invite` printed. A machine
did part of a query when the bucket saw it read a data file.

    check.py --binary B --other-version V --unchecking U --out DIR [--only a,b]

B is the server, V the same server with another version number, U the same server changed so that it
does not check whom it talks to (the negative control). run.sh builds the three.
"""
import argparse
import base64
import hashlib
import json
import os
import random
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import xml.etree.ElementTree
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[5]
STORE_IMAGE = 'rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774'
BASE_IMAGE = 'python:3.11-slim-trixie'
BUCKET = 't40bucket'
RUN = secrets.token_hex(3)
P = f't40-{RUN}-'
ROWS = 60_000
PARTITION = '256 KiB'
# The least memory the server's README asks for.
MEMORY = '4g'
# The processors of each machine, set by --machine-cpus. 2 is the usual size of a 4 GiB cloud
# machine; 0 sets no limit, and each machine then sees every processor of the host.
CPUS = '2'
DATA_FILE = re.compile(rf'^/{BUCKET}/[^?]*tables/[0-9a-f-]{{36}}/[^?]*\.parquet')
TOKEN = re.compile(r'nabedra-join-[0-9a-f]+')
SENTENCES = {
    '1': 'From one machine to 5, each with the two printed commands; each new one does part of a query within 30 s',
    '2': 'Every bad token, wrong address, missing bucket access and other version is refused within 10 s, '
         'with a reason and what to do, and leaves nothing behind',
    '3': '20 machines join at once with one reusable token while queries run, and no query fails',
    '4': 'A machine that leaves by command finishes or hands over its work, and no query fails',
    '5': 'A machine that restarts is back by itself without a token',
    '6': 'No token, key or bucket credential in a log, a list of processes or unencrypted between machines',
    '7': 'A removed machine that comes back is refused',
    'control': 'A build that does not check whom it talks to accepts an impostor and fails (2)',
}


def say(*parts):
    text = ' '.join(str(p) for p in parts)
    print(time.strftime('%H:%M:%S'), TOKEN.sub('nabedra-join-REDACTED', text), flush=True)


def sh(*command, input=None, check=True, timeout=180):
    done = subprocess.run(command, input=input, capture_output=True, text=True, errors='replace', timeout=timeout)
    if check and done.returncode:
        raise RuntimeError(f'{" ".join(command[:6])}: {done.returncode}: {done.stderr[-2000:]}{done.stdout[-500:]}')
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


class Result:
    """What was observed, sentence by sentence."""

    def __init__(self, out):
        self.out = out
        self.observed = {key: [] for key in SENTENCES}
        self.notes = []

    def see(self, sentence, name, ok, detail=None):
        self.observed[sentence].append(dict(name=name, ok=None if ok is None else bool(ok), detail=detail))
        say(f'[{sentence}]', {True: 'ok ', False: 'NOT', None: 'note'}[None if ok is None else bool(ok)],
            name, '' if detail is None else json.dumps(detail, default=str)[:900])
        self.save()

    def verdict(self, sentence):
        judged = [o['ok'] for o in self.observed[sentence] if o['ok'] is not None]
        return 'not run' if not judged else 'held' if all(judged) else 'FAILED'

    def save(self):
        text = json.dumps({'sentences': SENTENCES, 'verdicts': {k: self.verdict(k) for k in SENTENCES},
                           'observed': self.observed, 'run': self.notes}, indent=1, default=str)
        (self.out / 'results.json').write_text(TOKEN.sub('nabedra-join-REDACTED', text))


class Machine:
    def __init__(self, world, name, image='real', access='own', bucket_network=True, store=None, options=()):
        self.world, self.short, self.name = world, name, P + name
        self.sessions, self.cluster_ip, self.store_ip = [], None, None
        arguments = ['docker', 'run', '-d', '--init', '--name', self.name, '--hostname', name, '--label',
                     f't40.run={RUN}', '--network', world.cluster, '--memory', MEMORY,
                     '-e', 'NABEDRA_S3_FORCE_PATH_STYLE=true']
        if CPUS != '0' and '--cpus' not in options:
            arguments += ['--cpus', CPUS]
        if access != 'none':
            arguments += ['-e', 'AWS_EC2_METADATA_DISABLED=true']
        arguments += [*options, world.images[image], 'sleep', 'infinity']
        self.id = sh(*arguments).stdout.strip()
        with open(world.cap / 'ids', 'a') as ids:
            ids.write(self.id + '\n')
        if bucket_network:
            sh('docker', 'network', 'connect', world.store_network, self.name)
        self.addresses()
        key, secret = {'own': (world.key, world.secret), 'wrong-secret': (world.key, 'x' * 40),
                       'none': (None, None)}.get(access, access if isinstance(access, tuple) else (None, None))
        config = f'[default]\nregion = us-east-1\nendpoint_url = {store or world.store_url}\n'
        self.write('/root/.aws/config', config)
        if key:
            self.give_access(key, secret)
        world.machines.append(self)

    def give_access(self, key, secret):
        self.write('/root/.aws/credentials',
                   f'[default]\naws_access_key_id = {key}\naws_secret_access_key = {secret}\n')

    def write(self, path, content):
        sh('docker', 'exec', '-i', self.name, 'sh', '-c', 'mkdir -p "$(dirname "$0")" && cat > "$0"', path,
           input=content)

    def addresses(self):
        networks = json.loads(sh('docker', 'inspect', '-f', '{{json .NetworkSettings.Networks}}', self.name).stdout)
        self.cluster_ip = networks.get(self.world.cluster, {}).get('IPAddress')
        self.store_ip = networks.get(self.world.store_network, {}).get('IPAddress')

    def run(self, line, timeout=120, check=False):
        """One line typed in the machine's directory."""
        return sh('docker', 'exec', '-i', self.name, 'bash', input=line + '\n', check=check, timeout=timeout)

    def session(self):
        session = Session(self)
        self.sessions.append(session)
        return session

    def serve(self):
        session = self.sessions[-1] if self.sessions and self.sessions[-1].alive() else self.session()
        session.type('nabedra database serve')
        return session

    def processes(self):
        lines = sh('docker', 'top', self.name, '-eo', 'pid,args').stdout.splitlines()[1:]
        return [(int(line.split(None, 1)[0]), line.split(None, 1)[1]) for line in lines]

    def nabedra_processes(self):
        return [pid for pid, args in self.processes() if 'nabedra' in args]

    def signal(self, name):
        pids = self.nabedra_processes()
        if pids:
            self.world.observer('sh', '-c', f'kill -{name} ' + ' '.join(map(str, pids)), check=False)
        wait_for(f'{self.short} stops', lambda: not self.nabedra_processes(), 60)

    def copy_out(self, path):
        with tempfile.TemporaryDirectory() as trial:
            done = sh('docker', 'cp', f'{self.name}:{path}', f'{trial}/file', check=False)
            return Path(trial, 'file').read_bytes() if done.returncode == 0 else None

    def listed(self):
        """What `machines --json` on this machine says."""
        done = self.run('nabedra database machines --json', timeout=60)
        try:
            return json.loads(done.stdout)['machines']
        except (ValueError, KeyError):
            return []

    def states(self):
        return {m['address']: m['state'] for m in self.listed()}

    @property
    def address(self):
        return f'{self.cluster_ip}:8000'

    def healthy(self):
        done = sh('docker', 'exec', self.name, 'python3', '-c',
                  'import urllib.request as u; print(u.urlopen("http://127.0.0.1:8000/health/ready",timeout=2).status)',
                  check=False, timeout=30)
        return done.stdout.strip() == '200'

    def output(self):
        return ''.join(text for session in self.sessions for _, text in session.lines)


class Session:
    """A shell on a machine that lines are typed into."""

    def __init__(self, machine):
        self.machine, self.lines = machine, []
        self.process = subprocess.Popen(['docker', 'exec', '-i', machine.name, 'bash'], stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                        errors='replace', bufsize=1)
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        for line in self.process.stdout:
            self.lines.append((time.time(), line))

    def alive(self):
        return self.process.poll() is None

    def type(self, text):
        self.process.stdin.write(text.rstrip('\n') + '\n')
        self.process.stdin.flush()

    def text(self, since=0):
        return ''.join(text for at, text in self.lines if at >= since)

    def wait_text(self, what, timeout, since=0):
        wait_for(f'{self.machine.short} says {what!r}', lambda: what in self.text(since), timeout)


class Load:
    """A client on one machine that asks questions without a pause."""

    def __init__(self, client, table, rows, threads, pause):
        self.client, self.results, self.stop_file = client, [], f'/tmp/stop-{secrets.token_hex(3)}'
        self.process = subprocess.Popen(
            ['docker', 'exec', client, 'python3', '/tmp/client.py', 'run', table, str(rows), str(threads),
             str(pause), self.stop_file], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.raw = []
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        for line in self.process.stdout:
            try:
                self.results.append(json.loads(line))
            except ValueError:
                self.raw.append(line)

    def stop(self):
        sh('docker', 'exec', self.client, 'touch', self.stop_file, check=False)
        try:
            self.process.wait(90)
        except subprocess.TimeoutExpired:
            self.process.kill()
        self.reader.join(10)

    def between(self, start, end):
        """The questions that ran at any time between the two."""
        seen = [r for r in list(self.results) if r['e'] >= start and r['s'] <= end]
        failed = [r for r in seen if r['error']]
        return dict(queries=len(seen), failed=len(failed),
                    slowest_s=round(max((r['e'] - r['s'] for r in seen), default=0), 2),
                    errors=sorted({r['error'] for r in failed})[:4])


class World:
    def __init__(self, arguments):
        self.out = Path(arguments.out).resolve()
        (self.out / 'logs').mkdir(parents=True, exist_ok=True)
        self.result = Result(self.out)
        self.arguments = arguments
        self.work = Path(tempfile.mkdtemp(prefix=P))
        self.cap = self.work / 'cap'
        self.cap.mkdir()
        (self.cap / 'ids').write_text('')
        self.cluster, self.store_network = P + 'a-cluster', P + 'z-bucket'
        self.bridges = (f't40c{RUN}', f't40s{RUN}')
        self.key, self.secret = 'T40K' + secrets.token_hex(8).upper(), secrets.token_urlsafe(30)
        self.machines, self.images, self.clients = [], {}, []
        self.reads, self.writes = {}, {}
        self.tokens, self.outputs, self.keys = [], [], {}
        self.not_a_machine = None

    # --- setup -------------------------------------------------------------------------------

    def observer(self, *command, input=None, check=True, timeout=180):
        interactive = ['-i'] if input is not None else []
        return sh('docker', 'exec', *interactive, P + 'observer', *command, input=input, check=check, timeout=timeout)

    def build_images(self):
        for name, binary in (('real', self.arguments.binary), ('other', self.arguments.other_version),
                             ('unchecking', self.arguments.unchecking)):
            context = self.work / name
            shutil.copytree(ROOT / 'orm' / 'python', context / 'orm',
                            ignore=shutil.ignore_patterns('.venv', '__pycache__', '*.egg-info', 'build', 'tests'))
            shutil.copy(binary, context / 'nabedra-db')
            (context / 'nabedra-db').chmod(0o755)
            (context / 'Dockerfile').write_text(
                f'FROM {BASE_IMAGE}\nCOPY orm /tmp/orm\nRUN pip install --no-cache-dir /tmp/orm && rm -rf /tmp/orm\n'
                'COPY nabedra-db /usr/local/bin/nabedra-db\nENV PYTHONDONTWRITEBYTECODE=1\nWORKDIR /data\n')
            self.images[name] = f'{P}{name}'
            sh('docker', 'build', '-q', '-t', self.images[name], str(context), timeout=900)
        tools = self.work / 'tools'
        tools.mkdir()
        (tools / 'Dockerfile').write_text(
            f'FROM {BASE_IMAGE}\nRUN apt-get update && apt-get install -y --no-install-recommends tcpdump curl\n')
        self.images['tools'] = P + 'tools'
        sh('docker', 'build', '-q', '-t', self.images['tools'], str(tools), timeout=900)

    def start(self):
        self.build_images()
        self.versions = {name: sh('docker', 'run', '--rm', self.images[name], 'nabedra-db', '--version').stdout.strip()
                         for name in ('real', 'other', 'unchecking')}
        say('versions', self.versions)
        binaries = dict(real=self.arguments.binary, other=self.arguments.other_version,
                        unchecking=self.arguments.unchecking)
        self.result.notes.append(dict(versions=self.versions, sha256={
            name: hashlib.sha256(Path(path).read_bytes()).hexdigest() for name, path in binaries.items()},
            docker=sh('docker', 'version', '-f', '{{.Server.Version}}').stdout.strip(),
            processors=os.cpu_count()))
        for attempt in range(20):
            self.subnet = f'10.{200 + random.randrange(40)}.{random.randrange(250)}'
            made = sh('docker', 'network', 'create', '--subnet', self.subnet + '.0/24', '--label', f't40.run={RUN}',
                      '-o', f'com.docker.network.bridge.name={self.bridges[0]}', self.cluster, check=False)
            if made.returncode == 0:
                break
        else:
            raise RuntimeError('no free subnet: ' + made.stderr)
        sh('docker', 'network', 'create', '--internal', '--label', f't40.run={RUN}',
           '-o', f'com.docker.network.bridge.name={self.bridges[1]}', self.store_network)
        sh('docker', 'run', '-d', '--name', P + 'store', '--label', f't40.run={RUN}', '--network', self.store_network,
           '--user', '0', '--tmpfs', '/data:size=2g', '-e', 'RUSTFS_ADDRESS=0.0.0.0:9000',
           '-e', 'RUSTFS_CONSOLE_ENABLE=false', '-e', 'RUSTFS_REGION=us-east-1',
           '-e', f'RUSTFS_ACCESS_KEY={self.key}', '-e', f'RUSTFS_SECRET_KEY={self.secret}', STORE_IMAGE)
        store = sh('docker', 'inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}',
                   P + 'store').stdout.strip()
        self.store_url = f'http://{store}:9000'
        sh('docker', 'run', '-d', '--name', P + 'observer', '--label', f't40.run={RUN}', '--pid', 'host',
           '--network', 'host', '--privileged', '--cgroupns', 'host', '-v', f'{self.cap}:/cap',
           self.images['tools'], 'sleep', 'infinity')
        sh('docker', 'cp', str(HERE / 'observer.py'), f'{P}observer:/observer.py')
        wait_for('the bucket', lambda: self.s3('PUT', f'/{BUCKET}', check=False)[0] == '200', 60)
        sh('docker', 'exec', '-d', P + 'observer', 'sh', '-c',
           f'exec tcpdump -i {self.bridges[0]} -s 0 -U -Z root -w /cap/cluster.pcap 2>/cap/tcpdump.err')
        self.trace = subprocess.Popen(
            ['docker', 'exec', P + 'observer', 'tcpdump', '-i', self.bridges[1], '-nn', '-tt', '-l', '-A', '-s', '700',
             '-Z', 'root', f'tcp and dst port 9000 and dst host {store}'],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors='replace')
        threading.Thread(target=self._trace, daemon=True).start()
        sh('docker', 'exec', '-d', P + 'observer', 'python3', '/observer.py', 'scan', '/cap/processes.jsonl',
           '/cap/ids')
        time.sleep(1)

    def _trace(self):
        header = re.compile(r'^(\d+\.\d+) IP (\d+\.\d+\.\d+\.\d+)\.\d+ > ')
        request = re.compile(rf'(GET|PUT|POST|DELETE|HEAD) (/{BUCKET}[^ ]*) HTTP/1\.1')
        at, source = 0.0, None
        for line in self.trace.stdout:
            found = header.match(line)
            if found:
                at, source = float(found[1]), found[2]
                continue
            found = request.search(line)
            if not found:
                continue
            method, path = found[1], found[2]
            if method == 'GET' and DATA_FILE.match(path):
                self.reads.setdefault(source, []).append((at, path))
            elif method in ('PUT', 'POST', 'DELETE'):
                self.writes.setdefault(source, []).append((at, method, path.split('?')[0]))

    def data_reads(self, machine, since, until=None):
        return [r for r in list(self.reads.get(machine.store_ip, []))
                if r[0] >= since and (until is None or r[0] <= until)]

    # --- the bucket --------------------------------------------------------------------------

    def s3(self, method, path, body=None, check=True, user=None):
        command = ['curl', '-s', '--max-time', '20', '--aws-sigv4', 'aws:amz:us-east-1:s3', '--user',
                   user or f'{self.key}:{self.secret}', '-X', method, '-w', '\n%{http_code}',
                   self.store_url + path]
        if body is not None:
            command += ['--data-binary', body]
        done = self.observer(*command, check=check)
        content, _, status = done.stdout.rpartition('\n')
        return status, content

    def objects(self):
        keys, after = {}, ''
        space = '{http://s3.amazonaws.com/doc/2006-03-01/}'
        while True:
            _, content = self.s3('GET', f'/{BUCKET}?list-type=2&max-keys=1000' + after)
            root = xml.etree.ElementTree.fromstring(content)
            for entry in root.iter(space + 'Contents'):
                keys[entry.findtext(space + 'Key')] = entry.findtext(space + 'ETag')
            token = root.findtext(space + 'NextContinuationToken')
            if not token:
                return keys
            after = '&continuation-token=' + token.replace('+', '%2B').replace('/', '%2F').replace('=', '%3D')

    def members(self, prefix='db'):
        status, content = self.s3('GET', f'/{BUCKET}/{prefix}/cluster/machines.json')
        return content

    def user(self, name, policy=None, document=None):
        """A user of the bucket with less than full access."""
        password = secrets.token_urlsafe(24)
        admin = '/rustfs/admin/v3'
        if document:
            status, content = self.s3('PUT', f'{admin}/add-canned-policy?name={policy}', json.dumps(document))
            assert status == '200', (status, content)
        status, content = self.s3('PUT', f'{admin}/add-user?accessKey={name}',
                                  json.dumps({'secretKey': password, 'status': 'enabled'}))
        assert status == '200', (status, content)
        status, content = self.s3('PUT', f'{admin}/set-user-or-group-policy?policyName={policy}'
                                         f'&userOrGroup={name}&isGroup=false')
        assert status == '200', (status, content)
        return name, password

    # --- machines ----------------------------------------------------------------------------

    def invite(self, machine, *flags):
        line = ' '.join(['nabedra database invite', *flags])
        done = machine.run(line, timeout=90)
        self.outputs.append((f'{machine.short}: invite (stderr)', done.stderr))
        if done.returncode:
            raise RuntimeError(f'invite on {machine.short}: {done.stderr}')
        lines = done.stdout.strip('\n').split('\n')
        token = TOKEN.search(done.stdout)[0]
        name = re.search(r'--revoke (\S+)', done.stderr)
        self.tokens.append(token)
        return dict(printed=done.stdout, lines=lines, token=token, name=name and name[1], said=done.stderr,
                    at=time.time())

    def client(self, machine, name):
        client = f'{P}client-{name}'
        sh('docker', 'rm', '-f', client, check=False)
        sh('docker', 'run', '-d', '--name', client, '--label', f't40.run={RUN}', '--network',
           f'container:{machine.name}', self.images['real'], 'sleep', 'infinity')
        sh('docker', 'cp', str(HERE / 'client.py'), f'{client}:/tmp/client.py')
        auth = json.loads(machine.copy_out('/data/nabedra-database.auth.json'))
        sh('docker', 'exec', '-i', client, 'sh', '-c', 'cat > /tmp/token', input=auth['data_token'])
        self.clients.append(client)
        return client

    def ask(self, client, *arguments, input=None, timeout=600):
        done = sh('docker', 'exec', '-i', client, 'python3', '/tmp/client.py', *map(str, arguments),
                  input=input or '', timeout=timeout)
        return [json.loads(line) for line in done.stdout.splitlines() if line.startswith('{')]

    def remember_key(self, machine):
        key = machine.copy_out('/data/nabedra-database.key')
        if key:
            self.keys[machine.short + '-' + hashlib.sha256(key).hexdigest()[:6]] = key
        return key

    def works(self, watcher, machines, timeout):
        def ready():
            states = watcher.states()
            return all(states.get(m.address) == 'works' for m in machines) and states
        return wait_for(f'{[m.short for m in machines]} work', ready, timeout, step=0.5)

    def join(self, inviter, name, limit=60, **options):
        """A new machine types exactly what invite printed on `inviter`."""
        printed = self.invite(inviter)
        machine = Machine(self, name, **options)
        session = machine.session()
        start = time.time()
        session.type(printed['printed'])
        record = dict(machine=name, invited_by=inviter.short, lines=len(printed['lines']),
                      second_line=printed['lines'][-1])
        try:
            session.wait_text('is now part of the database', limit, start)
            record['joined_s'] = round(next(at for at, t in session.lines if 'is now part' in t) - start, 2)
            read = wait_for(f'{name} reads a data file', lambda: self.data_reads(machine, start), limit, 0.05)
            record['did_part_of_a_query_s'] = round(read[0][0] - start, 2)
            self.works(inviter, [machine], limit)
            record['listed_as_working_s'] = round(time.time() - start, 2)
        except TimeoutError as failure:
            record['problem'] = f'{failure}; the machine said: {session.text()[-800:]}'
        self.remember_key(machine)
        return machine, record, printed

    def until_answered(self, client, timeout):
        """Seconds until a query through `client` is answered, and what was said until then."""
        start, errors = time.time(), []
        while True:
            answer = self.ask(client, 'once', 'events', ROWS)[0]
            if not answer['error']:
                return round(time.time() - start, 2), sorted(set(errors))[:4]
            errors.append(answer['error'][:200])
            if time.time() - start > timeout:
                raise TimeoutError(f'no query answered within {timeout} s: {errors[-1]}')
            time.sleep(0.5)

    def takes_part(self, machine, asker, since, number, timeout=90):
        """Asks about a table made after the restart until `machine` has read a data file."""
        client = self.client(asker, 'fresh')
        record = {}
        record['a_query_is_answered_after_s'], record['errors_until_then'] = self.until_answered(client, timeout)
        for attempt in range(10):
            name = f'fresh{number}_{attempt}'
            try:
                self.ask(client, 'load', name, 30_000)
                break
            except RuntimeError as failure:
                record.setdefault('new_table_failed', []).append(str(failure).strip().splitlines()[-1][:200])
                time.sleep(3)
        load = Load(client, name, 30_000, 2, 0.05)
        try:
            read = wait_for(f'{machine.short} reads', lambda: self.data_reads(machine, since), timeout, 0.05)
            record['first_data_read_after_serve_s'] = round(read[0][0] - since, 2)
        except TimeoutError:
            record['first_data_read_after_serve_s'] = None
        finally:
            load.stop()
        record['reads_by_machine'] = {x.short: len(self.data_reads(x, since)) for x in self.machines
                                      if x.store_ip and x.short in ('m1', 'm2', 'm3', 'm4', 'm5')}
        return record

    def close(self):
        for machine in self.machines:
            text = machine.output()
            if text:
                (self.out / 'logs' / f'{machine.short}.log').write_text(TOKEN.sub('nabedra-join-REDACTED', text))
        for name, text in (('tcpdump', self.cap / 'tcpdump.err'),):
            if text.exists():
                say(name, text.read_text()[-400:])
        ids = sh('docker', 'ps', '-aq', '--filter', f'label=t40.run={RUN}', check=False).stdout.split()
        if ids:
            sh('docker', 'rm', '-f', *ids, check=False, timeout=600)
        for network in (self.cluster, self.store_network):
            sh('docker', 'network', 'rm', network, check=False)
        for image in self.images.values():
            sh('docker', 'rmi', '-f', image, check=False)
        shutil.rmtree(self.work, ignore_errors=True)


# --- the scenario --------------------------------------------------------------------------------

def first_machine(w):
    first = Machine(w, 'm1')
    first.run(f'nabedra database init --storage s3://{BUCKET}/db', check=True)
    # A fixture, not part of joining: small partitions, so a small table has many of them.
    first.run('python3 -c \'import json; p="nabedra-database.json"; c=json.load(open(p)); '
              f'c["worker"]["partition_size"]=c["worker"]["execution"]["partition_size"]="{PARTITION}"; '
              'json.dump(c, open(p,"w"))\'', check=True)
    session = first.serve()
    session.wait_text('nabedra.serve.launched', 90)
    wait_for('the first machine is ready', first.healthy, 90)
    w.remember_key(first)
    client = w.client(first, 'load')
    loaded = w.ask(client, 'load', 'events', ROWS)
    files = sum(1 for key in w.objects() if key.endswith('.parquet'))
    say('loaded', loaded, 'data files', files)
    w.result.see('1', 'a database of one machine with a table', True, dict(rows=ROWS, data_files=files))
    return first, client


def sentence1(w, m):
    inviter = m['m1']
    for name in ('m2', 'm3', 'm4', 'm5'):
        # Each token comes from the machine that joined before: no machine is special.
        options = dict(options=('--cpus', '1', '--memory', '5g')) if name == 'm3' else {}
        machine, record, _ = w.join(inviter, name, **options)
        m[name] = machine
        took = record.get('did_part_of_a_query_s')
        w.result.see('1', f'{name} joins with the two printed lines and does part of a query within 30 s',
                     record['lines'] == 2 and took is not None and took <= 30, record)
        inviter = machine
    listed = m['m1'].listed()
    w.result.see('1', 'five machines are listed, all working',
                 len(listed) == 5 and all(x['state'] == 'works' for x in listed), listed)
    mine = next((x for x in listed if x['address'] == m['m3'].address), {})
    w.result.see('1', 'the machine with other limits (1 CPU, 5 GiB) measured itself', None,
                 {k: mine.get(k) for k in ('threads', 'memory_bytes')})


def leftovers(w, machine, before):
    """What a refused join left in the bucket and on the machine."""
    after = w.snapshot(machine)
    writes = [(method, path) for at, method, path in list(w.writes.get(machine.store_ip, []))
              if at >= before['at']]
    found = {}
    if after['members'] != before['members']:
        found['list_of_machines_changed'] = True
    # A refused machine may try one write that cannot succeed, to learn whether it may write.
    if any(not (method == 'PUT' and path.endswith('cluster/machines.json')) for method, path in writes):
        found['writes_to_the_bucket'] = writes
    for name in ('files', 'processes', 'listening'):
        new = sorted(set(after[name]) - set(before[name]))
        if name == 'files':
            # A directory counts as changed once a file in it came and went again.
            new = [x for x in new if not (x.startswith('C ') and sh(
                'docker', 'exec', machine.name, 'test', '-d', x[2:], check=False).returncode == 0)]
        if new:
            found[name] = new
    return found


def snapshot(w, machine):
    changes = sh('docker', 'diff', machine.name).stdout.splitlines()
    processes = [args for _, args in machine.processes()]
    pid = sh('docker', 'inspect', '-f', '{{.State.Pid}}', machine.name).stdout.strip()
    listening = []
    for table, state in (('tcp', '0A'), ('tcp6', '0A'), ('udp', '07'), ('udp6', '07')):
        for line in w.observer('cat', f'/proc/{pid}/net/{table}', check=False).stdout.splitlines()[1:]:
            fields = line.split()
            port = int(fields[1].rpartition(':')[2], 16)
            if fields[3] == state and not fields[1].startswith('0B00007F') and port == 8000:
                listening.append(f'{table}:{port}')
    return dict(at=time.time(), members=w.members(), files=changes, processes=processes, listening=listening)


def refuse(w, label, line, image='real', machine_options=None, expect_reason=None, machine=None):
    """Types one join line on a new machine and records the refusal."""
    machine = machine or Machine(w, f'r{len(w.machines)}', image=image, **(machine_options or {}))
    before = w.snapshot(machine)
    start = time.time()
    done = machine.run(line, timeout=120)
    seconds = round(time.time() - start, 2)
    time.sleep(0.5)
    left = leftovers(w, machine, before)
    message = TOKEN.sub('nabedra-join-REDACTED', (done.stderr + done.stdout).strip())
    w.outputs.append((f'{machine.short}: join {label}', done.stderr + done.stdout))
    refused = done.returncode != 0 and 'is now part of' not in done.stdout
    w.result.see('2', f'refused: {label}', refused and seconds <= 10 and not left,
                 dict(seconds=seconds, exit=done.returncode, message=message, left_behind=left))
    if not refused and machine.address not in {x.address for x in w.machines if x is not machine}:
        inviter = w.machines[0]
        for entry in [x for x in inviter.listed() if x['address'] == machine.address]:
            out = inviter.run(f'nabedra database leave --machine {entry["id"]}', timeout=600)
            w.outputs.append(('leave --machine', out.stderr + out.stdout))
    return machine


def with_address(line, address):
    return re.sub(r'database join \S+ ', f'database join {address} ', line)


def with_token(line, token):
    return TOKEN.sub(token, line)


def altered(token, change):
    """A token with its secret or fingerprint changed and its checksum made right again."""
    body = bytearray.fromhex(token.removeprefix('nabedra-join-'))[:-4]
    change(body)
    return 'nabedra-join-' + (bytes(body) + hashlib.sha256(body).digest()[:4]).hex()


def sentence2(w, m, used):
    inviter = m['m1']
    until = time.strftime('%Y-%m-%dT%H:%MZ', time.gmtime(time.time() + 86_400))
    good = w.invite(inviter, '--reusable', '--until', until)
    line = good['lines'][0]

    refuse(w, 'a used token', used['lines'][0])

    soon = w.invite(inviter, '--reusable', '--until',
                    time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(time.time() + 20)))
    w.expiring_soon = soon
    revoked = w.invite(inviter, '--reusable', '--until', until)
    single = w.invite(inviter)
    for label, token in (('a revoked reusable token', revoked), ('a revoked one-time token', single)):
        done = inviter.run(f'nabedra database invite --revoke {token["name"]}')
        w.outputs.append(('revoke', done.stderr + done.stdout))
        refuse(w, label, token['lines'][0])

    token = good['token']
    position = len(token) - 40
    flipped = token[:position] + ('0' if token[position] != '0' else '1') + token[position + 1:]
    refuse(w, 'a token with one character changed', with_token(line, flipped))
    refuse(w, 'a token cut off', with_token(line, token[:-6]))
    refuse(w, 'a token with another secret and a right checksum',
           with_token(line, altered(token, lambda body: body.__setitem__(0, body[0] ^ 1))))
    refuse(w, 'a token with another fingerprint and a right checksum',
           with_token(line, altered(token, lambda body: body.__setitem__(40, body[40] ^ 1))))

    other = sh('docker', 'run', '-d', '--name', P + 'notnabedra', '--label', f't40.run={RUN}', '--network',
               w.cluster, BASE_IMAGE, 'python3', '-m', 'http.server', '8000')
    assert other.returncode == 0
    web = sh('docker', 'inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}',
             P + 'notnabedra').stdout.strip()
    w.not_a_machine = web
    for label, address in (
            ('wrong address: nothing there', f'{w.subnet}.250:8000'),
            ('wrong address: a name that does not exist', 'no-such-machine.invalid:8000'),
            ('wrong address: the right host, another port', f'{inviter.cluster_ip}:8001'),
            ('wrong address: another program', f'{web}:8000'),
            ('wrong address: another machine of the database', m['m2'].address),
            ('wrong address: packets are dropped', '10.255.255.1:8000'),
            ('wrong address: no port', inviter.cluster_ip)):
        refuse(w, label, with_address(line, address))

    reader = w.user('t40reader', 'readonly')
    elsewhere = w.user('t40elsewhere', 't40elsewhere', {'Version': '2012-10-17', 'Statement': [
        {'Effect': 'Allow', 'Action': ['s3:*'], 'Resource': [f'arn:aws:s3:::{BUCKET}/elsewhere/*']}]})
    refuse(w, 'no credentials for the bucket', line, machine_options=dict(access='none'))
    denied = refuse(w, 'wrong credentials for the bucket', line, machine_options=dict(access='wrong-secret'))
    refuse(w, 'no network to the bucket', line, machine_options=dict(bucket_network=False))
    refuse(w, 'the bucket drops every packet', line, machine_options=dict(store='http://10.255.255.1:9000'))
    readonly = refuse(w, 'may only read the bucket', line, machine_options=dict(access=reader))
    refuse(w, 'may use only another part of the bucket', line, machine_options=dict(access=elsewhere))
    old = refuse(w, 'another version', line, image='other')

    time.sleep(max(0, soon['at'] + 30 - time.time()))
    refuse(w, 'an expired token (--until passed)', soon['lines'][0])

    # A one-time token that failed for a reason on the new machine must still work once it is fixed.
    once = w.invite(inviter)
    again = refuse(w, 'wrong credentials, then the same one-time token', once['lines'][0],
                   machine_options=dict(access='wrong-secret'))
    again.give_access(w.key, w.secret)
    done = again.run(once['lines'][0])
    w.result.see('2', 'after the access is fixed, "use the same two lines again" works', None,
                 dict(exit=done.returncode, said=(done.stderr + done.stdout).strip()[:300]))
    if done.returncode == 0:
        w.remember_key(again)
        out = inviter.run(f'nabedra database leave --machine {machine_id(inviter, again)}', timeout=1000)
        w.outputs.append(('leave --machine', out.stderr + out.stdout))

    # Less than full access that joining does not look at. An observation, not part of the record.
    partial = w.user('t40nodelete', 't40nodelete', {'Version': '2012-10-17', 'Statement': [
        {'Effect': 'Allow', 'Action': ['s3:GetObject', 's3:PutObject'], 'Resource': [f'arn:aws:s3:::{BUCKET}/*']}]})
    token = w.invite(inviter)
    machine = Machine(w, 'partial', access=partial)
    done = machine.run(token['lines'][0])
    w.result.see('2', 'a role without list and delete (observation)', None,
                 dict(exit=done.returncode, said=(done.stderr + done.stdout).strip()[:300]))
    if done.returncode == 0:
        w.remember_key(machine)
        out = inviter.run(f'nabedra database leave --machine {machine_id(inviter, machine)}', timeout=1000)
        w.outputs.append(('leave --machine', out.stderr + out.stdout))
        w.result.see('2', 'taking out a machine that joined and was never started (observation)', None,
                     dict(exit=out.returncode, said=(out.stderr + out.stdout).strip()[-400:],
                          still_listed=any(x['address'] == machine.address for x in inviter.listed())))
    w.result.see('2', 'the five machines are still the only ones', None, len(inviter.listed()))


def machine_id(watcher, machine, address=None):
    return next(x['id'] for x in watcher.listed() if x['address'] == (address or machine.address))


def restart(w, label, machine, watcher, how, number):
    if how == 'ctrl-c':
        machine.signal('INT')
    elif how == 'kill -9':
        machine.signal('KILL')
    elif how == 'the machine reboots':
        sh('docker', 'restart', '-t', '10', machine.name)
        machine.addresses()
    elif how == 'kill -9 and a new IP address':
        machine.signal('KILL')
        sh('docker', 'network', 'disconnect', w.cluster, machine.name)
        sh('docker', 'network', 'connect', '--ip', f'{w.subnet}.{200 + number}', w.cluster, machine.name)
        machine.addresses()
    start = time.time()
    session = machine.serve()
    record = dict(how=how)
    try:
        session.wait_text('nabedra.serve.launched', 120, start)
        record['listening_s'] = round(time.time() - start, 2)
        w.works(watcher, [machine], 120)
        record.update(w.takes_part(machine, watcher, start, number))
    except (TimeoutError, RuntimeError) as failure:
        record['problem'] = str(failure).strip()[-600:]
    record['said'] = session.text(start)[-900:]
    w.result.see('5', label, 'problem' not in record and record.get('first_data_read_after_serve_s') is not None,
                 record)


def sentence5(w, m):
    restart(w, 'Ctrl-C, then serve', m['m4'], m['m1'], 'ctrl-c', 1)
    restart(w, 'kill -9, then serve', m['m2'], m['m1'], 'kill -9', 2)
    restart(w, 'the machine reboots, then serve', m['m4'], m['m1'], 'the machine reboots', 3)
    restart(w, 'the first machine after kill -9', m['m1'], m['m2'], 'kill -9', 4)
    restart(w, 'kill -9 and another address', m['m5'], m['m1'], 'kill -9 and a new IP address', 5)
    everyone = [m[n] for n in ('m1', 'm2', 'm3', 'm4', 'm5')]
    for machine in everyone:
        machine.signal('KILL')
    start = time.time()
    for machine in everyone:
        machine.serve()
    record = {}
    try:
        for machine in everyone:
            machine.sessions[-1].wait_text('nabedra.serve.launched', 180, start)
        record['all_five_listening_s'] = round(time.time() - start, 2)
        client = w.client(m['m1'], 'after')
        _, record['errors_until_answered'] = w.until_answered(client, 180)
        record['a_query_is_answered_after_s'] = round(time.time() - start, 2)
        w.works(m['m1'], everyone, 180)
        since = time.time()
        load = Load(client, 'events', ROWS, 2, 0.05)
        time.sleep(15)
        load.stop()
        record['queries_after'] = load.between(since, time.time())
        record['listed'] = m['m1'].states()
    except (TimeoutError, RuntimeError) as failure:
        record['problem'] = str(failure).strip()[-600:]
    record['said'] = {x.short: x.sessions[-1].text(start)[-500:] for x in everyone}
    w.result.see('5', 'all five killed at once, then all served again',
                 'problem' not in record and record['queries_after']['queries'] > 0, record)


def cpu_used(machine):
    text = sh('docker', 'exec', machine.name, 'cat', '/sys/fs/cgroup/cpu.stat').stdout
    return int(re.search(r'usage_usec (\d+)', text)[1]) / 1e6


def leave(w, leaving, stays, label):
    """A machine with queries of its own and accepted requests leaves while others ask."""
    other = Load(w.client(stays, 'other'), 'events', ROWS, 2, 0.1)
    own_client = w.client(leaving, 'own')
    poller = w.client(stays, 'poll')
    own = Load(own_client, 'events', ROWS, 3, 0.0)
    try:
        wait_for(f'{leaving.short} answers its own client', lambda: any(not r['error'] for r in list(own.results)), 90)
        time.sleep(3)
        accepted = w.ask(own_client, 'submit', 'events', 40)
        receipts = [a for a in accepted if 'run_id' in a]
        pending = w.ask(poller, 'poll', ROWS, 0, input=''.join(json.dumps(r) + '\n' for r in receipts))
        used, at = cpu_used(leaving), time.time()
        time.sleep(1)
        busy = (cpu_used(leaving) - used) / (time.time() - at)
        identity = machine_id(stays, leaving)
        time.sleep(10)
        start = time.time()
        before_leave = dict(others=other.between(start - 10, start), its_own=own.between(start - 10, start))
        try:
            done = leaving.run('nabedra database leave', timeout=300)
        except subprocess.TimeoutExpired:
            w.result.see('4', f'{label}: it left by the command', False, dict(
                problem='nabedra database leave had not ended after 300 s', listed=stays.states(),
                queries_on_the_others=other.between(start - 1, time.time()),
                its_own_queries=own.between(start - 1, time.time())))
            leaving.signal('KILL')
            return
        end = time.time()
        w.outputs.append((f'{leaving.short}: leave', done.stderr + done.stdout))
        time.sleep(8)
    finally:
        own.stop()
        other.stop()
    followed = w.ask(poller, 'poll', ROWS, 90, input=''.join(json.dumps(r) + '\n' for r in receipts))
    ran = [r for r in own.results if r['s'] < start < r['e']]
    later = [r for r in own.results if r['s'] >= start]
    record = dict(
        leave_s=round(end - start, 2), the_same_load_in_the_10s_before=before_leave, exit=done.returncode, said=(done.stderr + done.stdout).strip(),
        work_when_it_was_told=dict(
            own_queries_running=len(ran), accepted_requests=len(receipts),
            not_finished=sum(p['state'] in ('queued', 'running', 'committing', 'reconciling') for p in pending),
            processors_used=round(busy, 2), data_files_read_in_the_5s_before=len(w.data_reads(leaving, start - 5, start))),
        queries_on_the_others=other.between(start - 1, end + 8),
        own_queries_running_when_told=dict(count=len(ran), failed=sum(bool(r['error']) for r in ran),
                                           errors=sorted({r['error'] for r in ran if r['error']})[:4],
                                           slowest_s=round(max((r['e'] - r['s'] for r in ran), default=0), 2)),
        own_queries_sent_to_it_afterwards=dict(count=len(later), failed=sum(bool(r['error']) for r in later),
                                               errors=sorted({r['error'] for r in later if r['error']})[:4]),
        accepted_requests_ended=dict(
            count=len(followed), succeeded_with_the_right_answer=sum(bool(f.get('right')) for f in followed),
            otherwise=[f for f in followed if not f.get('right')][:4]),
        not_accepted=[a for a in accepted if 'run_id' not in a][:4],
        listed_afterwards=any(x['id'] == identity for x in stays.listed()),
        processes_left=[a for _, a in leaving.processes() if 'nabedra' in a])
    work = record['work_when_it_was_told']
    w.result.see('4', f'{label}: it had work when it was told to leave',
                 work['own_queries_running'] > 0 or work['not_finished'] > 0, work)
    w.result.see('4', f'{label}: it left by the command',
                 done.returncode == 0 and not record['listed_afterwards'] and not record['processes_left'], record)
    w.result.see('4', f'{label}: no query failed on the other machines',
                 record['queries_on_the_others']['failed'] == 0 and record['queries_on_the_others']['queries'] > 0,
                 record['queries_on_the_others'])
    w.result.see('4', f'{label}: no query that it was answering failed',
                 record['own_queries_running_when_told']['failed'] == 0, record['own_queries_running_when_told'])
    w.result.see('4', f'{label}: what it had accepted was finished',
                 len(followed) == len(receipts) > 0
                 and record['accepted_requests_ended']['succeeded_with_the_right_answer'] == len(receipts),
                 record['accepted_requests_ended'])
    w.result.see('4', f'{label}: queries sent to it after the command (observation)', None,
                 record['own_queries_sent_to_it_afterwards'])


def comes_back(w, label, machine, watcher, wait=60):
    """A removed machine runs serve again. Refused means: it says so, stops, and is not listed."""
    count = len(watcher.listed())
    session = machine.sessions[-1] if machine.sessions and machine.sessions[-1].alive() else machine.session()
    start = time.time()
    session.type('nabedra database serve; echo "serve ended with $?"')
    ended = True
    try:
        session.wait_text('serve ended with', wait, start)
    except TimeoutError:
        ended = False
    record = dict(seconds=round(time.time() - start, 2), stopped=ended, said=session.text(start).strip()[-900:],
                  answers_queries=False if ended else machine.healthy(),
                  listed_before_and_after=[count, len(watcher.listed())])
    refused = ended and 'serve ended with 0' not in record['said'] and record['listed_before_and_after'][1] <= count
    w.result.see('7', label, refused, record)
    if not ended:
        machine.signal('KILL')


def sentence7(w, m):
    watcher = m['m2']
    # 1. The two that left by command in (4).
    for name, label in (('m5', 'a machine that left by command runs serve again'),
                        ('m1', 'the first machine, after it left, runs serve again')):
        comes_back(w, label, m[name], watcher)
    # 2. It left, and somebody restored its key from a copy.
    if 'm5' in w.kept_keys:
        sh('docker', 'exec', '-i', m['m5'].name, 'sh', '-c',
           'umask 077; base64 -d > /data/nabedra-database.key', input=base64.b64encode(w.kept_keys['m5']).decode())
        comes_back(w, 'a machine that left, with its old key restored', m['m5'], watcher)
    # 3. Taken out by another one while it was down.
    m['m4'].signal('KILL')
    identity = machine_id(watcher, m['m4'])
    start = time.time()
    done = watcher.run(f'nabedra database leave --machine {identity[:8]}', timeout=1000)
    w.outputs.append(('leave --machine (down)', done.stderr + done.stdout))
    w.result.see('7', 'a machine that is down is taken out from another one', None,
                 dict(seconds=round(time.time() - start, 1), exit=done.returncode,
                      said=(done.stderr + done.stdout).strip()))
    comes_back(w, 'taken out while it was down, it runs serve again', m['m4'], watcher)
    # 4. Taken out while it is frozen, as a machine that was cut off. It comes back by waking up.
    frozen = m['m6']
    identity = machine_id(watcher, frozen)
    sh('docker', 'pause', frozen.name)
    start = time.time()
    done = watcher.run(f'nabedra database leave --machine {identity[:8]}', timeout=1000)
    removed_s = round(time.time() - start, 1)
    w.outputs.append(('leave --machine (frozen)', done.stderr + done.stdout))
    sh('docker', 'unpause', frozen.name)
    woke = time.time()
    try:
        wait_for('the removed machine stops', lambda: not frozen.nabedra_processes(), 120, 0.5)
        stopped = round(time.time() - woke, 1)
    except TimeoutError:
        stopped = None
    record = dict(taken_out_s=removed_s, said_on_the_other=(done.stderr + done.stdout).strip(),
                  stopped_after_waking_s=stopped, said=frozen.sessions[-1].text(woke)[-900:],
                  still_listed=any(x['id'] == identity for x in watcher.listed()))
    w.result.see('7', 'taken out while frozen, it wakes up', done.returncode == 0 and stopped is not None
                 and not record['still_listed'], record)
    if stopped is not None:
        comes_back(w, 'then it runs serve again', frozen, watcher)
    # 5. The token it came with.
    if 'm6' in w.used:
        fresh = Machine(w, 'again')
        done = fresh.run(w.used['m6']['lines'][0])
        w.result.see('7', 'the used token of a removed machine lets nobody in', done.returncode != 0,
                     (done.stderr + done.stdout).strip()[:300])
    # 6. Nobody else runs: a removed machine must not become the database again.
    rest = [m[n] for n in ('m2', 'm3')]
    for machine in rest:
        machine.signal('KILL')
    session = m['m4'].sessions[-1]
    if not session.alive():
        session = m['m4'].session()
    start = time.time()
    session.type('nabedra database serve; echo "serve ended with $?"')
    try:
        session.wait_text('serve ended with', 60, start)
        ended = True
    except TimeoutError:
        ended = False
        m['m4'].signal('KILL')
    w.result.see('7', 'with every other machine stopped, a removed one is still refused',
                 ended and 'serve ended with 0' not in session.text(start), session.text(start).strip()[-600:])
    for machine in rest:
        machine.serve()
    w.works(watcher, rest, 120)


def sentence3(w, m, at_once=20):
    inviter = m['m2']
    before = len(inviter.listed())
    until = time.strftime('%Y-%m-%dT%H:%MZ', time.gmtime(time.time() + 86_400))
    with ThreadPoolExecutor(10) as pool:
        new = list(pool.map(lambda n: Machine(w, f'j{n:02d}'), range(at_once)))
    load = Load(w.client(inviter, 'many'), 'events', ROWS, 3, 0.02)
    try:
        time.sleep(5)
        token = w.invite(inviter, '--reusable', '--until', until)
        sessions = [machine.session() for machine in new]
        start = time.time()
        for session in sessions:
            session.type(token['printed'])
        typed = round(time.time() - start, 3)
        record = dict(machines=at_once, lines_typed_within_s=typed, machines_before=before,
                      queries_in_the_5s_before=load.between(start - 5, start))

        def all_joined():
            return all('is now part of the database' in s.text() for s in sessions)
        try:
            wait_for('all twenty join', all_joined, 120)
            record['all_joined_s'] = round(time.time() - start, 2)
            w.works(inviter, new, 180)
            record['all_working_s'] = round(time.time() - start, 2)
            wait_for('all twenty read', lambda: all(w.data_reads(x, start) for x in new), 180, 0.5)
            record['all_did_part_of_a_query_s'] = round(max(w.data_reads(x, start)[0][0] for x in new) - start, 2)
        except TimeoutError as failure:
            record['problem'] = str(failure)
            record['said_by_those_that_did_not'] = [s.text()[-300:] for s in sessions
                                                    if 'is now part' not in s.text()][:3]
        record['without_a_read'] = [x.short for x in new if not w.data_reads(x, start)]
        time.sleep(20)
        end = time.time()
    finally:
        load.stop()
    listed = inviter.listed()
    record['listed'] = len(listed)
    record['listed_working'] = sum(x['state'] == 'works' for x in listed)
    record['queries'] = load.between(start - 5, end)
    w.result.see('3', 'twenty machines joined with one reusable token and all work',
                 'problem' not in record and record['listed_working'] == before + at_once, record)
    w.result.see('3', 'no query failed meanwhile',
                 record['queries']['failed'] == 0 and record['queries']['queries'] > 0, record['queries'])
    for machine in new:
        w.remember_key(machine)


def fifteen_minutes(w):
    a, b = w.quarter
    age = time.time() - a['at']
    if age < 14.6 * 60:
        time.sleep(max(0, 13.5 * 60 - age))
        machine = Machine(w, 'q1')
        done = machine.run(a['lines'][0])
        w.result.see('2', 'a token without --until still works shortly before 15 minutes', None,
                     dict(age_min=round((time.time() - a['at']) / 60, 1), exit=done.returncode,
                          said=(done.stderr + done.stdout).strip()[:200]))
        if done.returncode == 0:
            w.remember_key(machine)
    time.sleep(max(0, b['at'] + 15.5 * 60 - time.time()))
    refuse(w, f'an expired token (15 minutes, typed after {(time.time() - b["at"]) / 60:.1f})', b['lines'][0])


def control(w):
    """The impostor takes the address of the first machine of a database, and the new machine types
    the printed lines as they are."""
    real = Machine(w, 'c-first')
    real.run(f'nabedra database init --storage s3://{BUCKET}/control', check=True)
    real.serve().wait_text('nabedra.serve.launched', 90)
    wait_for('the control database is ready', real.healthy, 90)
    w.remember_key(real)
    until = time.strftime('%Y-%m-%dT%H:%MZ', time.gmtime(time.time() + 86_400))
    token = w.invite(real, '--reusable', '--until', until)
    address = real.cluster_ip
    real.signal('KILL')
    sh('docker', 'network', 'disconnect', w.cluster, real.name)
    impostor = Machine(w, 'impostor', image='unchecking', options=())
    sh('docker', 'network', 'disconnect', w.cluster, impostor.name)
    sh('docker', 'network', 'connect', '--ip', address, w.cluster, impostor.name)
    impostor.addresses()
    impostor.run(f'nabedra database init --storage s3://{BUCKET}/impostor', check=True)
    impostor.serve().wait_text('nabedra.serve.launched', 90)
    wait_for('the impostor is ready', impostor.healthy, 90)
    w.remember_key(impostor)
    for image, name in (('real', 'c-checking'), ('unchecking', 'c-unchecking')):
        victim = Machine(w, name, image=image)
        before = w.snapshot(victim)
        start = time.time()
        done = victim.run(token['lines'][0])
        seconds = round(time.time() - start, 2)
        said = (done.stderr + done.stdout).strip()
        w.outputs.append((f'{name}: join at the impostor', said))
        listed = len(json.loads(w.members('impostor'))['machines'])
        record = dict(seconds=seconds, exit=done.returncode, said=said[:500], machines_of_the_impostor=listed)
        if image == 'real':
            left = leftovers(w, victim, before)
            w.result.see('2', 'refused: an impostor at the address of the first machine',
                         done.returncode != 0 and seconds <= 10 and not left, dict(record, left_behind=left))
            w.result.see('control', 'the same impostor is refused by the build that checks',
                         done.returncode != 0 and listed == 1, record)
        else:
            w.result.see('control', 'the build that does not check accepts it, so it fails (2)',
                         done.returncode == 0 and 'is now part of' in said and listed == 2, record)
            if done.returncode == 0:
                w.remember_key(victim)


def forms(value):
    """The ways a secret could be written."""
    found = {'': value}
    found['hex'] = value.hex().encode()
    found['base64'] = base64.b64encode(value).rstrip(b'=')
    return found


def sentence6(w, m):
    watcher = m['m2']
    # Canaries: the searches must find what is really there.
    canary = 'T40CANARY' + secrets.token_hex(12)
    sh('docker', 'exec', '-d', '-e', f'T40_CANARY_ENV={canary}-env', watcher.name, 'python3', '-c',
       'import time; time.sleep(3)', f'{canary}-argument')
    sh('docker', 'exec', watcher.name, 'python3', '-c',
       'import socket,sys; s=socket.create_connection((sys.argv[1],8000),3); '
       's.sendall(("GET / HTTP/1.1\\r\\nhost: x\\r\\nx-canary: "+sys.argv[2]+"-wire\\r\\n\\r\\n").encode()); '
       's.recv(100)', m['m3'].cluster_ip, canary, check=False)
    time.sleep(4)

    wanted = {}
    for number, token in enumerate(w.tokens):
        hexed = token.removeprefix('nabedra-join-')
        wanted[f'token {number} as printed'] = hexed[:64].encode()
        wanted[f'token {number} secret'] = bytes.fromhex(hexed[:64])
        wanted[f'token {number} secret in base64'] = base64.b64encode(bytes.fromhex(hexed[:64])).rstrip(b'=')
    databases = [x for x in w.machines if x.short in ('m1', 'c-first', 'impostor')]
    for machine in databases:
        for name, value in json.loads(machine.copy_out('/data/nabedra-database.auth.json')).items():
            if isinstance(value, str) and len(value) >= 20:
                for form, data in forms(value.encode()).items():
                    wanted[f'{name} {form}'.strip()] = data
    for name, key in w.keys.items():
        for form, data in forms(key).items():
            wanted[f'key of {name} (file) {form}'.strip()] = data
        # PKCS#8 of an Ed25519 key: the private seed follows a header of 16 bytes.
        for form, data in forms(key[16:48]).items():
            wanted[f'key of {name} (seed) {form}'.strip()] = data
    for form, data in forms(w.secret.encode()).items():
        wanted[f'bucket secret {form}'.strip()] = data
    wanted['bucket access key id'] = w.key.encode()
    say('secrets searched for', len(wanted), 'tokens', len(w.tokens), 'machine keys', len(w.keys))

    # Logs: everything a command or a server said, except what invite prints on purpose.
    texts = [(f'{x.short} log', x.output()) for x in w.machines] + w.outputs
    in_logs = {}
    for where, text in texts:
        data = text.encode(errors='replace')
        for name, value in wanted.items():
            if value in data:
                in_logs.setdefault(name, []).append(where)
    w.result.see('6', 'no secret in any log or output of a command', not in_logs,
                 dict(searched_bytes=sum(len(t) for _, t in texts), outputs=len(texts), found=in_logs))

    records = [json.loads(line) for line in (w.cap / 'processes.jsonl').read_text().splitlines()]
    names = {x.id: x.short for x in w.machines}
    in_processes, programs, canaries = {}, set(), set()
    for record in records:
        command = base64.b64decode(record['cmdline'])
        environment = base64.b64decode(record['environ'])
        programs.add(command.split(b'\0')[0].decode(errors='replace'))
        for label, data in (('command line', command), ('environment', environment)):
            if canary.encode() in data:
                canaries.add(label)
            for name, value in wanted.items():
                if value in data:
                    in_processes.setdefault(name, set()).add(
                        f'{names.get(record["container"], "?")}: {label} of {command[:120]!r}')
    w.result.see('6', 'no secret in any command line or environment of a process', not in_processes,
                 dict(processes_seen=len(records), programs=sorted(programs),
                      found={k: sorted(v)[:4] for k, v in in_processes.items()}))
    w.result.see('6', 'the search of processes finds a planted value', canaries == {'command line', 'environment'},
                 sorted(canaries))

    w.observer('sh', '-c', 'for p in /proc/[0-9]*; do grep -q cluster.pcap $p/cmdline 2>/dev/null && '
                           'grep -q tcpdump $p/comm && kill -INT ${p#/proc/}; done; true', check=False)
    time.sleep(2)
    wanted['planted canary'] = (canary + '-wire').encode()
    (w.cap / 'secrets.json').write_text(json.dumps({k: base64.b64encode(v).decode() for k, v in wanted.items()}))
    done = w.observer('python3', '/observer.py', 'pcap', '/cap/cluster.pcap', '/cap/secrets.json', timeout=1200)
    (w.cap / 'secrets.json').unlink()
    capture = json.loads(done.stdout)
    found = set(capture['anywhere_in_the_capture']) | set(capture['found'])
    # Between machines: both ends are in the machines' network and neither is the other program.
    def machine_address(ip):
        return ip.startswith(w.subnet + '.') and ip not in (w.subnet + '.1', w.not_a_machine)
    others = []
    for source, target, first in capture.pop('tcp_not_tls'):
        data = base64.b64decode(first)
        if (machine_address(source) and machine_address(target) and canary.encode() not in data
                and not data.startswith(b'HTTP/1.1 403')):
            others.append(f'{source} -> {target}: {data[:60]!r}')
    capture['tcp_not_tls_other_than_the_canary'] = others[:40]
    w.result.see('6', 'no secret in the packets between machines', not found - {'planted canary'},
                 dict(found=sorted(found), **{k: v for k, v in capture.items()
                                             if k not in ('found', 'anywhere_in_the_capture')}))
    w.result.see('6', 'every TCP connection between machines is TLS', not others and capture['tcp_directions_tls'] > 0,
                 dict(directions_with_data=capture['tcp_directions_with_data'], tls=capture['tcp_directions_tls'],
                      not_tls=capture['tcp_not_tls_other_than_the_canary'][:5]))
    w.result.see('6', 'the capture saw both TCP and UDP and the search finds a planted value',
                 capture['udp_datagrams'] > 0 and capture['tcp_payload_bytes'] > 0 and 'planted canary' in found,
                 {k: capture[k] for k in ('udp_datagrams', 'tcp_payload_bytes', 'bytes', 'udp_first_bytes')})


World.snapshot = snapshot


def main():
    parser = argparse.ArgumentParser()
    for name in ('binary', 'other-version', 'unchecking', 'out'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--only', help='phases to run, for work on this check')
    parser.add_argument('--machine-cpus', default='2', help='processors of each machine; 0 for no limit')
    arguments = parser.parse_args()
    global CPUS
    CPUS = arguments.machine_cpus
    w = World(arguments)
    started = time.time()
    only = set(arguments.only.split(',')) if arguments.only else None
    m = {}
    w.used, w.kept_keys = {}, {}

    def phase(name, sentence, function):
        if only and name not in only:
            return
        say(f'--- {name}')
        begin = time.time()
        try:
            function()
        except Exception as failure:
            w.result.see(sentence, f'{name} stopped early', False,
                         f'{type(failure).__name__}: {failure}\n{traceback.format_exc()[-1500:]}')
        say(f'--- {name} took {time.time() - begin:.0f} s')

    try:
        w.start()
        m['m1'], _ = first_machine(w)
        load = Load(w.clients[-1], 'events', ROWS, 3, 0.05)
        used = {}

        def one():
            original = w.invite

            def remember(machine, *flags):
                printed = original(machine, *flags)
                used['last'] = printed
                return printed
            w.invite = remember
            try:
                sentence1(w, m)
            finally:
                w.invite = original

        phase('join', '1', one)
        # Two tokens for the 15 minutes, made now, by a machine that stays to the end, and typed last.
        w.quarter = (w.invite(m.get('m3', m['m1'])), w.invite(m.get('m3', m['m1'])))
        seen = load.between(started, time.time())
        w.result.see('1', 'queries while the four joined (observation)', None, seen)
        phase('refusals', '2', lambda: sentence2(w, m, used.get('last') or w.quarter[0]))
        load.stop()
        phase('restarts', '5', lambda: sentence5(w, m))

        def four():
            w.kept_keys['m5'] = w.remember_key(m['m5'])
            leave(w, m['m5'], m['m1'], 'a joined machine')
            leave(w, m['m1'], m['m2'], 'the first machine')

        phase('leave', '4', four)

        def seven():
            # Queries run while it joins, so that there is a part of one for it to do.
            load = Load(w.client(m['m2'], 'sixth'), 'events', ROWS, 2, 0.1)
            try:
                machine, record, printed = w.join(m['m2'], 'm6')
            finally:
                load.stop()
            m['m6'], w.used['m6'] = machine, printed
            w.result.see('1', 'a sixth machine, after two left (observation)', None, record)
            sentence7(w, m)

        phase('removed', '7', seven)
        phase('twenty', '3', lambda: sentence3(w, m))
        phase('control', 'control', lambda: control(w))
        phase('quarter', '2', lambda: fifteen_minutes(w))
        phase('secrets', '6', lambda: sentence6(w, m))
    except Exception as failure:
        say('the check itself stopped:', failure)
        traceback.print_exc()
    finally:
        w.close()

    verdicts = {key: w.result.verdict(key) for key in SENTENCES}
    w.result.save()
    print('nabedra-summary', json.dumps(verdicts))
    failed = sum(v != 'held' for v in verdicts.values())
    print(f'\nRan {len(SENTENCES)} tests in {time.time() - started:.3f}s\n')
    print(f'FAILED (failures={failed})' if failed else 'OK')
    sys.exit(1 if failed else 0)


if __name__ == '__main__':
    main()
