"""A local S3 bucket (RustFS in Docker), and a database of 1 to 3 machines as processes on this computer.

The machines of a database reach the bucket through one forwarder, because the endpoint is one of the settings
they share. It writes down every object that each connection asks for, and finds out from /proc which machine
opened the connection. That is how the check knows which machine read which file of a table.
"""
import json
import os
import re
import secrets
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import boto3
from botocore.config import Config

STORE_IMAGE = 'rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774'
BUCKET = 't07bucket'
TOKEN = re.compile(r'nabedra-join-[0-9a-f]+')
CLI = str(Path(sys.executable).parent / 'nabedra')


def free_port():
    """A port that is free for TCP and UDP, both of which a machine uses."""
    while True:
        with socket.socket() as tcp, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
            tcp.bind(('0.0.0.0', 0))
            port = tcp.getsockname()[1]
            try:
                udp.bind(('0.0.0.0', port))
            except OSError:
                continue
            return port


class Store:
    def __init__(self, key, secret):
        self.name = 't07-store-' + secrets.token_hex(4)
        self.key, self.secret = key, secret

    def start(self):
        subprocess.run(['docker', 'run', '-d', '--name', self.name, '--user', '0', '-p', '127.0.0.1::9000',
                        '-e', 'RUSTFS_ADDRESS=0.0.0.0:9000', '-e', 'RUSTFS_CONSOLE_ENABLE=false',
                        '-e', 'RUSTFS_REGION=us-east-1', '-e', f'RUSTFS_ACCESS_KEY={self.key}',
                        '-e', f'RUSTFS_SECRET_KEY={self.secret}', STORE_IMAGE],
                       check=True, capture_output=True, timeout=600)
        found = subprocess.run(['docker', 'port', self.name, '9000/tcp'], check=True, capture_output=True,
                               text=True, timeout=30).stdout.split()[0]
        self.port = int(found.rsplit(':', 1)[1])
        self.s3 = boto3.client('s3', endpoint_url=f'http://127.0.0.1:{self.port}', region_name='us-east-1',
                               aws_access_key_id=self.key, aws_secret_access_key=self.secret,
                               config=Config(s3={'addressing_style': 'path'}, retries={'max_attempts': 2}))
        for attempt in range(120):
            try:
                self.s3.create_bucket(Bucket=BUCKET)
                return
            except Exception:
                if attempt == 119:
                    raise
                time.sleep(0.5)

    def stop(self):
        subprocess.run(['docker', 'rm', '-f', '-v', self.name], capture_output=True, timeout=60)


def pids_of(group):
    """The processes of a process group."""
    for entry in os.listdir('/proc'):
        if not entry.isdigit():
            continue
        try:
            fields = Path(f'/proc/{entry}/stat').read_text().rsplit(')', 1)[1].split()
        except OSError:
            continue
        if int(fields[2]) == group:
            yield entry


def holds(pid, inode):
    try:
        for one in os.listdir(f'/proc/{pid}/fd'):
            try:
                if os.readlink(f'/proc/{pid}/fd/{one}') == f'socket:[{inode}]':
                    return True
            except OSError:
                continue
    except OSError:
        pass
    return False


def holder(port, to_port, groups):
    """Which of the process groups has the socket with this local port that is connected to `to_port`."""
    inode = None
    for table in ('/proc/net/tcp', '/proc/net/tcp6'):
        for line in Path(table).read_text().splitlines()[1:]:
            fields = line.split(None, 10)
            if int(fields[1].rsplit(':', 1)[1], 16) == port and int(fields[2].rsplit(':', 1)[1], 16) == to_port:
                inode = fields[9]
    # A machine is one process, which leads its group: its children are looked at only if that is not it.
    for index, group in enumerate(groups):
        if holds(group, inode):
            return index
    for index, group in enumerate(groups):
        if any(holds(pid, inode) for pid in pids_of(group)):
            return index
    return None


class Forwarder:
    """Passes bytes between the machines and the bucket, and keeps the path of each object asked for."""
    REQUEST = re.compile(rb'GET /' + BUCKET.encode() + rb'/([^ ?]+)[^ ]* HTTP/1\.1\r\n')

    def __init__(self, to, groups):
        """`groups` gives the process group of each machine, in their order."""
        self.to, self.groups = to, groups
        self.reads = [[], [], []]
        # Connections of no machine: the commands that ask about them.
        self.unknown = 0
        self.listener = socket.socket()
        self.listener.bind(('127.0.0.1', 0))
        self.listener.listen(1024)
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                near, peer = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._connect, args=(near, peer[1]), daemon=True).start()

    def _connect(self, near, port):
        index = holder(port, self.port, self.groups())
        try:
            far = socket.create_connection(('127.0.0.1', self.to))
        except OSError:
            near.close()
            return
        if index is None:
            self.unknown += 1
        reads = None if index is None else self.reads[index]
        threading.Thread(target=self._pass, args=(far, near, None), daemon=True).start()
        self._pass(near, far, reads)

    def _pass(self, a, b, reads):
        tail = b''
        try:
            while data := a.recv(1 << 18):
                # A request line is at the start of what a machine sends, or right after a body.
                if reads is not None and (b'GET /' in data or tail):
                    text = tail + data[:1 << 16]
                    end = 0
                    for found in self.REQUEST.finditer(text):
                        reads.append(found[1].decode())
                        end = found.end()
                    at = text.rfind(b'GET /', end)
                    tail = text[at:at + 2048] if at >= 0 and b'\r\n' not in text[at:] else b''
                b.sendall(data)
        except OSError:
            pass
        finally:
            for one in (a, b):
                try:
                    one.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass


class Cluster:
    def __init__(self, label, binary, store, work, logs, partition, extra_env=None):
        self.label, self.binary, self.store, self.partition = label, str(binary), store, partition
        self.work, self.logs, self.extra = Path(work) / label, Path(logs), extra_env or {}
        self.machines = []  # dict(folder, port, process)
        self.forwarder = Forwarder(store.port, lambda: [one['process'].pid for one in self.machines if one['process']])

    def env(self, machine):
        env = {key: value for key, value in os.environ.items() if not key.startswith(('AWS_', 'NABEDRA_'))}
        endpoint = f'http://127.0.0.1:{self.forwarder.port}'
        env.update(AWS_ENDPOINT_URL=endpoint, AWS_ENDPOINT_URL_S3=endpoint, AWS_REGION='us-east-1',
                   AWS_ACCESS_KEY_ID=self.store.key, AWS_SECRET_ACCESS_KEY=self.store.secret,
                   AWS_EC2_METADATA_DISABLED='true', NABEDRA_S3_FORCE_PATH_STYLE='true',
                   NABEDRA_SERVER_BINARY=self.binary, NABEDRA_FILES=f's3://{BUCKET}/files',
                   NABEDRA_TEMP_DIR=str(machine['folder'] / 'temp'), **self.extra)
        return env

    def cli(self, machine, *arguments, input=None, timeout=120):
        done = subprocess.run([CLI, 'database', *arguments], cwd=machine['folder'], env=self.env(machine),
                              input=input, capture_output=True, text=True, timeout=timeout)
        if done.returncode:
            raise RuntimeError(f'{self.label} {arguments[0]}: {done.returncode}: {TOKEN.sub("TOKEN", done.stderr[-2000:])}')
        return done.stdout

    def _new_machine(self):
        folder = self.work / f'm{len(self.machines) + 1}'
        (folder / 'temp').mkdir(parents=True)
        return dict(folder=folder, port=free_port(), process=None)

    def serve(self, machine):
        log = open(self.logs / f"{self.label}-{machine['folder'].name}.log", 'ab')
        machine['process'] = subprocess.Popen([CLI, 'database', 'serve'], cwd=machine['folder'],
                                              env=self.env(machine), stdout=log, stderr=log,
                                              start_new_session=True)

    def start(self):
        first = self._new_machine()
        self.cli(first, 'init', '--storage', f's3://{BUCKET}/{self.label}', '--non-interactive')
        path = first['folder'] / 'nabedra-database.json'
        config = json.loads(path.read_text())
        here = f"http://127.0.0.1:{first['port']}"
        config.update(bind=f"0.0.0.0:{first['port']}", advertise_url=here, api_urls=[here])
        config['worker']['partition_size'] = config['worker']['execution']['partition_size'] = self.partition
        path.write_text(json.dumps(config))
        self.machines.append(first)
        self.serve(first)
        self.token = json.loads((first['folder'] / 'nabedra-database.auth.json').read_text())['data_token']
        self.url = here
        self.wait(1)

    def grow(self):
        """A new machine, with what `invite` prints on the first one."""
        first, new = self.machines[0], self._new_machine()
        printed = self.cli(first, 'invite')
        token = TOKEN.search(printed)[0]
        self.cli(new, 'join', f"127.0.0.1:{first['port']}", '--token-stdin', '--address',
                 f"127.0.0.1:{new['port']}", input=token, timeout=180)
        self.machines.append(new)
        self.serve(new)
        self.wait(len(self.machines))

    def states(self):
        return json.loads(self.cli(self.machines[0], 'machines', '--json'))

    def wait(self, count, timeout=180):
        """Until the first machine answers, and lists this many as working."""
        from nabedra import Database
        end = time.time() + timeout
        said = None
        while True:
            for machine in self.machines:
                if machine['process'].poll() is not None:
                    raise RuntimeError(f"{self.label}: a machine stopped with {machine['process'].returncode}")
            try:
                text = json.dumps(self.states())
                if text.count('"works"') == count:
                    Database(self.url, token=self.token, mode='olap', timeout=30).tables()
                    return
                said = text[:600]
            except Exception as error:
                said = str(error)[:600]
            if time.time() > end:
                raise TimeoutError(f'{self.label}: {count} machines do not work after {timeout} s: {said}')
            time.sleep(0.5)

    def _stop(self, machine):
        process = machine['process']
        if process is None or process.poll() is not None:
            return
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(30)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(30)

    def restart(self):
        """Stops every machine and starts it again, so that none has a file of a table in memory."""
        for machine in reversed(self.machines):
            self._stop(machine)
        for machine in self.machines:
            self.serve(machine)
        self.wait(len(self.machines))

    def mark(self):
        return [len(reads) for reads in self.forwarder.reads[:len(self.machines)]]

    def readers(self, mark, table_id):
        """The data files of a table that each machine asked the bucket for since `mark`."""
        found = []
        for reads, start in zip(self.forwarder.reads, mark):
            reads = reads[start:]
            found.append({path for path in reads if table_id in path and '/index/' not in path
                          and not path.endswith('.json')})
        return found

    def stop(self):
        for machine in reversed(self.machines):
            self._stop(machine)
