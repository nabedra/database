"""Between the servers and the bucket, in a process of its own. It does three things.

It writes a line for each request, so that the check knows which data files a query reads.

It is the clock of the clean-up. The server removes a file that no table names once the file is 18 hours old by
what the bucket says, looks again an hour later and only then removes it. The number of hours in the file
--age is taken off every LastModified in a list of versions, so that the server sees the files as that much
older. Nothing else is changed: the hour between the two looks is waited for in full.

It can be a slow bucket. While the file --hold exists, the answer to the write of an object whose path matches the
pattern in it is kept back: the object is in the bucket, and the server that wrote it still waits. A server killed
then dies in the middle of the files of its job, before the commit, every time.

    s3proxy.py --listen PORT --upstream HOST:PORT --log FILE [--age FILE] [--hold FILE]
"""
import argparse
import datetime
import json
import re
import socket
import socketserver
import threading
import time
from pathlib import Path

MODIFIED = re.compile(rb'<LastModified>([^<]+)</LastModified>')


def head(stream):
    lines = []
    while True:
        line = stream.readline(65536)
        if not line:
            return None
        if line in (b'\r\n', b'\n'):
            break
        lines.append(line)
    first = lines[0].decode('latin1').rstrip('\r\n')
    fields = {}
    for line in lines[1:]:
        name, _, value = line.decode('latin1').partition(':')
        fields[name.strip().lower()] = value.strip()
    return first, lines, fields


def exactly(stream, out, size):
    while size:
        data = stream.read(min(size, 1 << 18))
        if not data:
            raise ConnectionError('cut')
        size -= len(data)
        out(data)


def body(stream, fields, out, to_end=False):
    """Passes a body on as it is framed."""
    if 'chunked' in fields.get('transfer-encoding', ''):
        while True:
            line = stream.readline()
            out(line)
            size = int(line.split(b';')[0], 16)
            if size:
                exactly(stream, out, size + 2)
                continue
            while True:
                line = stream.readline()
                out(line)
                if line in (b'\r\n', b''):
                    return
    elif 'content-length' in fields:
        exactly(stream, out, int(fields['content-length']))
    elif to_end:
        while data := stream.read1(1 << 18):
            out(data)


def plain(stream, fields):
    """A whole body without its chunk framing."""
    if 'chunked' not in fields.get('transfer-encoding', ''):
        parts = []
        body(stream, fields, parts.append, to_end=True)
        return b''.join(parts)
    parts = []
    while True:
        size = int(stream.readline().split(b';')[0], 16)
        if not size:
            while stream.readline() not in (b'\r\n', b''):
                pass
            return b''.join(parts)
        exactly(stream, parts.append, size)
        stream.readline()


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        upstream = None
        try:
            upstream = socket.create_connection(self.server.upstream)
            # A head and its body go out in two writes. Without this each request waits for the other side.
            for side in (upstream, self.request):
                side.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            client, server = self.request.makefile('rb'), upstream.makefile('rb')
            while True:
                request = head(client)
                if request is None:
                    return
                first, lines, fields = request
                method, target = first.split(' ')[:2]
                if fields.get('expect'):
                    self.request.sendall(b'HTTP/1.1 100 Continue\r\n\r\n')
                    lines = [line for line in lines if not line.lower().startswith(b'expect:')]
                upstream.sendall(b''.join(lines) + b'\r\n')
                body(client, fields, upstream.sendall)
                answer = head(server)
                if answer is None:
                    return
                status_line, answer_lines, answer_fields = answer
                status = int(status_line.split(' ')[1])
                self.server.note(method, target, status)
                self.server.slow(method, target)
                empty = method == 'HEAD' or status in (204, 304)
                hours = self.server.age()
                if hours and method == 'GET' and re.search(r'[?&]versions\b', target) and status == 200:
                    data = self.server.aged(plain(server, answer_fields), hours)
                    kept = [line for line in answer_lines
                            if not line.lower().startswith((b'content-length:', b'transfer-encoding:'))]
                    self.request.sendall(b''.join(kept) + b'Content-Length: %d\r\n\r\n' % len(data) + data)
                    continue
                self.request.sendall(b''.join(answer_lines) + b'\r\n')
                if not empty:
                    body(server, answer_fields, self.request.sendall, to_end=status >= 200)
        except (ConnectionError, OSError, ValueError, IndexError):
            pass
        finally:
            if upstream:
                upstream.close()


class Proxy(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(self, options):
        host, port = options.upstream.rsplit(':', 1)
        self.upstream = (host, int(port))
        self.log = open(options.log, 'a', buffering=1)
        self.lock = threading.Lock()
        self.age_file = Path(options.age) if options.age else None
        self.hold_file = Path(options.hold) if options.hold else None
        super().__init__(('0.0.0.0', options.listen), Handler)

    def note(self, method, target, status):
        with self.lock:
            self.log.write(json.dumps([round(time.time(), 3), method, target, status]) + '\n')

    def slow(self, method, target):
        path, _, query = target.partition('?')
        # A file written in one piece, or the request that puts its parts together.
        whole = (method == 'PUT' and 'partNumber=' not in query) or (method == 'POST' and 'uploadId=' in query)
        while whole:
            try:
                pattern = self.hold_file.read_text()
            except (OSError, AttributeError):
                return
            if not (pattern and re.search(pattern, path)):
                return
            time.sleep(0.02)

    def age(self):
        try:
            return float(self.age_file.read_text()) if self.age_file else 0
        except (OSError, ValueError):
            return 0

    @staticmethod
    def aged(data, hours):
        def earlier(found):
            text = found[1].decode()
            at = datetime.datetime.fromisoformat(text.replace('Z', '+00:00')) - datetime.timedelta(hours=hours)
            return b'<LastModified>%sZ</LastModified>' % at.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3].encode()
        return MODIFIED.sub(earlier, data)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--listen', type=int, required=True)
    parser.add_argument('--upstream', required=True)
    parser.add_argument('--log', required=True)
    parser.add_argument('--age')
    parser.add_argument('--hold')
    Proxy(parser.parse_args()).serve_forever()
