"""(4): counts above 2^53 in both ORMs.

No table that fits this computer has 2^53 rows, so two things are done instead:
- sums of large partial counts, computed by the real server: every digit of a whole number above 2^53 goes from
  the engine to the program;
- the server's own answers to real counts, with the number replaced on the way by a forwarder: this shows what
  each ORM does with a count that large in every place that gives one. It says nothing about the server.
"""
import base64
import http.client
import io
import json
import subprocess
import threading
from collections import Counter
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pyarrow.ipc
from nabedra import Column, Database, Model, count

from cluster import BUCKET

LARGE = [2 ** 53 + 1, 2 ** 53 + 3, 2 ** 60 + 1, 2 ** 63 - 1]


class Big(Model, table='big', key='id'):
    id: Column[int]
    g: Column[int]
    c: Column[int]


# Partial counts whose sums are what `LARGE` holds, and one just past 2^53 below zero.
PARTS = {0: [2 ** 53, 1], 1: [2 ** 53, 2, 1], 2: [2 ** 60, 1], 3: [2 ** 62, 2 ** 62 - 1], 4: [2 ** 53 + 1],
         5: [-(2 ** 53), -1]}


class Rewriter:
    """Passes each operation to the server, and puts `value` where its answer has a count."""

    def __init__(self, url):
        self.port = int(url.rsplit(':', 1)[1])
        self.value, self.spaced, self.kept, self.rewritten = None, False, [], Counter()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *args):
                pass

            def do_GET(self):
                self.pass_on('GET', None)

            def do_POST(self):
                self.pass_on('POST', self.rfile.read(int(self.headers.get('Content-Length') or 0)))

            def pass_on(self, method, body):
                far = http.client.HTTPConnection('127.0.0.1', outer.port, timeout=600)
                headers = {k: v for k, v in self.headers.items() if k.lower() not in ('host', 'connection')}
                far.request(method, self.path, body, headers)
                answer = far.getresponse()
                data = answer.read()
                kind = answer.getheader('Content-Type', '')
                if body and answer.status == 200 and kind.startswith('application/json'):
                    data = outer.change(json.loads(body), data)
                self.send_response(answer.status)
                for name, value in answer.getheaders():
                    if name.lower() not in ('content-length', 'transfer-encoding', 'connection', 'date', 'server'):
                        self.send_header(name, value)
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                far.close()

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.url = f'http://127.0.0.1:{self.server.server_address[1]}'
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def change(self, sent, data):
        operation, value = sent.get('operation'), self.value
        if value is None or operation not in ('query.count', 'query.collect', 'query.save', 'table.load', 'table.export'):
            return data
        answer = json.loads(data)
        found = answer['data']
        if operation == 'query.count':
            answer['data'] = str(value) if isinstance(found, str) else value
        elif operation == 'query.collect':
            for index, (name, _) in enumerate(found['columns']):
                if name.startswith('count_'):
                    found['values'][index] = [value] * len(found['values'][index])
        else:
            for name in ('files', 'rows', 'bad_rows'):
                if name in found:
                    found[name] = value
        self.rewritten[operation] += 1
        changed = json.dumps(answer, separators=(', ', ': ') if self.spaced else (',', ':')).encode()
        if len(self.kept) < 6:
            self.kept.append(dict(operation=operation, server=data.decode()[:300], sent_on=changed.decode()[:300]))
        return changed

    def stop(self):
        self.server.shutdown()


def arrow(data):
    return pyarrow.ipc.open_stream(data).read_all().to_pylist()


def run(cluster, report, store, ts, results):
    db = Database(cluster.url, token=cluster.token, mode='olap', timeout=600)
    table = db.create_table(Big)
    rows = [Big(id=10 * g + i, g=g, c=c) for g, parts in PARTS.items() for i, c in enumerate(parts)]
    table.insert_many(rows)
    store.s3.put_object(Bucket=BUCKET, Key='files/big.csv', Body=b'id,g,c\n1000,9,1\n1001,9,2\n')

    def node(url, mode):
        done = subprocess.run(['node', 'counts.mjs', url, cluster.token, mode], cwd=ts, capture_output=True,
                              text=True, timeout=600)
        if done.returncode:
            report.wrong('4', 'the TypeScript program failed', dict(mode=mode, said=done.stderr[-900:]))
            return None
        return json.loads(done.stdout.splitlines()[-1])

    def check(what, got, want):
        report.seen('counts above 2^53 compared')
        if got != want:
            report.wrong('4', what, dict(got=str(got)[:400], want=str(want)[:400]))

    # The real server: sums of large counts.
    sums = {g: sum(parts) for g, parts in PARTS.items()}
    running = {10 * g + i: sum(parts[:i + 1]) for g, parts in PARTS.items() for i in range(len(parts))}
    totals = table.select(Big.g, total=Big.c.sum())
    check('Python collect', {r.g: r.total for r in totals.collect()}, sums)
    check('Python for row in query', {r.g: r.total for r in totals}, sums)
    check('Python first', table.where(Big.g == 0).select(total=Big.c.sum()).first().total, sums[0])
    over = table.select(Big.id, total=Big.c.sum().over(Big.g, order_by=Big.id))
    check('Python running sum', {r.id: r.total for r in over.collect()}, running)
    check('Python to_arrow', {r['g']: r['total'] for r in totals.to_arrow().to_pylist()}, sums)
    shown = io.StringIO()
    with redirect_stdout(shown):
        totals.show()
    check('Python show', [str(v) for v in sums.values() if str(v) not in shown.getvalue()], [])
    seen = node(cluster.url, 'sums')
    if seen:
        want = sorted((f'number:{g}' if False else f'{g}n', f'{total}n') for g, total in sums.items())
        for how in ('collect', 'iterate'):
            check(f'TypeScript {how}', sorted((r['g'], r['total']) for r in seen[how]), want)
        check('TypeScript first', seen['first'], [dict(total=f'{sums[0]}n')])
        check('TypeScript running sum', {r['id']: r['total'] for r in seen['running']},
              {f'{row}n': f'{total}n' for row, total in running.items()})
        check('TypeScript toArrow', {r['g']: r['total'] for r in arrow(base64.b64decode(seen['arrow']))}, sums)
        check('TypeScript show', [str(v) for v in sums.values() if str(v) not in seen['show']], [])
    results['sums_of_large_counts'] = {str(g): str(total) for g, total in sums.items()}

    # The server's answers to counts, with the number replaced on the way.
    proxy = Rewriter(cluster.url)
    through = Database(proxy.url, token=cluster.token, mode='olap', timeout=600)
    for attempt, (value, spaced) in enumerate([(v, False) for v in LARGE] + [(2 ** 53 + 1, True)]):
        proxy.value, proxy.spaced = value, spaced
        t = through.table(Big)
        counts = t.select(count_rows=count(), count_column=Big.c.count(), count_distinct=Big.c.count_distinct())
        three = dict(count_rows=value, count_column=value, count_distinct=value)
        check('Python count()', t.count(), value)
        check('Python collect of counts', [vars(r) for r in counts.collect()], [three])
        check('Python iteration of counts', [vars(r) for r in counts], [three])
        check('Python first of counts', vars(counts.first()), three)
        check('Python count over a window', {r.count_over for r in t.select(Big.id, count_over=count().over()).collect()}, {value})
        check('Python counts of groups', {r.count_rows for r in t.select(Big.g, count_rows=count()).collect()}, {value})
        shown = io.StringIO()
        with redirect_stdout(shown):
            counts.show()
        check('Python show of counts', shown.getvalue().count(str(value)), 3)
        check('Python save', t.where(Big.g == 0).save('saved_by_python', 'replace'), value)
        store.s3.put_object(Bucket=BUCKET, Key='files/big.csv', Body=f'id,g,c\n{2000 + attempt},9,1\n'.encode())
        loaded = t.load(f's3://{BUCKET}/files/big.csv')
        check('Python load', (loaded.files, loaded.rows, loaded.bad_rows), (value, value, value))
        check('Python export', t.export(f's3://{BUCKET}/files/exported-python-{attempt}'), value)
        store.s3.put_object(Bucket=BUCKET, Key='files/big.csv', Body=f'id,g,c\n{3000 + attempt},9,1\n'.encode())
        for name in [o['Key'] for o in store.s3.list_objects_v2(Bucket=BUCKET, Prefix='files/exported-typescript/').get('Contents', [])]:
            store.s3.delete_object(Bucket=BUCKET, Key=name)
        seen = node(proxy.url, 'counts')
        if not seen:
            continue
        n = f'{value}n'
        three = dict(count_rows=n, count_column=n, count_distinct=n)
        check('TypeScript count()', seen['count'], n)
        for how in ('collect', 'iterate', 'first'):
            check(f'TypeScript {how} of counts', seen[how], [three])
        check('TypeScript count over a window', {r['count_over'] for r in seen['over']}, {n})
        check('TypeScript counts of groups', {r['count_rows'] for r in seen['grouped']}, {n})
        check('TypeScript show of counts', seen['show'].count(str(value)), 3)
        check('TypeScript save', seen['save'], n)
        check('TypeScript load', seen['load'], dict(files=n, rows=n, badRows=n))
        check('TypeScript export', seen['export'], n)
    results['rewritten_answers'] = dict(values=[str(v) for v in LARGE], by_operation=proxy.rewritten, examples=proxy.kept)
    proxy.stop()
