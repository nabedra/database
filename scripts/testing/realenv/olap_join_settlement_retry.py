#!/usr/bin/env python3
"""Exercise one supervised join cleanup failure without touching other intents.

The store wrapper is loaded by a temporary test-only shim. It fails the first
exact-version deletion of the selected request's durable join pin intent.
"""
import argparse
from contextlib import ExitStack, closing
import hashlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import ssl
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import UUID


INTENTS = 'table-control/join-pin-intents/'


def adapter(base: str, selected_request: str, report_path: str) -> int:
    """Load the clean local store and install the single-request fault."""
    request_id = str(UUID(selected_request))
    report = Path(report_path)
    if report.exists():
        raise ValueError('fault report already exists')
    spec = importlib.util.spec_from_file_location('join_clean_local_store', base)
    if spec is None or spec.loader is None:
        raise ValueError('cannot import the clean store adapter')
    store = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(store)
    original = store.maintenance
    lock = threading.Lock()
    fired = False

    def maintenance(connection, namespace, call):
        nonlocal fired
        if not isinstance(call, dict) or call.get('operation') != 'delete_version':
            return original(connection, namespace, call)
        key = call.get('key')
        if (not isinstance(namespace, str)
                or not isinstance(key, str)
                or not key.startswith(namespace + INTENTS)):
            return original(connection, namespace, call)
        suffix = key.removeprefix(namespace + INTENTS)
        try:
            if not suffix.endswith('.json') or str(UUID(suffix[:-5])) + '.json' != suffix:
                return original(connection, namespace, call)
        except ValueError:
            return original(connection, namespace, call)
        with lock:
            if not fired:
                row = connection.execute('SELECT body FROM objects WHERE key=?', (key,)).fetchone()
                if row is not None:
                    try:
                        intent = json.loads(row[0])
                    except (TypeError, ValueError):
                        return original(connection, namespace, call)
                    owner = intent.get('owner') if isinstance(intent, dict) else None
                    if (isinstance(owner, dict) and owner.get('request') == request_id
                            and f"{intent.get('attempt')}.json" == suffix):
                        # Inspectable evidence includes only this test's object
                        # identity and the two attempted pin IDs, never a grant.
                        evidence = {
                            'stage': 'delete_intent_version',
                            'request_id': request_id,
                            'intent_key': key,
                            'incarnation': owner['incarnation'],
                            'pin_targets': [intent['left'], intent['right']],
                            'fault_at': time.time(),
                        }
                        temporary = report.with_suffix('.next')
                        with temporary.open('x', encoding='utf-8') as output:
                            json.dump(evidence, output)
                        temporary.replace(report)
                        fired = True
                        raise sqlite3.OperationalError('injected one-shot supervised join cleanup fault')
        return original(connection, namespace, call)

    store.maintenance = maintenance
    return store.main()


def objects(db, prefix):
    return dict(db.execute(
        'SELECT key, body FROM objects WHERE key >= ? AND key < ?',
        (prefix, prefix[:-1] + '0'),
    ))


def get(db, key):
    row = db.execute('SELECT body FROM objects WHERE key=?', (key,)).fetchone()
    return row[0] if row is not None else None


def wait_for_cleanup(db, namespace, report, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        durable = True
        live_pins = 0
        for target in report['pin_targets']:
            table, pin = target['table'], target['pin']
            head = get(db, namespace + f'table-control/heads/{table}.json')
            if head is None:
                raise RuntimeError('fixture generation unexpectedly disappeared')
            live_pins += pin in json.loads(head)['pins']
            marker = get(db, namespace + f'table-control/pin-releases/{table}/{pin}.json')
            durable &= marker == b'released'
        if durable and live_pins == 0 and get(db, report['intent_key']) is None:
            return (time.time() - report['fault_at']) * 1000
        time.sleep(0.1)
    raise RuntimeError('the exact supervised join did not settle within the recovery deadline')


def exercise(args):
    from nabedra import Database

    namespace = args.namespace.rstrip('/') + '/'
    context = ssl.create_default_context(cafile=args.ca)
    token = json.loads(args.auth.read_text(encoding='utf-8'))['data_token']
    db_uri = args.database.resolve().as_uri() + '?mode=ro'
    prefix = namespace + INTENTS
    with ExitStack() as stack:
        observer = stack.enter_context(closing(sqlite3.connect(db_uri, uri=True)))
        before = {key: hashlib.sha256(body).hexdigest() for key, body in objects(observer, prefix).items()}
        database = stack.enter_context(Database(args.url, token=token, mode='olap', ca_file=str(args.ca)))
        names = [f'join_recovery_{args.request_id.hex[:14]}_{side}' for side in ('a', 'b')]
        tables = []
        for name in names:
            table = database.create_table(name, {'id': int, 'k': int}, key='id')
            stack.callback(table.drop)
            table.insert_many([{'id': 1, 'k': 7}, {'id': 2, 'k': 7}])
            tables.append(table)
        request_id = str(args.request_id)
        payload = {
            'version': 1,
            'request_id': request_id,
            'left': {'table_id': tables[0].id, 'key': 'k'},
            'right': {'table_id': tables[1].id, 'key': 'k'},
            'output': {'kind': 'rows', 'left_columns': ['id'], 'right_columns': ['id']},
        }
        request = Request(args.url.rstrip('/') + '/v1/joins',
                          data=json.dumps(payload).encode(),
                          headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
        try:
            with urlopen(request, context=context, timeout=30):
                raise RuntimeError('the deliberately interrupted settlement replied with success')
        except HTTPError as error:
            envelope = json.loads(error.read(4096))
            if (error.code != 503
                    or envelope.get('request_id') != request_id
                    or envelope.get('error', {}).get('code') != 'storage_unavailable'):
                raise RuntimeError(f'unexpected fault response status={error.code}') from None

        report = json.loads(args.report.read_text(encoding='utf-8'))
        observed_tables = {target['table'] for target in report['pin_targets']}
        if (report['request_id'] != request_id
                or observed_tables != {table.id for table in tables}
                or report['intent_key'] in before
                or not report['intent_key'].startswith(prefix)):
            raise RuntimeError('adapter did not fault exactly the fixture intent')
        settle_ms = wait_for_cleanup(observer, namespace, report, args.timeout)
        after = {
            key: hashlib.sha256(body).hexdigest()
            for key, body in objects(observer, prefix).items()
        }
        if any(after.get(key) != digest for key, digest in before.items()):
            raise RuntimeError('a preexisting intent changed during the fixture')

        print(json.dumps({
            'request_id': request_id,
            'incarnation': report['incarnation'],
            'fault_stage': report['stage'],
            'http_status': 503,
            'pin_releases_confirmed': 2,
            'active_fixture_pins': 0,
            'fixture_intent_present': False,
            'preexisting_intents_preserved': len(before),
            'retry_settle_ms': round(settle_ms),
        }, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', required=True)
    parser.add_argument('--ca', type=Path, required=True)
    parser.add_argument('--auth', type=Path, required=True)
    parser.add_argument('--database', type=Path, required=True)
    parser.add_argument('--namespace', required=True)
    parser.add_argument('--request-id', type=UUID, required=True)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--timeout', type=float, default=15)
    exercise(parser.parse_args())


if __name__ == '__main__':
    main()
