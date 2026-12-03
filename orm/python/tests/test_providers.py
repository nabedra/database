"""A02 provider lifecycle over a loopback Kubernetes TLS API."""
import copy
from http.server import BaseHTTPRequestHandler
import json
from pathlib import Path
import ssl
import tempfile
import threading
import unittest
from urllib.parse import urlsplit, unquote, parse_qs

from nabedra.providers import KubernetesProvider, ProviderError
from test_control_tls import _create_test_tls, _TLSServer

C, N, R = [f'00000000-0000-4000-8000-{n:012d}' for n in range(1, 4)]


def payload():
    return dict(cluster_id=C, node_id=N, request_id=R,
                bootstrap=dict(version=1, cluster_id=C, node_id=N, request_id=R,
                               enrollment_token='credential', api_urls=['https://api.example'], listen='0.0.0.0:8001', partition_slots=2, tls=None))


class KubernetesFixture(KubernetesProvider):
    """Independent API object/version/UID fixture, including lost responses."""
    def __init__(self, case):
        self.objects, self.calls = {}, []
        self.lost_create = self.delay_delete = self.fail_inventory = False
        directory = case.enterContext(tempfile.TemporaryDirectory())
        material = _create_test_tls(Path(directory) / 'tls')
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(material.server_cert, material.server_key)
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def respond(self):
                case.assertEqual(self.headers['Authorization'], 'Bearer fixture-private')
                length = int(self.headers.get('Content-Length', 0))
                body = json.loads(self.rfile.read(length)) if length else None
                try:
                    code, response = fixture.request(self.command, self.path, body)
                except ConnectionAbortedError:
                    return
                raw = json.dumps(response).encode()
                self.send_response(code)
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            do_GET = do_POST = do_PUT = do_DELETE = respond

        server = case.enterContext(_TLSServer(tls, Handler))
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        case.addCleanup(thread.join)
        case.addCleanup(server.shutdown)
        case.addCleanup(lambda: case.assertFalse(server.handler_failed))
        self.config = dict(api_url=f'https://127.0.0.1:{server.server_port}', token='fixture-private',
                           namespace='workers', cluster_id=C, image='nabedra:test', ca_file=str(material.ca_cert))
        super().__init__(**self.config)

    def request(self, method, path, body):
        self.calls.append((method, path, copy.deepcopy(body)))
        route = unquote(urlsplit(path).path)
        if method == 'GET' and route.endswith('/secrets'):
            if self.fail_inventory:
                return 503, {}
            selector = parse_qs(urlsplit(path).query)['labelSelector'][0]
            label, value = selector.split('=', 1)
            return 200, {'items': [copy.deepcopy(v) for k, v in self.objects.items()
                              if '/secrets/' in k and v['metadata']['labels'].get(label) == value], 'metadata': {}}
        if method == 'POST':
            key = route + '/' + body['metadata']['name']
            if key in self.objects:
                return 409, {}
            record = copy.deepcopy(body)
            record['metadata'].update(uid='uid-' + str(len(self.objects)), resourceVersion='1')
            self.objects[key] = record
            if route.endswith('/pods') and self.lost_create:
                self.lost_create = False
                raise ConnectionAbortedError
            return 200, copy.deepcopy(record)
        if method == 'GET':
            if route not in self.objects:
                return 404, {}
            return 200, copy.deepcopy(self.objects[route])
        if method == 'PUT':
            current = self.objects[route]
            if current['metadata']['resourceVersion'] != body['metadata']['resourceVersion']:
                return 409, {}
            record = copy.deepcopy(body)
            record['metadata']['resourceVersion'] = str(int(body['metadata']['resourceVersion']) + 1)
            self.objects[route] = record
            return 200, copy.deepcopy(record)
        if method == 'DELETE':
            current = self.objects.get(route)
            if current is not None:
                if body['preconditions']['uid'] != current['metadata']['uid']:
                    return 409, {}
                if self.delay_delete:
                    current['metadata']['deletionTimestamp'] = 'pending'
                else:
                    del self.objects[route]
            return 200, {}
        raise AssertionError((method, route))


def retained_legacy_launch(provider, *, lost_create=False):
    provider.lost_create = lost_create
    if lost_create:
        try:
            provider.start_node(payload())
        except ProviderError:
            pass
    else:
        provider.start_node(payload())
    renamed = {}
    for path, record in provider.objects.items():
        meta = record['metadata']
        meta['name'] = meta['name'].replace('nabedra-', 'meshdb-', 1)
        for field in ('labels', 'annotations'):
            if field in meta:
                meta[field] = {k.replace('nabedra.io/', 'meshdb.io/', 1): v
                               for k, v in meta[field].items()}
        renamed[path.replace('/nabedra-', '/meshdb-', 1)] = record
    provider.objects = renamed
    provider.calls.clear()
    pod = provider.objects[provider._pod('meshdb-' + R)]
    return 'workers/meshdb-' + R + '/' + pod['metadata']['uid']


class KubernetesProviderTests(unittest.TestCase):
    def test_a02_legacy_inventory_retry_and_exact_uid_delete_survive_upgrade(self):
        provider = KubernetesFixture(self)
        resource = retained_legacy_launch(provider)
        self.assertEqual(provider.list_nodes()[0]['resource_id'], resource)
        selectors = [parse_qs(urlsplit(path).query)['labelSelector'][0]
                     for method, path, _ in provider.calls if urlsplit(path).path.endswith('/secrets')]
        self.assertEqual(selectors, ['nabedra.io/cluster=' + C, 'meshdb.io/cluster=' + C])
        self.assertEqual(provider.start_node(payload()), resource)
        self.assertFalse(any(method == 'POST' for method, _, _ in provider.calls))
        name, uid = resource.split('/')[1:]
        provider.objects[provider._pod(name)]['metadata']['uid'] = 'replacement'
        with self.assertRaises(ProviderError):
            provider.stop_node(resource)
        self.assertFalse(any(method == 'DELETE' for method, _, _ in provider.calls))
        provider.objects[provider._pod(name)]['metadata']['uid'] = uid
        provider.stop_node(resource)
        delete = next(body for method, _, body in provider.calls if method == 'DELETE')
        self.assertEqual(delete['preconditions'], {'uid': uid})
        secret = provider.objects[provider._secret(name)]
        self.assertEqual(secret['metadata']['annotations']['meshdb.io/terminated'], 'true')
        self.assertFalse(any(k.startswith('nabedra.io/') for k in secret['metadata']['annotations']))
        provider.calls.clear()
        restarted = KubernetesProvider(**provider.config)
        self.assertEqual(restarted.list_nodes()[0]['state'], 'terminated')
        with self.assertRaises(ProviderError):
            restarted.start_node(payload())
        self.assertFalse(any(method == 'POST' for method, _, _ in provider.calls))

    def test_a02_legacy_lost_create_retains_uid_in_original_namespace(self):
        provider = KubernetesFixture(self)
        resource = retained_legacy_launch(provider, lost_create=True)
        self.assertEqual(provider.list_nodes()[0]['resource_id'], resource)
        secret = provider.objects[provider._secret(resource.split('/')[1])]
        self.assertEqual(secret['metadata']['annotations']['meshdb.io/pod-uid'], resource.split('/')[2])
        self.assertEqual(provider.start_node(payload()), resource)
        self.assertFalse(any(method == 'POST' for method, _, _ in provider.calls))

    def test_a02_mixed_identity_namespaces_and_duplicate_launches_fail_closed(self):
        for field, key, value in [('labels', 'nabedra.io/cluster', C),
                                  ('labels', 'nabedra.io/launch', N),
                                  ('annotations', 'nabedra.io/pod-uid', 'forged')]:
            provider = KubernetesFixture(self)
            resource = retained_legacy_launch(provider)
            secret = provider.objects[provider._secret(resource.split('/')[1])]
            secret['metadata'][field][key] = value
            for call in (provider.list_nodes, lambda: provider.start_node(payload()),
                         lambda: provider.stop_node(resource)):
                with self.assertRaises(ProviderError):
                    call()
            self.assertFalse(any(method in ('POST', 'DELETE') for method, _, _ in provider.calls))
        provider = KubernetesFixture(self)
        provider.start_node(payload())
        new_objects = copy.deepcopy(provider.objects)
        retained_legacy_launch(provider)
        provider.objects.update(new_objects)
        for call in (provider.list_nodes, lambda: provider.start_node(payload())):
            with self.assertRaises(ProviderError):
                call()
        self.assertFalse(any(method == 'POST' for method, _, _ in provider.calls))

    def test_a02_launch_retry_uses_same_identity_and_bootstrap(self):
        provider = KubernetesFixture(self)
        first = provider.start_node(payload())
        second = provider.start_node(payload())
        self.assertEqual(first, second)
        creates = [c for c in provider.calls if c[0] == 'POST']
        self.assertEqual(len(creates), 2)  # one Secret and one Pod across both attempts
        pod = next(c[2] for c in creates if c[1].endswith('/pods'))
        self.assertEqual(pod['spec']['containers'][0]['command'][:2], ['python3', '-c'])
        self.assertIn("['nabedra-db', 'worker', '--bootstrap', path]", pod['spec']['containers'][0]['command'][2])
        self.assertEqual(pod['spec']['volumes'][0]['secret']['defaultMode'], 0o400)
        changed = payload()
        changed['bootstrap']['api_urls'] = ['https://different.example']
        with self.assertRaises(ProviderError):
            provider.start_node(changed)
        self.assertEqual(provider.list_nodes()[0]['resource_id'], first)

    def test_a02_lost_create_reply_reconciles_without_second_pod(self):
        provider = KubernetesFixture(self)
        provider.lost_create = True
        with self.assertRaises(ProviderError):
            provider.start_node(payload())
        inventory = provider.list_nodes()
        self.assertEqual(len(inventory), 1)
        first = inventory[0]['resource_id']
        self.assertEqual(provider.start_node(payload()), first)
        self.assertEqual(len([c for c in provider.calls if c[0] == 'POST' and c[1].endswith('/pods')]), 1)

    def test_a02_delete_requires_ownership_and_exact_uid(self):
        provider = KubernetesFixture(self)
        resource = provider.start_node(payload())
        namespace, name, uid = resource.split('/')
        key = provider._pod(name)
        provider.objects[key]['metadata']['uid'] = 'replacement-uid'
        with self.assertRaises(ProviderError):
            provider.stop_node(resource)
        self.assertFalse(any(c[0] == 'DELETE' for c in provider.calls))
        provider.objects[key]['metadata']['uid'] = uid
        provider.objects[key]['metadata']['labels']['nabedra.io/cluster'] = R
        with self.assertRaises(ProviderError):
            provider.stop_node(resource)
        self.assertFalse(any(c[0] == 'DELETE' for c in provider.calls))
        provider.objects[key]['metadata']['labels']['nabedra.io/cluster'] = C
        provider.stop_node(resource)
        deletion = next(c for c in provider.calls if c[0] == 'DELETE')
        self.assertEqual(deletion[2]['preconditions'], {'uid': uid})
        self.assertEqual(provider.list_nodes()[0]['state'], 'terminated')
        provider.stop_node(resource)
        with self.assertRaises(ProviderError):
            provider.start_node(payload())

    def test_a02_delete_ack_is_not_disappearance_and_evidence_survives_restart(self):
        provider = KubernetesFixture(self)
        resource = provider.start_node(payload())
        provider.delay_delete = True
        provider.stop_node(resource)
        self.assertEqual(provider.list_nodes()[0]['state'], 'stopping')
        name = resource.split('/')[1]
        del provider.objects[provider._pod(name)]
        provider.calls.clear()
        restarted = KubernetesProvider(**provider.config)
        self.assertEqual(restarted.list_nodes()[0], dict(resource_id=resource, cluster_id=C,
                                                       node_id=N, request_id=R, state='terminated'))

    def test_a02_inventory_failure_does_not_invent_absence(self):
        provider = KubernetesFixture(self)
        resource = provider.start_node(payload())
        provider.fail_inventory = True
        with self.assertRaises(ProviderError):
            provider.list_nodes()
        provider.fail_inventory = False
        self.assertEqual(provider.list_nodes()[0]['resource_id'], resource)
        self.assertFalse(any(c[0] == 'DELETE' for c in provider.calls))
