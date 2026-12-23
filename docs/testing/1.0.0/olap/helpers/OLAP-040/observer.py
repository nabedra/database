"""Runs in a container that sees every process of the host.

scan OUT IDS    keeps each command line and environment that any process of the containers named in
                IDS ever had.
pcap FILE SECRETS
                searches a capture of the traffic between the machines and says what it was made of.
"""
import base64
import json
import mmap
import os
import struct
import sys
import time


def scan(out_path, ids_path):
    seen = set()
    ids, read_at = [], 0.0
    with open(out_path, 'a') as out:
        while True:
            if time.time() - read_at > 0.1:
                try:
                    with open(ids_path) as source:
                        ids = source.read().split()
                except OSError:
                    ids = []
                read_at = time.time()
            for entry in os.listdir('/proc'):
                if not entry.isdigit():
                    continue
                try:
                    with open(f'/proc/{entry}/cgroup') as source:
                        group = source.read()
                    found = next((i for i in ids if i in group), None)
                    if found is None:
                        continue
                    with open(f'/proc/{entry}/cmdline', 'rb') as source:
                        command = source.read()
                    with open(f'/proc/{entry}/environ', 'rb') as source:
                        environment = source.read()
                except OSError:
                    continue
                key = (found, command, environment)
                if key in seen:
                    continue
                seen.add(key)
                out.write(json.dumps({'container': found, 'cmdline': base64.b64encode(command).decode(),
                                      'environ': base64.b64encode(environment).decode()}) + '\n')
                out.flush()
            time.sleep(0.03)


def packets(path):
    with open(path, 'rb') as source:
        header = source.read(24)
        order = '<' if header[:4] in (b'\xd4\xc3\xb2\xa1', b'\x4d\x3c\xb2\xa1') else '>'
        while True:
            record = source.read(16)
            if len(record) < 16:
                return
            _, _, length, _ = struct.unpack(order + 'IIII', record)
            data = source.read(length)
            if len(data) < length:
                return
            yield data


def pcap(path, secrets_path):
    with open(secrets_path) as source:
        secrets = {name: base64.b64decode(value) for name, value in json.load(source).items()}
    tcp, udp = {}, {}
    result = {'bytes': os.path.getsize(path), 'packets': 0, 'tcp_payload_bytes': 0, 'udp_datagrams': 0,
              'udp_payload_bytes': 0, 'found': {}}
    in_payload = result['found']
    for data in packets(path):
        result['packets'] += 1
        if data[12:14] != b'\x08\x00':
            continue
        ip = data[14:]
        size = (ip[0] & 15) * 4
        total = struct.unpack('>H', ip[2:4])[0] or len(ip)
        source, target = ip[12:16], ip[16:20]
        body = ip[size:total]
        if ip[9] == 6 and len(body) >= 20:
            a, b, sequence = struct.unpack('>HHI', body[:8])
            payload = body[(body[12] >> 4) * 4:]
            key = (source, a, target, b)
            if body[13] & 2:  # SYN: a new connection in this direction
                if key in tcp and tcp[key]['first'] is not None:
                    tcp[(source, a, target, b, sequence)] = tcp.pop(key)
                tcp[key] = {'start': (sequence + 1) & 0xffffffff, 'first': None}
            if payload:
                result['tcp_payload_bytes'] += len(payload)
                flow = tcp.setdefault(key, {'start': None, 'first': None})
                if flow['first'] is None and flow['start'] in (sequence, None):
                    flow['first'] = payload[:200]
        elif ip[9] == 17:
            payload = body[8:]
            result['udp_datagrams'] += 1
            result['udp_payload_bytes'] += len(payload)
            udp[payload[:1]] = udp.get(payload[:1], 0) + 1
        else:
            continue
        for name, value in secrets.items():
            if value in payload:
                in_payload[name] = in_payload.get(name, 0) + 1
    directions = [f for f in tcp.values() if f['first'] is not None]
    result['tcp_directions_with_data'] = len(directions)
    result['tcp_directions_tls'] = sum(f['first'][:2] in (b'\x16\x03', b'\x15\x03') for f in directions)
    result['tcp_not_tls'] = [['.'.join(map(str, key[0])), '.'.join(map(str, key[2])),
                              base64.b64encode(f['first']).decode()]
                             for key, f in tcp.items() if f['first'] is not None
                             and f['first'][:2] not in (b'\x16\x03', b'\x15\x03')][:400]
    result['udp_first_bytes'] = {k.hex(): v for k, v in sorted(udp.items(), key=lambda kv: -kv[1])[:8]}
    with open(path, 'rb') as source, mmap.mmap(source.fileno(), 0, access=mmap.ACCESS_READ) as whole:
        result['anywhere_in_the_capture'] = [name for name, value in secrets.items() if whole.find(value) >= 0]
    print(json.dumps(result))


if __name__ == '__main__':
    if sys.argv[1] == 'scan':
        scan(sys.argv[2], sys.argv[3])
    else:
        pcap(sys.argv[2], sys.argv[3])
