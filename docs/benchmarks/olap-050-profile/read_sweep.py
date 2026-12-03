from argparse import Namespace
import json
from pathlib import Path
import random
import socket
import time

from benchmark_three_vm import NabedraBackend, SEED, equal, fixture, oracle

root = Path("/mnt/bench")
settings = Namespace(nabedra_url="https://192.168.247.11:8040",
                     nabedra_auth_file=Path("/home/ubuntu/nb-test/auth"),
                     nabedra_ca_file=Path("/home/ubuntu/nb-test/ca.pem"),
                     timeout=120, batch_size=5000)
backend = NabedraBackend(settings)
backend.topology()
paired = json.loads((root / "results/paired-final.json").read_text())
rows, nations, digest = fixture(99000, 1000, root / "data/supplier.jsonl",
                                root / "data/nation.jsonl")
equal(digest, paired["fixture"]["sha256"])
nation = paired["fixture"]["filter_nation"]
expected = oracle(rows, nations, nation)
marker = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sequence = 0
for trial in range(1, 4):
    backend.table = backend.database.table(f"{paired['run']}_{trial}")
    equal(backend.count(), len(rows))
    equal(backend.point(rows[-1]["id"]), rows[-1])
    rng = random.Random(SEED + trial)
    for repeat in range(5):
        row = rows[rng.randrange(len(rows))]
        operations = [
            ("point", lambda: backend.point(row["id"]), row),
            ("projection", lambda: backend.filter_projection(nation), expected["filter_projection"]),
            ("grouped", backend.grouped_aggregation, expected["grouped_aggregation"]),
            ("count", backend.count, len(rows)),
        ]
        rng.shuffle(operations)
        for name, operation, oracle_value in operations:
            sequence += 1
            marker.sendto(b"start", ("192.168.247.1", 49000 + sequence))
            start = time.perf_counter_ns()
            actual = operation()
            elapsed = time.perf_counter_ns() - start
            marker.sendto(b"end", ("192.168.247.1", 49100 + sequence))
            equal(actual, oracle_value)
            print(json.dumps({"sequence": sequence, "trial": trial, "repeat": repeat,
                              "operation": name, "elapsed_ns": elapsed}), flush=True)
backend.close()
