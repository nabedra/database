"""Exercise the deployment packaging CLI with real local files and OpenSSL."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import unittest

SCRIPT = Path(__file__).resolve().parent
NETWORK = {
    "cidr": "10.72.0.0/16", "zones": ["eu-west-1a", "eu-west-1b", "eu-west-1c"],
    "subnetCidrs": ["10.72.1.0/24", "10.72.2.0/24", "10.72.3.0/24"],
    "applications": ["10.72.0.0/16"],
}


class Deployment(unittest.TestCase):
    def test_private_bootstrap_bundles_describe_same_tls_members(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            network = root / "network.json"
            network.write_text(json.dumps(NETWORK))
            out = root / "bootstrap"
            subprocess.run(
                [sys.executable, "-B", SCRIPT / "prepare.py", "credentials", "--output", out,
                 "--network", network, "--domain", "fixture.internal", "--bootstrap-prefix", "fixture/cache"],
                check=True, capture_output=True,
            )
            index = json.loads((out / "secret-index.json").read_text())
            self.assertEqual(len(index), 16)
            self.assertEqual(out.stat().st_mode & 0o777, 0o700)
            self.assertEqual((out / "ca.key").stat().st_mode & 0o777, 0o600)
            control = [tomllib.loads(json.loads((out / f"controller-{i}.json").read_text())["files"]["node.toml"])
                       for i in range(1, 4)]
            self.assertEqual(len({item["cluster_id"] for item in control}), 1)
            self.assertEqual(len({json.dumps(item["voters"], sort_keys=True) for item in control}), 1)
            operator_files = json.loads((out / "operator.json").read_text())["files"]
            self.assertNotIn("ca.key", operator_files)
            for i in range(1, 13):
                worker_files = json.loads((out / f"worker-{i}.json").read_text())["files"]
                self.assertEqual(set(worker_files), {"node.toml", "node.pem", "node.key", "ca.pem"})
                worker = tomllib.loads(worker_files["node.toml"])
                member = tomllib.loads(operator_files[f"member-{i}.toml"])
                self.assertEqual(worker["peer"], member["peer"])
                self.assertEqual(worker["zone"], member["zone"])
                self.assertEqual(worker["client"]["users"][0]["key_prefixes"], ["nb:catalog:"])
                probe = subprocess.run(
                    ["openssl", "x509", "-outform", "DER"], input=worker_files["node.pem"].encode(),
                    check=True, capture_output=True,
                )
                pin = hashlib.sha256(probe.stdout).digest()
                self.assertEqual(worker["peer"]["fingerprints"], [list(pin)])

    def test_artifact_contains_no_bootstrap_secrets(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / "binary"
            binary.write_text("fixture binary")
            artifact = root / "cache.tar.gz"
            result = subprocess.run(
                [sys.executable, "-B", SCRIPT / "prepare.py", "artifact", "--binary", binary,
                 "--clockbound-daemon", binary, "--output", artifact],
                text=True, check=True, capture_output=True,
            )
            self.assertEqual(result.stdout.strip(), hashlib.sha256(artifact.read_bytes()).hexdigest())
            with tarfile.open(artifact) as archive:
                self.assertEqual(set(archive.getnames()), {
                    "nabedra-db", "clockbound", "bootstrap.sh", "reconcile.py", "observations.py",
                })


if __name__ == "__main__":
    unittest.main()
