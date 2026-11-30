"""Exercise the release driver against local Git and stubbed registry clients."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "publish.sh"
FIRST, SECOND = "nabedra-check", "nabedra-rt"
CARGO_TOKEN = "fixture-crates-credential"
PYPI_TOKEN = "fixture-pypi-credential"


STUB = r"""
import hashlib
import json
import os
from pathlib import Path
import sys

name = Path(sys.argv[0]).name
args = sys.argv[1:]
state_path = Path(os.environ["RELEASE_FIXTURE"])
state = json.loads(state_path.read_text())
cargo_token = os.environ.get("CARGO_REGISTRY_TOKEN", "")
pypi_token = os.environ.get("PYPI_API_TOKEN", "")
assert all(token not in arg for arg in args for token in (cargo_token, pypi_token) if token)

def save():
    pending = state_path.with_suffix(".tmp")
    pending.write_text(json.dumps(state))
    pending.replace(state_path)

if name == "curl":
    crate = args[-1].rsplit("/", 1)[-1]
    record = state["registry"].get(crate)
    if record is None:
        print(404)
    else:
        Path(args[args.index("--output") + 1]).write_text(json.dumps(record) + "\n")
        print(200)
elif name == "sleep":
    state["events"].append(["sleep", *args])
    save()
elif name == "cargo-slot" and "--workspace" in args:
    assert args[0] == "publish" and "--dry-run" in args and "--locked" in args
    state["events"].append(["cargo", "dry-run"])
    save()
elif name == "cargo-slot":
    action = args[0]
    crate = args[args.index("--package") + 1]
    state["events"].append([action, crate])
    data = crate.encode()
    if action == "package":
        target = Path(args[args.index("--target-dir") + 1])
        tarball = target / "package" / f"{crate}-0.3.0.crate"
        tarball.parent.mkdir(parents=True, exist_ok=True)
        tarball.write_bytes(data)
    else:
        assert action == "publish"
        failure = state["failures"].pop(crate, None)
        if failure is not None:
            save()
            print(f"{failure} {cargo_token}", file=sys.stderr)
            sys.exit(101)
        state["registry"][crate] = {
            "vers": "0.3.0", "cksum": hashlib.sha256(data).hexdigest(), "yanked": False,
        }
    save()
elif args == ["scripts/release/version.py", "check"]:
    print("0.3.0")
elif args == ["-c", "import build, twine"]:
    pass
elif args[:2] == ["-m", "build"]:
    source = Path(args[-1])
    assert (source / "pyproject.toml").is_file()
    assert not (source / "src/nabedra/build").exists()
    assert not cargo_token and not pypi_token
    Path(args[args.index("--outdir") + 1]).mkdir()
elif args[:3] == ["-m", "twine", "check"]:
    pass
elif args[:3] == ["-m", "twine", "upload"]:
    assert os.environ["TWINE_USERNAME"] == "__token__"
    assert os.environ["TWINE_PASSWORD"] == pypi_token
    state["events"].append(["twine", "upload"])
    save()
    if state.get("twine_failure"):
        print(pypi_token, file=sys.stderr)
        sys.exit(1)
else:
    os.execv(sys.executable, [sys.executable, *args])
"""


def index_entry(crate, *, yanked=False):
    return {
        "vers": "0.3.0",
        "cksum": hashlib.sha256(crate.encode()).hexdigest(),
        "yanked": yanked,
    }


class PublishTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name)
        self.repo = root / "repo"
        self.repo.mkdir()
        self.fixture = root / "fixture.json"
        self.save({"registry": {}, "events": [], "failures": {}})
        bindir = root / "bin"
        bindir.mkdir()
        for name in ("python3", "cargo-slot", "curl", "sleep"):
            path = bindir / name
            path.write_text(f"#!{sys.executable}\n{STUB}", encoding="utf-8")
            path.chmod(0o755)
        self.env = {
            **os.environ,
            "PATH": f"{bindir}:{os.environ['PATH']}",
            "RELEASE_FIXTURE": str(self.fixture),
            "CARGO_REGISTRY_TOKEN": CARGO_TOKEN,
            "PYPI_API_TOKEN": PYPI_TOKEN,
        }

        release = self.repo / "scripts" / "release"
        release.mkdir(parents=True)
        shutil.copy2(os.environ.get("PUBLISH_SCRIPT_UNDER_TEST", SCRIPT), release / "publish.sh")
        (release / "publish_order.txt").write_text(f"{FIRST}\n{SECOND}\n", encoding="utf-8")
        (self.repo / "server").mkdir()
        python = self.repo / "orm/python"
        python.mkdir(parents=True)
        (python / "pyproject.toml").write_text('[project]\nname = "release-fixture"\n', encoding="utf-8")
        (self.repo / ".gitignore").write_text("/server/target/\nbuild/\n", encoding="utf-8")
        self.git("init", "-qb", "main")
        self.git("add", ".")
        self.git("commit", "-qm", "release", "--no-gpg-sign")
        self.sha = self.git("rev-parse", "HEAD")
        self.git("remote", "add", "origin", ".")

    def git(self, *args):
        return subprocess.check_output(
            ["git", "-c", "user.name=Release fixture", "-c", "user.email=fixture@example.invalid", *args],
            cwd=self.repo,
            text=True,
        ).strip()

    def save(self, state):
        self.fixture.write_text(json.dumps(state), encoding="utf-8")

    def state(self):
        return json.loads(self.fixture.read_text(encoding="utf-8"))

    def publish(self, *args, sha=None):
        return subprocess.run(
            ["bash", "-x", "scripts/release/publish.sh", *args, sha or self.sha],
            cwd=self.repo,
            env=self.env,
            capture_output=True,
            text=True,
            timeout=15,
        )

    def test_wrong_checksum_stops_before_any_upload(self):
        state = self.state()
        state["registry"][FIRST] = index_entry("different archive")
        self.save(state)
        result = self.publish()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn(f"{FIRST} 0.3.0 checksum mismatch", result.stderr)
        self.assertEqual(self.state()["events"], [["package", FIRST]])

    def test_yanked_version_is_not_skipped(self):
        state = self.state()
        state["registry"][FIRST] = index_entry(FIRST, yanked=True)
        self.save(state)
        result = self.publish()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn(f"{FIRST} 0.3.0 is yanked", result.stderr)
        self.assertEqual(self.state()["events"], [])

    def test_matching_archive_is_skipped_on_resume(self):
        state = self.state()
        state["failures"][SECOND] = "network error"
        self.save(state)
        first = self.publish()
        self.assertNotEqual(first.returncode, 0)
        self.assertIn("network error", first.stderr)
        self.assertNotIn(CARGO_TOKEN, first.stderr + first.stdout)
        self.assertEqual(set(self.state()["registry"]), {FIRST})

        resumed = self.publish()
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertIn(f"Skipping {FIRST} 0.3.0", resumed.stdout)
        uploads = [event for event in self.state()["events"] if event[0] != "package"]
        self.assertEqual(
            uploads, [["publish", FIRST], ["publish", SECOND], ["publish", SECOND], ["twine", "upload"]]
        )

    def test_retry_uses_registry_delay_and_redacts_twine_failure(self):
        state = self.state()
        state["failures"][FIRST] = "failed to publish (status 429 Too Many Requests)\nRetry-After: 7"
        state["twine_failure"] = True
        self.save(state)
        result = self.publish()
        self.assertNotEqual(result.returncode, 0)
        for token in (CARGO_TOKEN, PYPI_TOKEN):
            self.assertNotIn(token, result.stdout + result.stderr)
        self.assertIn(["sleep", "7"], self.state()["events"])
        self.assertIn(["twine", "upload"], self.state()["events"])

    def test_retry_accepts_crates_io_response_date(self):
        state = self.state()
        state["failures"][FIRST] = (
            "status 429 Too Many Requests: Please try again after Wed, 01 Jan 2020 00:00:00 GMT"
        )
        self.save(state)
        result = self.publish()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(["sleep", "1"], self.state()["events"])

    def test_dry_run_checks_known_archive_and_never_uploads(self):
        state = self.state()
        state["registry"][FIRST] = index_entry(FIRST)
        self.save(state)
        result = self.publish("--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"Skipping {FIRST} 0.3.0", result.stdout)
        self.assertIn(f"Would publish {SECOND} 0.3.0", result.stdout)
        self.assertIn("Would upload the wheel and sdist", result.stdout)
        self.assertEqual(self.state()["events"], [["cargo", "dry-run"], ["package", FIRST]])

    def test_python_build_excludes_ignored_checkout_files(self):
        ignored = self.repo / "orm/python/src/nabedra/build"
        ignored.mkdir(parents=True)
        (ignored / "__init__.py").touch()
        self.assertEqual(self.git("status", "--porcelain"), "")
        result = self.publish("--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_checkout_guards(self):
        wrong_head = self.publish("--dry-run", sha="1" * 40)
        self.assertIn("HEAD differs", wrong_head.stderr)
        (self.repo / "dirty").touch()
        dirty = self.publish("--dry-run")
        self.assertIn("Worktree must be clean", dirty.stderr)
        (self.repo / "dirty").unlink()
        self.git("switch", "--detach", "-q")
        self.git("commit", "-qm", "off-main", "--allow-empty", "--no-gpg-sign")
        off_main = self.publish("--dry-run", sha=self.git("rev-parse", "HEAD"))
        self.assertIn("is not on origin/main", off_main.stderr)
        self.assertEqual(self.state()["events"], [])


if __name__ == "__main__":
    unittest.main()
