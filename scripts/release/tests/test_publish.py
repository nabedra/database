"""Exercise the release driver against local Git and stubbed registry clients."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPTS = Path(__file__).resolve().parents[1]
FIRST, SECOND = "nabedra-check", "nabedra-rt"
WHEEL, SDIST = "nabedra-0.3.0-py3-none-any.whl", "nabedra-0.3.0.tar.gz"
CARGO_TOKEN = "fixture-crates-credential"
PYPI_TOKEN = "fixture-pypi-credential="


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
pypi_token = os.environ.get("TWINE_PASSWORD", "")
assert not any(os.environ.get(key) for key in ("PYPIP_TOKEN", "PYPI_API_TOKEN", "DATABASE_SECRET"))
assert not cargo_token or (name == "cargo-slot" and args[0] == "publish")
assert not pypi_token or args[:3] == ["-m", "twine", "upload"]
assert all(token not in arg for arg in args for token in (cargo_token, pypi_token) if token)

def save():
    pending = state_path.with_suffix(".tmp")
    pending.write_text(json.dumps(state))
    pending.replace(state_path)

if name == "curl" and args[-1].startswith("https://pypi.org/"):
    if args[-1].endswith("/nabedra/json"):
        print(json.dumps({"releases": state.get("pypi_releases", {})}))
    elif not state["pypi"]:
        print("\n404")
        sys.exit()
    else:
        print(json.dumps({"urls": list(state["pypi"].values())}))
    print(200)
elif name == "curl":
    crate = args[-1].rsplit("/", 1)[-1]
    record = state["registry"].get(crate)
    if record is None:
        print(404 if "--output" in args else "\n404")
    else:
        if "--output" in args:
            Path(args[args.index("--output") + 1]).write_text(json.dumps(record) + "\n")
        else:
            print(json.dumps(record))
        print(200)
elif name == "sleep":
    state["events"].append(["sleep", *args])
    save()
elif name == "cargo-slot" and args[0] == "build":
    assert "--no-default-features" not in args
elif name == "cargo-slot" and "--workspace" in args:
    assert args[0] == "publish" and "--dry-run" in args and "--locked" in args
    state["events"].append(["cargo", "dry-run"])
    save()
    for crate in ("nabedra-check", "nabedra-rt"):
        print(f"Verifying {crate} v0.3.0 (...)")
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
        assert cargo_token == "fixture-crates-credential"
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
    dist = Path(args[args.index("--outdir") + 1])
    state["builds"] += 1
    save()
    for name in ("nabedra-0.3.0-py3-none-any.whl", "nabedra-0.3.0.tar.gz"):
        (dist / name).write_bytes(f"{name} build {state['builds']}".encode())
elif args[:3] == ["-m", "twine", "check"]:
    pass
elif args[:3] == ["-m", "twine", "upload"]:
    assert os.environ["TWINE_USERNAME"] == "__token__"
    assert pypi_token == "fixture-pypi-credential="
    assert "--skip-existing" not in args
    archive = Path(args[-1])
    state["events"].append(["twine", archive.name])
    if state.get("twine_failure") == archive.name:
        save()
        print(pypi_token, file=sys.stderr)
        sys.exit(1)
    state["pypi"][archive.name] = {
        "filename": archive.name, "yanked": False,
        "digests": {"sha256": hashlib.sha256(archive.read_bytes()).hexdigest()},
    }
    save()
elif args[:2] == ["-m", "venv"]:
    client = Path(args[-1]) / "bin"
    client.mkdir(parents=True)
    python = client / "python"
    python.write_text("#!/bin/sh\nexit 0\n")
    python.chmod(0o755)
elif args[0].endswith("/scripts/acceptance_nabedra.py"):
    assert {"--binary", "--python", "--output"} <= set(args)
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
        self.save({"registry": {}, "events": [], "failures": {}, "pypi": {}, "builds": 0})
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
            "CARGO_REGISTRY_TOKEN": "unused-env-token",
            "PYPI_API_TOKEN": "unused-env-token",
            "NABEDRA_RELEASE_STATE": str(root / "state"),
        }

        release = self.repo / "scripts" / "release"
        release.mkdir(parents=True)
        for name in ("publish.sh", "prepare.py", "python_release.py", "version.py"):
            (release / name).write_text((SCRIPTS / name).read_text(encoding="utf-8"), encoding="utf-8")
        (release / "version.py").rename(release / "version_editor.py")
        (release / "version.py").write_text(
            "from version_editor import RELEASE_VERSION, ROOT, VERSION_FORMAT\n"
            "if __name__ == '__main__':\n"
            "    import sys\n"
            "    selected = sys.argv[2] if sys.argv[1] == 'set' else '0.3.0'\n"
            "    (ROOT / 'chosen-version').write_text(selected)\n"
        )
        for name in ("acceptance_nabedra.py", "acceptance_nodes.py", "local_store.py"):
            (release.parent / name).touch()
        (release / "publish_order.txt").write_text(f"{FIRST}\n{SECOND}\n", encoding="utf-8")
        server = self.repo / "server"
        server.mkdir()
        (server / "Cargo.toml").write_text('[workspace.package]\nversion = "0.3.0"\n')
        python = self.repo / "orm/python"
        python.mkdir(parents=True)
        (python / "pyproject.toml").write_text('[project]\nname = "release-fixture"\n', encoding="utf-8")
        (self.repo / ".gitignore").write_text("/server/target/\nbuild/\n__pycache__/\n.env\n", encoding="utf-8")
        (self.repo / ".env").write_text(
            f"CARGO_REGISTRY_TOKEN='{CARGO_TOKEN}'\n"
            f'export PYPIP_TOKEN="{PYPI_TOKEN}" # fixture\n'
            "DATABASE_SECRET=do-not-export\n"
            "side_effect=$(touch dotenv-executed)\n"
        )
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

    def test_prepare_combines_main_and_both_registries(self):
        state = self.state()
        state["registry"][SECOND] = {**index_entry(SECOND), "vers": "0.3.8"}
        state["pypi_releases"] = {"0.3.9": [], "0.3.10rc1": []}
        self.save(state)
        chosen = self.repo / "chosen-version"

        def prepare(*args):
            environment = {key: value for key, value in self.env.items()
                           if key not in {"CARGO_REGISTRY_TOKEN", "PYPI_API_TOKEN"}}
            return subprocess.run(
                ["python3", "scripts/release/prepare.py", *args], cwd=self.repo, env=environment,
                capture_output=True, text=True, timeout=15,
            )

        result = prepare("0.3.8")
        self.assertIn(f"already registered on {SECOND}", result.stderr)
        result = prepare("0.3.9")
        self.assertIn("already registered on PyPI", result.stderr)
        self.assertFalse(chosen.exists())
        result = prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(chosen.read_text(), "0.3.10")
        chosen.unlink()
        result = prepare("0.4.0-rc.2")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(chosen.read_text(), "0.4.0-rc.2")
        chosen.unlink()
        state["registry"].clear()
        state["pypi_releases"] = {"0.2.9": []}
        self.save(state)
        result = prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(chosen.read_text(), "0.3.0")
        chosen.unlink()
        state["registry"][FIRST] = index_entry(FIRST)
        self.save(state)
        result = prepare()
        self.assertIn("Could not identify a unique local release on main", result.stderr)
        retained = Path(self.env["NABEDRA_RELEASE_STATE"]) / f"0.3.0-{self.sha}"
        retained.mkdir(parents=True)
        (retained / "sha256.json").touch()
        result = prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"Resume 0.3.0 from its original release SHA {self.sha}", result.stdout)
        self.assertEqual(self.state()["events"], [])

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
            uploads, [["publish", FIRST], ["publish", SECOND], ["publish", SECOND],
                      ["twine", WHEEL], ["twine", SDIST]]
        )

    def test_retry_uses_registry_delay_and_redacts_twine_failure(self):
        state = self.state()
        state["failures"][FIRST] = "failed to publish (status 429 Too Many Requests)\nRetry-After: 7"
        state["twine_failure"] = SDIST
        self.save(state)
        result = self.publish()
        self.assertNotEqual(result.returncode, 0)
        for token in (CARGO_TOKEN, PYPI_TOKEN):
            self.assertNotIn(token, result.stdout + result.stderr)
        self.assertIn(["sleep", "7"], self.state()["events"])
        self.assertIn(["twine", SDIST], self.state()["events"])
        self.assertFalse((self.repo / "dotenv-executed").exists())
        self.assertEqual(set(self.state()["pypi"]), {WHEEL})
        state = self.state()
        del state["twine_failure"]
        self.save(state)
        resumed = self.publish()
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertEqual(set(self.state()["pypi"]), {WHEEL, SDIST})
        self.assertEqual(self.state()["builds"], 1)
        self.assertEqual(self.state()["events"].count(["twine", WHEEL]), 1)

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
        self.assertIn("Would upload missing Python archives", result.stdout)
        self.assertEqual(self.state()["events"], [["cargo", "dry-run"], ["package", FIRST]])

    def test_python_build_excludes_ignored_checkout_files(self):
        ignored = self.repo / "orm/python/src/nabedra/build"
        ignored.mkdir(parents=True)
        (ignored / "__init__.py").touch()
        self.assertEqual(self.git("status", "--porcelain"), "")
        result = self.publish("--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_pypi_files_without_retained_archives_stop_before_build(self):
        state = self.state()
        state["pypi"][WHEEL] = {
            "filename": WHEEL, "yanked": False, "digests": {"sha256": "0" * 64},
        }
        self.save(state)
        result = self.publish()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"PyPI already shows {WHEEL}", result.stderr)
        self.assertEqual(self.state()["builds"], 0)

    def test_check_packages_rehearses_an_off_main_sha(self):
        self.git("fetch", "origin", "main")
        self.git("switch", "--detach", "-q")
        self.git("commit", "-qm", "off-main", "--allow-empty", "--no-gpg-sign")
        # A nonpublishing package check accepts the branch SHA and exercises
        # workspace package selection without querying public registries.
        result = self.publish("--check-packages", sha=self.git("rev-parse", "HEAD"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.state()["events"], [["cargo", "dry-run"]])

    def test_pypi_mismatch_stops_before_cargo_upload(self):
        rehearsal = self.publish("--dry-run")
        self.assertEqual(rehearsal.returncode, 0, rehearsal.stderr)
        state = self.state()
        state["pypi"][WHEEL] = {
            "filename": WHEEL, "yanked": False, "digests": {"sha256": "0" * 64},
        }
        self.save(state)
        result = self.publish()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"PyPI file {WHEEL} differs", result.stderr)
        self.assertEqual(self.state()["events"], [["cargo", "dry-run"]])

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
