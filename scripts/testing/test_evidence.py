#!/usr/bin/env python3
import copy
import datetime as dt
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import evidence  # noqa: E402

SHA = "a" * 40


def good(**over):
    rec = evidence.new_record(
        "cache-store-model", ["U", "S"], result="pass", executed=12, failed=0,
        guarantees=["CACHE-G02"], scenarios=["K01"], sha=SHA, tree_clean=True,
        run={"url": None, "attempt": None, "request_id": "req-1", "runner": None,
             "date": "2026-11-22T12:00:00+00:00"},
    )
    rec.update(over)
    return rec


class EnvironmentTests(unittest.TestCase):
    def test_git_state_reports_sha_and_dirty_tree(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            (repo / "a").write_text("1")
            subprocess.run(["git", "add", "a"], cwd=repo, check=True)
            subprocess.run([*git, "commit", "-qm", "c"], cwd=repo, check=True)
            sha, clean = evidence.git_state(repo)
            self.assertRegex(sha, r"^[0-9a-f]{40}$")
            self.assertTrue(clean)
            (repo / "b").write_text("untracked")
            self.assertFalse(evidence.git_state(repo)[1])
            rec = evidence.new_record("c", ["U"], result="pass", executed=1, failed=0, repo=repo, env={})
            self.assertEqual((rec["sha"], rec["tree_clean"]), (sha, False))


class WriteTests(unittest.TestCase):
    def test_write_layout_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            now = dt.datetime(2026, 3, 9, tzinfo=dt.timezone.utc)
            path = evidence.write(good(), Path(tmp), now)
            self.assertEqual(path, Path(tmp) / "2026" / "03" / "req-1--cache-store-model.json")
            self.assertEqual(json.loads(path.read_text())["result"], "pass")
            with self.assertRaises(FileExistsError):
                evidence.write(good(), Path(tmp), now)

    def test_write_refuses_invalid_and_unsafe_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            bad = good()
            bad["assertions"]["executed"] = 0
            with self.assertRaises(evidence.EvidenceError):
                evidence.write(bad, Path(tmp))
            unsafe = copy.deepcopy(good())
            unsafe["run"]["request_id"] = "../escape"
            with self.assertRaises(evidence.EvidenceError):
                evidence.write(unsafe, Path(tmp))
            self.assertEqual(list(Path(tmp).rglob("*.json")), [])


if __name__ == "__main__":
    unittest.main()
