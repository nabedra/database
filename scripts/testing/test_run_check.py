#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
import unittest.mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_check  # noqa: E402

HERE = Path(__file__).resolve().parent
FIXTURE_CHECKS = HERE / "testdata" / "matrix" / "checks"

def check_data(**over):
    data = {
        "id": "demo", "module": "testing", "kinds": ["U"], "guarantees": [], "scenarios": [],
        "tiers": ["T0"], "command": ["true"], "cwd": ".", "timeout_s": 30, "needs": [],
        "result_parser": "exit-code",
    }
    data.update(over)
    return data


class CheckFileTests(unittest.TestCase):
    def test_fixture_checks_load(self):
        checks = run_check.load_all(FIXTURE_CHECKS, {"cache", "events", "testing", "misc"})
        self.assertEqual([c.id for c in checks], ["cache-sim", "cache-unit", "events-unit"])

    def test_repository_checks_load(self):
        checks = run_check.load_all(run_check.CHECKS_DIR, run_check.module_names())
        self.assertIn("testing-matrix", [c.id for c in checks])

    def test_invalid_check_files(self):
        cases = {
            "unknown field": check_data(colour="red"),
            "missing field": {k: v for k, v in check_data().items() if k != "command"},
            "bad kind": check_data(kinds=["Z"]),
            "bad tier": check_data(tiers=["T9"]),
            "bad need": check_data(needs=["gpu"]),
            "bad parser": check_data(result_parser="junit"),
            "absolute cwd": check_data(cwd="/tmp"),
            "escaping cwd": check_data(cwd="../x"),
            "bad guarantee": check_data(guarantees=["CACHE-2"]),
            "unknown module": check_data(module="nope"),
            "bool timeout": check_data(timeout_s=True),
            "T without tlc parser": check_data(kinds=["T"], needs=["tlc"]),
            "T without tlc need": check_data(kinds=["T"], result_parser="tlc"),
        }
        for name, data in cases.items():
            with self.subTest(name), self.assertRaises(run_check.CheckError):
                run_check.parse_check(data, Path("demo.toml"), {"testing", "misc"})

    def test_id_must_match_file_name(self):
        with self.assertRaises(run_check.CheckError) as cm:
            run_check.parse_check(check_data(), Path("other.toml"))
        self.assertIn("does not match the file name", str(cm.exception))


class ExecuteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.repo = Path(tmp.name)
        g = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
        subprocess.run(["git", "init", "-q"], cwd=cls.repo, check=True)
        (cls.repo / "fake_tests.py").write_text(textwrap.dedent("""
            import os, sys, time
            mode = sys.argv[1]
            if mode == "ok":
                print("Ran 3 tests in 0.001s"); print(); print("OK")
            elif mode == "zero":
                print("Ran 0 tests in 0.000s"); print(); print("NO TESTS RAN")
            elif mode == "fail":
                print("Ran 3 tests in 0.001s"); print(); print("FAILED (failures=1)"); sys.exit(1)
            elif mode == "skip":
                print("not-run: missing fixture")
                print("Ran 1 test in 0.001s"); print(); print("OK")
            elif mode == "s3":
                print("nabedra-s3-requests: 12 prefix=runs/req-s3/")
                print("nabedra-s3-requests: 3")
                print("some log: nabedra-s3-requests: 100")
                print("nabedra-s3-requests: 42bad")
                sys.exit(1)
            elif mode == "env":
                print("rid=" + os.environ["NABEDRA_REQUEST_ID"] + " knob=" + os.environ["KNOB"])
            elif mode.startswith("jobs-"):
                print("jobs=" + os.environ["CARGO_BUILD_JOBS"])
            elif mode == "sleep":
                time.sleep(30)
            elif mode == "tla-big":
                import json
                detail = "x" * 300
                facts = {"spec": "specs/x/X", "mode": "exhaustive", "tier": "T1", "tools": "tlc 1.8.0",
                         "runs": [{"cfg": f"X.v{i}.cfg", "verdict": "pass", "detail": detail} for i in range(20)],
                         "mutants": [{"name": f"m{i:02d}", "expect": "Inv", "observed": "Inv" if i else "none",
                                      "ok": i != 0, "cex_length": 7, "detail": detail} for i in range(50)]}
                arts = [{"name": f"tla/mutant-m{i:02d}.log", "sha256": "0" * 64} for i in range(39)]
                arts.append({"name": "tla/summary.json", "sha256": "1" * 64})
                print("nabedra-tla-summary: " + json.dumps({
                    "verdict": "fail", "executed": 71, "failed": 1, "tla": facts, "not_run": [],
                    "artifacts": arts}))
                sys.exit(1)
            elif mode == "tla-errors":
                import json
                print("nabedra-tla-summary: " + json.dumps({
                    "verdict": "error", "executed": 100, "failed": 0, "artifacts": [],
                    "not_run": [{"id": "tlc-error", "reason": f"seed-{i}.ndjson: " + "x" * 250} for i in range(100)],
                    "tla": {"spec": "s", "mode": "trace", "tier": "T1", "tools": "t",
                            "traces": {"checked": 100, "accepted": 0, "rejected": 0, "failing": []}}}))
                sys.exit(3)
            elif mode == "tla-bad-facts":
                import json
                print("nabedra-tla-summary: " + json.dumps({
                    "verdict": "pass", "executed": 3, "failed": 0, "not_run": [], "artifacts": [],
                    "tla": {"mode": "exhaustive", "nonsense": 1}}))
            elif mode.startswith("tla-"):
                import json
                facts = {"spec": "specs/x/X", "mode": "simulation", "tier": "T2", "tools": "tlc 1.8.0"}
                verdict = mode[4:]
                print("nabedra-tla-summary: " + json.dumps({
                    "verdict": verdict, "executed": 1, "failed": 0, "tla": facts,
                    "not_run": [] if verdict == "pass" else [{"id": "b", "reason": "time budget"}],
                    "artifacts": [{"name": "tla/X.log", "sha256": "0" * 64}]}))
                sys.exit({"pass": 0, "not-run": 2}[verdict])
        """))
        subprocess.run(["git", "add", "."], cwd=cls.repo, check=True)
        subprocess.run([*g, "commit", "-qm", "c"], cwd=cls.repo, check=True)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.evidence = root / "evidence"
        self.logs = root / "logs"

    def run_mode(self, mode, parser="unittest", **over):
        check = run_check.parse_check(check_data(
            command=["python3", "fake_tests.py", mode], result_parser=parser, **over))
        return run_check.execute(check, evidence_dir=self.evidence, log_dir=self.logs,
                                 request_id=f"req-{mode}", env=dict(os.environ), echo=False, repo=self.repo)

    def test_pass_writes_valid_record_and_log(self):
        record, path = self.run_mode("ok")
        self.assertEqual(record["result"], "pass")
        self.assertEqual(record["assertions"]["executed"], 3)
        self.assertTrue(record["tree_clean"])
        self.assertEqual(json.loads(path.read_text()), record)
        self.assertEqual(path.name, "req-ok--demo.json")
        log = self.logs / "req-ok--demo.log"
        self.assertIn("Ran 3 tests", log.read_text())
        self.assertEqual(record["artifacts"][0]["name"], log.name)

    def test_tlc_record_carries_tla_facts_and_mode(self):
        # The tlc need is left out so that the fake command runs without Docker.
        record, path = self.run_mode("tla-pass", parser="tlc")
        self.assertEqual(record["result"], "pass")
        self.assertEqual(record["tla"]["mode"], "simulation")
        self.assertEqual(record["mode"], {"tla": "simulation"})
        self.assertIn("tla/X.log", [a["name"] for a in record["artifacts"]])
        record, _ = self.run_mode("tla-not-run", parser="tlc")
        self.assertEqual(record["result"], "not-run")

    def test_large_tlc_record_is_fitted_under_the_limit(self):
        record, path = self.run_mode("tla-big", parser="tlc")
        self.assertLessEqual(path.stat().st_size, 20 * 1024)
        self.assertEqual((record["result"], record["assertions"]["failed"]), ("fail", 1))
        self.assertTrue(record["tla"]["truncated"])
        mutants = {m["name"]: m for m in record["tla"]["mutants"]}
        self.assertFalse(mutants["m00"]["ok"])  # the failing mutant is kept
        names = [a["name"] for a in record["artifacts"]]
        self.assertTrue(names[0].endswith(".log") and not names[0].startswith("tla/"))
        self.assertIn("tla/summary.json", names)

    def test_a_tlc_check_always_leaves_a_record(self):
        record, path = self.run_mode("tla-errors", parser="tlc")
        self.assertEqual(json.loads(path.read_text()), record)
        self.assertEqual((record["result"], record["assertions"]["executed"]), ("error", 100))
        self.assertTrue(record["tla"]["truncated"])
        kept = [n for n in record["assertions"]["not_run"] if n["id"] == "tlc-error"]
        self.assertEqual(len(kept) + record["tla"]["dropped"].get("not_run", 0), 100)
        record, path = self.run_mode("tla-bad-facts", parser="tlc")
        self.assertEqual(json.loads(path.read_text())["result"], "error")

    def test_zero_assertions_record_is_not_run(self):
        record, _ = self.run_mode("zero")
        self.assertEqual(record["result"], "not-run")

    def test_not_run_marker_overrides_a_success_summary(self):
        marker = "not-run: missing fixture"
        record, path = self.run_mode("skip", not_run_marker=marker)
        self.assertEqual(record["result"], "not-run")
        self.assertEqual(record["assertions"], {
            "executed": 0, "failed": 0,
            "not_run": [{"id": "output-marker", "reason": marker}],
        })
        self.assertEqual(json.loads(path.read_text()), record)
        output = (self.logs / "req-skip--demo.log").read_text()
        self.assertEqual(run_check.classify("unittest", output, 0)[0], "pass")

    def test_s3_requests_are_recorded_even_when_check_fails(self):
        record, path = self.run_mode("s3", parser="exit-code")
        self.assertEqual(record["result"], "fail")
        self.assertEqual(json.loads(path.read_text())["s3_requests"], 15)
        self.assertNotIn("s3_requests", self.run_mode("ok")[0])

    def test_failure(self):
        record, _ = self.run_mode("fail")
        self.assertEqual((record["result"], record["assertions"]["failed"]), ("fail", 1))

    def test_env_and_request_id_reach_the_command(self):
        record, _ = self.run_mode("env", parser="exit-code", env={"KNOB": "7"})
        self.assertEqual(record["result"], "pass")
        self.assertIn("rid=req-env knob=7", (self.logs / "req-env--demo.log").read_text())

    def test_cargo_builds_with_two_jobs_unless_the_caller_or_the_check_chose(self):
        unset = {k: v for k, v in os.environ.items() if k != "CARGO_BUILD_JOBS"}
        for caller, own, jobs in (({}, {}, "2"), ({"CARGO_BUILD_JOBS": "4"}, {}, "4"),
                                  ({"CARGO_BUILD_JOBS": "4"}, {"CARGO_BUILD_JOBS": "1"}, "1")):
            with self.subTest(caller=caller, own=own), unittest.mock.patch.dict(
                    os.environ, {**unset, **caller}, clear=True):
                self.run_mode(f"jobs-{jobs}", parser="exit-code", env=own)
                self.assertIn(f"jobs={jobs}", (self.logs / f"req-jobs-{jobs}--demo.log").read_text())

    def test_timeout_kills_the_command(self):
        record, _ = self.run_mode("sleep", parser="exit-code", timeout_s=1)
        self.assertEqual(record["result"], "error")
        self.assertEqual(record["assertions"]["executed"], 0)
        self.assertLess(record["duration_s"], 20)

    def test_missing_need_skips_the_command(self):
        env = {k: v for k, v in os.environ.items() if k != "NABEDRA_TEST_S3_BUCKET"}
        check = run_check.parse_check(check_data(command=["python3", "fake_tests.py", "fail"],
                                                 result_parser="unittest", needs=["s3"]))
        record, _ = run_check.execute(check, evidence_dir=self.evidence, log_dir=self.logs,
                                      request_id="req-s3", env=env, echo=False, repo=self.repo)
        self.assertEqual(record["result"], "not-run")
        self.assertTrue(record["assertions"]["not_run"][0]["reason"].startswith("s3-unconfigured"))
        self.assertFalse((self.logs / "req-s3--demo.log").exists())

    def test_dry_run_writes_nothing(self):
        check = run_check.parse_check(check_data(command=["python3", "fake_tests.py", "ok"]))
        self.assertEqual(run_check.execute(check, evidence_dir=self.evidence, log_dir=self.logs,
                                           request_id="req-dry", dry_run=True, echo=False, repo=self.repo),
                         (None, None))
        self.assertFalse(self.evidence.exists())

    def test_unsafe_request_id_creates_no_log(self):
        check = run_check.parse_check(check_data(command=["python3", "fake_tests.py", "ok"]))
        with self.assertRaises(run_check.evidence.EvidenceError):
            run_check.execute(check, evidence_dir=self.evidence, log_dir=self.logs,
                              request_id="../escape", echo=False, repo=self.repo)
        self.assertFalse(self.logs.exists())
        self.assertFalse(self.evidence.exists())


if __name__ == "__main__":
    unittest.main()
