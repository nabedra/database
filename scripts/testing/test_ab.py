from contextlib import redirect_stdout
import io
import json
from pathlib import Path
from shlex import join
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import ab


SLEEP = """\
import sys
import time

elapsed = []
for _ in range(int(sys.argv[2])):
    start = time.perf_counter()
    time.sleep(float(sys.argv[1]))
    elapsed.append(time.perf_counter() - start)
print(f"elapsed={min(elapsed):.9f}")
"""

def sleeper(delay, samples=1):
    return [sys.executable, "-S", "-c", SLEEP, str(delay), str(samples)]


class PairedBenchmarkTests(unittest.TestCase):
    def test_sleeping_twenty_percent_longer_flags_and_writes_reports(self):
        with TemporaryDirectory() as directory, redirect_stdout(io.StringIO()):
            output = Path(directory)
            spec = output / "sleep.toml"
            spec.write_text(
                'name = "Synthetic sleep"\nmodule = "testing"\n'
                'command = ["{bin}"]\nwarmup = 1\nrounds = 5\n'
                r"metric = 'elapsed=(\d+\.\d+)'" + "\n"
            )
            result = ab.main([
                # Real processes, fastest of three sleeps. The 10% power is checked on the
                # decision rule below; 20% here keeps a loaded shared host from inverting pairs.
                str(spec), join(sleeper(.050, 3)), join(sleeper(.060, 3)),
                "--commands", "--output", str(output),
            ])
            data = json.loads((output / "results.json").read_text())
            summary = (output / "summary.md").read_text()
        self.assertEqual(result, 1)
        self.assertTrue(data["regression"])
        self.assertGreater(data["ci95"][0], 1)
        self.assertGreaterEqual(data["median_ratio"], 1.05)
        self.assertEqual(len(data["pairs"]), 5)
        self.assertEqual(data["pairs"][0]["order"], ["head", "base"])
        self.assertEqual(data["bootstrap_seed"], ab.BOOTSTRAP_SEED)
        self.assertTrue(data["cpu_model"])
        self.assertIn("Runner CPU: ", summary)
        self.assertIn("\nRegression in ", summary)
        print(f"Planted 20% sleep slowdown flagged (head/base {data['median_ratio']:.4f}).")

    def test_metric_threshold_overrides_the_spec_threshold(self):
        spec = write_spec(
            'command = ["{bin}"]\nwarmup = 0\nrounds = 4\n[metrics]\n'
            r"strict = 'value=(\d+)'" "\n"
            r"loose = { pattern = 'value=(\d+)', threshold_pct = 10 }" "\n"
        )
        side = lambda value: [sys.executable, "-c", f"print('value={value}')"]
        result = ab.benchmark(spec, side(100), side(107))
        strict, loose = result["metrics"]["strict"], result["metrics"]["loose"]
        self.assertEqual((strict["threshold_pct"], strict["regression"]), (5, True))
        # 7% is under the loose metric's 10% and its interval does not reach 1.10.
        self.assertEqual((loose["threshold_pct"], loose["regression"], loose["inconclusive"]), (10, False, False))
        with self.assertRaisesRegex(ValueError, "threshold_pct must be"):
            write_spec('command = ["{bin}"]\nwarmup = 0\nrounds = 2\n[metrics]\n'
                       r"a = { pattern = 'a=(\d+)', threshold_pct = -1 }" "\n")

    def test_inconclusive_gating_metric_exits_3_and_report_only_does_not(self):
        with TemporaryDirectory() as directory, redirect_stdout(io.StringIO()):
            root = Path(directory)
            # Head alternates fast and slow around the base, so the median is 1 and the interval is wide.
            driver = root / "driver.py"
            driver.write_text("import pathlib, sys\n"
                              "state = pathlib.Path(sys.argv[1]) / 'count'\n"
                              "n = int(state.read_text()) if state.exists() else 0\n"
                              "state.write_text(str(n + 1))\n"
                              "noisy = 100 if sys.argv[2] == 'base' else (70, 100, 130)[n % 3]\n"
                              "print(f'steady=100 noisy={noisy}')\n")
            for gate, expected in (("true", 3), ("false", 0)):
                (root / "count").unlink(missing_ok=True)
                spec = root / f"spec-{gate}.toml"
                spec.write_text(SPEC_HEADER + f'command = ["{{bin}}", "{driver}", "{root}", "{{side}}"]\n'
                                'warmup = 0\nrounds = 6\n[metrics]\n'
                                r"steady = 'steady=(\d+)'" "\n"
                                r"noisy = { pattern = 'noisy=(\d+)', gate = " + gate + " }\n")
                out = root / f"out-{gate}"
                with self.subTest(gate=gate):
                    self.assertEqual(ab.main([str(spec), sys.executable, sys.executable, "--output", str(out)]),
                                     expected)
                    summary = (out / "summary.md").read_text()
                    data = json.loads((out / "results.json").read_text())
                    self.assertEqual(data["inconclusive"], expected == 3)
                    self.assertIn("inconclusive", summary)
                    self.assertIn("Inconclusive in " if expected == 3 else "Pass in ", summary)

    def test_wall_mode_measures_positive_time_and_alternates_all_pairs(self):
        spec = ab.Spec("Measured wall", "testing", ["{bin}"], 1, 2, "wall")
        measured = [{"metric": value} for value in (0.020, 0.020, 0.022, 0.020, 0.020, 0.022)]
        with patch.object(ab, "measure", side_effect=measured) as run:
            result = ab.benchmark(spec, ["old"], ["new"])
        self.assertEqual([call.args[3] for call in run.call_args_list],
                         ["base", "head", "head", "base", "base", "head"])
        self.assertTrue(result["regression"])
        wall = [("metric", None, None, False)]
        self.assertGreater(ab.measure(spec, wall, sleeper(.020), "base")["metric"], .020)

    def test_metric_file_and_existing_specs(self):
        for module in ("cache", "events", "kv", "olap", "oltp", "sim"):
            with self.subTest(module=module):
                paths = list((ab.ROOT / "docs/testing/perf" / module).glob("*.toml"))
                self.assertTrue(paths)
                for path in paths:
                    self.assertEqual(ab.load_spec(path).module, module)
        spec = ab.Spec("File metric", "testing", ["{bin}", "{work}/measurements.txt"],
                       0, 2, r"sample=(\d+)", metric_file="measurements.txt")
        peer = [sys.executable, "-c", "import sys; open(sys.argv[1], 'w').write('sample=1\\nsample=3\\n')"]
        self.assertEqual(ab.benchmark(spec, peer, peer)["pairs"][0]["head"], 2)

    def test_failed_command_cannot_produce_a_passing_comparison(self):
        spec = ab.Spec("Failed command", "testing", ["{bin}"], 0, 2, "wall")
        with self.assertRaisesRegex(ValueError, "base command exited 7"):
            ab.benchmark(spec, [sys.executable, "-c", "import sys; sys.exit(7)"], sleeper(.020))

    def test_named_metrics_share_one_run_and_each_can_flag(self):
        # One invocation feeds every metric: an output metric, a file metric and wall time.
        spec = write_spec(
            'command = ["{bin}", "{work}"]\nwarmup = 0\nrounds = 3\ntimeout_s = 30\n'
            "[metrics]\n"
            r"fast = 'fast=(\d+)'" "\n"
            r"slow = { pattern = 'slow=(\d+)', file = 'out/slow.txt' }" "\n"
            r"rate = { pattern = 'fast=(\d+)', higher_is_better = true }" "\n"
            'total = "wall"\n'
        )
        self.assertEqual([row[0] for row in spec.measurements()], ["fast", "slow", "rate", "total"])
        writer = ("import pathlib, sys; out = pathlib.Path(sys.argv[2]) / 'out'; out.mkdir(); "
                  "(out / 'slow.txt').write_text(f'slow={sys.argv[1]}'); print('fast=10')")
        result = ab.benchmark(spec, [sys.executable, "-c", writer, "100"],
                              [sys.executable, "-c", writer, "120"])
        fast, slow = result["metrics"]["fast"], result["metrics"]["slow"]
        self.assertEqual((fast["median_ratio"], fast["regression"]), (1, False))
        self.assertAlmostEqual(slow["median_ratio"], 1.2)
        self.assertTrue(slow["regression"])
        self.assertTrue(result["regression"])
        # The primary metric keeps the single-metric fields.
        self.assertEqual((result["median_ratio"], len(result["pairs"])), (1, 3))
        self.assertEqual(fast["noise"]["ratio_range"], [1, 1])
        self.assertEqual(fast["noise"]["ratio_mad_pct"], 0)
        self.assertAlmostEqual(slow["noise"]["ci_halfwidth_pct"], 20)
        # A rate is compared as its reciprocal, so it stays a cost.
        self.assertEqual(result["metrics"]["rate"]["pairs"][0]["base"], 0.1)
        self.assertGreater(result["metrics"]["total"]["pairs"][0]["base"], 0)
        self.assertGreater(result["runtime_seconds"], 0)

    def test_report_only_metric_cannot_decide_the_comparison(self):
        spec = write_spec(
            'command = ["{bin}"]\nwarmup = 0\nrounds = 3\n[metrics]\n'
            r"steady = 'steady=(\d+)'" "\n"
            r"noisy = { pattern = 'noisy=(\d+)', gate = false }" "\n"
        )
        side = lambda noisy: [sys.executable, "-c", f"print('steady=10 noisy={noisy}')"]
        result = ab.benchmark(spec, side(10), side(20))
        noisy = result["metrics"]["noisy"]
        self.assertEqual((noisy["regression"], noisy["gate"]), (True, False))
        self.assertFalse(result["regression"])
        with self.assertRaisesRegex(ValueError, "at least one metric must gate"):
            write_spec('command = ["{bin}"]\nwarmup = 0\nrounds = 2\n[metrics]\n'
                       r"a = { pattern = 'a=(\d+)', gate = false }" "\n")
        with self.assertRaisesRegex(ValueError, "boolean gate"):
            write_spec('command = ["{bin}"]\nwarmup = 0\nrounds = 2\n[metrics]\n'
                       r"a = { pattern = 'a=(\d+)', gate = 0 }" "\n")

    def test_each_side_can_run_from_its_own_tree(self):
        # A head that changes config keys or drivers runs its own copy; each side reads only its tree.
        with TemporaryDirectory() as directory, redirect_stdout(io.StringIO()):
            root = Path(directory)
            for side, value in (("base", 10), ("head", 30)):
                (root / side).mkdir()
                (root / side / "driver.py").write_text(f"print('cost={value}')\n")
            spec = root / "spec.toml"
            spec.write_text(SPEC_HEADER + 'command = ["{bin}", "driver.py"]\nwarmup = 0\nrounds = 2\n'
                            r"metric = 'cost=(\d+)'" "\n")
            status = ab.main([str(spec), sys.executable, sys.executable, "--base-root", str(root / "base"),
                              "--head-root", str(root / "head"), "--output", str(root / "out")])
            data = json.loads((root / "out" / "results.json").read_text())
        self.assertEqual(status, 1)
        self.assertEqual([(pair["base"], pair["head"]) for pair in data["pairs"]], [(10, 30), (10, 30)])
        self.assertEqual(data["roots"], {"base": str((root / "base").resolve()), "head": str((root / "head").resolve())})

    def test_hung_command_times_out_as_an_error(self):
        spec = ab.Spec("Hung", "testing", ["{bin}"], 0, 2, "wall", timeout_s=0.5)
        with self.assertRaisesRegex(ValueError, "base command timed out"):
            ab.benchmark(spec, sleeper(5), sleeper(.01))


SPEC_HEADER = 'name = "S"\nmodule = "testing"\n'


def write_spec(text):
    with TemporaryDirectory() as directory:
        path = Path(directory) / "spec.toml"
        path.write_text(SPEC_HEADER + text)
        return ab.load_spec(path)
