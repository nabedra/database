"""Reject common non-release SemVer forms before editing any files."""

from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "version.py"


class VersionTests(unittest.TestCase):
    def test_set_rejects_versions_that_cannot_ship_together(self):
        with tempfile.TemporaryDirectory() as scratch:
            script = Path(scratch) / "scripts" / "release" / "version.py"
            script.parent.mkdir(parents=True)
            shutil.copyfile(SCRIPT, script)
            for version in ("0.3.0-preview-channel.1", "0.3.0+custom", "0.03.0"):
                with self.subTest(version=version):
                    result = subprocess.run(
                        [sys.executable, str(script), "set", version],
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertIn("MAJOR.MINOR.PATCH-rc.N", result.stderr)


if __name__ == "__main__":
    unittest.main()
