from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pr_lint


VALID = (
    "What changed\n\n"
    "Guarantees: none\nEvidence: fixture audit\nNot run: Docker benchmark\n"
    "Reviewers: pending cross-model review\n"
)


RUN = "https://github.com/nabedra/database/actions/runs/123"


class DesignLineTests(unittest.TestCase):
    def test_changed_from_git_reports_a_change_after_a_fenced_comment(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
            plan = root / "plans" / "p.md"
            plan.parent.mkdir()
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            shas = []
            for verdict in ("not-run", "pass"):
                plan.write_text(f"# P\n## Design review\n```sh\n# x\n```\nVerdict: {verdict}\n## Next\n")
                subprocess.run(["git", "add", "-A"], cwd=root, check=True)
                subprocess.run([*git, "commit", "-qm", verdict], cwd=root, check=True)
                shas.append(subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True,
                                           text=True, check=True).stdout.strip())
            with patch.object(pr_lint, "REPO_ROOT", root):
                self.assertEqual(pr_lint.changed_from_git(*shas), (["plans/p.md"], ["plans/p.md"]))
            # The same through a fence that only the loose reading closes.
            for verdict in ("not-run", "pass"):
                plan.write_text(f"# P\n- a\n\n  ```\n  x\n    ```\n## Design review\nVerdict: {verdict}\n")
                subprocess.run([*git, "commit", "-qam", verdict], cwd=root, check=True)
                shas.append(subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True,
                                           text=True, check=True).stdout.strip())
            with patch.object(pr_lint, "REPO_ROOT", root):
                self.assertEqual(pr_lint.changed_from_git(*shas[2:]), (["plans/p.md"], ["plans/p.md"]))

    def test_a_rename_counts_as_both_paths(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            old, new = root / "server/events/src/a.rs", root / "notes/a.rs"
            old.parent.mkdir(parents=True)
            new.parent.mkdir()
            old.write_text("fn a() {}\n" * 20)
            shas = []
            for step in (lambda: None, lambda: old.rename(new)):
                step()
                subprocess.run(["git", "add", "-A"], cwd=root, check=True)
                subprocess.run([*git, "commit", "-qm", "x"], cwd=root, check=True)
                shas.append(subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True,
                                           text=True, check=True).stdout.strip())
            subprocess.run(["git", "config", "diff.renames", "true"], cwd=root, check=True)
            with patch.object(pr_lint, "REPO_ROOT", root):
                files, _ = pr_lint.changed_from_git(*shas)
            self.assertEqual(files, ["notes/a.rs", "server/events/src/a.rs"])
            self.assertIn("L2 module events", pr_lint.design_reason(files, [], pr_lint.high_level_modules()))

    def test_git_range(self):
        root = Path(__file__).resolve().parents[2]
        head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, text=True)
        if head.returncode != 0:
            self.skipTest("not a git checkout")
        files, sections = pr_lint.changed_from_git(head.stdout.strip(), head.stdout.strip())
        self.assertEqual((files, sections), ([], []))
