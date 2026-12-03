#!/usr/bin/env python3
"""Verify that the seeded OLAP namespace oracle rejects three source mutations."""
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
TEST = "storage::table_control::tests::namespace_oracle::seeded_namespace_matches_serial_oracle"
TABLE_CONTROL = "server/src/storage/table_control"
MUTANTS = (
    (
        "skip-recovery-pages",
        TABLE_CONTROL + "/namespace.rs",
        """            let Some(next) = page.next else { break };
            after = Some(next);
        }
        root.frozen = false;""",
        """            if after.is_some() {
                break;
            }
            let Some(next) = page.next else { break };
            after = Some(next);
        }
        root.frozen = false;""",
        "recovery skipped a late page or accepted a missing live head",
    ),
    (
        "publish-unstaged-namespace-page",
        TABLE_CONTROL + "/namespace_index.rs",
        """        if !present {
            self.write_immutable(&key, bytes, MAX_PAGE_BYTES).await?;
        }""",
        """        if !present {
            let _ = self.write_immutable(&key, bytes, MAX_PAGE_BYTES).await;
        }""",
        "unstaged namespace page was published",
    ),
    (
        "rebind-create-to-successor",
        TABLE_CONTROL + ".rs",
        """                Ok(found)
            }
            Err(error) => Err(error),
        }
    }

    pub async fn lookup_table_decision""",
        """                Ok(binding)
            }
            Err(error) => Err(error),
        }
    }

    pub async fn lookup_table_decision""",
        "duplicate create request ID was rebound to its successor",
    ),
)


def main():
    # The check runs on a disposable Actions checkout. Refuse to overwrite any
    # local edits to the exact files the mutants temporarily change.
    subprocess.run(
        ["git", "diff", "HEAD", "--quiet", "--", *(path for _, path, *_ in MUTANTS)],
        cwd=ROOT, check=True,
    )
    command = [
        "cargo", "test", "--manifest-path", "server/Cargo.toml", "--locked",
        "--no-default-features", "--features", "olap", "--lib", TEST,
        "--", "--exact", "--nocapture",
    ]
    for name, relative, old, new, marker in MUTANTS:
        path = ROOT / relative
        original = path.read_bytes()
        crlf = b"\r\n" in original
        old, new = (value.replace("\n", "\r\n" if crlf else "\n").encode() for value in (old, new))
        if original.count(old) != 1:
            raise SystemExit(f"{name}: mutation no longer matches exactly once in {relative}")
        try:
            path.write_bytes(original.replace(old, new))
            trial = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
        finally:
            path.write_bytes(original)
        if trial.returncode == 0 or "test result: FAILED. 0 passed; 1 failed;" not in trial.stdout:
            print(trial.stderr + trial.stdout, file=sys.stderr)
            raise SystemExit(f"{name}: required exactly one behavioral test failure")
        failure = next((line for line in trial.stderr.splitlines() if marker in line), None)
        if failure is None:
            print(trial.stderr + trial.stdout, file=sys.stderr)
            raise SystemExit(f"{name}: test failed for the wrong reason")
        print(f"{name}: {failure.strip()}", flush=True)


if __name__ == "__main__":
    main()
