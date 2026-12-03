# Testing system

Each module lists its guarantees and required check kinds in a register.
The runner reads each check's definition and writes an evidence record.
The coverage matrix shows the result for each guarantee and check kind,
along with the tested commit.

```text
register (guarantee, required kinds) -> check file -> run_check.py -> evidence record -> matrix
```

A guarantee is verified only by attested evidence on the SHA being shipped. Simulation evidence is
labelled as a fault model and does not replace the real-environment checks the register requires.

## Where things live

| Path | Content |
| --- | --- |
| `docs/testing/guarantees/<module>.md` | One register per module: guarantee IDs, failure models, scenarios, required check kinds, `n/a` reasons and the assurance level |
| `docs/testing/modules.toml` | Path globs to modules, modules to guarantees, hot paths, and the nightly budget split |
| `docs/testing/checks/<id>.toml` | One runnable check: command, kinds, guarantees, scenarios, tiers and needs |
| `docs/testing/evidence/records/` | Evidence records, one JSON file per run and check, with the schema in `docs/testing/evidence/schema.json` |
| `docs/testing/coverage-matrix.md` and `.json` | The matrix, regenerated after each merge |
| `docs/testing/catalog.json` | The test catalog, an inventory of discoverable tests |
| `docs/testing/bugs/<date>-<slug>.toml` | One record per bug, with the invariant it added |
| `docs/testing/perf/` | Paired A/B specs and results |
| `server/check` | The `nabedra-check` crate: seeded generators, shrinking, the model checker, history checkers and the evidence writer |
| `server/fuzz` | Fuzz targets for decoders and parsers (nightly toolchain, Actions only) |
| `scripts/testing/` | The stdlib Python tools below |

| Tool | Purpose |
| --- | --- |
| `run_check.py` | Run one check, or list a tier's checks, and write the evidence record |
| `matrix.py` | Select the checks for a diff, build the matrix, and gate a release SHA |
| `catalog.py` | Regenerate the test catalog |
| `repeat_gate.py` | Run exact named cases once, or repeat with an explicit count for a flakiness investigation |
| `triage.py` | Rerun a real-environment failure under the statistical rule. A T check is never retried or unblocked |
| `ab.py` | Paired A/B performance runs of base against head on one runner |
| `pr_lint.py` | Check the four required lines of a pull request body, and the `Design:` line when the diff needs one. Run it by hand; no Actions job does |
| `tla_check.py`, `tla_trace.py` | Kind T: check a design spec with the pinned TLC (baselines, coverage, mutants), and validate traces against it. See [specs/README.md](../../specs/README.md) |
| `licenses.py` | Fail on a dependency license outside the allowlist |

### Check kinds

| Kind | Meaning |
| --- | --- |
| M | Model check of a protocol |
| U | Historical unit and property evidence. New property cases exercise an integration boundary. |
| S | Simulation workload with a nemesis |
| H | History check of recorded client operations |
| F | Fuzzing |
| D | Differential test against a reference implementation |
| R | Real environment: processes, Docker, kind or real S3 |
| P | Performance, paired A/B only |
| K | Soak |
| T | TLA+ design spec and trace validation, see [design review](../../.agents/skills/design-review/SKILL.md) and [specs](../../specs/README.md) |

### Assurance levels and tiers

Each register declares a level. L1 covers standalone engines and clients, L2 covers replicated and
coordinated protocols, and L3 covers the strictly serializable transactional path. The level sets
the required kinds and the seed budgets
([details](../../.agents/skills/code-review/references/guarantees.md#assurance-levels)).

| Tier | Where | When |
| --- | --- | --- |
| T0 | Developer machine | Run the smallest warm integration case or the specific reproducing seed. |
| T1 | Focused Actions | Check the touched journey on the final revision. Dispatch a paired run for a performance claim. |
| T2 / weekly | Merged main | Run compatibility, varied fault seeds, recovery, infrastructure and soak campaigns once per batch. |
| T3 | On request | Extended qualification for a specific deployment. Publishing development packages follows the [manual release guide](../../.agents/skills/nabedra-change/references/releasing.md). |

## Engine feedback

New isolated unit tests are prohibited. Use a public journey or collaborating real components, a differential against a reference, or a deterministic fault model. Rust library test modules can drive real multi-node or disk scenarios. Keep those scenarios. When removing a sole regression check, carry its assertion into the relevant integration journey and demonstrate that it catches the original defect.

| Changed behavior | First check | When to go deeper |
| --- | --- | --- |
| OLAP and distributed scheduling | `olap-demo-smoke` writes 2,048 rows through the Python SDK, verifies both workers participated, and compares ordered row digests after replacing the worker and scheduler. | Use `olap-stream-sim` for stream/checkpoint faults, `olap-store-contract-sim` for storage semantics and `olap-sharded-process` for the million-row demo. Use the actual target object store when making a deployment claim. |
| OLTP | `oltp-sim-smoke` replays a fixed transactional workload and checks the seeded worker-startup regression. | Add the named fault seed for retries, crash, leadership or move. Use `oltp-integration` or the matching real process scenario for wire, restart or deployment behavior. |
| Cache | `cache-resp-smoke` compares a fixed RESP workload against a pinned Valkey over real sockets. | Use `cache-sim` or `cache-sim-loss` for partition and promotion, and `cache-cluster-real` for actual processes. |
| Events | `events-delivery-smoke` drives the real broker and store with a fixed fault seed, verifies the history and replays it. | Use `events-sim` for more crash and redelivery schedules and `kind-events` for Kubernetes and HTTP deployment behavior. |
| LSM storage | `lsm-campaign-sim-smoke` exercises crash points and recovery boundaries with replay. | Add the real kill/cold-start campaign for a physical durability claim. |
| SDKs | Run the relevant Python or TypeScript contract vectors. | Add an installed SDK and server journey when changing transport, packaging or a public API. |

The five-minute median and ten-minute p90 targets include setup, queue and compile time. Record actuals and the first actionable failure. A larger run is warranted when the requested scale, compatibility or reliability property depends on it. Run a small setup check before spending hours on a comparison. The simulator covers each engine's implemented fault model. Real installations and processes check the boundaries the model omits.

Real-environment compute runs in Docker and kind. Checks that need cloud
compute show as `not-run: cloud-deferred`. Real S3 checks use the dedicated
test bucket.

## Quickstart on a fresh laptop

These commands require the testing tools, check files and workflow inputs
on your checkout. If a tool or workflow input is unavailable, record the
affected check as not run and give the reason.

### 1. Clone and check the tools

```sh
git clone https://github.com/nabedra/database.git nabedra-database
cd nabedra-database
python3 --version        # 3.11 or later
```

The testing scripts use only the Python standard library, so there is nothing to `pip install`.
They need Python 3.11 or later for `tomllib`. On macOS, `brew install python@3.11` and use
`python3.11` if the default `python3` is older: the commands below say `python3`, so substitute
`python3.11` in each one. `rustup` installs the pinned Rust toolchain from
`rust-toolchain.toml` on the first `cargo` command. For GitHub Actions, install the GitHub CLI and
run `gh auth login`.

### 2. Run T0 locally

List the T0 checks and run the ones for the module you are changing:

```sh
python3 scripts/testing/run_check.py --list --tier T0
python3 scripts/testing/run_check.py cache-store-model
```

Each run writes an evidence record, under `docs/testing/evidence/records/` unless you pass
`--evidence-dir` (the directory appears with the first record). Use `CARGO_BUILD_JOBS=2` on a small
machine and keep local property and simulation runs to one test thread.
Use local records to investigate failures. Verification requires records
attested by the workflow.

A check whose needs are missing reports `not-run` with the reason. For example, an S3 check reports
`not-run: s3-unconfigured` until `NABEDRA_TEST_S3_BUCKET` is set.

### 3. See which checks your change needs

```sh
python3 scripts/testing/matrix.py select --base "$(git merge-base origin/main HEAD)" \
  --head "$(git rev-parse HEAD)"
```

It prints the touched modules, their assurance level, the guarantee IDs a review must cover and the
T1 check set.

### 4. Dispatch T1 on GitHub Actions

Push the branch and dispatch the focused IDs. Include the regression case that proves the request when the engine smoke alone cannot demonstrate it. Use `--broad` for all T1 checks of the touched modules. Unknown paths retain broad selection.

```sh
SHA=$(git rev-parse HEAD)
BRANCH=$(git branch --show-current)
git push origin "$BRANCH"
RID="testing-$(git rev-parse --short=7 HEAD)-$(date +%H%M%S)"
CHECKS=$(python3 scripts/testing/matrix.py select --base "$(git merge-base origin/main HEAD)" --head "$SHA" --ids)
if [ -n "$CHECKS" ]; then
  gh workflow run nabedra-build.yml --ref "$BRANCH" -f sha="$SHA" -f request_id="$RID" -f checks="$CHECKS"
fi
```

[GitHub Actions for checks](../../.agents/skills/code-review/references/gh-actions.md) explains how
to find the run by its request ID, wait without blocking, read the raw results and record them.

### 5. Read the nightly run

The nightly preset runs on demand. It resolves `main` to a SHA when it starts. List recent dispatches with:

```sh
gh run list --workflow nabedra-nightly.yml -L 5
```

The evidence workflow imports attested records and opens an evidence-only PR. Once on `main`,
those records feed the coverage matrix and the S3 budget. Use `gh workflow run nabedra-evidence.yml
--ref main -f run_id=<id>` to retry a completed build run.

The workflow can publish only when two repository settings are on. A repository admin switches
them on in the GitHub web interface:

| Setting | Where | Without it |
| --- | --- | --- |
| Allow GitHub Actions to create and approve pull requests | Settings, Actions, General, Workflow permissions | The job pushes `evidence/<run id>` but cannot open the PR |
| Allow auto-merge | Settings, General, Pull Requests | The job opens the PR but cannot merge it |

When either setting is off, the job fails with an `Evidence not published` error that names the
setting, and the run summary says how to retry. The verified records wait on the `evidence/<run id>`
branch, and a retry reuses it after its paths pass the same check. When the PR has no pending checks,
GitHub refuses to queue auto-merge, so the job merges it directly at the checked head commit.

### 6. Read the matrix

Open `docs/testing/coverage-matrix.md`. It has one cell per guarantee and required check kind, and
each cell shows its state, SHA, date, run link and counts.

| State | Green |
| --- | --- |
| `pass` | yes, for that SHA only |
| `fail` | no |
| `not-run: <reason>` | no, whatever the reason |
| `quarantined n/5` | no |
| `stale (<n> behind)` | no |
| `n/a` | not required, with the register's reason |
| `missing` | no |

`python3 scripts/testing/matrix.py gate --sha <sha> --scope release` fails unless every in-scope
cell passed on that SHA.

### 7. Replay a failing seed

A failing property or simulation prints a replay line:

```text
replay: NABEDRA_SEED=<seed> NABEDRA_CASES=1
```

Put the assignments after `replay:` in front of the same test command.
For properties, this regenerates the original input and runs shrinking
again. If the same seed and configuration pass on replay, report a
determinism bug. See [simulation](../../.agents/skills/code-review/references/simulation.md).

### 8. Run the paired A/B runner

Performance claims come only from `scripts/testing/ab.py`. It builds the base and head commits,
runs them alternately on one machine from a spec in `docs/testing/perf/`, and reports median ratios
with a bootstrap threshold. A regression is 5% or more and above the threshold. Run
`python3 scripts/testing/ab.py --help` for its arguments. Absolute numbers from shared runners or
a laptop are not evidence.

### 9. Use the S3 test bucket

Real S3 checks write only to one dedicated test bucket, under `runs/<request_id>/`, so parallel runs
never collide. The bucket deletes objects and aborts incomplete multipart uploads after one day.
If the dedicated bucket is available, export `NABEDRA_TEST_S3_BUCKET` and
use your usual AWS credentials. On Actions, only dispatched and scheduled
jobs can request the bucket-scoped role through GitHub OIDC. See
`scripts/testing/s3/README.md` for setup.

### 10. Publish workflow ledgers

Run `python3 scripts/testing/ledger_sync.py <name>` from the checkout containing
`.nabedra/workflows/<name>/`. It publishes UTF-8 Markdown and text in that directory to the orphan
`ledgers` branch on origin. The branch is public. Its history preserves briefs and reports after
local worktrees are removed.

## Rules that apply to every change

- The implementer never records its own work as verified. Tests come from an adversarial tester on
  a different model, and a non-author reviewer approves.
- A new test counts when it fails on the original defect or mutant and passes on the fixed revision.
- A crash never reruns. Other real-environment failures rerun only under the statistical rule.
- Every bug goes through the [bug loop](../../.agents/skills/code-review/references/bug-loop.md)
  and leaves a bug record and a new invariant.
- Every pull request body has `Guarantees:`, `Evidence:`, `Not run:` and `Reviewers:` lines.

The full protocol is in the [code-review skill](../../.agents/skills/code-review/SKILL.md).
