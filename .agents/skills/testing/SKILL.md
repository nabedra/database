---
name: testing
description: Use when deciding what to test or what evidence a change needs, when writing a guarantee or a case, and before a design, code or performance review. Explains how Nabedra states guarantees, picks the evidence for each, and bounds the fix loop.
---

# Testing

Here we define our testing protocol. It consists of three parts: a design review, a code review, and a performance/benchmarking review. Each review must have a rubric that specifies what conditions must be met by the system, organized by category and functionality. These rubrics shall be created if the codebase has none, and reused if the server has. The folder structure to hold them is the following:
```text
docs/testing/<sub-project>/           # <sub-project> is a project from the repo; e.g., "olap", "oltp", "orm/python", etc.    
  STATUS.md                           # a Markdown file representing the status of each test case  
  rubrics/                            # here we include all rubrics in different CSV files. Each CSV is a different category of tests
    scalability.csv
    coordination.csv
    recovery.csv
    security.csv
    performance.csv
    fault_tolerance.csv
    concurrency.csv
    ...                               # there is no maximum number of rubrics/categories we can have; it depends on the project
  evidence/                           # store in folders, one per CSV, the evidence for every id. Each should come in markdown file and be short; usually it will link to a Github Actions CI run or give a brief documentation of a local run (or in the cloud, in a fleet of VMs, etc) it made to check it worked
    scalability/
        assets/                       # any asset like logs or screenshots or videos recorded, whatever, is stored in the assets and referenced by the corresponding <id>.md file. No asset should be here without being referenced by the associated Markdown
          SC-001/
            example-asset.png
            ...
          ...
      SC-001.md
      SC-002.md
      ...
    coordination/
      ...
    ...
  helpers/                            # any file, script, bash command, whatever that is used to run the test and gather evidence
    scalability/
      SC-001/
        script_run1.py
        script_run2.py
        ...
      ...
    ...

specs/<module>/                       TLA+ properties linked to guarantee IDs
```

Each rubric CSV must have exactly these five columns: 
1. `id`. Test's unique id.
2. `type`. Enum. Can be `use-case`, `invariant` or `liveness`.
3. `functionality`. The system-level functionality to which the guarantee belongs independently of its underlying implementation.
4. `name`. A short, descriptive and unambiguous name identifying the specific guarantee being verified.
5. `specification`. A concrete and exhaustive description of the expected behaviour, including applicable conditions, assumptions, constraints, edge cases and exceptions. It must leave as little room for subjective interpretation as possible.
6. `pass_criteria`. A concrete, demanding and finite set of requirements that must all be satisfied for the guarantee to be considered verified. It must specify the required verification methods, scenarios, expected outcomes, quantitative thresholds (where applicable) and supporting evidence.

For example:
```csv
id,type,functionality,name,specification,pass_criteria
CSCH-001,invariant,Container scheduling,Resource allocation safety,"For every node the sum of CPU and memory requests of all assigned workloads must never exceed the node's allocatable CPU and memory. This must hold during concurrent scheduling, workload deletion, scheduler restarts and network partitions.","Review all code paths that modify resource allocations; execute E2E tests against a real cluster; execute at least 10000 deterministic simulation scenarios covering concurrent allocations, node failures and network partitions; observe zero invariant violations; demonstrate that deliberately introducing an allocation accounting bug causes verification to fail."
```

As rules:
- Each record must represent exactly one independently verifiable guarantee.
- Avoid subjective terms such as correctly, efficiently, properly or robustly without defining them.
- Specifications must describe behaviour, not implementation.
- `PASS` criteria must be demanding but finite.
- Missing evidence for any mandatory criterion results in `UNVERIFIED`, not `PASS`.

## Test types
Every record on every rubric can be of either of these three types:
1. `use-case`. Measures what must work. E.g., `CACHE-G01` says that "supported commands reply byte for byte as Valkey 8.1 does".
2. `invariant`. Measures what must never happen, whatever the operations or faults. E.g., `SCHED-G01` says that "admitted resources never exceed capacity".
3. `liveness`. Measures what must eventually happen. E.g., `SCHED-G03` says that "an eligible request is granted within the allowed number of rounds".

## Templates
There is a `STATUS.md` template file at `./assets/STATUS.md`. Use it to keep track of the status of all the criteria in the rubrics. Give each a status of `PASS`, `FAIL`, or `UNVERIFIED` depending on the tests run, the evidence gathered and the acceptance criteria in the rubrics.

## Fixing loop
When you are asked by the user to fix a bug or review or test an implementation, you shall do the following:
1. If there are no rubrics or they are incomplete, come up with them. **Make sure the user reads the new rubrics or the additions you made to the rubrics before proceeding**. Note: generally you won't be adding more conditions to the rubric, that is rare, but might happen. Most of the time though you will be making sure that new implementations fullfil the rubrics we already have.
2. Have a major agent like Fable or Astra orchestrate the agents, have a mid-tier model like Opus or Sol handle the implementation of the features and fixes, and use a model like Sonnet or Sol to make the testing scripts and gather the evidence. Then use a model like Haiku or Luna for reading, research and CI/GH Actions waiting to save up in token cost.
3. Once all implementation agents apply all features or fixes requested or implied by the request of the user, spawn the testing agents to test the implementation and gather evidence.
4. Usually you shall not rerun all tests; only those that might be of relevance for a given implementation or fix. E.g., if the user asks to fix a bug on some encryption setting or asks to add JWT, tests should be those applicable from `security.md` and those of `performance.csv` or `recovery.csv` should be ignored.
5. Only when explicitly asked by the user or by another skill should you run all tests for all records in all rubrics, and update the guarantees.



















Test what callers rely on, one guarantee at a time. A guarantee is a promise such as "an acknowledged write survives a restart". A case exercises that promise through the public path, so it also covers every module on the path and the interactions between them.

A review verifies a fixed list of guarantees and stops when they pass. "Find every bug" and "improve the code" have no stopping point, so an agent working toward them keeps adding fixes and checks. Passing checks are evidence for the listed guarantees. They do not show that the code has no other bugs.

## Guarantees and cases

A guarantee is one of three kinds.

| Kind | It states | Example |
| --- | --- | --- |
| Use case | What must work | `CACHE-G01`. Supported commands reply byte for byte as Valkey 8.1 does. |
| Invariant | What must never happen, whatever the operations or faults | `SCHED-G01`. Admitted resources never exceed capacity. |
| Liveness | What must eventually happen | `SCHED-G03`. An eligible request is granted within the allowed number of rounds. |

Give each guarantee a failure model, which lists the faults and conditions under which the promise must hold. A simulator can check an invariant without a hand-written case for each bug. It generates seeded sequences of operations and faults and checks the invariant after each step.

A case is one concrete scenario for a guarantee. It gives the setup, the actions or fault, and assertions an outside observer can check.

```text
docs/testing/
  guarantees/<capability>.md          Stable guarantee IDs, promises, failure models, case IDs, required evidence
  cases/<capability>/<case-id>.md     Setup, actions or fault, observable assertions, check IDs
  checks/<check-id>.toml              Runnable command, covered IDs, evidence kind, tier, environment
  evidence/records/                   Results tied to a revision and run
  bugs/<date>-<slug>.toml             Reproducer, missing invariant, and resolution or owner
  perf/                               Paired benchmark specs
specs/<module>/                       TLA+ properties linked to guarantee IDs
```

Write a new case at the case path above. When a register or contract already specifies the scenario under a name, reuse that scenario there. A case may cover several guarantees, and a guarantee may need evidence from several cases.

For example, `OLAP-G07` promises that the scheduler enforces its failure and recovery rules. Its case `R04` stops every worker and restarts against the same object store. The case passes when the old pending receipt reports abandonment and committed data survives. The check `olap-election-process` runs it with real processes.

## Review loop

### 1. Set the scope

List the guarantees the change adds, changes or can break. For a diff, start with `scripts/testing/matrix.py select`, then follow the affected callers, shared formats and defaults.

Before implementation, agree on the cases for each guarantee and on the observable result that counts as a pass. Cover the relevant happy paths, edges and faults.

The scope then stays fixed. If evidence shows it is wrong, revise it and record the revision with that evidence.

### 2. Verify behavior

For each case, pick the smallest check that could fail for it.

| Question | Evidence |
| --- | --- |
| Does the case work for a caller? | A public journey, a real integration or a differential check |
| Does a complex invariant hold across inputs? | Generated inputs and an independent oracle at the affected boundary |
| Does it hold across interleavings, and can a failure be replayed? | Seeded simulation |
| Does it hold where the simulation has no model? | Real processes |
| Does it work against an external API? | The provider's sandbox, or a scoped emulator with documented limits when there is no sandbox |

### 3. Fix violations that have evidence

A finding is a failing assertion, seed or trace. Keep it. Fix only what a finding shows, and record unrelated defects separately.

- Show that the regression fails on the original revision or on a mutant, and passes with the fix.
- Record why no check caught the bug, and add the missing assertion.
- Allow three fix-and-verify attempts per finding. Count reruns of a flaky check separately.
- After the third attempt, escalate the finding with its reproducer and the next decision to make.

The [bug loop](../code-review/references/bug-loop.md) has the full procedure.

### 4. Accept independently

The author of a fix does not decide that it passes.

- For code review, use an adversarial tester on a different model from the implementer, and a reviewer who is not the author.
- A change to the acceptance criteria needs independent approval, so a fix cannot pass by weakening its own test.
- A passing check counts for a guarantee only when it maps to that guarantee and exercises the agreed assertion.
- Record the verdict for each case, the tested SHA, the run link and any skipped checks.

Stop when the scoped checks pass. Otherwise report the gate that remains blocked.

## Review modes

The loop is the same in every mode. The modes differ in the evidence they require.

### Design

Use [design review](../design-review/SKILL.md) for a change to a topology or a protocol, or to an L2 or L3 module.

- Map each guarantee to a TLA+ property and get an independent read of the cases.
- State the faults, bounds and fairness assumptions.
- Check reachability, safety and any applicable liveness property in TLC.
- Show that mutants violate the properties meant to catch them.
- Before implementation, require attested results on the plan SHA and the user's approval.
- Carry the properties and trace checks into code review.

### Code

Use [code review](../code-review/SKILL.md).

- Inspect each case's path through the implementation, and check compatibility at the affected boundary.
- Run a focused local integration check or a replay.
- For the registered checks that apply, use attested Actions results on the final SHA.

### Performance

Use [performance review](../performance-review/SKILL.md).

- Before measuring, define the workload, client path, metric, threshold and resource budget.
- Use `scripts/testing/ab.py` for paired base and head runs that do equivalent work under the same correctness guarantees.
- Report goodput, tail latency, errors and uncertainty.
- Use dedicated hardware for absolute claims and for comparisons with other systems.

Run broader campaigns on merged `main`, or earlier when a claim needs them. Mark a claim open when its required evidence is skipped, stale or inconclusive.
