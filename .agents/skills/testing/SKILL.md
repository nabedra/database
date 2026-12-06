---
name: testing
description: Use when finding or having to fix a bug, improve or benchmark performance, do a code review or testing or design review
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
- Rubrics should have a good amount of required guarantees, and each record of each rubric should represent a very valuable test/claim/guarantee for the system for it to work and be used in production settings.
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

When you get to fix an issue make sure that all pass criteria and what counts as "done" is decided and fixed upfront. Otherwise you might fall into an infinite loop in which you keep fixing other unrelated stuff that you were not asked for or that are not related to the task at hand.

## Levels of testing
There are three phases or levels of testing:
1. [Design review](references/design-review.md). Here you use TLA+ to model the behaviour of the system and find safety and liveness checks upfront, in the design itself, prior to doing code or performance review. This might help us not implement a method that is buggy or incorrectly designed in the first place.
2. [Code review](references/code-review.md). Here we make end-to-end tests of the implementation or fix made. The goal is to claim the guarantees specified in the rubrics, by making any change necessary to the code. 
3. [Performance review](references/performance-review.md). We measure the speed and latency of the system to make sure it falls under the desired thresholds, usually X times faster than an alternative similar project or software on Y features.

It is important to have guarantees at each of these three levels of review. Read the linked reference of a level before running it. Take a look at the references to know more details on how to do each review level/phase.

## DOs
- Try to batch tests in manual CI (Github Actions) runs for parallelism and discharge load from the local laptop.
- Make these CI runs relatively quick. There are checks that of course might take hours to run, but most of them should be able to run in less than 10-30 minutes, depending on the task.
- Tasks that require multiple machines, run them locally through Docker VMs.
- Avoid overloading this laptop's disk with huge, heavy evidences in the evidence folders.
- You can have a shared/ folder on the helpers/ or evidence/ folders if the material on it is used by more than one rubric record.
- Only make tests that power uses might find interesting and might want guarantees for.
- **Important:** tests and evidence must be replicable. For complex setups like a database, this means that we would need to use a simulator to produce and fix the bugs. We might also have to make use of test/sandbox environments/APIs and digital twins if we work with external APIs like Stripe's or AWS's.

## DON'Ts
- Never write a unit test. We have seen they are completely unnecessary.
- Do not enter into an indefinite loop for a given fix. If you get stuck report back to the user after a maximum of 3 attempts (unless the user gives you budget for more attempts) and say what's still wrong, what you tried and why you couldn't succeed.