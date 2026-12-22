# Working in this repository

Nabedra Database is a Rust server (`server/`) built as one of three engines, OLAP, OLTP or Cache, with
the storage engine `nabedra-kv` (`server/kv/`), the event log (`server/events/`) and ORMs for Python
and TypeScript (`orm/`). What users want is in `docs/product/`, and what 1.0 must guarantee in
`docs/testing/1.0.0/`. Plans are in `plans/`. Guarantees, checks and evidence are in `docs/testing/`.

These are the owner's standing rules, so no task prompt has to repeat them. A task prompt can change one
for that task. Nothing else does.

## Who does what

| Work | Claude, newest version | OpenAI, newest version |
| --- | --- | --- |
| Decides and orchestrates. Writes no product code | Fable | Astra |
| Product code and bug fixes | Opus at high effort | Sol |
| Writes and runs the checks | Sonnet at high effort | Sol |
| Waits on CI or a command, reads, researches | Haiku | Luna |

- The table is for work that needs a team. Do a small or isolated change yourself.
- Explain things to the owner in plain words, snippets first, and define any new term.
- A fresh agent for each work package or record. Agents get this file by themselves, so a brief holds
  only the task.
- A tester never edits product code and never works in an implementer's tree. Whoever fixed a defect
  does not write the check for it.

## When to stop

- **Two attempts for each rubric record.** A fix round that touches any sentence of a record uses one
  of them, whatever the defect and whichever agent. A tester's rerun of its own check counts too. At
  two, record what was observed and go to the next record.
- Run a check once, with the counts its record names. If it fails, rerun only what failed, once, to
  diagnose.
- Commit at every green checkpoint. What turns up after the gates pass goes in the PR, not into
  another fix round.

## Rubrics and verdicts

- Settle the rubric before the work starts and do not reword it during implementation or testing.
  When a record contradicts itself or the product, write the reading down with both texts and choose
  the option that best balances reliability, performance, security and scalability.
- PASS means every sentence of the pass criteria was observed, the negative control included.
- Add no unit tests. A check is an integration or end-to-end journey, a seeded simulation, or a
  comparison with a reference system.

## Product

- Production grade. An acknowledged write survives crashes, retries and failover.
- Build in-house only where a dependency costs performance.
- Breaking changes to the API, the wire and the stored formats are fine while nobody runs the database
  in production. Refuse old data with a clear error, name the change in the release notes, and write no
  migrations or shims.
- The SDK, the CLI and the API keep what a user has to learn to the minimum: a small interface over a
  deep implementation.
- A change that ORM callers can see lands in both ORMs in the same PR. [ORM parity](docs/testing/orm-parity.md)
  lists what to verify.
- [The scheduler contract](docs/testing/scheduler-contract.md) covers admission, queues, workers,
  partition memory, publication, recovery and autoscaling.

## Git

- One worktree, one branch `nabedra/<task>` and one PR into `main` for each piece of work. Merge it when
  the checks it needs have passed. A change of words only needs none.
- When the owner says merge, merge, without a round of checks nobody asked for.
- A PR opens with the problem in plain words, then says what was run with its results and what was not.
- Before a branch is deleted, point the PRs stacked on it at `main`, or GitHub closes them.
- Publishing or tagging a version waits for the owner's word and follows [Releasing](docs/releasing.md).
- The repository is public. No secret, key, name or email in a file, commit or log.

## This machine

These come from past work. Change them when they stop being true.

- The server does not build on Windows. Build and run in WSL Ubuntu on the Linux filesystem, never under
  `/mnt/c`. From the Windows side, put commands in a script file and run it with `bash -l`: an inline
  `bash -lc` expands variables too early.
- Each worktree gets a fresh `target`. A shared or copied one can link another worktree's crates. Check
  the free space on `C:` before writing gigabytes.
- Heavy builds go through `cargo-slot`, which limits how many run at once. Full suites, images, crash
  campaigns and long simulations run on [GitHub Actions](docs/testing/github-actions.md).
- Timed measurements run one at a time. A run left unattended keeps the laptop quiet.

## Skills

| When asked for | Read |
| --- | --- |
| Rubrics, evidence, a code review or a performance review | [testing](.agents/skills/testing/SKILL.md) |
| A harness review, what slows the work down, or the open advice | [harness-review](.agents/skills/harness-review/SKILL.md) |
