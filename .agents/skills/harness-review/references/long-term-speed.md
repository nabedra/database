# Long-term speed

Long-term speed is how much finished work reaches `main` per week, for the owner's time and money
spent. Work is finished when it is on `main`, does what was asked and never has to be touched again
for that reason. The clock starts when the owner asks for a change. It stops when the last rework
that change causes is done, so a release that shipped in two hours and was repaired a hundred times
is slow.

```text
time of a change = decide + build + check + wait + rework
```

Quality is part of the sum. Too little of it returns as rework: a bug hunt, a revert, a redesign,
lost data, a user who leaves. Too much of it shows up as check and wait. Lower the total. A cut
in one term that grows another by more is a loss.

## The test for a step

A step is a gate, test, review, document, rule, report or approval. It earns its place when:

```text
share of runs that stop a real defect × time that defect would cost later
    > time the step adds to every run + time it makes other work wait
```

Fill it in from this repository's history: what the step caught recently, and what it cost. A defect
that loses an acknowledged write, corrupts data or leaks a secret has no acceptable rate, because it
costs the users. For those, ask which step catches it earliest, and never drop the last one.

Two claims need evidence, or they lose:

- "This step protects us in the long term." Name the defect it stopped or would have stopped.
- "Cutting this step makes us faster." Name the time it costs and what else catches the same defect.

| Practice | Call | Reason |
| --- | --- | --- |
| A rubric settled before the work | Keep | A moving target is what keeps a fix loop alive |
| A negative control for every PASS | Keep | A check that passes on a broken product proves nothing |
| The cap of two attempts for each record | Keep | It turns an endless repair into a recorded finding |
| Review and CI for a change of words only | Drop | Nothing can break at run time |
| A test that waits for an interface that was removed | Delete | It can only time out, and it hides the tests that can fail |
| A full suite or a long simulation, on the laptop | Move to a runner | Runners for a public repository are free, 20 jobs at a time |
| The same rules written again for every run | Write once | Each copy drifts, and each prompt that repeats them costs the owner |
| More cores, more disk, cloud test machines | Advise the owner | They cost money and remove a real limit |

## Decide fast

Ask whether a choice can be undone. A choice that can be undone in a day is tried today and judged
on the result, because waiting a week to decide costs more than being wrong for a day. Time spent on
a choice belongs to the few that cannot be undone: stored and wire formats, the public API, SDK and
CLI, data deletion, releases. Plans, ledgers and status reports are not the work. Keep the ones
somebody used to make a decision.

## Ten drivers

Each is something speed forces when it is the only goal. Use them as the checklist for finding what
slows us down.

| # | Driver | In this codebase | Signs that it is slow | Typical changes |
| --- | --- | --- | --- | --- |
| 1 | One rule | One question settles every trade-off: does this make us faster in the long term? | Two briefs give different answers. Agents reopen settled decisions. A rule the owner has to say again | Merge or delete rules. Write the decision and its reason once |
| 2 | Capability | The right model, effort and tools for each task | Work redone by a second agent. A strong model doing lookups. Sessions stopped by a limit. Steps that exist only because a weaker agent needed them | Change the model for a role. Give the agent a tool. Delete steps the current models do not need |
| 3 | Truth | Feedback is honest and arrives early | A suite that cannot finish. A verdict observed on older code. A check that passes on a mutant. The first failing signal comes hours after the mistake | Delete the test that cannot pass. Make the cheap check run first. Report `not-run` as `not-run` |
| 4 | Throughput | Work moves at all hours on all the machines we have | Agents inside a wait. Idle runner slots. Sequential tasks with no dependency between them. Work stopped overnight by one question | Split into independent tasks. Move checks to idle machines. Queue ready work |
| 5 | Focus | Few things in flight, each finished before the next starts | Old open PRs and drafts. Two threads on the same records. Scope that grew beyond the request | Finish or close. Order by dependency. One owner for each record |
| 6 | Ownership | Whoever does the work decides, within stated limits | Waits for the owner on choices that can be undone. The same question asked twice. Re-checks of results already attested | State who decides what. Give a default. Bring the owner only choices that cannot be undone |
| 7 | Learning | Nothing is paid for twice | Run tools built again for each run. Environment setup rediscovered. A bug class seen again. The same command sequence typed by every agent | A script in the repository, a check, or one line in `AGENTS.md` |
| 8 | Quality | Right the first time, measured at the finished outcome | Fix PRs and second attempts. Defects found by a later evidence run that the release could have caught | Move the check to the earliest stage that can catch the defect. Add the gate that is missing |
| 9 | Limits | The bottleneck is ours, and it has a name | Load above the core count. Timed bounds missed under load. A full disk. A usage limit that cuts agents off | Use the limit better first. Then ask the owner to raise it |
| 10 | Simplicity | Humans and agents can hold it in their heads | Long briefs, plans and ledgers. Evidence that outweighs the code. A workflow file with dozens of jobs. Slow builds | Delete. Merge. Shorten. Split what everyone edits |

## What speed must not cost

Five properties of the product make speed worth having. A faster process that lowers one of them is
slower in the long term.

- **Reliability.** An acknowledged read or write is true, through crashes, retries and failover.
- **Performance.** Latency and throughput within the CPU and memory limits.
- **Security.** No secret leaves its scope, and no caller exceeds its rights.
- **Scalability.** Nodes and workers are easy to add, and adding them helps.
- **Ease of use.** Little to learn for the people and agents who call the SDK, CLI and API. A hard
  implementation is an acceptable price.

Pair every harness change with the property it could hurt, and say how we would notice. A change
with no plausible harm says `none`.
