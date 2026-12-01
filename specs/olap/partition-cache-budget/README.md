# Standalone OLAP partition cache budget

Target standalone OLAP `serve` first. The 100k-row release fixture has a
**9.71 MiB planning estimate** for compact Arrow plus a sparse index. Use
**16 MiB as a ceiling** for opt-in startup, with the budget calculated from
the fixed worker total. Keep the existing default off.

## Startup accounting

The standalone defaults give the following budget. `LocalQueue::new`
validates the combined floor for queue, actors, ingress, one maximum-size
child and one execution stage. Protect the whole control reserve separately.
See [standalone config](../../../server/src/config.rs),
[execution defaults and validation](../../../server/resources/src/config.rs),
and [local queue admission](../../../server/src/api/queue.rs).

| Reservation or limit | Default MiB |
| --- | ---: |
| Fixed worker total | 3072 |
| Control reserve | 256 |
| Queue and retained results | 768 |
| Non-child headroom (pending actors and ingress) | 604.25 |
| Maximum-size child | 1024 |
| One coordinator execution stage | 156 |
| Existing startup floor | 2808.25 |
| Headroom above that floor | 263.75 |
| Proposed cache reserve with opt-in | 16 |

Use checked byte arithmetic. Apply the existing startup validation, then
reserve `min(16 MiB, total / 8, total - startup_floor)` when opted in.
Use zero if the remaining envelope cannot cover fixed cache bookkeeping.
Before serving work, keep a process-lifetime charge for the entire envelope
in the worker pool's working-memory ledger. Use working bytes minus the
envelope for the queue's startup headroom and read-slot calculation. Keep
the existing coordinator headroom and individual task limit. The shared
ledger counts the permanent charge alongside all live task, coordinator,
queue and other working reservations. Protecting a maximum-size child at
startup and enforcing the aggregate limit at admission are separate checks.

Inside that envelope, charge the full capacity of every distinct retained
backing allocation once, including Arrow validity, offset and value buffers
and backing buffers retained by slices. Include sparse-index capacity, keys,
entry/container overhead and fixed bookkeeping. Bypass insertion if a backing
capacity is unknown, accounting overflows, or the charge cannot fit after
evicting unborrowed entries. During a fill, the task must cover private
decode/conversion memory, including any coexistence of representations, until
the allocation has a cache charge. Keep the existing cold-task reservation
on hits, and charge separately owned results to the task.

## CPU wait and cancellation

Standalone read paths converge at `for_each_downloaded`. The current path
reserves task memory, downloads outside the CPU pool, then moves input into
`submit_buffered`, which waits for CPU and an executor queue slot. A lookup
after task admission and before the GET can bypass that download on a hit.
Putting lookup inside the current CPU closure would run it after the GET.
The model keeps the pre-CPU pin and preserves the existing miss path.
See [standalone reads](../../../server/src/engine/read.rs),
[partition dispatch](../../../server/src/engine/partition.rs), and
[worker submission](../../../server/src/worker_pool.rs).

Pin lookup hits and cache fills atomically with respect to eviction. The
input owns the pin while waiting for CPU or executor enqueue and transfers
it to accepted work. Cancellation fences use of the result. The pin and
original task charge survive the signal until the submit future or executor
actually drops its input. Dropping the result receiver can leave accepted
work holding its input. An entry remains charged while resident, including
after its last borrow releases, and becomes evictable at zero borrows.
Outputs that share cache buffers would have to carry the pin for their full
lifetime. This model assumes outputs are separately owned.

## Model and local result

The [existing partition cache model](../partition-cache/PartitionCache.tla)
covers captured identity, authority, failures and worker replacement. Its
separate task and resident limits and ready phase leave the fixed worker
total and CPU wait implicit. This companion checks OLAP-G07 and SCHED-G01
for C02, M02 and F03. It models one standalone worker, two overlapping reads
and one CPU slot. It varies total memory at startup across the default,
the exact startup floor, and 1 KiB or 8 MiB above the floor, then fixes it
for the run. It models enabled and disabled starts, working-memory pressure,
fills, eviction and cancellation as separate actions. Capacities and
bookkeeping are illustrative, expressed in KiB to fit TLC integers. The
check covers safety, with no fairness or search constraints. The existing
spec covers recovery, and runtime measurements are required for fixture
allocation sizes and RSS.

Local exhaustive TLC 2026.11.28 (rev `40a7882`) passed with 1,714 distinct
states, search depth 13, an empty queue, and positive coverage for all ten
actions. The cached Windows jar differs from the repository's pinned CI
binary. These are local results.

| Mutant | Failed invariant | Trace states (including initial) |
| --- | --- | ---: |
| `omit_control` | `G07_StartupFits` | 2 |
| `omit_reserve_at_admission` | `G07_WorkerFits` | 4 |
| `charge_length` | `G07_CapacityCharged` | 5 |
| `release_task_on_signal` | `G07_LiveTaskCharged` | 8 |
| `evict_cancelled_waiter` | `G07_LiveBorrowCharged` | 12 |

The eviction trace fills and pins an entry on the executor, then a second
read pins the same entry while waiting for CPU. Cancellation signals the
waiter. The original owner drops its borrow and another task takes CPU.
Evicting at that point would uncharge the cancelled waiter's live allocation.

## Run and register

Run the baseline and mutants with the pinned tooling from the repo root.

```sh
python3 scripts/testing/tla_check.py specs/olap/partition-cache-budget PartitionCacheBudget --module olap
```

For registry integration, add `docs/testing/checks/olap-partition-cache-budget.toml`
with the following fields, then run
`python3 scripts/testing/run_check.py olap-partition-cache-budget`.

```toml
id = "olap-partition-cache-budget"
module = "olap"
kinds = ["T"]
guarantees = ["OLAP-G07", "SCHED-G01"]
scenarios = ["C02", "M02", "F03"]
tiers = ["T1"]
command = ["python3", "scripts/testing/tla_check.py", "specs/olap/partition-cache-budget", "PartitionCacheBudget", "--module", "olap"]
cwd = "."
timeout_s = 900
needs = ["tlc"]
result_parser = "tlc"
```
