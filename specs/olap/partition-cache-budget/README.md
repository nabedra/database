# Standalone OLAP partition cache budget

Standalone OLAP `serve` uses its budgeted partition cache automatically.
The 100,000-row release fixture has a 9.71 MiB planning estimate for compact
Arrow and its sparse index. The cache uses a 16 MiB ceiling.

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
| Automatic cache reserve | 16 |

Reserve the smallest of 16 MiB, one eighth of total worker memory, and the
bytes above the startup floor after accounting for the read slots that the
worker already supports. The floor includes the first complete read slot.
The remaining headroom funds additional slots up to the configured thread
limit. At the exact floor, or at the boundary for another slot, the cache
takes zero bytes. Skip the cache when the remainder cannot fit bookkeeping
or the ledger cannot acquire its charge.

The worker pool retains a process-lifetime charge for the cache envelope.
Recompute read slots with the remaining working memory and preserve the
existing slot count. The startup floor includes the full pending-actor
allowance. At runtime, accepted actors already charge their live bytes in
the ledger. Each coordinator stage leaves headroom for ingress and a
maximum-size child. This lets the first stage acquire its grant at the
exact startup floor. The shared ledger still counts all live queue, cache,
coordinator and task reservations.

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
and one CPU slot. It varies total memory across the default, the exact floor, and smaller
increments above the floor, then exercises the exact second-slot boundary,
headroom after that slot, and spare bytes after the thread cap. Startup
derives the cache reservation from that budget. `G07_StartupFits` requires
a reservation whenever it fits, preserves the read slot count, and checks
that a coordinator stage fits with pending actors already charged. The
model also covers shared pressure, fills, eviction and cancellation.
Capacities and bookkeeping are expressed in KiB. The check covers safety
without fairness or search constraints.

| Mutant | Failed invariant |
| --- | --- |
| `omit_control` | `G07_StartupFits` |
| `omit_reserve_at_admission` | `G07_WorkerFits` |
| `consume_slot` | `G07_StartupFits` |
| `skip_automatic` | `G07_StartupFits` |
| `double_charge_actors` | `G07_StartupFits` |
| `charge_length` | `G07_CapacityCharged` |
| `release_task_on_signal` | `G07_LiveTaskCharged` |
| `evict_cancelled_waiter` | `G07_LiveBorrowCharged` |

The eviction trace fills and pins an entry on the executor, then a second
read pins the same entry while waiting for CPU. Cancellation signals the
waiter. The original owner drops its borrow and another task takes CPU.
Evicting at that point would uncharge the cancelled waiter's live allocation.

## Run and register

Run the baseline and mutants with the pinned tooling from the repo root.

```sh
python3 scripts/testing/tla_check.py specs/olap/partition-cache-budget PartitionCacheBudget --module olap
```

The registered check runs through
`python3 scripts/testing/run_check.py olap-partition-cache-budget`.
