# OLAP scheduler takeover across table heads

This model covers the scheduler takeover, pending create, and lost-reply
cuts in the [sharded OLAP plan](../../../plans/olap-sharded-tables.md#independent-astra-review-and-required-failure-cuts).
The namespace stores the term freeze and UUID reservations. Each UUID has a
conditional control head with its own revision, term, and reachable decisions.
The store can receive a PUT after its sender stops. Retiring a table and
releasing its name leaves the original control head available for replay.

The exhaustive configuration has three workers with complete queue copies,
two concurrent request IDs with fixed body digests, two names, and three
UUIDs. One name starts live. The other can be created, dropped, and
recreated. Each execution permits one authority change, either a warm
takeover after an owner pause or a cold start after all workers stop. Both
old mutation PUTs and a reserved create can overlap recovery. The namespace
scan reads one binding per page. The fence worker reads the corresponding
head, retries a lost CAS from the winning head, and adopts an absent head
under the new term if the UUID is already reserved.

Weak fairness on the recovery loop represents startup retrying its store
reads and conditional writes. The model checks completion of a started
takeover under that assumption. Workers are counted as interchangeable
queue holders and the model abstracts leader election, queue replication,
data pages, physical deletion, and stream pins. The model represents the
decision lookup by membership in the control head's reachable decisions.
It uses no search constraints or state caps.

| Guarantee and scenario | Property | Mutant | Counterexample states |
| --- | --- | --- | ---: |
| OLAP-G02, T03 | `G02_PreserveDecisions` | `blind_fence_put` writes a stale fence snapshot over the winning decision | 10 |
| OLAP-G03, T04 | `G03_ReceiptHasProof` | `false_not_applied` returns a definitive negative while the PUT is outstanding | 4 |
| OLAP-G04, T05 and R05 | `G04_NamespaceFrozen` | `late_namespace_create` lets an old reservation CAS through the freeze | 5 |
| OLAP-G04, T05 and R05 | `G04_BarrierCoversBindings` | `skip_pending_recreate` skips the reserved replacement while its head is absent | 15 |
| OLAP-G04, T05 and R05 | `G04_AdmissionAfterBarrier` | `admit_before_barrier` admits work to a fenced table before the scan finishes | 9 |
| OLAP-G04, T05 and R05 | `G04_TableFenceOrdersPUT` | `overwrite_adopted_create` overwrites an adopted head | 9 |
| OLAP-G04, T05 and R05 | `G04_TableFenceOrdersPUT` | `old_put_after_fence` applies a stale mutation | 10 |
| OLAP-G04, R05 | `G04_TakeoverCompletes` | `skip_fence_retry` leaves recovery waiting after a CAS conflict | 12 (lasso) |
| OLAP-G05, T06 | `G05_ReplayOriginal` | `replay_by_name` looks up an unanswered committed request on the replacement UUID | 13 |
| SCHED-G04, R02 and R05 | `S04_WarmKeepsPending` | `abandon_with_survivor` discards work while a complete copy survives | 10 |
| SCHED-G04, R04 | `S04_ColdSettlesOldWork` | `keep_old_queue` reopens admission with old work still pending | 11 |

Local TLC 1.8.0 exhausted 261,349 distinct states to depth 31, with
positive coverage on all 26 actions. The table records the counterexamples
from that local run. Attested CI evidence is pending.

Run the registered T1 check with
`python3 scripts/testing/run_check.py olap-shard-fence`.
