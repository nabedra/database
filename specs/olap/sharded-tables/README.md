# Sharded OLAP table lifecycle

[Design plan](../../../plans/olap-sharded-tables.md) · [Raw TLA+ model](OlapShardedTables.tla) · [T1 registration](../../../docs/testing/checks/olap-sharded-tables.toml)

```text
writers / retry handlers -> request UUID binding -> per-table control head and decisions
DROP / recovery ---------> seal head -> retain retired UUID marker -> release name by UUID
stream readers ----------> resolve name -> pin exact head -> GET immutable data under UUID
maintenance -------------> scan retired markers -> sweep unpinned UUID data prefixes
```

A table name resolves to a generation UUID. Creation provisions a fresh
UUID's head and initial data, then binds the empty name with a namespace CAS.
The model uses distinct symbolic identities for the original table, its
replacement and a peer table. Retired UUIDs stay reserved.

A conditional create binds each mutation request ID to one table UUID, body
and admission term. A writer stages both immutable data files before
submitting its own table's head CAS. The CAS makes the data references and
staged decision reachable together. A loser rereads its own head and rebases
only within its admission term. A timeout is unresolved until replay finds
the decision or proves that sealing or a term change fenced the pending
write. Replay follows the durable binding and compares the body,
including after a same-name recreation and a sweep of the original data.

DROP seals the head and invalidates its revision before writing a durable
retirement marker and releasing the name. The release compares the exact
retired UUID. The model gives DROP one fixed identity for this generation and
exercises its retry after the successor takes the name. Stream open first
resolves a candidate snapshot, then registers its pin atomically against the
same authority as publication and sealing. A stale selection cannot pin and
may close. A pinned stream can read through retirement until it closes.

The control head, request bindings, decisions and retirement marker lie
outside the data prefix. Maintenance waits for all pins on the retired UUID
to clear, then repeatedly lists and deletes that prefix. An in-flight PUT
can land after the first sweep. The marker survives that sweep and a process
restart, so subsequent sweeps can reclaim late files. Cleanup never depends
on replaying a DROP call.

## Design review

| Guarantee and scenario | Properties and modeled scope |
| --- | --- |
| OLAP-G01, T01/T02 | `VisibleFilesExist`, `PublishedDecisionsVisible`, `CommittedDecisionReachable`. An incomplete upload exposes no new data or decision. |
| OLAP-G02, T03 | `TableLocalCAS`, `PublishedDecisionsVisible`, `WritesSettle`. CAS losers on the same head rebase. An unrelated head change cannot cause a retry. |
| OLAP-G03, T04 | `TimeoutNeedsProof`, `ReplayIsExact`. Resolve a lost response from the original generation's durable decision. |
| OLAP-G04, T05 | `SealFencesPublication`, `TermFencesPublication`. An already submitted head CAS and a rebase both respect the fence. |
| OLAP-G05, T06 | `ReplayIsExact`, `FreshGeneration`, `ReleasedHeadIsSealed`, `ReleasedHasMarker`, `DropCompletes`. A stale DROP retry preserves the successor. |
| OLAP-STR-G01, ST01/ST04 | `PinLinearizes`, `ReadRequiresPin`, `PinnedFilesExist`. Checks the storage lifetime of the captured snapshot. |
| Durable GC after DROP | `ReleasedHasMarker`, `PinnedFilesExist`, `VisibleFilesExist`, `RetiredPrefixDrains`. A delayed PUT can force a second sweep. |

The plan's independent review calls out the crash cut between seal and
release, receipt lookup after recreation, the per-table takeover fence and
pin protection during retirement. Those cuts are represented by independent
actions so TLC can interleave them with writes, reads and cleanup. [Independent review in the plan](../../../plans/olap-sharded-tables.md#independent-astra-review-and-required-failure-cuts)

The lifecycle baseline has two concurrent mutation slots, two readers, two
initial tables and one replacement. Both mutations can target the same head,
or the second can target the peer. The fence baseline adds one takeover CAS
on the original table with the same mutation bounds and one reader. Both
check safety and liveness exhaustively with deadlock checking, no symmetry
and no search constraints.

Both baselines allow one maintenance/receipt-process crash and restart, one
ambiguous timeout before a pending CAS settles, and one lost reply after a
winning CAS. A staged PUT and a submitted CAS can be delayed independently,
including across a crash, fence, seal or namespace release. Durable objects
and pins survive the modeled restart. The restart supervisor drives
`RestartMaintenance`. The recovery scan retries marker persistence and
namespace release for sealed heads and sweeps retired UUIDs. The writer retry
loop drives preparation and CAS settlement, and the store eventually
delivers submitted data PUTs. Weak fairness applies to those mechanisms.
Client submission, DROP, stream pin acquisition and pin release are client
choices. GC progress requires the pins to clear and the bounded old uploads
to finish.

| Operation | Storage work represented by the model |
| --- | --- |
| Create | Initial data PUT and head create, then one namespace CAS. |
| Mutation | Namespace resolution, one conditional request binding, a head read, immutable data and decision staging, and one head CAS. A CAS conflict adds a read and another conditional attempt on that head. |
| Receipt replay | Read the binding and the original control head and decision, including after retirement. |
| Stream | Resolve and read the head, conditionally pin it, read the selected data, then release the pin. |
| DROP and GC | One head CAS, one retirement-marker write and one namespace CAS, followed by repeated LIST/DELETE work for that UUID. |

Publication uses append-shaped file sets and abstracts immutable index
traversal and staging. Each request can leave one delayed data PUT, and the
model retains retirement markers and replay metadata for its lifetime. A
sweep represents a complete pass, with LIST pagination, partial batch-delete
errors and object versions left to the store integration.
The model assumes atomic metadata operations and durable storage. It omits
storage corruption, torn writes, independent worker partitions and disk loss,
pin leases and stream checkpoint transfer, concurrent CREATE claims, and
general retention for live tables. The representative term CAS leaves the
fleet-wide namespace freeze, enumeration and admission barrier to the
takeover design. The plan selects a fresh format and prefix for rollout.
Format refusal, SDK behavior, query results, object byte costs and deployment
measurements need their own checks.

## Run

```sh
python3 scripts/testing/run_check.py olap-sharded-tables
```

The check runs both baselines and every named config in [mutants](mutants/).
Each mutant checks its designated property at bounds shared with its passing
control.

## Local TLC results

The pinned TLC 1.8.0 jar completed both baselines through the repository
runner. The results are local and unattested. The queue emptied in both
runs, and all 28 actions had positive coverage. The smallest generated
action count across the combined coverage report was 4,616.

| Baseline | Distinct states | Depth | Verdict |
| --- | ---: | ---: | --- |
| `OlapShardedTables.cfg` | 580,617 | 29 | pass |
| `OlapShardedTables.fence.cfg` | 340,071 | 27 | pass |

Each mutant violated its expected property. The lengths below are in
states as reported by TLC.

| Mutant | Property | Counterexample states |
| --- | --- | ---: |
| `cross_table_cas` | `TableLocalCAS` | 8 |
| `get_before_pin` | `ReadRequiresPin` | 3 |
| `ignore_cas` | `PublishedDecisionsVisible` | 13 |
| `no_rebase` | `WritesSettle` | 22 (lasso) |
| `omit_decision` | `CommittedDecisionReachable` | 8 |
| `one_sweep` | `RetiredPrefixDrains` | 12 (lasso) |
| `publish_sealed` | `SealFencesPublication` | 9 |
| `rebase_obsolete_writer` | `TermFencesPublication` | 11 |
| `release_unsealed` | `ReleasedHeadIsSealed` | 3 |
| `replay_by_name` | `ReplayIsExact` | 12 |
| `retry_drop_by_name` | `ReleasedHeadIsSealed` | 7 |
| `reuse_uuid` | `FreshGeneration` | 6 |
| `skip_tombstone` | `DropCompletes` | 12 (lasso) |
| `submit_partial` | `VisibleFilesExist` | 6 |
| `sweep_by_name` | `VisibleFilesExist` | 6 |
| `sweep_pinned` | `PinnedFilesExist` | 7 |
| `sweep_tombstone` | `ReleasedHasMarker` | 5 |
| `timeout_rejects` | `TimeoutNeedsProof` | 8 |
| `unchecked_pin` | `PinLinearizes` | 4 |
