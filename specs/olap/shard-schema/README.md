# Sharded OLAP schema and admission models

These models cover the schema, snapshot and shard budget portions of the
[sharded OLAP plan](../../../plans/olap-sharded-tables.md).

## Table-head publication

```text
Shard tasks -> stage immutable files -> write coordinators -- CAS --+
                                                                      |
DDL coordinator -------------------------------------------- CAS --> table head
                                                                      |
Snapshot reader <--------------------- captures schema and manifest -+
                reads shards named in the captured manifest
```

[ShardSchema](ShardSchema.tla) models one table, two concurrent writers, one
DDL coordinator, a conditional store, two logical key ranges, and one
snapshot reader. Initially one legacy shard covers both ranges. The first
write stages two replacement shards and preserves both ranges of legacy rows.
Later writes update both shards. Shard staging and head publication can be
delayed independently. The configuration permits one failed preparation or
upload attempt before, between, or after successful shard staging steps.
Files from discarded attempts are unreachable from the table head.

The table revision is the CAS token for both DDL and data. A losing writer
rereads the head, keeps the column IDs captured at admission, and stages
against the winning manifest. If a bound ID disappears, the write settles
with a schema conflict. The model also exercises a joint add-and-write
publication and uses rename as a stable-ID stress case. These are modeled
transitions; the public operations are specified by the plan.

A snapshot pins one immutable revision before scanning. Projection uses
stable IDs and materializes SQL NULL for an omitted field or a field absent
from an older shard. An explicit NULL is preserved. A re-added name receives
a fresh ID, so values from the retired column cannot reappear through it.
Legacy rows retain their required key. A write missing the key is rejected.

Weak fairness applies to retries, uploads, and publication of in-flight
work. The retry driver restages on failure or on a newer head. There are
finitely many submitted operations and one injected failure. Snapshot open,
scan, and request submission are client choices.

| Guarantee and scenario | Properties |
| --- | --- |
| OLAP-G01, T01/T02/T06 | `G01_AtomicPublication`, `RequiredKeyPresent` |
| OLAP-G02, T03 | `G02_HeadCAS`, `G02_PendingSettles`, `StableWriteBindings` |
| OLAP-G06, U01 | `StableColumnIds`, `G06_PinnedSnapshot`, `G06_NullableProjection` |

A schema-only edit performs one conditional head replacement after capture.
A write stages the replacement shards before one conditional replacement.
A CAS conflict adds a head read and another preparation attempt. A scan
captures one head and reads each selected shard from it. Immutable index page
I/O and transport bytes are abstracted by the manifest and staging steps.

The model starts with a shard written before nullable columns were added.
The plan's fresh deployment uses one format version and refuses incompatible
formats before admitting writers. The storage seam provides immutable staged
data and an atomic CAS. The [sharded table lifecycle
model](../sharded-tables/OlapShardedTables.tla) and the [OLAP commit
model](../OlapCommit.tla) cover table retirement, deletion, pin protection,
run fencing, and ambiguous replies. Queue replication, wire encoding, SQL
aggregate and predicate semantics, and physical decoder memory measurements
are outside these state models.

## Shard memory

[ShardAdmission](admission/ShardAdmission.tla) models two shards on one
worker, a protected control reserve, and three independently submitted jobs.
Two jobs fit when idle, with distinct decode and encode peaks. A third
represents an unsplittable over-budget job. The worker's two configured limit
choices exercise both same-shard and cross-shard contention. Units are
symbolic allocation capacity, including coexisting buffers.

The admission contract reserves the worst stage peak against both the shard
and worker ledgers before decoding. A job that fits in isolation waits for
capacity when the ledger is busy. A job that cannot fit is rejected before
allocation. Cancellation or task failure signals the owner and retains the
grant through actual disposal. Shard preparation in the table-head model
uses the successful staging outcome of this contract. The companion checks
the ledger without the cross product of table history and allocator state.

The dispatcher retries queued jobs on settlement, and the task executor
drives work and cleanup. Weak fairness applies to those steps. The finite
jobs establish settlement under contention. Sustained arrivals and the
scheduler's quantitative aging bounds are outside this model.

| Guarantee and scenario | Properties |
| --- | --- |
| SCHED-G01 / OLAP-G07, M01/M02 | `G01_WorkerFits`, `G01_ShardFits`, `G07_ReserveBeforeGrowth` |
| OLAP-G07, M03 | `G07_RejectsOnlyImpossible`, `G07_AdmittedWorkSettles` |
| OLAP-G07, F01/F03 | `G07_SettlementOwnsGrant`, `G07_AdmittedWorkSettles` |

## Run

From the repository root, run the exhaustive baselines, coverage and
mutants with the pinned TLC tooling. Both configurations run with deadlock
checking enabled and use no search constraints or symmetry.

```sh
python3 scripts/testing/tla_check.py specs/olap/shard-schema ShardSchema --module olap --final-liveness
python3 scripts/testing/tla_check.py specs/olap/shard-schema/admission ShardAdmission --module olap --final-liveness
```

Each mutant names the property it must break in its config. The runner
checks the unmutated control and reports the counterexample length.

## Local results

Pinned TLC 1.8.0 completed both exhaustive searches and checked liveness.
These results are local and unattested.

| Model | Distinct states | Depth | Actions reached | Mutants caught |
| --- | ---: | ---: | ---: | ---: |
| ShardSchema | 733,556 | 23 | 11 | 12 |
| ShardAdmission | 8,372 | 13 | 9 | 7 |

| Property | Mutant and counterexample length in states |
| --- | --- |
| `G01_AtomicPublication` | `partial_shards` (4), `split_schema_data` (5), `drop_range_on_split` (5) |
| `RequiredKeyPresent` | `skip_required_key` (5) |
| `G02_HeadCAS` | `skip_edit_cas` (7), `skip_write_cas` (7) |
| `G02_PendingSettles` | `stall_stale_write` (7, lasso) |
| `StableColumnIds` | `reuse_dropped_id` (7) |
| `StableWriteBindings` | `rebind_by_name` (12) |
| `G06_PinnedSnapshot` | `read_latest_head` (5) |
| `G06_NullableProjection` | `default_missing` (5), `read_by_name` (9) |
| `G01_WorkerFits` | `ignore_worker_limit` (5) |
| `G01_ShardFits` | `ignore_shard_limit` (5) |
| `G07_ReserveBeforeGrowth` | `charge_input_only` (3) |
| `G07_SettlementOwnsGrant` | `leak_grant` (5), `release_on_signal` (5) |
| `G07_RejectsOnlyImpossible` | `reject_on_contention` (5) |
| `G07_AdmittedWorkSettles` | `stall_cleanup` (8, lasso) |
