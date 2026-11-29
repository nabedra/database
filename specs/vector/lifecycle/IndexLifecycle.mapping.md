# IndexLifecycle and task J

L19, L23(1), and L24 supersede the Catalog-first allocator and grow-only
receiver described in section 7 of the vector plan. This model uses the
protocol at J's merge, `58c59624`.

| Model step | Implementation |
| --- | --- |
| `PlanChange`, `Reprobe` | `SearchGroups::probe`, `next_epoch`, `fence_search`, and `fence_groups` in [search_ddl.rs](../../../server/oltp-storage/src/oltp/mvcc/planner/search_ddl.rs). The model takes one snapshot of the log probes. The planner reads through each group's log and retains the epoch it read for that group. A conflict can refresh one group's expected epoch, restart planning if overtaken, or return Conflict at the retry limit. |
| `FenceRange`, `DeliverDelayed` | `store::search::fence` in [search.rs](../../../server/oltp-storage/src/oltp/mvcc/store/search.rs). An exact retry of the epoch, lifecycle, and template succeeds without changing the group, even if the original expected epoch is stale. Other requests must match the installed epoch and propose an increase. |
| `InterruptDDL` | A request can stop after any subset of groups accepts its fence, including after all accept and before Catalog commit. The model keeps durable group state and allows one submitted fence or replay to survive guard recovery. |
| `PlanRepair`, `ProbeConflict`, `FinishDDL` | `SearchGroups::ahead`, `plan_search_repair`, and `fence_groups` in [search_ddl.rs](../../../server/oltp-storage/src/oltp/mvcc/planner/search_ddl.rs). `repair_search_ddl` commits the repair in its own transaction before starting the caller's change. [Runtime repair](../../../server/src/oltp_runtime/worker_runtime/index_backend.rs) |
| `StartDDL("dropTable")` | `drop_table` uses a new tombstone epoch above all groups even when only a group knows the table has search columns. A repair that finds a tombstone returns Conflict and requires a drop retry. A table that is still plain everywhere uses a direct fence. [Planner](../../../server/oltp-storage/src/oltp/mvcc/planner.rs) |
| `RecvReady`, `AllReady` | `range_status` and `plan_search_publish` use ready range entries for the requested column. This path can use entries from a partially received shard report. [Control](../../../server/oltp-replication/src/oltp_replication/authority/control/search.rs), [planner](../../../server/oltp-storage/src/oltp/mvcc/planner/search_ddl.rs) |
| `Report`, `MoveReady`, `Failover` | `record_report` keeps the pages of the current snapshot for a worker and shard. `move_ready` checks the joining worker, table, assignment epoch, shard, snapshot identity, page coverage, and range readiness. Volatile Control state is lost on leader failover. [Control](../../../server/oltp-replication/src/oltp_replication/authority/control/search.rs) |

`CatalogPublishedFenced` checks that some group held the exact template at
commit. `CatalogFullyFenced` checks that every group did. The witness is
captured at commit because subsequent fencing can replace the template
before the next Catalog change. `EpochMonotonic` checks both the Catalog and
each group directly (DB-20).

## Model boundaries

- One recurring column name stands for the writable/serving template. Its
  incarnation and state distinguish a first add, publication, column drop,
  and re-add. Groups are fixed. Guard recovery releases the interrupted DDL
  in one step. Production has separate repair IDs, guard helping, pin
  release, split refusals, and transaction recovery.
- Group fences in one attempt can land in any order, so the model can
  exercise a delayed command installing a conflicting lifecycle at the same
  epoch on a different group. Production walks targets in order. A durable
  tie may refuse indefinitely. Build liveness assumes ties eventually clear
  and a client retries an interrupted table drop.
- A delayed fence whose target epoch is at or below the installed epoch
  is processed immediately. It can only be refused or acknowledge an
  exact replay. Processing that reply first collapses its interleavings
  with worker and report activity. A fence that can still install
  remains nondeterministically delayed.
- Column DDL and table drop use the general retry path. The separate
  ordinary-index lifecycle planner can return Conflict on overtaking because
  it has already fixed the Catalog record. Its declaration, restart,
  retirement, and publication operations share the modeled repair but have
  no separate DDL kinds here. A fresh ahead epoch found after repair can
  also return Conflict from `require_repaired` in production. The model
  folds a fresh request retry into the continued repair path.
- The move check uses one fixed shard, joining worker, and assignment epoch,
  two valid pages, and two snapshot identities. The other wire fields and
  per-page ready ranges are fixed. The move and column-build behaviors are
  checked in separate initial modes. A withheld page models a page Control
  has yet to receive. Receipt order and retry are nondeterministic. The
  fixed shard does not exercise retirement of reports for shards the worker
  no longer holds.
- Column readiness stores one report per equivalent range and incarnation.
  Workers retain independent sync state, so a query can still choose a
  replica that has lost its data. The query model covers the latest barrier.
  Safety configurations use symmetry over Data group, worker, and query IDs.
