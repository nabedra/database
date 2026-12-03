# Paginated OLAP equijoins

The [renewable OLAP stream design](olap-renewable-stream.md) supersedes this plan's client lifecycle terms. An ordinary join collects the full result within its output memory reservation. Explicit streaming uses the existing OLAP stream interface, with an administrative idle timeout and no absolute lifetime for active work. The snapshot, spill and continuation safety reasoning below remains in scope.

This is the public join design for large tables. The [bounded prototype](olap-native-equijoin.md) supplies a candidate common-cut technique and an in-memory execution candidate. Its fixed combined input, match and total output ceilings do not apply to the public join. The pinned-index count is an independent change. The earlier T checks do not qualify the continuation, spill or failover protocol described here.

## SDK contract

The bounded `collect()` return type follows the selected output in both SDKs:
raw joins return positional pairs and grouped joins return group records.
Applying a logical limit preserves that result type. A full result that
exceeds its response reservation raises `LimitExceededError`.

Expose the same table-handle join builder in Python and TypeScript. The builder mirrors Query's `collect()`, logical `limit(n)` and batched `stream()`. For example, Python can use `with supplies.inner_join(nations, left_on="nation_id", right_on="id", left_columns=["id"], right_columns=["name"]).stream(batch_rows=500) as batches:` and TypeScript can use `for await (const batch of supplies.innerJoin(nations, options).stream({ batchRows: 500 }))`. Both yield batches of joined rows, and context exit or iterator return closes the cursor. A low-level explicit cursor interface supports resumable exports and API pagination. Names are illustrative pending approval. Each page carries rows and an opaque next cursor or EOF. Reuse an open operation ID for a lost open reply. Bind the open request to immutable table generation UUIDs, both selected key columns and qualified projections, namespace, caller, expected cluster run, and the page envelope. A page request carries no mutable query parameters. Page size has a row target and hard byte ceiling, so join batches can be short before EOF. A single projected row wider than the byte ceiling produces a typed error before publishing that page. The caller's optional logical limit applies to output rows or finished groups independently of the transport batch size. Collect assembles all pages in caller memory. Existing single-table streams retain their own batch and aggregate rules.

Two-role tuples preserve left/right column positions and all duplicate matches. The key is one equal-type int64, bool or UTF-8 column, with NULL excluded and no coercion. No SQL order is promised. For a live cursor, each snapshot and physical execution plan fix the order from the first page through EOF. Continuation tokens are bound to that cursor and normalized query. Resuming the same cursor never silently opens a new snapshot.

An optional grouped mode folds matched pairs into qualified grouping keys with COUNT(*) and exact SUM(int64). COUNT includes each pair. NULLs group together and SUM ignores NULL, returns NULL for an all-NULL group, and reports a typed out-of-range final sum. Empty grouped input yields no groups. Grouped mode paginates finished groups. It can return a pending progress response until grouping is complete. Unqualified multi-table and SQL features stay outside this builder.

## Snapshot and continuation protocol

Use the prior ABA-free witness proof to acquire a common cut from the independent live heads. First durably register the cleanup intent with tenant, owner incarnation, fence, and both intended pin IDs. Capture witness-side pin, read the matching live head and unique ETag, capture the other pin, and require the unchanged live witness ETag and current authority. A self-join uses one admission. An ambiguous admission must resolve with the same intended ID before scanning. On a conflict, release or settle both attempted IDs before a bounded fresh acquisition. A replacement table name cannot rebind the handles. No shard reads precede common-cut validation.

Link the immutable capture intent to one authoritative cursor lifecycle record. Its phase, run, term and current owner incarnation change together by conditional update. Adoption updates the same record that the closer must transition to Closing. An adopter cannot claim Closing, and the transition to Closing fences new reader registration. Recovery rechecks and settles the per-reader barriers for every incarnation which had authority, including successors. Proof that the original opener died cannot close or release an already adopted active cursor. A pre-open orphan requires an Opening-to-Closing CAS on the same record before resolving ambiguous pin admission. An opener whose record has closed cannot publish the open or resume pin admission. Old PUTs already sent are settled by the existing release marker and pin CAS fence.

Use the existing stream ownership and hard-expiry mechanisms as design inputs. Distinguish a short idle deadline for abandoned clients from a configured absolute workload deadline selected at open under the namespace's service policy. Both pins share that immutable workload deadline. A client reading pages or waiting on progressing spill through the pending response can maintain the idle timer, within the absolute deadline. Initial scope has no active pin renewal or checkpoint reuse after expiry; operators can provision longer workload deadlines and spill budgets for planned large exports. Genuine progress cannot override the selected workload deadline. An actively renewable long job is a separate ownership and clock design requiring fresh authorization and protection under both generations. Actual storage read attempts register and settle their protection under current authority. Resource admission may stop work or time-slice it; request timeout alone cannot release either pin while a live reader could still access it. Reclaim after both protections end, all reads settle or are positively fenced, and the scheduler releases the cursor's charges. Apply the existing stream clock uncertainty rule at expiry, including stale readers and overlapping cleanup. A cleanup claimant must have an authorized scoped grant for the tenant namespace and never persist credentials.

After open, use one sequence per complete bounded page, starting at zero. The cursor for sequence n is the stable demand id. Commit the checkpoint and its one replayable page before success. A repeat demand for n replays identical rows and next cursor until the client requests n+1, which acknowledges n. Concurrent demands serialize under current owner authority. Skip-ahead or already-acknowledged demands return typed conflict. The SDK advances only after fully validating the page. A retry or dropped response therefore cannot duplicate page rows within a correctly consumed iterator. Application side effects still need idempotence if the consumer crashes after performing one. A transport may retry the same page ID, never a new cursor on a different snapshot.

The cursor is usable on an authorized API node during its run and lease. A live takeover that owns the committed checkpoint can continue at the same sequence. Initial scope explicitly abandons handles after a full stop that changes the run, after expiry or explicit close. Return distinguishable cursor-lost or expired status; a new query may see changed data. Expired tokens never authorize backing storage access. Use a typed unsupported capability on old ingress or executor, separately from cursor errors. Disabling new opens leaves admitted cursors on compatible owners until drain; physically roll back only after positive owner and intent settlement. No standard successful completion until a validated EOF. A terminal failure can follow earlier complete pages; those pages retain their snapshot identity and the client sees an incomplete scan.

## Bounded physical execution

Run under the same supervised admission, credentials, coordinator identity and resource scheduler as ordinary OLAP. Initially use one admitted owner per join and avoid worker-to-worker exchange. Keep cursor metadata and the replay slot charged while releasing the CPU slot between demand slices. Support limited prefetch only if existing pressure and replay reservations can account for it. Feed bounded projected Parquet batches through the checked decoder.

Use the in-memory hash or dense integer lookup when the build representation fits the reserved grant and when its frozen plan can continue from a deterministic probe position. Partition a hot key's result across pages, storing the physical probe row and position in the build bucket. Do not copy an entire hot-key product into the output buffer. Cross the memory threshold at planning or spill preparation before returning any result, then select an external sort-merge plan. Never switch output order or restart the result mid-cursor.

For spill, write bounded sorted runs from each pinned stream, ordered by typed key plus stable physical row identity (generation, shard ordinal and row ordinal). Use bounded merge fan-in and immutable output segments, with an ordered manifest paged on storage. Spill compressed segments under a per-query attempt prefix in tenant-scoped managed storage. Validate segments by identity and checksum and atomically publish a manifest version before deleting input runs. Resume from committed input offsets and manifests. Unpublished temp segments are reclaimable only after owner fencing and uncertainty settlement. Retry a publication by checking the same immutable output reference, never by appending duplicate entries. Check grouped state and intermediate reads against the same ownership and quota rules.

Equal-key groups can exceed RAM or one encoded page. Persist their ordered row spans as seekable runs and enumerate their cross-product in deterministic physical position order. Checkpoint both coordinates and advance only after a page is committed. A large key therefore costs real time, storage and output proportional to the required work, while memory remains bounded independently of total rows. Grouped aggregation may emit bounded sorted partial aggregate runs, then combine exact accumulators and paginate completed groups. A per-key aggregate shortcut may avoid traversing all matches only when proven equivalent to pair semantics, including NULL, signed arithmetic and count multiplicity.

Claim cleanup under the current fenced identity and a current grant for the tenant namespace, with no credential material in persisted state. An earlier owner's PUT may arrive after an empty spill listing. Preserve the cleanup intent as a tombstone and keep resweeping its attempt prefix until the provider or authorization fence gives positive proof no old PUT can still apply. A node stop or an empty listing alone is insufficient. New work and recreated tables use their own immutable attempt prefixes. If the tenant's grant becomes unavailable, preserve evidence and retry after authorized access returns.

Limits are bounded resource reservations per task, page, run, namespace and cluster, plus a hard lease and deadlines. They are tunable operational budgets. There is no fixed table, joined-pair, partition-count or total result limit in the query contract. If a namespace is out of spill space or time, give a typed error with a safe recovery action (close, retry a transient page, or reopen with a suitably provisioned policy). Deadline and quota failures do not imply that an unbounded result can fit, and the SDK must surface the incomplete cursor. Publish aggregate progress as stage, committed generation/sequence and monotonic input or output bytes where known. Do not infer completion percentage or total cardinality from partial reads.

## Work and acceptance

| Milestone | Evidence before release |
| --- | --- |
| Common-cut and pinned query baseline | Reviewed model of witness, pin intent, late admission, fencing and drain. Existing pinned-count verification stands independently. |
| In-memory paginated executor | Real public two-SDK tests for duplicate and NULL bags, int64 and UTF-8, self-join, page retries, small page-byte limits, large output on a fitting build, cancellation, and old executor fail-closed. This is a physical execution path behind the shared API. |
| Spill and continuation | Formal T checks for checkpoint atomicity, repeat-demand replay, stale-owner rejection, pin lifetime, quota ownership and spill reclamation. Supervised three-VM integration with a build larger than task memory, more than one million inputs producing one group, more than one million matches crossing page retries and duplicate boundaries, bounded storage growth and cleanup, dropped and reordered responses, coordinator death, mixed versions and forced cold restart. Compare complete bags and grouped results to an independent oracle. |
| Representative performance | Run the 100k supplier→nation fused grouped case and representative large/skewed spills through the normal SDKs, alongside point/count/scan controls. Measure first-page and complete latency, memory, object-store operations, spill bytes, continuation overhead and result checks. |
| Three-table Q11 | Separately design multi-join planning plus the required filters, grouped subquery/aggregate and comparison semantics. Compare the full SQL-equivalent workload against the reference at 8M rows. Two-table pagination and a supplier grouped result are useful steps toward this workload. |

Close and spill cleanup are part of public acceptance, including iterator early exit, retryable failures, permanent expiry, and cancelled work that still holds a decoder or in-flight object-store call. The independent plan read emphasized incremental delivery, a bounded hot-key continuation, binding both snapshots to the authenticated cursor, exact replay and retaining both pins and spill artifacts until settlement. The design uses a stable per-query traversal and leaves user-facing ordering out. Model a live owner, replacement owner and old ingress with two clients. Use a small oracle stream and bounded batch/work steps, a deliberately oversized key group, two spill manifest revisions and separate fault cases. Prove common cut, authoritative sequence monotonicity, no page gaps/repeats after SDK acknowledgement, no stale publication, same-cursor replay, pinned lifetime and eventual cleanup after access and owner settlement. Measure the release milestones in separate acceptance runs. Only then enable the capability on the supervised public endpoint.

## Design review

| Guarantee and scenario | Properties or review boundary |
| --- | --- |
| OLAP-G06, J07 | Equijoin common-cut model validates the two input pins before cursor open. JoinCursor's ExactPrefix and CommitBeforeReply compare acknowledged pages with a cross-product that spans pages. Integration checks independent scalar, grouping and large-input behavior. |
| OLAP-G07, J08 | CurrentPublication binds spill manifests and pages to the serving term. BoundedSpill charges both old and staged run at replacement. SafeHold and ReclaimedAfterClose protect active work and require terminal settlement before reclamation. BothInputsProtected, CurrentCleanup, NoOrphanSpill and EventuallyReclaim compose pin, authorization and late-PUT settlement. |
| OLAP-G08, J09 | BoundCaller and CompatibleOwner check concurrent competing callers and old ingress. Wire decoding, token authentication and typed errors need process tests. |

```text
SDK -> authenticated demand and replay -> current fenced coordinator
                                           |             |
                                    dual snapshot    spill manifest
                                      lifetime       + checkpoint
                                           |             |
                                      pinned shards   bounded sealed segments
```

The [cursor model](../specs/olap/join-cursor/JoinCursor.tla) follows one authorized cursor and a simultaneous competing client. One active cursor abstracts the global admission slot. Both clients may win it, and either current owner may serve it with a third old route. Model one lost response, one takeover and one terminal stop during a stage. Page input consists of four pairs over a duplicate key and an explicit EOF. Model two manifest revisions and a one-reader work grant. Manifest and page commits stand for the durable current-authority CAS, and staged spill can coexist with a live manifest. Waits are arbitrary until the runtime drives active computation or settles closed work.

| Existing checked mechanism | Required correspondence |
| --- | --- |
| [OlapStream](../specs/olap-stream/OlapStream.tla), G02_OneHandle, G03_AckFence, G04_ReplyImpliesReplicated and G05_OldRunNeverServed | Reuse its same-run open identity, monotone demand sequencing, current-owner reply gate and cold-run rejection. Join's checkpoint carries one extra duplicate coordinate and an immutable spill manifest reference, covered by the cursor model's independent prefix oracle and run publication checks. |
| [ShardPinLifetime](../specs/olap/shard-pin-lifetime/ShardPinLifetime.tla), HardExpiryIsImmutable, ReadAndReplyBeforeExpiry and ValidHandleHasData | Apply exactly the established clock and terminal-registration rules to each input pin with the same configured hard deadline. A join read or reply needs both input guards and current authority. No lease renewal is introduced. [Attested per-pin check](https://github.com/nabedra/database/actions/runs/46894055553/job/143505780797) |
| [ShardedTables](../specs/olap/sharded-tables/OlapShardedTables.tla), stale-generation and resweep actions | Spill retains a typed attempt tombstone until old upload authority has settled, and deletion stays within that attempt. Spill attempt IDs have the same non-reuse requirement as table generation IDs. |

The [resource composition model](../specs/olap/join-resource-hold/JoinResourceHold.tla) follows two independent pin releases, up to two concurrent reader slices, one delayed PUT, one old-run transition, one owner takeover and one tenant grant interruption. It starts after durable intent registration and assumes each pin's existing clock protocol. A request can terminate while readers or a PUT remain in flight. Fair cleanup models repeated sweeps and release, and requires authorized storage access to return. Fair read settlement models actual drain or a coordinator positively observing death. The model tests that a late acknowledged or applied PUT cannot escape cleanup ownership, including after an empty listing. A retired opener cleanup proof can race an active adopter and cannot release the adopted pins. Process acceptance still exercises quota enforcement, partial responses, misordered transport, cold restart, live adoption during opener cleanup and expiry with real production storage and credentials.

| Cost | Bound or source |
| --- | --- |
| Open | One SDK exchange plus durable pin intent, two pin admissions and two witness reads. Self-join uses one admission. |
| In-memory page | One exchange and committed replay checkpoint per output page. No full result materialization. |
| Spill | A bounded number of open files per merge fan-in. Spill data is proportional to projected inputs and sort passes, followed by bounded output page staging and checkpoint updates. |
| Close | Retire the cursor, drain or positively fence work, settle both pins and remove attempt spill. Each cleanup step is idempotent and can be retried. |

On the paginated design commit `d74eb16df64238ceb5d114a5a27c78ce65066ed9`, the exhaustive common-cut check visited 785,564 states at depth 29, covered all 21 actions and caught all 10 mutants. The cursor check visited 5,205 states at depth 29, covered all 17 actions and caught all nine mutants. The named failures include a missing second witness check (10 states), a reopened late pin (10), replay of a changed page after transport loss (14), a missing pair after a page boundary (18), stale publication (7) and failure to settle a closed reader (lasso at 8). [Attested T1 results](https://github.com/nabedra/database/actions/runs/47169347764)

On the reviewed design commit `278ec6470d5248a05ff1883e810ff3c3df38896b`, all three T1 checks completed exhaustively. Counterexample lengths below count states. The three eventuality mutants have lasso traces. All actions were covered. [Attested design gate](https://github.com/nabedra/database/actions/runs/47172353443)

| Model | Distinct states | Depth | Actions | Minimum coverage | Mutants caught (states) |
| --- | ---: | ---: | ---: | ---: | --- |
| Equijoin | 785,564 | 29 | 21 | 10,944 | dedupe (11), early_unpin (7), legacy_accept (3), omit_release_fence (10), omit_sum (9), overrun (9), publish_prefix (9), rollback_live_owner (7), skip_witness (10), stuck_recovery (10) |
| JoinCursor | 5,205 | 29 | 17 | 80 | allow_old (3), destabilize_replay (14), foreign_cursor (13), release_running (6), reply_precommit (4), skip_pair (19), stale_publish (7), stuck_reader (11), unbounded_runs (5) |
| JoinResourceHold | 4,247 | 20 | 19 | 4 | claim_stale (4), drop_during_read (8), forget_tombstone (11), serve_old_run (3), stuck_cleanup (6), trust_opener_death (7) |

### Retired opener cleanup counterexample

The original cleanup rule could consult the intent's opener incarnation without considering subsequent cursor ownership. The shortest `trust_opener_death` counterexample breaks BothInputsProtected.

1. Owner 1 registers the durable intent before acquisition.
2. Owner 1 acquires the first input pin.
3. Owner 2 takes the next term and owner 1 retires.
4. Owner 2 acquires the second pin.
5. Owner 2 opens the cursor with both pins.
6. A client starts a read under owner 2.
7. Cleanup trusts owner 1's retirement and removes both pins while the read remains active.

The lifecycle CAS now orders closing against adoption and new read admission. The closing owner must settle readers from every owner incarnation before it releases the pins. J08 and the implementation trace workload must reproduce the race with a live successor. [Design bug record](../docs/testing/bugs/2026-12-03-olap-join-adopted-pin-cleanup.toml)
