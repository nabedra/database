# Sharded OLAP tables for the ECS demo

The design is reviewed and model checked. The million-row process demo passed at 4d59a3ef and 64f4a9c6. Live ECS-on-EC2 acceptance awaits a deployment. [Demo run](https://github.com/nabedra/database/actions/runs/46891778087/job/143497640852)

## Public behavior

Existing insert, point lookup, streams and aggregates continue through both SDKs. A table can grow across any number of bounded shards. Keep request, batch, worker and individual result limits. Use checked counts at the wire boundary. A count of all source rows consumes constant reducer space. Fold partial aggregates as workers finish when the aggregate's numeric semantics permit it. Preserve deterministic merge order where required with a bounded scheduling window.

A receipt wait observes an already accepted operation. If a poll encounters transient storage, transport or overload errors, both SDKs poll the same run and request ID with bounded backoff until the original wait deadline. A terminal receipt ends the wait. R04 covers the two-worker case.

Add nullable non-key columns through add_column(name, type), drop non-key columns through drop_column(name). Create descriptors carry column nullability. Map explicit None/null to storage null for nullable columns and synthesize null for an absent physical column in an older shard. Validate missing required values before publication. COUNT(*) counts rows, COUNT(column) counts valid values, SUM/MIN/MAX of no valid values is null. Comparisons involving null return unknown and filters retain only true. Provide null predicates. Column identity survives schema versions and is never reused. Bind queued operations to schema identity, including drop and re-add.

## Design review

```text
SDK -> API -> scheduler -> coordinator -> workers on ECS/EC2
                              |             |
                              |             +-- bounded shard reads / staged writes
                              +-- S3 namespace, table heads, decision history
recovery worker ----------------- S3 retired table records and paged deletion
```

The [range-index appendix](olap-shard-index.md) defines page boundaries, routing, split behavior and the ordered scan window. A namespace entry binds the user name to a UUID. A bounded table head commits the schema, partition-index root, durable decision index and table fence in a single conditional replace. Each index page is bounded and immutable. Copy only affected search paths. Stage new shards and pages before publishing. CAS losers replan from the winning head. CREATE first reserves a UUID in a non-visible namespace entry under the current term. It then initializes the control head and finally publishes the name by conditional replacement of that reservation. Recovery handles a reservation with an absent head. Name changes may contend at the namespace. Operations on distinct live tables must have no shared publication CAS.

A run or term change must fence every affected table before new-run admission for it. Reading the global term and then publishing to an unchanged table head leaves a stale-writer race. Recovery must retain the original table and request identity after a lost reply and after the table is gone. Keep replay records required after deletion outside the deleted prefix. Resolve ambiguous publication from durable history before classifying a retry.

DROP first seals a generation against writes and new reader pins. Durably record the exact retired prefix and decision history before releasing its name. Readers acquire a protected generation before accessing shards and release it at end of query or lease expiry. A retryable cleanup worker deletes pages of keys only under the retired UUID after all pins expire. A delayed pre-drop upload may arrive after an empty listing. Retain the tombstone and resweep until upload authority has provably ended, or continue scheduled sweeps. Verify the replacement generation remains readable. Versioned bucket deletion requires an explicit object-version deletion strategy if claiming physical reclamation.

Budget each shard by peak decoded allocations, including Arrow arrays, validity and offsets, strings, converted rows and simultaneous decode scratch. Charge before allocation and stream bounded input ranges. Partition by a conservative decoded bound before encoding. A single unsplittable over-budget row fails atomically. Encoded byte size has its own transport accounting. Validate high-compression and high-column-overhead inputs with measured high-water marks.

| Path | Expected storage work |
| --- | --- |
| Lookup | One head and a bounded page per index level plus the matching shard |
| Append/update | Changed shards and index paths, one conditional table-head publication |
| Full scan | One pinned head, a streaming index walk and bounded worker fan-out |
| Drop | Seal and retire one generation, followed by background paginated deletion |

## Verification

Trace OLAP-G01–G05 across independent heads and run fences, OLAP-STR-G01 and replay across drop, OLAP-G06 across schema generations, and OLAP-G07/SCHED-G01 across bounded shard decoding. Exercise simultaneous insert/alter, pin/drop, drop/recreate, stale term PUT, dropped responses, repeated cleanup and full worker restart. Fresh deployment with one format version and an empty demo prefix is authorized. Refuse incompatible formats before writers start.

On ECS across two or more distinct EC2 hosts, load one million known rows exceeding 64 MiB total, verify grouped aggregates and streaming checksums, and observe work on multiple workers. Repeat after worker replacement. Demonstrate independent table commits under concurrent writes and verify S3 listings after drop. Record actual deployment, dataset, SHA, host placement and measurements.

The independent review is recorded below. The model check IDs are olap-sharded-tables, olap-shard-fence, olap-shard-schema and olap-shard-admission. Local model runs and mutant traces are documented beside the specs. CI evidence must match the final design commit.

### Independent Astra review and required failure cuts

| Interleaving | Protocol decision and verification oracle |
| --- | --- |
| Crash after seal, before name release | Seal carries the drop request ID. Recovery enumerates unfinished sealed heads and completes retirement. Namespace release compares the exact UUID. Repeating any step after recreation preserves the successor. |
| Lost reply, then drop and recreate | Keep a durable control head per table UUID outside its data prefix. Its terminal state points to the immutable decision index outside the prefix. Bind request UUID to table UUID and body digest at admission using a per-request conditional create. Replay resolves this binding before resolving a name. Stage decision objects before head publication. Only decisions reachable from the winning head establish commitment. |
| New generation during scheduler takeover | Freeze namespace creation at the namespace-term CAS during recovery, enumerate bound generations with stable pagination, and fence each head using CAS before declaring the prior run abandoned. Complete or recover pending creates under the new term. A failed conditional write requires rereading the head and resolving raced decisions. Resume admission after the barrier. |
| Stream owner fails between batch and ACK during retirement | Protect the pinned root for the entire replay lifetime, including handoff. Acquire the pin by conditional update ordered against the seal. Store pin metadata under the control namespace. Retries bind to the same snapshot/schema and sequence. A worker that cannot prove a valid pin stops before reading. Directed test uses a sparse two-shard batch and loses its ACK. |
| Stable column disappears during CAS retry | Fail the operation with schema conflict if any bound ID disappeared. Never rebind an old expression by name. Verify key-range coverage at a concurrent shard split and compare old/new scans with a serial oracle. |
| Slow first shard plus retry and cancellation | Bound the ordered scheduling window. Identify partials by snapshot, logical shard and accepted attempt. Charge buffered partials and overlapping attempts until actual completion. Release once on disposal. Test delayed first partial, duplicate completion and cancellation under saturation. |

The control objects required for replay and recovery belong under a reserved database prefix distinct from every table data prefix. A retired control head can serve as the permanent sweep record. A name resolves from the namespace; an existing SDK table handle resolves by UUID. The cold-start barrier is paid only on takeover. Trace safety at each crash cut independently of the ECS success-path workload.

### Physical layout and rollout

Reuse the existing tables/<uuid>/ prefix as the table folder. Namespace resolution maps a human name to this UUID once. Keep immutable Parquet shards and key-range manifest pages below the UUID prefix. Store control heads, retry bindings and retirement records in disjoint typed paths. Each worker uses the same S3 bucket and database prefix. ECS worker tasks use distinct node IDs, reachable advertised endpoints and the existing worker enrollment flow. Verify two distinct EC2 container instances and at least one successful shard job on each before claiming multi-host execution.

Use a fresh demo prefix with the new catalog format. Old writers reject the new root version. Startup validates format before enrollment or mutation. For a versioned test bucket, enumerate and delete only object versions and delete markers owned by the retired UUID. Handle partial batch-delete failures and pagination across retries. An empty version listing for that generation is the physical deletion oracle.

The demo owner confirmed there is currently no deployed ECS environment. During development, exercise independent worker processes, S3-compatible storage, worker replacement and networked requests. Record real S3 separately when the repository test bucket is available. Record live ECS placement and worker replacement as pending until an ECS-on-EC2 environment exists.

### Checked design revision

GitHub Actions ran the four exhaustive T1 checks on ca718eb3081224f72ffabf6507125b53381802da. Each passed its baselines, coverage and named mutants. The checks cover finite model executions. Production peak decoder allocation, S3 object removal and distributed queries are verified separately in runtime acceptance. [Design run](https://github.com/nabedra/database/actions/runs/46865155658)

### DROP pin lifetime design appendix

A stream pin carries a durable, immutable hard deadline from its first table-head admission. Its deadline survives a crash before stream replication and does not slide with activity, prefetch, replay or takeover. Replicate the open before issuing success. Recheck current authority and stream expiry at the effective reply boundary, including after a delay. A current owner can recover the same replicated handle while it is valid. For an ordinary query, the query's drain and explicit release determine pin lifetime.

A serving peer permits stream I/O and publication while its clock is strictly before the stored deadline. Before using a queued prefetch and before publishing a completed batch, recheck both the deadline and the owner term. A GET started while valid can still be blocked at expiry. Its eventual result cannot authorize further GETs or publication. A stale asynchronous registration may arrive at the store after its caller's earlier validation.

Each peer can differ from true time by up to 2 seconds. With independent errors, a sweep peer waits until its local clock reaches the stored deadline plus 4 seconds. At that boundary even a reader clock 4 seconds behind the sweeper has reached the cutoff. The sweeper reads the deadline from the durable pin and conditionally persists terminal activity, including when activity is absent. Only then can it remove the stream pin from the table head. The hard-expiry path can release a pin with a living blocked reader or an abandoned reader registration. A late registration cannot reopen terminal activity. DROP seals admission before releasing the name, and deletion stays scoped to the retired UUID through recreation.

```text
stream client -> old coordinator -> replica / successor
                      |                  |
                      +-- table-head pin + immutable deadline
                      +-- conditional activity record -> pinned UUID data
maintenance ---------> terminal activity -> remove head pin -> sweep retired UUID
ordinary query ------> independent head pin -> drain and release
```

| Guarantee and scenario | Property and scope |
| --- | --- |
| OLAP-G04, T05 | `DropFencesAdmission`, `OpenReplyHonorsAuthority`, `ReadAndBatchHonorAuthority`, `TerminalIsFinal` and `ReleaseRequiresFence` cover admission, takeover and terminal ordering. |
| OLAP-G05, T06 | `ReplacementHasData` checks that retirement work stays bound to the original UUID when the name is reused. |
| OLAP-G06, U01 | `QueryPinHasData` protects the ordinary query's snapshot through explicit drain. |
| OLAP-STR-G01, ST01/ST05 | `ValidHandleHasData` and `ReadAndReplyBeforeExpiry` protect the snapshot and reject expired use. |
| OLAP-STR-G02 and OLAP-STR-G04, ST04 | `OpenReplyHasReplica`, `HardExpiryIsImmutable`, and the authority and cutoff properties cover admission, delayed reply and same-pin recovery. |
| DROP reclamation, T05/T06 and ST04 | `RetiredDataEventuallyReclaimed` requires deletion once ordinary query pins have drained. A stream client, reader or old owner can remain stopped forever. |

The focused L2 baseline has an admitting coordinator, a replica that can take over, and a sweep peer. One stream and one ordinary query can protect the original generation concurrently. A replacement gets a distinct UUID. The model splits volatile admission, replicated state, an in-flight reply, durable pin metadata and activity CAS. It allows one admission crash before replication, one takeover, one blocked or abandoned reader, and a delayed reply, registration or read completion across those steps, expiry and DROP. The store's head, activity and namespace transitions are atomic. Pending work may be delayed indefinitely where no fairness is assumed.

The baseline exhausts all 25 static pairs of reader and sweeper offsets from −2 to +2 seconds. It normalizes the persisted deadline to tick 5 and saturates true time at tick 12, after every modeled cutoff is reachable. These are model coordinates. A fair tick represents progress of the clocks. Fair maintenance actions represent retries of name release, terminal fencing, pin removal and retired-data sweeping. Client actions and reader settlement carry no fairness assumption. The ordinary query must drain for the reclamation property to apply.

The [table lifecycle model](../specs/olap/sharded-tables/README.md) covers delayed uploads, retained retirement records and repeated sweeps. This appendix assumes durable metadata and monotonic clocks within the stated offset bound. Clock correction, corruption and disk loss are outside this model. Runtime tests cover cancellation, transport encoding, S3 pagination, retries and object versions. The existing fresh-prefix rollout supplies compatible pin semantics across the deployment. Mixed-format rollout and downgrade are outside this model.

| Operation | Logical work per uncontended transition |
| --- | --- |
| Stream open | Persist one pin record with its deadline and conditionally attach it to the table head. Replicate the open before success. |
| Stream prefetch and reply | One conditional activity registration and its normal settlement, plus the authority and clock checks around shard I/O and publication. |
| Hard expiry | One conditional terminal activity write, followed by the durable pin release and table-head removal. Recovery retries either step. |
| DROP and ordinary query | Retire and release the name, then perform background LIST/DELETE on the retired UUID. An ordinary query contributes its existing pin and release. |

The model counts logical transitions and abstracts storage and replica retries, fsyncs and wire bytes. The parent plan's bounded metadata and background deletion targets still apply. The model records no runtime cost measurements.

[Model and run instructions](../specs/olap/shard-pin-lifetime/README.md) · [T1 check](../docs/testing/checks/olap-shard-pin-lifetime.toml)

The local exhaustive run of model revision `a402848e` reached 294,000 distinct states at depth 31, emptied the queue and covered all 25 actions. All 17 named mutants violated their expected properties. Astra reviewed the admission and owner-loss cases. [Attested T1 result](https://github.com/nabedra/database/actions/runs/46894055553/job/143505780797). [Counterexamples and run details](../specs/olap/shard-pin-lifetime/README.md#local-tlc-results)
