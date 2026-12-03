# Native OLAP inner equijoin for 0.5.0

## Public contract

Python and TypeScript expose a table-handle inner join taking a right table handle, one key column on each side and two explicit nonempty ordered lists of projected columns. Both handles belong to the same OLAP connection and namespace. They supply immutable generation UUIDs, never names to resolve again. Results are unordered bags of pairs of positional tuples, with projection order preserved on each side. Every distinct matching pair of physical rows appears, even when projected values coincide. NULL never matches, including NULL against NULL. Support same-type int64, bool and UTF-8 keys using exact integer, boolean and byte equality. Preserve normal SDK scalar conventions in projections and reject unsupported or mismatched key types before scanning. Self-join uses one snapshot while considering both relation roles. Cross-namespace joins, coercion, floats as join keys, outer joins, multi-key joins, order guarantees, spooling, and distributed shuffle are deferred.

An optional fused aggregation mode replaces raw projections with an ordered list of up to four qualified grouping columns and labeled COUNT(*) and SUM(int64 column) expressions. Grouping treats NULLs as equivalent, COUNT includes every matched pair, SUM skips NULL and yields NULL when no non-NULL input exists, and empty grouped input returns zero rows. Use a widened exact accumulator and range-check the final signed int64 representation. Reuse SDK aggregate scalar conventions and reject invalid descriptors before scanning. The output cap applies to groups. Count matched pairs separately and cap actual pair work at 1,000,000 even when few groups survive. Include group table, accumulators and response staging in the same reservation.

A dedicated authenticated capability route advertises inner_equi_v1 and effective limits on the serving endpoint. A dedicated versioned POST route checks local role, feature gate and requested version on every execution, independently of capability discovery. The SDK maps missing capability or missing join route on an older endpoint to the same typed unsupported-capability error. Normal authorization and transport errors retain their own classification. A mixed rollout may reject a join even after discovery succeeds. Old endpoints retain existing operations and never interpret this body as a single-table query. Enable only on executors with verified pin recovery and resource admission. Disable stops new admission and allows accepted work to drain. Rolling an executor back requires first draining it or confirming its process is dead and the fenced recovery owner has safely dealt with both pins.

## Execution

Use one owner for reads and hash state, with no new worker wire or fan-out. Reuse scoped credentials and existing runtime task, cancellation, pin release and fenced recovery barriers. Cluster ingress must execute only where those barriers exist, and capability discovery remains disabled for unimplemented deployment modes. Establish an admission slot and reserve peak bytes before reading. This operation must use the existing bounded runtime and may not spawn an independent unaccounted executor.

Choose the witness side by canonical UUID. Use fresh pin IDs for each attempt, registering both intended IDs with the cleanup owner before any admission CAS. Acquire the witness pin. Read its current live head at the required fence and compare the logical snapshot to the captured pin. Retain the opaque head ETag privately. Admit the other table pin, then reload the witness head and require the same ETag, live state and fence. Revalidate request authority before dispatch. The second successful pin CAS lies between the witness reads, so both snapshots were visible together. A pin admission resolving an ambiguous PUT is acceptable only for the fresh registered ID of that attempt. Never reuse an ID from a previous attempt. Retired and recreated names cannot rebind the handles. For a self-join, one live-pin CAS supplies both snapshots. The head's advisory revision is unsuitable as an ETag substitute. Pin changes can conservatively cause a retry. Retry at most once after both attempted IDs are settled, then return a typed conflict or storage error. This gives a common cut of two physical heads, with no cross-table write transaction. Reads may finish on the pinned cut after a table is changed or dropped.

After the cut is validated, inspect both pinned indexes within the traversal cap and select the estimated smaller build side using pinned size metadata and a UUID tie-break. Visit bounded batches through the existing checked partition decoder and read planner, with one active decoder and no unbounded prefetch. Retain only projected build values and join keys in a randomized hash map with row identity and a vector per key. Probe incrementally. For a dense int64 build domain, the executor may choose a direct-address array of row buckets. Compute max minus min plus one in a widened checked integer, then validate the range and the full bucket allocation against the same grant and a density threshold before allocating. Compute probe offsets in the widened type and skip out-of-range keys. Keep the same vector of physical rows at every slot. Use the bounded hash path when the density, range or storage checks fail. Skip NULL keys before hashing. Charge key/value copies, bucket/vector capacities, decoded-batch peak, response staging and serialization, index traversal, and request state before allocation. Reserve actual simultaneous peaks, including old and new backing memory on growth. Use checked arithmetic and fallible allocation or capacity reservation. Check limits while consuming actual input, traversing partitions and expanding each duplicate bucket. Initial ceilings are 64 MiB total task memory, 256 partitions combined, 250,000 input rows combined, 10,000 output rows and the lower of 4 MiB or the existing response envelope byte cap. Production settings, worker headroom or transport can further lower effective limits. Return a typed limit error and discard the response on overflow. Stage an entire bounded success before publishing it or return a typed error, with no partial-result success. Do not retry execution against newer heads once scanning has begun.

An HTTP disconnect cancels further work but does not release pins or grants until all reads and decode tasks actually drain. Release both intended pin IDs after success, errors or cancellation, including unresolved admission CAS. Recovery from process death uses the existing fence and positive proof that the old owner cannot still read. A timeout alone supplies neither drain nor such proof. Deduplicate self-join pin release. No durable join result and no automatic SDK retry of a submitted POST. After response loss a new request can see a different cut.

The 100k supplier-to-nation grouped test exercises one bounded join. The 8M-row three-table Q11 stays open. It needs a bounded multi-join plan and filtered, partitioned or spilling aggregation across input beyond 250,000 rows, with its own performance and correctness evidence.

## Unfiltered count from the pinned index

For a validated plain unfiltered Count with no grouping or aggregation, use the captured generation UUID and index root to read the exact committed row count from storage.range_index_totals. Apply the existing exact count and limit_count semantics. Use this decision on both standalone and supervised coordinator reads, after establishing the same reader pin and release barrier used by a regular scan. Schema, filter, aggregation and limit validation retain their established precedence. A filtered or grouped query uses its existing scan or aggregate path. Verify that empty roots give zero and that missing or corrupt referenced metadata retains its typed error. No additional cache, invalidation, stored fields, or fallback to a new head. The count measures committed metadata and does not verify each shard body's accessibility or integrity. Explain and normal scans retain their own verification behavior.

## Acceptance

| Scenario | Check |
| --- | --- |
| J01 | Python and TypeScript exercise the same real endpoint on duplicate-heavy, empty, nullable, unsupported type and self-join fixtures. Compare bags, grouped counts and nullable exact sums, and typed errors to an independent nested-loop oracle. |
| J02 | Pause between admission steps while writing, altering, dropping and recreating either input. Check joint-cut result or bounded rejection and verify old UUID data remains available through drain. |
| J03 | Saturate slots, allocator, oversized shards and duplicate output. Inject disconnect and read failure. Verify no partial success, bounded resources and safe release. |
| J04 | Mix server versions and flip the gate between discovery and execution. Assert both SDKs reject old or disabled endpoints without sending single-table fallback requests. |
| J06 | Exercise unfiltered count on both runtimes after append, deletion, schema change and DROP/recreate, including a held old pin, empty and limited results, corrupted metadata and unchanged filtered fallback. Compare to the scan oracle and assert zero shard GETs for the fast path. |
| J05 | Compare native and client-side joins on equal data, worker budget and projected results. Report latency, memory, object-store calls and network bytes at duplicate-light and duplicate-heavy sizes. Run the existing 100k supplier benchmark-equivalent fused grouping, with reference grouping over the same match bag. |

## Design review

| Guarantee | Property or runtime evidence |
| --- | --- |
| OLAP-G01–G05 | Existing commit publication, fencing and replay protocols stay unchanged. Their atomic publication and retention are assumptions at the storage boundary. J02 compares outputs against committed versions. |
| OLAP-G06 / U01, U02 / J01, J02 | CommonCut, ExactBag, ExactSum, ProtectedRead and ExactPinnedCount |
| OLAP-G07 / C02, M02, F01 / J03 | BoundedWork, ProtectedRead and EventuallyDrained |
| OLAP-G08 / U01–U03 / J04 | CompatibleAdmission. J04 and transport tests cover byte-level decoding and typed classification. |
| OLAP-G10 / B01, B02 / J05 | Measure against the same result bag and budgets. Timing and actual allocator peaks are runtime evidence. |

```text
Python / TypeScript -> authenticated HTTP endpoint -> admitted executor
                               |                         |
                          feature check            two pin admissions
                                                         |
                                 independent CAS heads, pins and immutable shards
                                                         |
                                               fenced recovery / sweeper
```

The HTTP request can be delayed across a gate flip or downgrade. A duplicate request is a separate read with independent admission. Loss or disconnect can leave work running until drain. There is no worker request channel. The storage model abstracts linearizable GET and conditional PUT to indivisible head samples and publication steps, allows simultaneous readers and independent updates, DROP and cleanup, and treats an ambiguous applied pin as outstanding until settled. Process death discards volatile work while durable pins remain for recovery. Network partition is represented by stalled storage progress and request failure, with liveness relying on eventual storage service and drain/death proof. Underlying store restart, torn writes, credential policy, clock drift and disk loss belong to the storage and ownership contracts. Join adds no clock lease and cannot shorten pin lifetime.

The model is in specs/olap/equijoin and has two concurrent requests and three endpoint roles, with explicit faults and upgrade gates. The model's liveness fairness represents driven executor steps and cleanup retries after the environment permits progress. Analysis and mutant traces will be recorded with the pinned T1 run.

| Cost | Successful path |
| --- | --- |
| Client RTT | One join request, plus separately discoverable capability GET |
| Control | Two existing durable pin admissions and releases, including ambiguous-CAS reconciliation, plus two witness GETs. Self-join uses one admission and release and pays no double witness. |
| Data | At most one walk and one shard read per side up to the configured caps, one decoder at any instant and one bounded network response. Self-join may scan the same snapshot twice. |
| Coordination | Zero worker RPCs, shuffle messages, new durable operations or new fsyncs beyond existing storage pin and release behavior. |

Independent plan read by perf_research required unique ABA-free version identity, exact authority, ambiguous admission cleanup, deadline handling, fail-closed routing, result multiplicity, permutation invariance, typed equality and aggregate edge cases. The witness, recovery and rollout properties cover the interleavings. J01 and J03 cover scalar and permutation cases outside the model. Attested results pending. Simulated implementation traces must capture the admission, pin, witness, drain and release steps before code review. User approval follows the attested model check.
