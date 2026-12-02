# OLAP growth across bounded shards and metadata pages

Proposed for review against main at 1489baea. This document records design decisions. The new protocol still needs an independent failure review, a model and passing model-check evidence.

## Public contract

Creating another table, inserting another row, adding another shard, and reading the last page must remain possible as long as storage and compute are available and the input is valid. The 64 MiB decoded working-memory budget applies to one Parquet file. A single oversized row, request, response, or metadata page can need splitting or fail admission. Those limits must never be applied to a whole logical table or database.

Primary keys remain unique. A signed 64-bit key has a finite value domain, and applications that need additional identities can use string keys. Keep the existing schema, concurrency and worker admission contracts separate from persistent cardinality. A row is still subject to its schema.

## Design review

```text
SDK page iterator -> API -> coordinator -> namespace control root -> immutable name-index pages
                                    |                         -> immutable decision pages
                                    +-> table head -> primary-key index -> bounded Parquet files
                                                     -> workers -> ordered result pages
```

### Namespace and listing

The current control root embeds every name in a BTreeMap. Name admission serializes that map against the 1 MiB catalog limit. Even binding_page reads the entire map first. Both SDKs and both OLAP execution paths currently collect table.list into one reply.

Use a content-addressed ordered name index and a small control root containing its pointer, cluster identity, fence, freeze state and rejection-history pointer. Stage bounded pages then conditionally publish the new root. CREATE reserves a hidden generation, initializes its head and promotes the exact reservation. DROP releases only the expected generation. A name lookup reads one search path. A name mutation copies the modified paths and splits pages by serialized bytes. Readers see complete old or new trees. Ordinary table writes continue to publish solely to their own heads. Name mutations still share one root CAS and may contend under high DDL throughput.

Expose a membership page API returning ordered name and UUID pairs from one immutable snapshot. Bind each opaque continuation to the deployment, root and last key. Reference deep cursor state by ID so wire tokens stay bounded. Enforce both entry count and response-byte budgets. Python and TypeScript expose incremental iterators. A table dropped and recreated during iteration appears under its captured UUID, even if a separate describe of that UUID later returns NotFound. A later descriptor lookup observes the schema current for the requested UUID. Existing convenience methods can collect pages in caller memory. Schema changes publish solely to the table head. Define cursor expiry and retain referenced namespace pages through expiry.

### Recovery, replay and storage growth

Freeze new reservations before takeover. Enumerate all visible and initializing entries of the captured immutable root, in stable key order, with bounded pages. Fence each generation and reconcile unfinished state before admitting the new term. Use the captured root or a persistently recorded continuation when recovery itself mutates bindings. A crash at any page repeats idempotent work safely. Reference the immutable request/body binding and publish exact decisions with the winning root. Conflicting request IDs remain conflicts across name reuse, lost replies and process replacement. Mark and reclaim obsolete truly unreachable metadata pages using snapshot roots and recovery/pin reachability, including delayed uploads. Keep the retained replay contract explicit.

### Row counts, byte totals and shard positions

The old 100,000-row cap is gone. Today's durable range-index summaries still use checked u64 sums for rows, shards and payload bytes. Its codec stores fixed-width sums, and validation/building imposes a 32-level index height. Stream code also converts global shard ordinals to usize. Raising the constants alone leaves future growth ceilings.

Use key-based seek/resume and opaque page/path cursors for traversal, with bounded decoding per page. Use extensible exact nonnegative integers for totals that must remain global, including query.count and count aggregates. Carry these exactly through storage, execution, replication, HTTP and SDKs. Define a canonical decimal string wire representation, Python int and TypeScript bigint. Keep per-shard row offsets and per-request upload indices bounded. Eliminate narrowing conversions of global positions. Separate traversal integrity (hashes, strictly advancing ranges and acyclic paths) from an arbitrary maximum valid tree height. If an expanding summary or cursor can exceed a page, indirect it through bounded storage or avoid materializing it in the parent. Version the new on-disk and wire formats, with a fresh namespace for the demo. Old software must reject the new format before modifying it.

### Failure properties and cost

- OLAP-G01–G06: published roots reference complete pages, every visible name resolves to one fully initialized UUID, fenced writes cannot publish, and stale DROP cannot remove a successor. Model conflicting creates, lost CAS replies, staging failures, takeover mid-enumeration, concurrent list/drop/recreate and interrupted metadata reclamation.
- OLAP-G07, OLAP-STR-G01 and SCHED-G01: scan cursors advance monotonically within one captured root, duplicate shard work cannot change a result, and worker working sets depend on the page/window budget. Model stale cursors, page boundaries, retries, replacement and cancellation.
- Safety assumes atomic conditional writes and immutable object identity. Liveness assumes eventual successful storage requests and fair maintenance. A full takeover still performs work proportional to the table count. Point lookup and DDL touch a search path; listing and recovery process the namespace incrementally.

### Acceptance

1. On a narrowed-page test build force multiple levels/splits and compare random create, describe, list, drop, retry and recovery operations to a serial oracle. Reject mutants that skip a page after recovery, publish an unstaged root, or reuse a request ID against a successor.
2. On normal limits, create enough real names to exceed the previous serialized namespace budget and the public single-response budget. Traverse both SDK iterators and cold restart a cluster. Check exact membership, ordering, duplicates, peak coordinator memory, and independent table writes under concurrent DDL.
3. Exercise totals and positions around 2^32, JavaScript's safe integer boundary, and 2^64 using generated valid metadata fixtures. Verify storage round trips, routing, counts, stream cursor resume, and distinct values in both SDKs. Separately exercise genuine multi-shard data to catch discrepancies between synthetic metadata and decoded rows.
4. Repeat the two-worker million-row demo and worker replacement. Require both workers to complete shard jobs. Run per-shard decoder peak checks and retired-prefix physical cleanup including a reused name. Record ECS-on-EC2 separately when a deployment exists.

An arbitrary count cannot be emitted in a bounded single reply for all imaginable values. The finite-width API must never determine whether a table can keep growing. If a count representation exceeds a response budget, serve it incrementally or explicitly fail only the individual output request.
