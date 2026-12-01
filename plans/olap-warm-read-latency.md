# Worker-local immutable OLAP partition cache

Cache decoded, validated partition rows for ordinary captured OLAP reads on a worker. A repeated read of a resident partition avoids its object GET and decode. The coordinator still authorizes the operation, captures a committed catalog, selects files, and dispatches and fences each attempt as it does today.

## Plan

1. Start with ordinary partitioned reads in standalone OLAP `serve` that need decoded rows, including `Get`, `Collect`, and aggregate and count fallbacks. Use one cache per worker process. Bypass it for direct Parquet counts, legacy snapshots, streaming, rewrites, and request-scoped storage credentials. Enable only worker-owned storage whose object reads use the same trusted service authority. Look up the key after authorization, storage binding, applicable envelope and permit checks, and task memory admission, before the GET and the CPU wait.
2. Key by the canonical bound storage identity, full immutable object key, exact decoding table descriptor, and partition range, row count, encoded size, and payload size. Keep catalog capture and snapshot retention independent of the cache. A new commit or table replacement uses its new descriptor and object keys. An in-flight old read uses its original capture while its existing retention protects that snapshot. Commit uploads continue to use create-only object keys.
3. Keep the existing bounded GET, decode and validation on a miss. Publish a complete, validated immutable allocation in one local critical section. Hold no cache lock across I/O, decode, or query work. Permit concurrent misses to do independent cold work. At most one allocation for the same key becomes resident. On miss, oversize, contention, or insufficient cache space, execute the existing cold path. Keep transport, validation, cancellation, and settlement errors on their existing paths. A hit borrows immutable rows for key matching, filtering and folding. Allocate owned output only where the result path requires it, and charge it to the task.
4. On opt-in, hold a process-lifetime reservation in the working-memory ledger for the smallest of 16 MiB, one eighth of worker memory, and the headroom above the existing validated startup floor. Use zero if the envelope cannot fit fixed bookkeeping. Recompute the read-slot calculation against working bytes after the reservation. Retain the cold-task reservation even on hits. Charge the capacity of every distinct retained allocation, including backing buffers, indexes, keys and cache bookkeeping. Evict least recently used entries among those with zero borrowers. Skip insertion if accounting fails or space is unavailable. Install and pin atomically if the filling task keeps the resident buffer. A hit owns its pin through CPU wait, enqueue and executor use. Fence cancellation immediately, including for a late decode completion. Release the borrow after the buffer's last use. Settle the task reservation once all task-owned resources have been released or transferred with their charge, including result buffers. Crash discards cache and task memory together. [Standalone budget and CPU wait](../specs/olap/partition-cache-budget/README.md)
5. Roll out standalone with a process opt-in at startup, default off. Roll back by restarting with cache disabled. Before enabling peer workers, verify the same capture, eligibility, admission and pin rules on both local and remote paths. Old, disabled and enabled workers use the same job envelopes and authoritative store. Use existing readiness, drain, and attempt fencing in a mixed deployment. The cache starts empty after restart and never restores entries or transfers them to a peer.

Standalone reads converge at `for_each_downloaded`. For peer rollout, the equivalent boundary is captured-input preparation and execution, called by local coordinator dispatch and the peer payload owner. [Standalone partition dispatch](../server/src/engine/partition.rs) · [Captured jobs](../server/src/engine/job.rs) · [Local dispatch](../server/src/node/coordinator/resources.rs) · [Peer payload owner](../server/src/node/payload_owner.rs)

## Design review

### Guarantees and scenarios

| Guarantee | Relevant scenarios | Property or scope |
| --- | --- | --- |
| OLAP-G01, OLAP-G06 | T01, T02, U01, U02 | `G06_CapturedRows` checks the value actually used by each job against its original committed capture, across replacement/retry and between enabled and disabled workers. `OlapCommit` supplies whole-root publication and snapshot retention, including its `G01_NoTornCommit` and `G01_ReaderSnapshot`. |
| OLAP-G07, SCHED-G01 | C02, M01, M02, M03, F01, F03, R01, R04, R05, R06 | `G07_ChargeWithinLimit`, `G07_OneResidentPerKey`, `G07_LiveBorrowCharged`, `G07_Settles` cover cache/task capacity, duplicate fills, pin lifetime, cleanup and progress after faults stop. The companion budget model covers startup fit, overall admission, allocation capacities and pin ownership during CPU wait. Existing queue and run authority provide accepted-work recovery or explicit abandonment. |
| OLAP-G08 | U01, U02, U03 | `G08_NoInvalidRead` checks worker-side authority, valid decode before use and fencing of successful replies. The actions represent typed failures. Byte parsing, predicates, Parquet encoding and concrete error payloads retain their existing unit/process oracles. |
| OLAP-G10 | B01, B02 | Timing, RSS, goodput and byte sizes require a running engine. See the cost and measurement targets below. |

The scheduler's fairness, queue replication, grant-round latency and provider lifecycle remain upstream contracts. The cache neither participates in stream batches nor consumes stream snapshot files on that path. No new public guarantee is proposed. Reuse the scenario IDs above in cache traces and integration tests.

### Topology and faults

```mermaid
flowchart LR
    C[Coordinator and existing attempt fence] -->|authorized captured file| W[Worker partition executor]
    W -->|exact-key borrow or optional fill| R[Worker process RAM]
    W -->|bounded GET on miss| S[Object store]
    S -->|validated committed root| C
```

| Channel or store | Modelled behavior | Boundary |
| --- | --- | --- |
| Coordinator to workers | Two overlapping captures, placement on any of three workers, cancellation, retry of the original capture on a surviving worker and rejection of an invalid attempt. | Existing signed permits, queue admission, full-run abandonment and transport framing remain upstream. Reorder is represented by independent handler steps. Duplicate delivery of the same attempt is filtered by the existing fence. |
| Worker to object store | A pending GET may be delayed behind another action, fail as a transient storage error, or return an invalid response rejected by validation. Replacement can publish while GETs or readers are active. | One logical completion per GET. SDK-level loss, duplicate packets and reconnects are represented by delay or typed failure. Existing snapshot retention protects the captured object; physical GC, CAS and durability are in `OlapCommit`. Out-of-band valid-looking replacement of an immutable object is outside the store contract. |
| Worker cache and task RAM | Independent fills, capacity pressure, eviction, live borrows, cancellation and process crash/restart lose volatile allocations. Mixed rollout and rollback choose empty cache state on startup. | No cache disk, cache RPC, time-based cache validity, clock drift or unsynced cache writes. Durable disk and network faults below the object-store abstraction stay in its existing protocol. |

### Spec and gate

`specs/olap/partition-cache/PartitionCache.tla` and its configurations model the cache boundary. `olap-partition-cache` is the T1 design check. Three workers, two concurrent reads, one catalog replacement, one worker crash, and one each of transient GET failure and invalid response. Each worker can be enabled or rolled back while idle, representing a quiesced process replacement with an empty cache. The off state covers both old and disabled binaries. Each worker has two cache units and two task units. Partition weights of one, two and three allow duplicate fills, full-cache contention and oversize bypass. Weak fairness comes from the existing dispatch/retry loop, bounded object read, executor completion and cancellation join. The model uses no search constraint or fairness on faults, eviction, or rollout.

The team worktree's `PartitionCacheBudget.tla` and `olap-partition-cache-budget` check model one standalone worker, two reads and one CPU slot. They refine the capacity and ownership boundary with concrete startup and aggregate reservations. The properties are `TypeOK`, `G07_StartupFits`, `G07_WorkerFits`, `G07_CapacityCharged`, `G07_LiveBorrowCharged` and `G07_LiveTaskCharged`. [Budget model and scenarios](../specs/olap/partition-cache-budget/README.md)

| Gate item | Result |
| --- | --- |
| TLC baseline and action coverage | Native Windows diagnostic passed safety and liveness at depth 24, with 2,577,184 distinct states, an empty queue, and 21 of 21 actions covered. The lowest action count was 3,360. |
| TLC mutants | All ten were caught by their named properties. The baseline served as the passing control for each. |
| Standalone budget companion | Native diagnostic passed with 1,714 distinct states, depth 13, an empty queue, and 10 of 10 actions covered. All five mutants were caught. |
| Independent read | The reviewer confirmed that the revised design closes the F03 finding and found no further cache-boundary blocker after reviewing the standalone budget and the CPU-wait pin handoff in the plan. |
| Attestation on the reviewed plan SHA | Pending remote verification. Dispatch both T1 checks on the integrated plan commit and record their attested results. |
| User approval | Pending. |

Local run artifacts are under `target/tla/specs/olap/partition-cache/PartitionCache/`. The diagnostic ran the repository checker through a Windows Java adapter using the currently published TLC 1.8.0 JAR, build `2026.11.28.004411`. Its SHA-256 starts with `df7cef5d`. The repository pin starts with `fdffef24`. The provenance file records both hashes and the exact local inputs. This run is unattested and the implementation gate remains closed.

| Property | Mutant configurations and counterexample lengths in states |
| --- | --- |
| `TypeOK` | Type invariant exempted from mutation. |
| `G06_CapturedRows` | `alias_object_name.cfg` 10, `read_latest.cfg` 7 |
| `G07_ChargeWithinLimit` | `ignore_budget.cfg` 7 |
| `G07_OneResidentPerKey` | `admit_duplicate.cfg` 12 |
| `G07_LiveBorrowCharged` | `evict_live.cfg` 9, `prefix_release_on_signal.cfg` 8 |
| `G08_NoInvalidRead` | `admit_invalid.cfg` 7, `reply_after_fence.cfg` 8, `skip_attempt_check.cfg` 10 |
| `G07_Settles` | `wait_on_full.cfg` 12 (lasso) |

### Independent read and design correction

- The reviewer identified a resource-release race in F03. A read may keep a buffer after cancellation starts. If cancellation releases its charge at signal time, another task can reuse the budget before the old reader stops. Step 4 now separates fencing from actual release and pins a publishing miss in the same step as install. `Cancel` and `SettleCancelled` model the ownership split. `prefix_release_on_signal` restores early release and checks `G07_LiveBorrowCharged`. [Bug record](../docs/testing/bugs/2026-12-01-olap-partition-cache-cancel-charge.toml)
- Replacement during a read or retry is `Publish` alongside retained `jobs[r].key`, with alias keys for different storage or decoding metadata. Warm rejected attempts, invalid GETs, pressure and busy entries are modelled by `RejectAttempt`, `CorruptGet`, `FillOrBypass` and `Evict`. Candidate discovery takes only committed keys; failed uploads and their reclamation stay in `OlapCommit`.
- Cancellation fences late output via `Reply`. Crash drops the old worker's in-flight state and requeues the original capture. Delayed remote completion after process death is rejected by the existing attempt-generation fence at the receiver. Whole-cluster abandonment and capacity-based scheduling across heterogeneous nodes stay upstream under R04 and M03. The cache check concerns surviving-worker retry and never waits on cache capacity.

The cancellation counterexample starts with an empty cache. It takes seven transitions.

1. Capture the old committed partition for read 1.
2. Enable worker 1.
3. Dispatch read 1 to worker 1 and reserve its task memory.
4. Start its partition GET.
5. Receive the bytes.
6. Validate and publish the decoded buffer. Read 1 keeps a borrow.
7. Signal cancellation. The mutant drops the task charge while the executor and its borrow are still active.

Use F03 with a barrier between the signal and executor settlement for the runtime regression. Drive the cut with a publishing miss and an existing warm hit. Cancel while waiting for CPU and at the enqueue handoff, including failed enqueue. Assert that the pin and task charge each release once.

### Cost and measurement

Per authorized, admitted partition job. Existing coordinator messages and catalog reads are common costs. Let `B` be the encoded object length and `D` be the charged size of the decoded allocation with key and cache bookkeeping.

| Path | Partition RPCs / round trips | Log entries / fsyncs | Partition bytes read | Cache work and target |
| --- | ---: | ---: | ---: | --- |
| Disabled, ineligible or cold | 1 / 1 | 0 / 0 | B | One validation and decode. Optional fill retains up to D bytes within the cache cap. |
| Fully resident hit | 0 / 0 | 0 / 0 | 0 | One key lookup and borrow. Zero partition decodes and zero eager input copies. |
| Concurrent miss of one key | At most 1 / 1 per attempt | 0 / 0 | At most B per attempt | At most one resident allocation for the key. |
| Eviction or restart | 0 / 0 | 0 / 0 | 0 | Byte charge follows allocation lifetime. |

Use the seeded 100,000-row filter-and-projection fixture and serial oracle from the OLAP comparison harness. Keep direct Parquet counts on their own path. Fix the worker and committed snapshot, warm the client, catalog and backing store equally, and alternate cache-empty and fully resident samples for at least three measured repetitions after warm-up. Measure end-to-end p50/p95/p99, correct goodput, partition GET counts/bytes, decodes, queue and storage times, charges and peak RSS. Record CPU quota, slot occupancy, rejections, retries and accepted identities. Repeat at 8 and 32 clients and with a working set larger than the cap. Repeat with unequal worker caps when evaluating peer enablement. The release baseline reported 153.232 ms for the first filter-and-projection, and 136.837 ms p50 / 160.894 ms p95 over 12 repeated queries. The first call followed ingestion on the running service, so there is no verified worker-cache-cold measurement for comparison. [Harness](../scripts/benchmark_olap_compare.py) · [Release baseline](../docs/benchmarks/results/2026-12-01-2032319d5f17/report.md)
