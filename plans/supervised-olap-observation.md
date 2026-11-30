# Bound supervised OLAP queue exchanges

A dashboard burst can exhaust the worker's eight receipt slots and sixteen
submission slots. Each receipt attempt also reads fresh control and catalog
state. Failed observation can return while accepted work remains outstanding.

The API shares two FIFO concurrency limits across synchronous operations and
the explicit submit and receipt endpoints. A maximum of eight submits and
four lookups can run from one API at once. Each limit applies before the API
loads fresh control and lasts through the signed response. The API waits up
to five seconds for a permit. A submission that cannot obtain one in that
window returns overload before sending any frame. A canceled lookup drops
its place and leaves the accepted work intact. Backoff holds neither permit.

A synchronous read retries transient lookup failures through the existing
25-second total deadline. Healthy pending replies gradually increase the
poll interval from 25 ms to a 400 ms ceiling. Transient failures use bounded
exponential backoff. Mutations retain their three-transient threshold, the
five-second recovery window, and their ambiguous-outcome response when
confirmation fails. Each successful response requires the original verified
terminal reply. An unreadable read receipt yields a definite read failure.
Permission failures, malformed replies, and a missing or expired receipt
terminate observation immediately. No observation resubmits.

## Design review

### Topology and failure model

The HTTP client reaches the same API, scheduler worker, and object store.
Both outgoing limits are local to the API. Worker bounds independently
protect the scheduler when several API processes connect to it.

The model explores concurrent calls, permit acquisition, timeout before or
after send, an unusable observation, disconnect, late worker settlement,
and an authority move while an exchange is outstanding. Each operation can
only observe its original identity. A visible terminal decision abstracts
the existing replication, retention, and durable history rules. Those
rules, body identity checks, authorization, replay protection, and
accepted-work recovery across process restarts remain in the existing
protocol and tests. Socket delays, real deadlines, FIFO implementation,
scoped authorization and error codes are exercised in the runtime or by
the existing library contract. The model abstracts API shutdown as
disconnecting its callers.

### Properties and bounds

- OLAP-G03 (T04, Q02) requires definite local submission overload to precede
  transport. G03_OverloadBeforeSend checks this boundary.
- OLAP-G05 (T06, Q06) requires the original decision before successful
  observation. G05_TerminalProof checks that a pending reply cannot
  masquerade as a terminal receipt.
- OLAP-G07 (Q01, Q02, Q04, Q06) maps to G07_BoundedExchanges,
  G07_OncePerOperation, G07_DefiniteReadError and G07_BoundedOperation.
  The original timer supplies weak fairness for termination despite
  transient errors. Timely success requires available authority and enough
  time for the worker to settle and return a receipt.
- OLAP-G08 uses the existing fresh verification and bounded runtime paths
  for stale authorization and malformed signed replies (U02).
- OLAP-G10 (B02) uses the mixed dashboard with a verified row model, at
  least 99% of reads succeeding, zero unknown read outcomes, and successful
  p95 below ten seconds for each read path.

The model uses three possible workers with one authority change, two
concurrent clients (one read, one mutation), and one permit per lane.
One permit exposes both directions of contention with two callers. Runtime
tests use the actual capacities and clocks. The baseline searches
exhaustively with deadlock checking. Mutants bypass permits, report
overload after a send, resubmit on observation failure, trust a pending
receipt, return ambiguity for a read, or turn off the deadline.

### Capacity, rollout, and independent read

A submit or lookup uses the same signed exchange and fresh control reads.
An admitted ordinary lookup uses three object GETs. Limits reduce failed
exchanges, and adaptive polling reduces the number of pending checks.
Record bytes, writes, fsyncs, leases and replication follow the established
protocol. Each API can deploy and roll back independently. A cluster with
several API processes shares the existing worker limits and can still see
overload.

The independent design read called out deadline races, cancellation, late
replies, mutation recovery under lookup contention, and authority changes
while waiting. The model represents the pre-send deadline boundary,
permit release, fresh routing at send, worker settlement after client
disconnect, and the retained operation deadline. The dashboard exercises
both lookup paths with concurrent writers. Deterministic runtime
regressions cover transient failures for reads and mutations. Existing
authority, authorization, retention and durable decision checks apply.

### Design check results

Approved by the release lead on 2026-11-30 at 19:58 Madrid under delegated authority.

The local exhaustive run reached 65,595 distinct states at depth 30.
All 16 actions were reached, with minimum coverage 1,236. The six
seeded mutants failed on their intended properties in 2, 3, 4, 9, 9,
and 14 states. The 14-state counterexample was a deadline liveness
lasso. No baseline counterexample changed the plan. The hosted model check repeated the
same exhaustive search and attested 17/17 assertions on
8f034e84559999aa0e49d21015a10e70d3834005.
[Hosted design check](https://github.com/nabedra/database/actions/runs/46486043178/job/142089167594)
