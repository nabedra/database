# Renewable OLAP stream lifecycle

The OLAP query and join builders share one streaming facility. A join's default execution and collect return their full result. If the bytes cannot fit the caller's or server's bounded output reservation, return a typed result-size failure and release work. The server and SDK do not silently start a stream or return a successful partial result. Explicit stream uses the existing context manager and batch iterator. Keep the existing sequence and replay semantics, including a retry after transport loss while the handle remains valid. A full cluster restart that starts a new run returns the existing abandoned-run error. No public page product or durable export is introduced.

An active executing, fetching or delivering stream has no fixed absolute lifetime. Default the admin-configured demand-idle timeout to one hour. Read a positive millisecond duration from `NABEDRA_OLAP_STREAM_IDLE_MS` at process startup. Capture the effective value on open and keep it through takeover and retries. The idle clock starts only when authoritative execution and any user-facing delivery have settled and the handle awaits another demand. The next valid demand atomically wins against idle close or receives the typed expired error. Prefetch and maintenance cannot keep the idle deadline alive. A broken transport leaves the stream resumable during its idle grace after work and incomplete delivery settle. Graceful close stops admission, drains and releases.

Transport exchanges may retain their own finite deadlines. A transport deadline must not become a total work lifetime or advance a batch sequence. A long first demand can return a version-negotiated pending response on the existing batch route. The SDK retries the same demand identity with bounded backoff while the handle remains active, and advances only on a complete batch or EOF. Older SDKs retain the existing response contract. Authorization loss or unrecoverable resource errors are separately typed outcomes.

## Storage and owner transitions

Keep the pinned table generation and immutable snapshot throughout the stream. Do not change the stored hard deadline on a legacy reader pin. New renewable streams use an immutable pin without the legacy hard-expiry field, a pre-admission durable cleanup intent, and a versioned renewable activity record. Legacy sweeping does not treat the immutable non-expiring pin as an expired stream. Activation requires a compatible active owner, replica cohort and maintenance. Old streams and shared snapshots retain their existing formats. A peer that cannot support renewable ownership must reject before admission. Do not make a cluster downgrade across live renewable records. Finalize only after closing, reader settlement and reclamation.

The authoritative cursor lifecycle owns its run, term, owner incarnation, phase and read-admission fence. Opening, adoption and close serialize by CAS. Claim initial storage protection only after persisting the intent. Bind the registered pin set to the lifecycle before publishing the open. Persist each in-flight reader registration under the current authority before accessing pinned data. Pending pin registrations and ambiguous writes retain their intent until reconciled.

Renew storage protection by CAS on its activity record, with monotone epoch and deadline under the current run, term and owner incarnation. Legacy time values do not extend or cap the new cursor. Renew ahead of the internal expiry while executing or delivering, or while waiting within its idle period. An internal clock expiry bounds stale authority when renewal or takeover fails. It is not a public query lifetime. If renewal cannot be confirmed, pause new storage access and refuse visible success until exact authority and protection are established. Rechecking an in-flight batch against a renewed epoch is allowed only for a still-registered operation with the same current authority. A stale or departed owner cannot inherit the renewed epoch. Preserve the existing conservative clock bound at every time comparison.

An expiry or normal close first CAS-publishes Closing and prevents new read admission and adoption. Before release, settle registered readers from every owner incarnation, by observed drain or positive death under the existing owner fence. A timed-out I/O alone proves neither. A stale reader may still be blocked when the new owner adopts the cursor, so the new owner must carry that reader's protection until settlement. Each table pin can then release independently with the existing durable release marker. Clear the cleanup intent only after both pins and spill artifacts have settled. The maintenance path paginates outstanding intents under a currently authorized tenant grant, without storing credentials. Temporary unavailability retains protection.

## Verification

The passing [paginated join design checks](olap-paginated-equijoin.md#design-review) still cover common-cut capture, sequence replay and all-owner release. This revision replaces the previously proposed absolute workload deadline and separate public explicit cursor interface. [Existing per-pin clock check](https://github.com/nabedra/database/actions/runs/46894055553/job/143505780797) supplies the lower-level conservative clock comparison. The new composed model checks renewal beyond an initial lease, idle-only expiry, stale owner renewal and reply fencing, and reader protection across adoption. Clock time is normalized to bounded abstract ticks. The model uses a common upper bound for stale-clock admission and assumes conditional activity-store writes. It does not infer a stopped process from a timeout. Restart and cross-incarnation replay remain covered by the existing stream T check. Process acceptance exercises stop/resume while actively working beyond multiple protection epochs, broken response and same-sequence replay during idle grace, idle expiry, graceful close, mixed support, interrupted reauthorization and current owner takeover while a prior read remains blocked.

The independent read added renewal applied with a lost reply, exact re-read of its epoch before visible response, and an active-to-idle boundary spanning both execution and delivery. A new owner claims the underlying protection before using it, and cannot use an unconfirmed renewal from its predecessor. Failover retains old readers until positive settlement. Same-run batch acknowledgement and replay reuse the established stream protocol. The mixed support gate and immutable configured idle value remain product acceptance cases, including unchanged compact legacy decoding. The model checks runtime adoption and ambiguous renewal separately from legacy-format negotiation and client encoding.

| Milestone | Acceptance |
| --- | --- |
| Epoch primitive | Fenced renewal and snapshot pin held across the original deadline. A stale renewal and terminal-vs-renew race fail closed, and no release bypasses old readers. |
| Existing stream lifecycle | Production standalone and supervised streaming use the effective idle setting and persist the active/delivery transition across recovery. Parent handles retain protection while any dependent stream is active. |
| Join integration | Python and TypeScript use ordinary collect and explicit existing stream paths. For million-row and skew fixtures verify full-output oversize error, incremental batches, same-run replay and complete cleanup. |

### Local model result

The pinned TLC 1.8.0 run completed exhaustively with 355,364 distinct states, depth 27 and every one of 20 actions covered. All nine named mutants failed on their expected properties. The modeled renewals and adoption appear in the baseline's action coverage. The exact design SHA `f8c2416875c80c150475d78fe912eb28b1feeff3` passed hosted T1. [Attested design run](https://github.com/nabedra/database/actions/runs/47176482284)

| Counterexample | States |
| --- | ---: |
| Fixed public deadline cuts a newly renewed active stream | 7 |
| Idle timer closes a currently active demand | 6 |
| Retired opener cleanup releases a successor's readers | 5 |
| Close reclaims protection before readers drain | 5 |
| A response goes out with unconfirmed renewal | 6 |
| A stale owner extends the protection epoch | 3 |
| A reply from a departed owner becomes visible | 6 |
| Abandoned idle never closes | 10, lasso |
| Closed stream never releases | 9, lasso |

### Runtime qualification

The storage checkpoint at `333d680c99ff83843ca8aed3740d2ca27a76627f` adds fenced renewable pin epochs, idempotent retry of an ambiguously applied renew, and a terminal sweep that preserves registered readers from prior owners. The directed storage journey passed locally. It renews through a lost reply, adopts under a new term, rejects the old owner, observes a retired table remain readable, and reclaims it after the last reader actually drains. The existing checkpoint takeover journey also passed with an opted-in idle duration captured in its replicated entry and a mutated duration rejected.

The standalone runtime applies a configured idle duration when the admin sets `NABEDRA_OLAP_STREAM_IDLE_MS`, and retains the legacy absolute cutoff during this intermediate deployment. Standalone without the override and all supervised admissions write the legacy serialized record. Supervised admission waits for explicit peer support negotiation, since an older replica rejects the new optional field. Existing handles keep their recorded policy. The read and replay path for an already-renewable fixture checks the current protection owner before I/O and publication. A local integration journey replayed identical bytes after renewal and rejected the same request from the former owner after adoption. The full renewable promise requires owner-driven heartbeat renewal, lifecycle phase publication before work and across delivery, pre-admission intent recovery in both runtime modes, and the same-run join stream execution boundary. No renewable cursor capability is advertised on this checkpoint.
