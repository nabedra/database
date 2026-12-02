# Restore batch row integrity

An offline restore batch can install conflicting vector images for the same row version when their row JSON agrees. The duplicate preflight in `store/restore.rs::install` checks JSON. The later per-version and per-vector checks read the durable transaction snapshot, so they cannot see a sibling image staged in the same batch. The regression records `Ok(())` and a changed target for two individually valid images with the same key and timestamp. The incremental restore caller collects a whole `ParticipantEffects` page into one batch, while the history reader checks ordinal order and bounds.

## Proposed behavior

A row version is identified by its logical key and commit timestamp. For images at or below the restore cut, repeated versions with the same restored payload are idempotent. A repeated version with different JSON, column-to-blob versions, column-to-source versions, or vector kind or bytes fails the batch with the existing recovery error. Any other row in that batch also remains uninstalled, and previously installed rows, vectors, and derived embedding state are preserved. A retry of the original valid batch remains successful.

Use the existing sort and adjacent version comparisons, and compare the payload that offline restore persists or uses to derive embedding records. Compare blob and source maps by column. A valid vector list follows the sorted blob-column order, so compare corresponding column IDs, kinds, and decoded bytes. Keep the existing completeness and schema checks. A differently ordered or mislabeled list still fails validation. An explicit empty search payload and absent search on a live plain row denote the same stored state. Offline restore derives embedding records from the maps, so split-only record payloads do not participate in restore equality. Keep the existing JSON duplicate check, including its scope above the cut. Ignore above-cut vector payloads as before.

Retain the durable snapshot checks for already installed versions and blobs. Their error and rollback behavior stays the same. The change is limited to same-key, same-timestamp replay in the offline restore batch. Validation of blob identity across different row versions is a separate concern.

## Design review

| Guarantee | Scenario | Properties |
| --- | --- | --- |
| [OLTP-G11](../docs/testing/guarantees/oltp.md), Backups restore exactly to a transaction cut | O19, NS20 | `G11_ConflictIsAtomic`, `G11_ExactReplayAccepted`, `G11_AdmissionCompletes` |
| [VEC-G10](../docs/testing/guarantees/vector.md), A vector value survives exactly wherever its row does | VS16 | `G10_RestoredPayloadExact` |

```mermaid
flowchart LR
    A[Verified archive page] --> R[Offline restore worker]
    R --> V[Validate one batch against its target snapshot]
    V -->|Accepted| N[Atomic native batch in the target range]
    V -->|Conflict or invalid image| E[Existing restore error]
```

`RowBlobs.tla` and `vector-blobs` cover copy completeness, cut exactness and embedding derivation. They model a blob reference by version and cannot distinguish two payloads under the same identity. Add the separate bounded `RestoreReplay` model and `vector-restore-replay` T1 check for same-batch conflict, replay, and atomic publication. Model four independent target ranges and two concurrent submissions sharing an exclusive restore lane per target. Include distinct-order duplicates, already installed versions, equivalent plain encodings, vector bytes and metadata disagreements, malformed ordered lists, and inputs above the cut. Model crash before publication and loss of the reply after publication, including overlapping faults and retry. The native commit is atomic; torn native writes, archive download, replicated fencing, and general backup correctness stay in their existing layers. For liveness, weak fairness covers progress of an admitted restore operation or its observable refusal when faults stop. Clients choose whether to retry.

| Cost | Existing | Proposed |
| --- | --- | --- |
| Restore write path | One transaction and at most one synchronous native batch | Same |
| Reads and network | Existing snapshot reads, zero new handoffs | Same |
| Duplicate validation | Sort up to 128 inputs, then compare adjacent JSON | The same pass also compares in-cut duplicate vector payloads, with no new persistent data |

Archive format, stored layout, wire protocol, and valid archive replay require no migration. Existing restored targets are not rewritten. Verification includes the focused storage regression for exact duplicates, conflicting payloads and an unrelated sibling in the same batch, and conflicts with a previously installed version. Verify semantic empty equality and invalid vector ordering at the implementation layer. Run the existing `vector-blobs` check and the new exhaustive check with named mutants that admit a conflict, change state on failure, or reject an exact replay.

### Model bounds and counterfactuals

The T1 [configuration](../specs/vector/restore/RestoreReplay.cfg) exhaustively checks four target ranges, two simultaneous clients, two attempts per client, one crash before apply and one lost reply. Both fault budgets can be spent in one history. The model admits batches of one to three images to distinguish a duplicate pair from its unrelated sibling. Two columns suffice to expose list ordering. It models one in-cut row version per key and a future version, with the wider history handled by `RowBlobs`. The native commit is an atomic action. The model omits decoder byte details and allocation because the Rust tests exercise the concrete encoding and storage statements.

| Counterfactual | Property | Local TLC trace |
| --- | --- | --- |
| Admit an in-cut duplicate when only JSON matches (`prefix_json_only`) | `G11_ConflictIsAtomic` | 3 states, including the initial state |
| Apply one sibling on refusal (`partial_refusal`) | `G11_ConflictIsAtomic` | 3 states |
| Ignore a previously installed payload (`ignore_installed_payload`) | `G11_ConflictIsAtomic` | 5 states |
| Ignore column order (`ignore_vector_order`) | `G11_ConflictIsAtomic` | 3 states |
| Reject identical duplicates (`reject_exact_duplicate`) or use raw representation as identity (`compare_raw_images`) | `G11_ExactReplayAccepted` | 3 states each |
| Drop vector bytes (`drop_vector`) or the derived pending embedding (`drop_derived_embedding`) after admission | `G10_RestoredPayloadExact` | 3 states each |
| Stop progressing a queued batch (`stall_admitted`) | `G11_AdmissionCompletes` | A stuttering lasso |

### Independent read

The reviewer checked the immutable plan draft and the OLTP-G11 and VEC-G10 register rows. The model covers both orders of conflicting in-cut images and both orders of byte-equivalent JSON and binary images alongside a sibling. It also checks the row, vectors, and derived embedding state together. Refusal leaves the entire target snapshot intact, including a sibling and previously installed rows. Its interleavings allow a valid install, a refused competing batch, and a retry of the original valid batch. The cases include absent and explicit empty search, split-only records, malformed ordering and column labels, and the unchanged cutoff rules.

### Attested T1 results

Both exhaustive checks passed on `25861ab9f5d1114109472e18c052033e0ddcfdfa` with no states left on queue. The repository's GitHub Actions workflow signed both evidence records, and `gh attestation verify` confirmed the tested source digest. [Run 46896997541](https://github.com/nabedra/database/actions/runs/46896997541)

| Check | Distinct states | Depth | Actions covered | Minimum action count | Mutants caught |
| --- | ---: | ---: | ---: | ---: | ---: |
| `vector-restore-replay` | 1,170,025 | 13 | 7 | 258,753 | 9/9 |
| `vector-blobs` | 2,776,848 | 30 | 17 | 117,222 | 9/9 |

### Focused implementation checks

The offline restore regression returned success and changed the target on pre-fix production code. On the fixed source at `b5c8db279dc5d957a5101f50a63d17097acff3c2`, the regression passed. The focused storage run passed all 28 search copy and restore tests and six archive history tests. The two offline restore tests passed 50 repetitions each.

The regression exercised vector bytes, blob versions, and source versions with a sibling in both input orders, and checked the complete target snapshot after refusal. It also checked exact replays of installed rows, JSON and binary vector equivalence, absent and empty search, split-only records, malformed ordering and column labels, and the inclusive cut with future JSON and vector conflicts.
