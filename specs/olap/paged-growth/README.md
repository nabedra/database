# Paged growth and snapshot scan

Each publication can append a leaf holding one or two rows. Four leaves exercise carries across three base-two limb boundaries. Leaf positions represent ordered keys within an immutable root. At any publication the reader can open a scan, receive one shard result, acknowledge it and resume. The writer may advance the live root between any two reader steps. Duplicate delivery of an acknowledged result is allowed. Weak fairness of read, accept and finish models an available worker and storage eventually completing an outstanding step. A reader need never open. Finished executions may stutter. No state constraints or symmetry reductions apply.

| Property | Failure caught by the named mutant |
| --- | --- |
| ExactSummary | truncate_total stores only the lowest limb after publication. |
| PinnedRead | moving_root issues the next read using a newer root. |
| ExactPrefix | duplicate accepts the same acknowledged partial twice. |
| ExactOutput | narrow_wire emits only the lowest limb in the final count. |
| Terminates | stalled fails to acknowledge a pending noninitial leaf. |

This finite protocol model checks snapshot traversal while a root grows and representation across a small simulated carry boundary. It abstracts page encoding, version pin storage, authenticated cursors, tree balancing and the number of workers. Runtime tests must cover actual index splits, wire values above 2^53 and 2^64, memory bounds, and multi-worker delivery. Namespace fencing and recovery are exercised in the sibling paged-namespace model.
