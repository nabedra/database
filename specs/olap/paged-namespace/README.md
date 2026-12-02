# Paged namespace publication

A root version identifies immutable name-index pages. Two names occupy separate leaves. The first can be reserved, published, dropped, reserved under a fresh UUID and published again. The second can be reserved and published. A delayed writer retains the root, fence and staged pages it captured. A successful conditional publication replaces the live root. A rejected publisher can prepare again. A cursor retains its captured root and visits one leaf at a time in name order. Invisible entries contribute an empty slot to the model's list oracle. The implementation filters those slots out of the public result.

One takeover freezes publication, visits each binding slot, including reservations, then reopens admission. A weakly fair recovery step represents the retrying maintenance worker. Clients and the asynchronous writer have no fairness assumption. The cursor may outlive root replacement or takeover. The model assumes old immutable pages remain available throughout that cursor's advertised lifetime.

| Scenario | Checked property | Mutant | Counterexample states |
| --- | --- | --- | ---: |
| Simultaneous name updates | NoLostPublication | blind_cow | 5 |
| Listing across DROP and recreation | StablePages | moving_root | 5 |
| Recovering unpublished reservations | AdoptBeforeThaw | skip_reserved | 6 |
| Takeover progress | Recovers | stalled | 12, lasso |
| Delayed old-term write | FrozenRoot | unfenced | 5 |

Local TLC 1.8.0 exhaustively visited 34,308 distinct states to depth 16. All eight actions reported by TLC were reachable. Every named mutant violated its expected property. The run used two workers, final liveness checking and no state constraints. Dispatch the registered T1 check `olap-paged-namespace` for attested results.

The model abstracts page bytes, radix path construction, hash collisions, storage capacity, physical deletion and process placement. Page codec, size, range ordering, cursor validation and read amplification require implementation checks. The [table fencing model](../shard-fence/README.md) covers individual head adoption and recovery after lost replies. This namespace model does not check numeric widths for rows, ordinals or byte counts.
