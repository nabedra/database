# Native join SDK checks on three VMs

The supervised preview binary was built at `66e44b6cfa9e` with the join
HTTP route enabled. The coordinator and two workers used the benchmark's
existing TLS and signing setup, with the HTTP storage adapter from the
preview checkout. The SDK and SQLite harness were staged from
`00f29600` and `01dc4f95` respectively. Python ran on the coordinator
guest and TypeScript ran in the WSL host over the private guest network.
Each request used the public SDK. The reported durations are individual
collect calls including result decoding, in seconds.

| Fixture | SQLite expectation | Live result |
| --- | --- | --- |
| Python compact differential | Duplicate bag, reversed and self joins, empty inputs, text and Boolean keys, exact count and nullable cents | All 9 cases matched |
| Python and TypeScript scale smoke | 2,049 matches collapse to one group with 4,934 cents and, separately, 1,517 skewed pairs | Both SDKs matched |
| Python large grouped | 250,003 facts and seven dimension rows collapse to one group with 250,003 matches and 705,109 cents | Exact match in 8.435 s after 38.419 s public fixture setup |
| Python oversized raw collect | Separate skew generates 1,004,003 physical matches | Typed `limit_exceeded` in 1.547 s, then `.limit(1).collect()` succeeded |
| Python oversized grouped collect | 4,300 distinct groups with 9,460,000 UTF-8 bytes in the group keys alone | Typed `limit_exceeded` in 0.661 s, then `.limit(1).collect()` returned one SQLite-matching group |

The run used full collection. The large raw query exercised the full-output
budget and did not return the million pairs. The separate offline spill
experiment records streamed physical pairs. The large grouped and raw
cases ran with `olap_join_differential.py --collect-only
--scale large` at `01dc4f95`. The current script writes these joins with `join()`
and has no `--collect-only`, because an answer now comes in parts. That run added `--check-output-budget` for the grouped limit case,
which used a 4,300-row fact table with a
unique 2,200-character group key per fact and one matching dimension row.

- [Python compact receipt](join-python-paged-66e44b6cfa9e.json)
- [TypeScript scale smoke receipt](join-typescript-paged-66e44b6cfa9e.json)
- [Python large receipt](join-python-large-66e44b6cfa9e.json)
- [Large SQLite oracle](join-sqlite-large-oracle.json)
- [Python grouped output limit receipt](join-python-group-limit-66e44b6cfa9e.json)

An earlier run against the same candidate binary and the older HTTP adapter
returned `storage_unavailable` for all attempted joins. The previous
maintenance allowlist rejected the join-intent namespace, so the two
versions must be deployed together for these receipts.

The default projection smoke used SDK commit `5e108b0f` against supervised
server revision `da625b12`. Python on the coordinator guest and TypeScript
in WSL each collected the two tables by supplying only the join keys. Both
returned `[null, 1, 7, "L"]` on the left and `[20, 2, 7, "R"]` on the
right. With the explicit left projection `["label", "id"]`, both returned
`["L", 1]` and the same complete right side. Python also checked that the
result order agreed across freshly created and reopened handles.
The first attempt lost its HTTP response during fixture creation from WSL.
Guest-local catalog discovery found zero fixtures from that attempt before
the successful run used fresh table names. The successful run dropped both
of its fixture tables.

## Million-row public SDK join

The integrated preview at `da625b12` ran the release-size fixture through the
same production-facing HTTPS SDK route on all three guests. The harness
created tables and submitted the input in acknowledged 5,000-row batches.
Fixture setup took 167.17 s. A grouped join of **1,050,001 fact rows and seven
dimension rows** returned one group in **6.747 s**, with count 1,050,001 and
sum 2,964,657 cents. SQLite returned the same values. A separate raw join
with 1,004,003 expected pairs returned a typed size error in 0.487 s, and
its one-row control succeeded. All 11 checks passed. This run measures
Nabedra only. [Full live report](native-sdk-million-da625b12.json)
