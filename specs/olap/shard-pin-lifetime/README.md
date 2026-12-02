# Sharded OLAP DROP pin lifetime

This model checks the lifetime of a retired generation's data while a durable
stream pin or an ordinary query pin protects it. It complements the sharded
table lifecycle model. The design appendix records the protocol, guarantees,
faults, time bounds, fairness and logical storage work. [Design appendix](../../../plans/olap-sharded-tables.md#drop-pin-lifetime-design-appendix)

## Run

```sh
python3 scripts/testing/run_check.py olap-shard-pin-lifetime
```

The check uses the repository T1 runner with final liveness checking and
deadlock detection. It runs one exhaustive baseline and each named mutant
against its designated property. They share the same bounds, so the baseline
also serves as the passing control.

## Local TLC results

The cached TLC 1.8.0 jar matched the pinned checksum. The repository runner
completed the baseline through a local jar wrapper with two workers. TLC
reached 294,000 distinct states and depth 31 with zero states left on the
queue. All 25 actions had positive coverage. The smallest generated action
count was 375. These results are local and unattested.

All 17 mutants violated their designated properties. With only 2 seconds of
sweep allowance, the fast sweeper sees tick 7 and deletes the original data
while the slow reader sees tick 3 against deadline 5. The three liveness
mutants leave the retired data indefinitely after a crash before replication,
an abandoned borrow or a living reader blocked in a GET.

| Mutant | Expected property violated | Counterexample states |
| --- | --- | ---: |
| `accept_expired_open_reply` | `ReadAndReplyBeforeExpiry` | 8 |
| `accept_old_open_reply` | `OpenReplyHonorsAuthority` | 6 |
| `admit_after_drop` | `DropFencesAdmission` | 3 |
| `expire_query_pin` | `QueryPinHasData` | 12 |
| `forget_crashed_admission` | `RetiredDataEventuallyReclaimed` | 18 (lasso) |
| `ignore_terminal_fence` | `TerminalIsFinal` | 15 |
| `publish_as_old_owner` | `ReadAndBatchHonorAuthority` | 11 |
| `publish_expired_batch` | `ReadAndReplyBeforeExpiry` | 13 |
| `read_as_old_owner` | `ReadAndBatchHonorAuthority` | 9 |
| `renew_on_activity` | `HardExpiryIsImmutable` | 7 |
| `reply_before_replication` | `OpenReplyHasReplica` | 4 |
| `skip_fence_if_absent` | `ReleaseRequiresFence` | 10 |
| `start_expired_read` | `ReadAndReplyBeforeExpiry` | 11 |
| `sweep_replacement` | `ReplacementHasData` | 5 |
| `sweep_uses_one_peer_skew` | `ValidHandleHasData` | 13 |
| `wait_for_abandoned_reader` | `RetiredDataEventuallyReclaimed` | 27 (lasso) |
| `wait_for_blocked_reader` | `RetiredDataEventuallyReclaimed` | 26 (lasso) |
