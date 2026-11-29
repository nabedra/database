//! The search feed (E): `ParticipantMachine::tail_page`, contract-w2 2.3,
//! SearchLatest `SendPage`, `Purge`, `Sent`; SearchRoute `Pull`.
use super::*;
use crate::oltp::mvcc::store::{
    direct::DirectMemberReply,
    feed::{FeedFrom, TailPage},
    row::VECTOR,
};

fn row(key: i64, v: u64) -> serde_json::Value {
    serde_json::json!({"id": key, "v": v})
}
/// The index of the entry that started the feed: fence, activation, search fence.
const START: u64 = 2;

async fn tail(s: &S, routing_epoch: u64, from: FeedFrom, entries: u16, bytes: usize) -> TailPage {
    let page =
        s.f.machine()
            .tail_page(routing_epoch, from, entries, bytes)
            .await
            .unwrap();
    page.payload().unwrap().clone()
}
async fn purge(s: &S, from: u64, through: u64) {
    s.f.machine()
        .store()
        .log_transaction(BUDGET, move |tx| {
            tx.purge_changes(from, through)?;
            Ok(Transition::Commit(tx.copy_output(b"")?))
        })
        .await
        .unwrap();
}
/// A change without its row: index, key, commit timestamp, live.
fn flat(entries: &[EntryChanges]) -> Vec<(u64, i64, u64, bool)> {
    seen(entries)
        .into_iter()
        .map(|(index, key, at, row)| (index, key, at, row.is_some()))
        .collect()
}

/// A delete is a change like a write, also of a key the reader never saw, and
/// so is a rewrite of an unchanged row: what the OD-2 executor commits for a
/// conflict or a miss. Mutant `prefix_feed_omits_delete` (the voter derives
/// changes from its current rows, which no longer hold a deleted one).
#[tokio::test]
async fn vs02_prefix_feed_omits_delete_a_delete_is_a_change_of_any_key() {
    let mut s = S::new().await;
    let write = s.write(1, None, Some(row(1, 1)), vec![s.set(PLAIN, s.dense(1))]);
    assert_eq!(s.direct(10, write).await, applied(10)); // 3
    assert_eq!(
        s.direct(11, s.write(1, Some(10), None, Vec::new())).await,
        applied(11)
    ); // 4
    // A miss: the tombstone of a key that never existed.
    assert_eq!(
        s.direct(12, s.write(7, None, None, Vec::new())).await,
        applied(12)
    ); // 5
    assert_eq!(
        s.direct(13, s.write(2, None, Some(row(2, 5)), Vec::new()))
            .await,
        applied(13)
    ); // 6
    // A conflict: the row it read, rewritten unchanged.
    assert_eq!(
        s.direct(14, s.write(2, Some(13), Some(row(2, 5)), Vec::new()))
            .await,
        applied(14)
    ); // 7
    let expected = vec![
        (3, 1, 10, true),
        (4, 1, 11, false),
        (5, 7, 12, false),
        (6, 2, 13, true),
        (7, 2, 14, true),
    ];
    assert_eq!(flat(&s.changes(START, 1024).await), expected);
    let page = tail(&s, 1, FeedFrom::After(START), 1024, 8 << 20).await;
    let ChangePage::Changes { entries, through } = &page.page else {
        panic!("{page:?}")
    };
    assert_eq!(flat(entries), expected);
    assert_eq!(through.index, s.last());
    let rewritten = seen(&entries[3..]);
    assert_eq!(
        rewritten[0].3.as_ref().unwrap().value,
        rewritten[1].3.as_ref().unwrap().value
    );
    // A reader that starts after the write sees the delete it never saw.
    assert_eq!(flat(&s.changes(3, 8).await)[0], (4, 1, 11, false));
}

/// "Discard on reject": a rejected entry, a replay, a rejected batch member, a
/// member that shares a key and an aborted transaction leave no record.
#[tokio::test]
async fn vs02_rejected_and_replayed_members_leave_no_record() {
    let mut s = S::new().await;
    let first = s.commit(10, vec![s.write(1, None, Some(row(1, 1)), Vec::new())]);
    assert_eq!(s.f.direct(&first).await, applied(10)); // 3
    let stale = s.write(1, Some(3), Some(row(1, 2)), Vec::new());
    assert_eq!(s.direct(11, stale).await, rejected(Fault::Conflict)); // 4
    assert_eq!(s.f.direct(&first).await, replayed(&first)); // 5
    let members = vec![
        s.commit(12, vec![s.write(2, Some(99), Some(row(2, 1)), Vec::new())]),
        s.commit(12, vec![s.write(3, None, Some(row(3, 1)), Vec::new())]),
        s.commit(12, vec![s.write(3, None, Some(row(3, 2)), Vec::new())]),
    ];
    let reply =
        s.f.submit(ParticipantCommand::DirectBatch(DirectBatch { members }))
            .await; // 6
    let ParticipantReply::Direct(DirectReply::Batch(replies)) = reply else {
        panic!("{reply:?}")
    };
    assert!(
        matches!(
            replies[..],
            [
                DirectMemberReply::Rejected(_),
                DirectMemberReply::Applied { .. },
                DirectMemberReply::Rejected(_)
            ]
        ),
        "{replies:?}"
    );
    let writes = vec![s.f.queued_put(9, None, row(9, 9))];
    let plan = s.f.queued_plan(20, &writes);
    s.f.prepare(&plan, writes).await; // 7
    s.abort(&plan).await; // 8
    assert_eq!(
        flat(&s.changes(START, 1024).await),
        vec![(3, 1, 10, true), (6, 3, 12, true)]
    );
    for after in START..=s.last() {
        let page = tail(&s, 1, FeedFrom::After(after), 1, 1 << 20).await;
        let ChangePage::Changes { entries, .. } = &page.page else {
            panic!("{page:?}")
        };
        assert!(
            entries.iter().all(|entry| [3, 6].contains(&entry.at.index)),
            "{after}"
        );
    }
}

/// Over random logs, every page after `after` holds every record in
/// `(after, through]` and nothing else, so pages are contiguous; pages that
/// overlap repeat the same changes, and the union of a reader's pages,
/// deduplicated by `(key, commit_ts)`, is exactly the log after its start.
#[tokio::test]
async fn vs02_tail_pages_are_contiguous_and_overlaps_repeat_exactly() {
    for seed in 0..16 {
        let mut rng = Rng(seed);
        let mut s = S::new().await;
        let mut heads: BTreeMap<i64, u64> = BTreeMap::new();
        for _ in 0..40 {
            let key = rng.below(5) as i64;
            let at = s.tick();
            match rng.below(4) {
                0 => {
                    s.close(at).await;
                }
                1 if rng.one_in(2) => {
                    // Stale: rejected, no record.
                    let stale = s.write(key, Some(1), Some(row(key, at)), Vec::new());
                    s.direct(at, stale).await;
                }
                _ => {
                    let value = (!rng.one_in(3)).then(|| row(key, at));
                    let vectors = match &value {
                        Some(_) if rng.one_in(2) => vec![s.set(PLAIN, s.dense(at as u8))],
                        _ => Vec::new(),
                    };
                    let write = s.write(key, heads.get(&key).copied(), value, vectors);
                    assert_eq!(s.direct(at, write).await, applied(at), "seed {seed}");
                    heads.insert(key, at);
                }
            }
        }
        let all = s.changes(START, 1024).await;
        let model = seen(&all);
        let indices: Vec<u64> = all.iter().map(|entry| entry.at.index).collect();
        for _ in 0..12 {
            let start = START + rng.next() % (s.last() - START + 1);
            let mut after = start;
            let mut union = BTreeMap::new();
            loop {
                let entries = 1 + rng.below(4) as u16;
                let bytes = [64 << 10, 1 << 20][rng.below(2)];
                let page = tail(&s, 1, FeedFrom::After(after), entries, bytes).await;
                let ChangePage::Changes { entries, through } = &page.page else {
                    panic!("seed {seed}: {page:?}")
                };
                assert!(through.index >= after && through.index <= s.last());
                let got: Vec<u64> = entries.iter().map(|entry| entry.at.index).collect();
                let want: Vec<u64> = indices
                    .iter()
                    .copied()
                    .filter(|i| *i > after && *i <= through.index)
                    .collect();
                assert_eq!(got, want, "seed {seed} after {after}");
                for change in seen(entries) {
                    let shown = format!("{change:?}");
                    let previous = union.insert((change.1, change.2), shown.clone());
                    assert!(
                        previous.is_none_or(|previous| previous == shown),
                        "seed {seed}"
                    );
                }
                if through.index == s.last() {
                    break;
                }
                // The next request continues or overlaps this one.
                let next = after + rng.next() % (through.index - after + 1);
                after = if next == after { through.index } else { next };
            }
            let tail: BTreeMap<_, _> = model
                .iter()
                .filter(|change| change.0 > start)
                .map(|change| ((change.1, change.2), format!("{change:?}")))
                .collect();
            assert_eq!(union, tail, "seed {seed} start {start}");
        }
    }
}

/// A purged index answers `SnapshotRequired` with the index a snapshot must
/// reach, never a shorter page; so does a row version a collector removed.
#[tokio::test]
async fn vs02_a_purge_answers_snapshot_required_never_a_shorter_page() {
    for seed in 0..8 {
        let mut rng = Rng(100 + seed);
        let mut s = S::new().await;
        for n in 0..10u64 {
            if rng.one_in(3) {
                s.close(30 + n).await;
            } else {
                let write = s.write(n as i64, None, Some(row(n as i64, 1)), Vec::new());
                s.direct(30 + n, write).await;
            }
        }
        let records: Vec<u64> = s
            .changes(START, 1024)
            .await
            .iter()
            .map(|entry| entry.at.index)
            .collect();
        let purged = START + rng.next() % (s.last() - START + 1);
        purge(&s, 0, purged).await;
        for after in 0..=s.last() {
            let page = tail(&s, 1, FeedFrom::After(after), 1024, 8 << 20).await;
            let lost: Vec<u64> = records
                .iter()
                .copied()
                .filter(|i| *i > after && *i <= purged)
                .collect();
            if after < START || !lost.is_empty() {
                let ChangePage::Gone {
                    applied,
                    purged_through,
                } = page.page
                else {
                    panic!("seed {seed} after {after}: {page:?}")
                };
                assert_eq!(applied.index, s.last());
                assert!(
                    lost.iter().all(|i| *i <= purged_through),
                    "seed {seed} after {after}"
                );
                assert!(
                    purged_through > after && purged_through <= s.last(),
                    "seed {seed} after {after}"
                );
            } else {
                let ChangePage::Changes { entries, .. } = &page.page else {
                    panic!("{page:?}")
                };
                let want: Vec<u64> = records.iter().copied().filter(|i| *i > after).collect();
                assert_eq!(
                    entries
                        .iter()
                        .map(|entry| entry.at.index)
                        .collect::<Vec<_>>(),
                    want
                );
            }
        }
    }
    // A collected row version: the snapshot must reach the entry that wrote it.
    let mut s = S::new().await;
    s.direct(10, s.write(1, None, Some(row(1, 1)), Vec::new()))
        .await; // 3
    s.direct(11, s.write(1, Some(10), Some(row(1, 2)), Vec::new()))
        .await; // 4
    let key = s.records(VALUE).await[1].0.clone();
    s.tamper(move |tx| tx.delete(&key)).await;
    let page = tail(&s, 1, FeedFrom::After(START), 1024, 8 << 20).await;
    assert!(
        matches!(
            page.page,
            ChangePage::Gone {
                purged_through: 3,
                ..
            }
        ),
        "{page:?}"
    );
}

/// The routing epoch is checked against the range's own, lower or higher; a
/// position past the applied one is `Behind`; a range without search columns
/// is `Inactive`; a quarantined one is never served.
#[tokio::test]
async fn vs02_stale_route_behind_inactive_and_quarantined() {
    let mut s = S::new().await;
    let write = s.write(1, None, Some(row(1, 1)), vec![s.set(PLAIN, s.dense(1))]);
    s.direct(10, write).await;
    for epoch in [0, 2, u64::MAX] {
        let page = tail(&s, epoch, FeedFrom::After(START), 8, 1 << 20).await;
        assert!(
            matches!(page.page, ChangePage::StaleRoute { routing_epoch: 1 }),
            "{page:?}"
        );
    }
    let page = tail(&s, 1, FeedFrom::After(s.last() + 1), 8, 1 << 20).await;
    assert!(matches!(page.page, ChangePage::Behind { applied } if applied.index == s.last()));
    let plain = S::plain(Some(&FaultFs::new())).await;
    let page = tail(&plain, 1, FeedFrom::After(0), 8, 1 << 20).await;
    assert!(matches!(page.page, ChangePage::Inactive));
    // Damage found by a read quarantines the range; the feed then says so.
    let key = s.records(VECTOR).await[0].0.clone();
    s.tamper(move |tx| tx.delete(&key)).await;
    let page = tail(&s, 1, FeedFrom::After(START), 8, 1 << 20).await;
    assert!(matches!(page.page, ChangePage::Quarantined), "{page:?}");
    assert!(s.f.pool.is_group_quarantined(s.f.group.group_id));
    let page = tail(&s, 1, FeedFrom::After(s.last()), 8, 1 << 20).await;
    assert!(matches!(page.page, ChangePage::Quarantined), "{page:?}");
}

/// A search fence reaches the feed as a `Schema` change in log order. The first
/// one starts the feed, so its columns come from the range snapshot.
#[tokio::test]
async fn vs14_a_fence_reaches_the_feed_as_a_schema_change() {
    let mut s = S::new().await;
    s.direct(10, s.write(1, None, Some(row(1, 1)), Vec::new()))
        .await; // 3
    assert!(matches!(
        s.fence(columns()).await,
        SearchReply::Fenced { epoch: 2, .. }
    )); // 4
    let mut fewer = columns();
    fewer.pop();
    assert!(matches!(
        s.fence(fewer).await,
        SearchReply::Fenced { epoch: 3, .. }
    )); // 5
    let mut fewer = columns();
    fewer.pop();
    let retry = s.fence_from(2, 3, fewer);
    assert!(matches!(
        search_reply(s.f.submit(retry).await),
        SearchReply::Fenced { epoch: 3, .. }
    ));
    let stale = s.fence_from(2, 4, columns());
    assert_eq!(
        search_reply(s.f.submit(stale).await),
        SearchReply::Rejected(Fault::Conflict)
    );
    let all = s.changes(START, 1024).await;
    let indices: Vec<u64> = all.iter().map(|entry| entry.at.index).collect();
    assert_eq!(indices, vec![3, 4, 5]);
    for (entry, epoch) in all[1..].iter().zip([2, 3]) {
        let expected = columns()
            .into_iter()
            .take(6 - epoch as usize)
            .map(|c| c.id)
            .collect::<Vec<_>>();
        let [
            RowChange::Schema {
                epoch: got,
                serving,
                text,
                fenced,
            },
        ] = &entry.changes[..]
        else {
            panic!("{entry:?}")
        };
        assert_eq!(
            (*got, serving.len(), text.len(), fenced),
            (epoch, 0, 0, &expected)
        );
    }
}

/// `TailFrom::Start` reads from where the range's record chain starts, and a
/// frozen split source says where it froze (SearchRoute `Pull`, `Retag`).
#[tokio::test]
async fn vs08_tail_from_start_and_the_frozen_cut() {
    let mut s = S::new().await;
    super::copies::fill(&mut s).await;
    let start = tail(&s, 1, FeedFrom::Start, 1024, 8 << 20).await;
    assert_eq!((start.start, start.frozen_at), (START, None));
    let after = tail(&s, 1, FeedFrom::After(START), 1024, 8 << 20).await;
    let (ChangePage::Changes { entries: a, .. }, ChangePage::Changes { entries: b, .. }) =
        (&start.page, &after.page)
    else {
        panic!()
    };
    assert_eq!(seen(a), seen(b));
    let mut split = super::copies::freeze(&mut s, 41).await;
    let frozen = s.last();
    let page = tail(&s, 1, FeedFrom::After(s.last()), 8, 1 << 20).await;
    assert_eq!(page.frozen_at.map(|at| at.index), Some(frozen));
    super::copies::import(&s, &mut split, 1 << 20).await;
    let child = &mut split.children[1];
    let copied = child.index - 1;
    let mut write = s.commit(44, vec![s.write(4, Some(24), Some(row(4, 9)), Vec::new())]);
    write.routing_epoch = 2;
    write.schema_epoch = 1;
    assert_eq!(
        child.submit(ParticipantCommand::Direct(write)).await,
        applied(44)
    );
    let page = child
        .machine
        .tail_page(2, FeedFrom::Start, 8, 1 << 20)
        .await
        .unwrap();
    let page = page.payload().unwrap();
    assert_eq!(page.start, copied);
    let ChangePage::Changes { entries, .. } = &page.page else {
        panic!("{page:?}")
    };
    assert_eq!(flat(entries), vec![(copied + 1, 4, 44, true)]);
    let before = child
        .machine
        .tail_page(2, FeedFrom::After(copied - 1), 8, 1 << 20)
        .await
        .unwrap();
    assert!(matches!(
        before.payload().unwrap().page,
        ChangePage::Gone { .. }
    ));
}
