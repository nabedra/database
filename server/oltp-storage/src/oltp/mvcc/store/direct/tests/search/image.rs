//! Range images for search workers (E): `store/search_image.rs`, contract-w2
//! 2.3, SearchLatest `StartInstall`/`FinishInstall`, SearchSnapshot `Forget`.
use super::*;
use crate::oltp::mvcc::store::{
    row,
    search_image::{CursorLimits, ImageCursors, ImageHead, ImageOpen},
};
use nabedra_rt::time::Duration;

fn row(key: i64, v: u64) -> serde_json::Value {
    serde_json::json!({"id": key, "v": v})
}
async fn open(s: &S, cursors: &ImageCursors) -> ImageHead {
    match cursors.open(s.f.machine(), 1).await.unwrap() {
        ImageOpen::Opened(head) => *head,
        other => panic!("{other:?}"),
    }
}
/// Every row of the image, in pages of `items` heads.
async fn rows(s: &S, cursors: &ImageCursors, cursor: Uuid, items: u16) -> BTreeMap<i64, Got> {
    let mut all = BTreeMap::new();
    let mut after = None;
    let mut last = None;
    loop {
        let page = cursors
            .page(&s.f.group, cursor, after, items, 64 << 10)
            .await
            .unwrap()
            .unwrap();
        let page = page.payload().unwrap();
        for image in &page.rows {
            let MvccKey::Row {
                primary_key: Key::Int64(key),
                ..
            } = image.key
            else {
                panic!()
            };
            assert!(last < Some(key), "key order");
            last = Some(key);
            let mut got = Got {
                version: Some(image.commit_ts.get()),
                value: Some(serde_json::from_str(image.row.value.as_str()).unwrap()),
                ..Got::default()
            };
            if let Some(search) = &image.row.search {
                got_image(&mut got, search);
            }
            all.insert(key, got);
        }
        if page.done {
            assert!(page.next.is_none());
            return all;
        }
        after = page.next.clone();
        assert!(after.is_some());
    }
}
/// Random writes of keys `0..6`: rows with and without a vector, deletes and
/// deletes of keys never written.
async fn writes(s: &mut S, rng: &mut Rng, heads: &mut BTreeMap<i64, u64>, n: usize) {
    for _ in 0..n {
        let key = rng.below(6) as i64;
        let at = s.tick();
        let value = (!rng.one_in(3)).then(|| row(key, at));
        let vectors = match &value {
            Some(_) if rng.one_in(2) => vec![s.set(PLAIN, s.dense(at as u8))],
            _ => Vec::new(),
        };
        let write = s.write(key, heads.get(&key).copied(), value, vectors);
        assert_eq!(s.direct(at, write).await, applied(at));
        heads.insert(key, at);
    }
}

/// The image is the newest live version of each row at its position `at`, and
/// stays so while the range moves on and the worker pages through it; the tail
/// after `at` then brings it to the range's state (VS05; SearchLatest
/// `FinishInstall`: data and position together).
#[tokio::test]
async fn vs05_an_image_is_the_newest_live_row_at_its_position() {
    for seed in 0..6 {
        let mut rng = Rng(300 + seed);
        let mut s = S::new().await;
        let mut heads = BTreeMap::new();
        writes(&mut s, &mut rng, &mut heads, 20).await;
        let cursors = ImageCursors::default();
        let head = open(&s, &cursors).await;
        let (at, clock) = (head.at, s.clock);
        assert_eq!(at.index, s.last());
        assert_eq!(head.schema.columns, columns());
        writes(&mut s, &mut rng, &mut heads, 20).await;
        let mut image = rows(&s, &cursors, head.cursor, 1 + rng.below(3) as u16).await;
        for key in 0..6 {
            let want = s.at(key, clock).await;
            assert_eq!(
                image.get(&key),
                want.value.is_some().then_some(&want),
                "seed {seed} key {key}"
            );
        }
        for (_, key, _, row) in seen(&s.changes(at.index, 1024).await) {
            match row {
                Some(row) => image.insert(key, row),
                None => image.remove(&key),
            };
        }
        for key in 0..6 {
            let want = s.get(key).await;
            assert_eq!(
                image.get(&key),
                want.value.is_some().then_some(&want),
                "seed {seed} key {key}"
            );
        }
        cursors.close(&s.f.group, head.cursor);
        assert!(cursors.is_empty());
    }
}

/// Q21, DB-8: the bound is the larger of the newest commit timestamp of every
/// row, tombstones included, and `gc_floor`, and so at least SearchSnapshot's
/// `Retained`: every commit timestamp of the log prefix, also of versions a
/// collector dropped. Against a log model with a collector at a random
/// timestamp. Mutant `prefix_bound_of_dropped`.
#[tokio::test]
async fn vs09_q21_prefix_bound_of_dropped_the_bound_covers_every_commit() {
    for seed in 0..32 {
        let mut rng = Rng(500 + seed);
        let mut s = S::new().await;
        // Per key, its versions: commit timestamp and live.
        let mut log: BTreeMap<i64, Vec<(u64, bool)>> = BTreeMap::new();
        let mut retained = 0;
        for _ in 0..1 + rng.below(30) {
            let key = rng.below(6) as i64;
            let at = s.tick();
            let head = log
                .get(&key)
                .and_then(|versions| versions.last())
                .map(|v| v.0);
            let live = !rng.one_in(3);
            let write = s.write(key, head, live.then(|| row(key, at)), Vec::new());
            assert_eq!(s.direct(at, write).await, applied(at));
            log.entry(key).or_default().push((at, live));
            retained = at;
        }
        // A cut keeps its visible version and every newer version. A
        // terminal tombstone strictly below it can leave with the row head.
        let safe = if rng.one_in(4) {
            1
        } else {
            s.clock + 8 - rng.below(40) as u64
        };
        let doomed: usize = log
            .values()
            .map(|versions| {
                let removes_head = versions.last().is_some_and(|&(at, live)| at < safe && !live);
                versions
                    .iter()
                    .filter(|(at, _)| *at <= safe)
                    .count()
                    .saturating_sub(usize::from(!removes_head))
            })
            .sum();
        assert!(matches!(s.collect(safe, None, 128).await,
            ParticipantReply::VersionsCollected { versions, next: None, .. } if versions == doomed as u64
        ));
        let cursors = ImageCursors::default();
        let head = open(&s, &cursors).await;
        let newest = log
            .values()
            .map(|versions| versions.last().unwrap().0)
            .max()
            .unwrap_or(0);
        assert_eq!(head.bound.get(), newest.max(safe).max(1), "seed {seed}");
        assert!(head.bound.get() >= retained, "seed {seed}: Retained");
        let image = rows(&s, &cursors, head.cursor, 128).await;
        let live: BTreeMap<i64, u64> = log
            .iter()
            .filter_map(|(key, versions)| versions.last().filter(|v| v.1).map(|v| (*key, v.0)))
            .collect();
        let got: BTreeMap<i64, u64> = image
            .iter()
            .map(|(key, got)| (*key, got.version.unwrap()))
            .collect();
        assert_eq!(got, live, "seed {seed}");
    }
}

/// A row whose metadata changed without its vector carries the vector it
/// references; the image says where its range froze and its closed floor.
#[tokio::test]
async fn vs16_an_image_row_carries_the_vector_it_references() {
    let mut s = S::new().await;
    let write = s.write(1, None, Some(row(1, 1)), vec![s.set(PLAIN, s.dense(7))]);
    s.direct(10, write).await;
    s.direct(11, s.write(1, Some(10), Some(row(1, 2)), Vec::new()))
        .await;
    assert_eq!(s.close(12).await, SearchReply::Closed { floor: ts(12) });
    let cursors = ImageCursors::default();
    let head = open(&s, &cursors).await;
    assert_eq!(head.closed_floor, Some((ts(12), 120)));
    assert_eq!(head.frozen_at, None);
    let image = rows(&s, &cursors, head.cursor, 8).await;
    assert_eq!(image[&1].version, Some(11));
    assert_eq!(image[&1].vectors[&PLAIN], (10, vec![7; 8]));
    assert_eq!(image[&1], s.get(1).await);
    let split = super::copies::freeze(&mut s, 41).await;
    let frozen = s.last();
    let head = open(&s, &cursors).await;
    assert_eq!(head.frozen_at.map(|at| at.index), Some(frozen));
    drop(split);
}

/// A voter holds at most `max` cursors for all workers; a cursor ends at its
/// idle or absolute deadline even if no call comes, and then reads `Expired`
/// (VEC-G06). A refused open holds nothing.
#[tokio::test]
async fn vs05_cursor_limits_busy_idle_and_absolute() {
    let mut s = S::new().await;
    s.direct(10, s.write(1, None, Some(row(1, 1)), Vec::new()))
        .await;
    let limits = CursorLimits {
        max: 4,
        idle: Duration::from_millis(300),
        absolute: Duration::from_secs(60),
    };
    let cursors = ImageCursors::new(limits);
    let mut open_ids = Vec::new();
    for _ in 0..4 {
        open_ids.push(open(&s, &cursors).await.cursor);
    }
    assert!(matches!(
        cursors.open(s.f.machine(), 1).await.unwrap(),
        ImageOpen::Busy
    ));
    assert!(matches!(
        cursors.open(s.f.machine(), 2).await.unwrap(),
        ImageOpen::Busy
    ));
    cursors.close(&s.f.group, open_ids[0]);
    cursors.close(&s.f.group, open_ids[0]);
    assert_eq!(cursors.len(), 3);
    let fresh = open(&s, &cursors).await.cursor;
    // Another group's or an unknown cursor reads as expired.
    let mut other = s.f.group.clone();
    other.group_id = nabedra_rt::ids::uuid_v4();
    assert!(
        cursors
            .page(&other, fresh, None, 8, 64 << 10)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        cursors
            .page(&s.f.group, Uuid::nil(), None, 8, 64 << 10)
            .await
            .unwrap()
            .is_none()
    );
    // Refusals take no slot.
    cursors.close(&s.f.group, fresh);
    assert!(matches!(
        cursors.open(s.f.machine(), 2).await.unwrap(),
        ImageOpen::StaleRoute { routing_epoch: 1 }
    ));
    assert_eq!(cursors.len(), 3);
    // Idle: dropped without any call.
    nabedra_rt::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(cursors.held(), 0);
    assert!(
        cursors
            .page(&s.f.group, open_ids[1], None, 8, 64 << 10)
            .await
            .unwrap()
            .is_none()
    );
    // Absolute: dropped although it is used.
    let cursors = ImageCursors::new(CursorLimits {
        idle: Duration::from_secs(60),
        absolute: Duration::from_millis(400),
        ..limits
    });
    let cursor = open(&s, &cursors).await.cursor;
    let mut served = 0;
    for _ in 0..12 {
        if cursors
            .page(&s.f.group, cursor, None, 8, 64 << 10)
            .await
            .unwrap()
            .is_some()
        {
            served += 1;
        }
        nabedra_rt::time::sleep(Duration::from_millis(100)).await;
    }
    assert!((1..12).contains(&served), "{served}");
    assert_eq!(cursors.held(), 0);
    // Bad page requests are refused before any read.
    let cursor = open(&s, &cursors).await.cursor;
    for (items, bytes) in [(0, 64 << 10), (1025, 64 << 10), (8, 1 << 10)] {
        assert!(
            cursors
                .page(&s.f.group, cursor, None, items, bytes)
                .await
                .is_err()
        );
    }
}

/// An image of a range of another routing epoch, without search columns, or
/// quarantined is refused, and so is a page of a range quarantined after the
/// open.
#[tokio::test]
async fn vs02_an_image_refuses_a_stale_route_an_inactive_or_quarantined_range() {
    let mut s = S::new().await;
    let write = s.write(1, None, Some(row(1, 1)), vec![s.set(PLAIN, s.dense(1))]);
    s.direct(10, write).await;
    let cursors = ImageCursors::default();
    for epoch in [0, 2] {
        let opened = cursors.open(s.f.machine(), epoch).await.unwrap();
        assert!(
            matches!(opened, ImageOpen::StaleRoute { routing_epoch: 1 }),
            "{opened:?}"
        );
    }
    let plain = S::plain(Some(&FaultFs::new())).await;
    assert!(matches!(
        cursors.open(plain.f.machine(), 1).await.unwrap(),
        ImageOpen::Inactive
    ));
    let cursor = open(&s, &cursors).await.cursor;
    let key = s.records(row::VECTOR).await[0].0.clone();
    s.tamper(move |tx| tx.delete(&key)).await;
    let damaged = cursors.page(&s.f.group, cursor, None, 8, 64 << 10).await;
    // The pinned view still holds the vector; a new view does not.
    assert!(damaged.unwrap().is_some());
    let fresh = open(&s, &cursors).await.cursor;
    let error = cursors
        .page(&s.f.group, fresh, None, 8, 64 << 10)
        .await
        .err()
        .unwrap();
    assert!(
        error.message.starts_with("storage corrupt"),
        "{}",
        error.message
    );
    assert!(s.f.pool.is_group_quarantined(s.f.group.group_id));
    assert!(
        cursors
            .page(&s.f.group, cursor, None, 8, 64 << 10)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        cursors.open(s.f.machine(), 1).await.unwrap(),
        ImageOpen::Quarantined
    ));
    assert!(cursors.is_empty());
}

#[tokio::test]
async fn vs05_c2b_image_continues_past_a_page_of_uncommitted_heads() {
    let mut s = S::new().await;
    assert_eq!(
        s.direct(10, s.write(2, None, Some(row(2, 1)), Vec::new()))
            .await,
        applied(10)
    );
    let writes = vec![s.f.queued_put(1, None, row(1, 1))];
    let plan = s.f.queued_plan(11, &writes);
    assert!(matches!(
        s.f.prepare(&plan, writes).await,
        ParticipantReply::PreparedPage { .. }
    ));

    let cursors = ImageCursors::default();
    let cursor = open(&s, &cursors).await.cursor;
    let first = cursors
        .page(&s.f.group, cursor, None, 1, 64 << 10)
        .await
        .unwrap()
        .unwrap();
    let first = first.payload().unwrap();
    assert!(first.rows.is_empty());
    assert!(!first.done);
    assert_eq!(first.next, Some(s.f.key(1)));
    let second = cursors
        .page(&s.f.group, cursor, first.next.clone(), 1, 64 << 10)
        .await
        .unwrap()
        .unwrap();
    let second = second.payload().unwrap();
    assert!(second.done);
    assert!(second.next.is_none());
    assert_eq!(second.rows.len(), 1);
    assert_eq!(second.rows[0].key, s.f.key(2));
}

#[tokio::test(start_paused = true)]
async fn vs05_c2b_image_cursors_expire_at_the_deadline() {
    let s = S::new().await;
    let live = ImageCursors::default();
    let cursor = open(&s, &live).await.cursor;
    assert!(!live.is_empty());
    live.close(&s.f.group, cursor);
    assert!(live.is_empty());

    let instant = ImageCursors::new(CursorLimits {
        idle: Duration::ZERO,
        ..CursorLimits::default()
    });
    open(&s, &instant).await;
    // The background expiration task has not been polled yet.
    assert_eq!(instant.held(), 1);
    assert!(instant.is_empty());
}

#[tokio::test]
async fn vs05_c2b_image_open_distinguishes_corruption_and_quarantine() {
    use crate::oltp::pool::ExecutionClass;
    use std::{
        future::{Future, poll_fn},
        pin::pin,
        task::Poll,
    };

    let mut s = S::new().await;
    let cursors = ImageCursors::default();
    for size in [METADATA_BYTES, METADATA_BYTES + 1] {
        s.tamper(move |tx| {
            let mut config = tx.pinned(CONFIG)?.unwrap().to_vec();
            config.resize(size, b' ');
            tx.put(CONFIG, &config)
        })
        .await;
        let result = cursors.open(s.f.machine(), 1).await;
        if size == METADATA_BYTES {
            let ImageOpen::Opened(head) = result.unwrap() else {
                panic!("expected a valid image")
            };
            cursors.close(&s.f.group, head.cursor);
        } else {
            assert!(result.is_err(), "{result:?}");
        }
    }

    // Pause the already-started open before the read reports its config error.
    let query_slot = s.f.shared().prepare(ExecutionClass::Query).await.unwrap();
    let mut opening = pin!(cursors.open(s.f.machine(), 1));
    assert!(
        poll_fn(|cx| Poll::Ready(opening.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    s.f.pool.report_value_damage(s.f.group.group_id).await;
    drop(query_slot);
    assert!(matches!(opening.await.unwrap(), ImageOpen::Quarantined));
    assert!(cursors.is_empty());
}

#[tokio::test]
async fn vs05_c2b_image_page_counts_heads_across_internal_batches() {
    let mut s = S::new().await;
    let table_id = s.f.table;
    s.tamper(move |tx| {
        let value = serde_json::value::RawValue::from_string("{}".into()).unwrap();
        for id in 0..132 {
            let key = MvccKey::Row {
                table_id,
                primary_key: Key::Int64(id),
            };
            row::put_version(
                tx,
                &row::logical_key(&key)?,
                ts(10),
                &row::Version::plain(Some(&value)),
            )?;
        }
        Ok(())
    })
    .await;
    let cursors = ImageCursors::default();
    let cursor = open(&s, &cursors).await.cursor;
    let page = cursors
        .page(&s.f.group, cursor, None, 129, 1 << 20)
        .await
        .unwrap()
        .unwrap();
    let page = page.payload().unwrap();
    assert_eq!(page.rows.len(), 129);
    assert!(!page.done);
    assert_eq!(page.next, Some(s.f.key(128)));
    let rest = cursors
        .page(&s.f.group, cursor, page.next.clone(), 1024, 1 << 20)
        .await
        .unwrap()
        .unwrap();
    let payload = rest.payload().unwrap();
    assert!(payload.done);
    assert!(payload.next.is_none());
    assert_eq!(
        payload
            .rows
            .iter()
            .map(|row| row.key.clone())
            .collect::<Vec<_>>(),
        (129..132).map(|id| s.f.key(id)).collect::<Vec<_>>()
    );
    let row_cost = row::logical_key(&s.f.key(129)).unwrap().len() + 1 + 2 + 1024; // Head tag, JSON and per-row overhead.
    assert_eq!(
        rest.decode_owner().unwrap().bytes(),
        (192 << 10) + 3 * row_cost
    );
}

#[tokio::test]
async fn vs05_c2b_image_page_budget_errors_keep_the_cursor_and_range() {
    let mut s = S::new().await;
    for id in 1..=3 {
        let data = serde_json::json!({"id": id, "text": "x".repeat(if id == 3 { 80 << 10 } else { 40 << 10 })});
        assert_eq!(
            s.direct(10 + id as u64, s.write(id, None, Some(data), Vec::new()))
                .await,
            applied(10 + id as u64)
        );
    }
    let cursors = ImageCursors::default();
    let cursor = open(&s, &cursors).await.cursor;
    for (after, items, bytes) in [
        (None, 0, 64 << 10),
        (None, 1, (64 << 10) - 1),
        (
            Some(MvccKey::CatalogTable {
                table_id: s.f.table,
            }),
            1,
            64 << 10,
        ),
    ] {
        assert!(
            cursors
                .page(&s.f.group, Uuid::nil(), after, items, bytes)
                .await
                .is_err()
        );
    }
    let page = cursors
        .page(&s.f.group, cursor, None, 8, 64 << 10)
        .await
        .unwrap()
        .unwrap();
    let payload = page.payload().unwrap();
    assert!(!payload.done);
    assert_eq!(payload.rows.len(), 1);
    assert_eq!(payload.next, Some(s.f.key(1)));
    // A budget-truncated page retains the owner's original admission charge.
    assert_eq!(page.decode_owner().unwrap().bytes(), 384 << 10);
    let too_small = cursors
        .page(&s.f.group, cursor, Some(s.f.key(2)), 1, 64 << 10)
        .await
        .unwrap_err();
    assert_eq!(too_small.code, ErrorCode::LimitExceeded);
    assert!(!s.f.pool.is_group_quarantined(s.f.group.group_id));
    let page = cursors
        .page(&s.f.group, cursor, Some(s.f.key(2)), 1, 128 << 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page.payload().unwrap().rows[0].key, s.f.key(3));
}
