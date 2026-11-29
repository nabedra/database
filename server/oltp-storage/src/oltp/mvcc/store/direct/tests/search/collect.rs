use super::*;
use crate::oltp::mvcc::store::{
    row::{self, STAGED, VECTOR, Version},
    search::{CollectVersions, CollectionVectorCursor},
};

impl S {
    pub(super) fn collection(
        &self,
        safe: u64,
        after: Option<Key>,
        max_rows: u16,
    ) -> CollectVersions {
        CollectVersions {
            authority: self.f.authority,
            table_id: self.f.table,
            safe_ts: ts(safe),
            through: u64::MAX,
            after,
            vector_after: None,
            max_rows,
        }
    }

    pub(super) async fn collect(
        &mut self,
        safe: u64,
        after: Option<Key>,
        max_rows: u16,
    ) -> ParticipantReply {
        self.f
            .submit(ParticipantCommand::CollectVersions(
                self.collection(safe, after, max_rows),
            ))
            .await
    }
}

fn collected(rows: u16, versions: u64, vectors: u64, next: Option<i64>) -> ParticipantReply {
    ParticipantReply::VersionsCollected {
        lowered_to: None,
        rows,
        versions,
        vectors,
        next: next.map(Key::Int64),
        vector_after: None,
    }
}

async fn put(s: &mut S, key: i64, at: u64, expected: Option<u64>, vector: Option<u8>) {
    let vectors = vector
        .into_iter()
        .map(|n| s.set(PLAIN, s.dense(n)))
        .collect();
    let write = s.write(
        key,
        expected,
        Some(serde_json::json!({"id": key, "ts": at})),
        vectors,
    );
    assert_eq!(s.direct(at, write).await, applied(at));
}

#[tokio::test]
async fn vs16_collection_keeps_vector_bytes_bounded_under_updates() {
    let mut s = S::new().await;
    let bytes = |records: Vec<(Vec<u8>, Vec<u8>)>| {
        records.iter().map(|(_, value)| value.len()).sum::<usize>()
    };
    let mut expected = None;
    for batch in 0..2 {
        for i in 0..500 {
            let at = 10 + batch * 500 + i;
            put(&mut s, 1, at, expected, Some((i % 100) as u8)).await;
            expected = Some(at);
        }
        let expected_row = s.get(1).await;
        let peak = bytes(s.records(VECTOR).await);
        let counts = if batch == 0 { 499 } else { 500 };
        assert_eq!(
            s.collect(expected.unwrap(), None, 1).await,
            collected(1, counts, counts, None)
        );
        let retained = bytes(s.records(VECTOR).await);
        eprintln!("batch={batch} vector_value_bytes before={peak} after={retained}");
        assert_eq!(retained, 8 + crate::oltp::mvcc::vector::FRAME_BYTES);
        assert_eq!(s.count(VALUE).await, 1);
        assert_eq!(s.get(1).await, expected_row);
    }
}

#[tokio::test]
async fn vs16_collection_keeps_vectors_named_by_the_anchor_and_newer_versions() {
    let mut s = S::new().await;
    put(&mut s, 1, 10, None, Some(1)).await;
    put(&mut s, 1, 11, Some(10), None).await;
    put(&mut s, 1, 12, Some(11), None).await;
    put(&mut s, 1, 13, Some(12), Some(2)).await;
    put(&mut s, 1, 14, Some(13), Some(3)).await;

    assert_eq!(s.collect(12, None, 8).await, collected(1, 2, 0, None));
    assert_eq!(s.count(VALUE).await, 3);
    assert_eq!(s.count(VECTOR).await, 3);
    assert_eq!(s.at(1, 12).await.vectors[&PLAIN], (10, vec![1; 8]));
    assert_eq!(s.at(1, 13).await.vectors[&PLAIN], (13, vec![2; 8]));
    assert_eq!(s.at(1, 14).await.vectors[&PLAIN], (14, vec![3; 8]));
    assert_eq!(s.collect(13, None, 8).await, collected(1, 1, 1, None));
    assert_eq!(s.count(VECTOR).await, 2);
}

#[tokio::test]
async fn vs16_collection_skips_open_intents_and_staged_vectors_survive_resolve() {
    let mut s = S::new().await;
    for key in [1, 2] {
        put(&mut s, key, 10, None, Some(1)).await;
        put(&mut s, key, 11, Some(10), Some(2)).await;
    }
    let staged = vec![s.put_row(
        1,
        Some(11),
        serde_json::json!({"id": 1}),
        vec![s.set(PLAIN, s.dense(3))],
    )];
    let plan = s.f.queued_plan(20, &staged);
    assert!(matches!(
        s.f.prepare(&plan, staged).await,
        ParticipantReply::PreparedPage { .. }
    ));
    let pending = s.records(STAGED).await;
    assert_eq!(pending.len(), 2);

    assert_eq!(s.collect(11, None, 8).await, collected(2, 1, 1, None));
    assert_eq!(s.records(STAGED).await, pending);
    assert_eq!(s.count(VECTOR).await, 3);
    s.f.seal_and_resolve(&plan, 21).await;
    assert_eq!(s.get(1).await.vectors[&PLAIN], (21, vec![3; 8]));
    assert_eq!(s.collect(21, None, 8).await, collected(2, 2, 2, None));
}

#[tokio::test]
async fn vs16_collection_rejects_wrong_binding_and_non_search_ranges() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    let before = s.f.dump().await;
    assert_eq!(
        s.collect(10, None, 1).await,
        ParticipantReply::Rejected(Fault::DirectInactive)
    );
    assert_eq!(s.f.dump().await, before);
    s.fence(columns()).await;
    let valid = s.collection(10, None, 1);
    let before = s.f.dump().await;
    for (command, fault) in [
        (
            CollectVersions {
                authority: Authority {
                    owner_term: 2,
                    ..valid.authority
                },
                ..valid.clone()
            },
            Fault::StaleAuthority,
        ),
        (
            CollectVersions {
                table_id: Uuid::nil(),
                ..valid.clone()
            },
            Fault::InvalidBinding,
        ),
        (
            CollectVersions {
                max_rows: 0,
                ..valid.clone()
            },
            Fault::InvalidBinding,
        ),
        (
            CollectVersions {
                max_rows: u16::MAX,
                ..valid
            },
            Fault::InvalidBinding,
        ),
    ] {
        assert_eq!(
            s.f.submit(ParticipantCommand::CollectVersions(command))
                .await,
            ParticipantReply::Rejected(fault)
        );
        assert_eq!(s.f.dump().await, before);
    }
    s.fence(Vec::new()).await;
    assert_eq!(
        s.collect(10, None, 1).await,
        ParticipantReply::Rejected(Fault::DirectInactive)
    );
}

#[tokio::test]
async fn vs16_collection_keeps_the_row_cursor_when_a_budget_stops_the_page() {
    let mut s = S::new().await;
    for key in 1..=3 {
        put(&mut s, key, 10, None, Some(1)).await;
        put(&mut s, key, 11, Some(10), Some(2)).await;
    }
    assert_eq!(s.collect(11, None, 1).await, collected(1, 1, 1, Some(2)));
    assert_eq!(
        s.collect(11, Some(Key::Int64(2)), 1).await,
        collected(1, 1, 1, Some(3))
    );
    assert_eq!(
        s.collect(11, Some(Key::Int64(3)), 1).await,
        collected(1, 1, 1, None)
    );
    assert_eq!(s.count(VECTOR).await, 3);
}

#[tokio::test]
async fn vs16_collection_blocks_below_floor_for_store_and_archive_even_after_an_older_retry() {
    let mut s = S::new().await;
    let writes = vec![s.put_row(
        1,
        None,
        serde_json::json!({"id":1}),
        vec![s.set(PLAIN, s.dense(9))],
    )];
    let plan = s.f.queued_plan(9, &writes);
    assert!(matches!(
        s.f.prepare(&plan, writes).await,
        ParticipantReply::PreparedPage { .. }
    ));
    s.f.seal_and_resolve(&plan, 10).await;
    let statement = DecisionStatement {
        txn: plan.txn,
        request: plan.request,
        manifest: plan.manifest,
        decided_at: position(1),
        decision: TxnDecision::Commit { commit_ts: ts(10) },
    };
    let archive = |s: &S| {
        let machine = s.f.machine().clone();
        let statement = statement.clone();
        async move {
            machine
                .archive_effect_page_from_statement(&statement, 0, 8, 1 << 20)
                .await
        }
    };
    assert!(archive(&s).await.is_ok());
    put(&mut s, 1, 12, Some(10), None).await;
    assert_eq!(s.collect(12, None, 1).await, collected(1, 1, 0, None));
    assert_eq!(s.collect(11, None, 1).await, collected(1, 0, 0, None));
    assert!(s.f.machine().read_at(ts(11), s.f.key(1)).await.is_err());
    assert!(s.f.machine().read_at(ts(12), s.f.key(1)).await.is_ok());
    let err = archive(&s).await.err().unwrap();
    assert_eq!(
        err.message,
        "archived transaction is below the retained history floor"
    );
}

#[tokio::test]
async fn vs16_collection_refuses_a_split_barrier_frozen_source_and_copying_child() {
    let mut s = S::new().await;
    copies::fill(&mut s).await;
    let before = s.get(2).await;
    assert_eq!(s.collect(40, None, 128).await, collected(6, 4, 1, None));
    assert_eq!(s.get(2).await, before);

    let split_id = nabedra_rt::ids::uuid_v4();
    let pause = |paused, s: &S| {
        ParticipantCommand::DirectPause(direct::DirectPause {
            authority: s.f.authority,
            split_id,
            paused,
        })
    };
    s.f.submit(pause(true, &s)).await;
    assert_eq!(
        s.collect(60, None, 1).await,
        ParticipantReply::Rejected(Fault::SplitInProgress)
    );
    s.f.submit(pause(false, &s)).await;

    let mut split = copies::freeze(&mut s, 41).await;
    assert_eq!(
        s.collect(60, None, 1).await,
        ParticipantReply::Rejected(Fault::SplitInProgress)
    );
    let command = ParticipantCommand::CollectVersions(s.collection(60, None, 1));
    for child in &mut split.children {
        let before = child.dump().await;
        assert_eq!(
            child.submit(command.clone()).await,
            ParticipantReply::Rejected(Fault::SplitInProgress)
        );
        assert_eq!(child.dump().await, before);
    }
    copies::import(&s, &mut split, 64 << 10).await;
    for key in 1..=6 {
        let child = &split.children[usize::from(key >= 3)].machine;
        assert_eq!(
            got(child, s.f.key(key), 41).await.unwrap(),
            s.at(key, 41).await
        );
    }
}

#[tokio::test]
async fn vs16_collection_parts_a_long_row_when_its_deletes_fill_the_byte_budget() {
    let mut s = S::new().await;
    let key = Key::Utf8("wide".repeat(300));
    let mut expected = None;
    for at in 10..310 {
        let mut write = s.write(
            1,
            expected,
            Some(serde_json::json!({"id":1})),
            vec![s.set(PLAIN, s.dense((at % 100) as u8))],
        );
        write.key = MvccKey::Row {
            table_id: s.f.table,
            primary_key: key.clone(),
        };
        assert_eq!(s.direct(at, write).await, applied(at));
        expected = Some(at);
    }
    let mut command = s.collection(309, None, 1);
    let (mut versions, mut vectors) = (0, 0);
    let mut pages = 0;
    loop {
        assert!(pages < 8, "every continuation should make progress");
        let reply = s.f.submit(ParticipantCommand::CollectVersions(command.clone())).await;
        let ParticipantReply::VersionsCollected {
            rows,
            versions: v,
            vectors: x,
            next,
            vector_after,
            ..
        } = reply
        else {
            panic!("{reply:?}");
        };
        pages += 1;
        versions += v;
        vectors += x;
        assert!(v + x > 0);
        assert!((v + x) as usize * 1200 <= 256 << 10);
        if next.is_none() {
            assert_eq!(rows, 1);
            break;
        }
        assert_eq!(rows, 0);
        assert_eq!(next, Some(key.clone()));
        command.after = next;
        command.vector_after = vector_after;
    }
    assert!(pages > 1, "a single row cannot bypass the byte budget");
    assert_eq!((versions, vectors), (299, 299));
    let logical = MvccKey::Row {
        table_id: s.f.table,
        primary_key: key,
    };
    assert_eq!(
        got(s.f.machine(), logical, 309).await.unwrap().vectors[&PLAIN],
        (309, vec![9; 8])
    );
}

#[tokio::test]
async fn vs16_collection_supports_full_text_without_vector_columns() {
    use crate::oltp::mvcc::store::search::TextColumn;

    let mut s = S::plain(Some(&FaultFs::new())).await;
    let ParticipantCommand::SearchFence(mut fence) = s.fence_command(1, Vec::new()) else {
        unreachable!();
    };
    fence.text.push(TextColumn {
        id: 1,
        column: Text::try_from("body").unwrap(),
        language: Text::try_from("english").unwrap(),
        serving: true,
    });
    let SearchReply::Fenced { epoch, direct } =
        search_reply(s.f.submit(ParticipantCommand::SearchFence(fence)).await)
    else {
        panic!("full-text fence was refused");
    };
    s.search_epoch = epoch;
    s.epoch = direct.unwrap().epoch;
    put(&mut s, 1, 10, None, None).await;
    put(&mut s, 1, 11, Some(10), None).await;
    assert_eq!(s.collect(11, None, 8).await, collected(1, 1, 0, None));
}

#[tokio::test]
async fn vs16_collection_recovers_a_wide_continuation_and_checks_its_digest() {
    let mut s = S::new().await;
    put(&mut s, 1, 10, None, None).await;
    let key = Key::Utf8("k".repeat(70 << 10));
    for (at, expected) in [(11, None), (12, Some(11))] {
        let mut write = s.write(
            2,
            expected,
            Some(serde_json::json!({"id":2})),
            vec![s.set(PLAIN, s.dense(at as u8))],
        );
        write.key = MvccKey::Row {
            table_id: s.f.table,
            primary_key: key.clone(),
        };
        assert_eq!(s.direct(at, write).await, applied(at));
    }
    let reply = s.collect(12, None, 1).await;
    let ParticipantReply::VersionsCollectedWide {
        rows: 1,
        advance: 1,
        versions: 0,
        vectors: 0,
        digest,
        vector_after: None,
        ..
    } = reply
    else {
        panic!("{reply:?}");
    };
    let table = s.f.table;
    let answer =
        s.f.machine()
            .store()
            .read(
                TransactionBudget {
                    output_bytes: 128 << 10,
                    ..BUDGET
                },
                move |view| {
                    assert_eq!(
                        row::wide_cursor(view, table, None, 0, digest)?,
                        Some((Key::Int64(1), false))
                    );
                    let cursor = row::wide_cursor(view, table, None, 1, digest)?;
                    assert!(matches!(cursor, Some((_, true))));
                    view.encode(&cursor.map(|(key, _)| key))
                },
            )
            .await
            .unwrap();
    let cursor: Option<Key> = serde_json::from_slice(answer.as_slice()).unwrap();
    assert_eq!(cursor, Some(key));
    assert_eq!(s.collect(12, cursor, 1).await, collected(1, 1, 1, None));
}

#[tokio::test]
async fn vs16_collection_refuses_a_floor_that_would_overflow_config_metadata() {
    let mut s = S::new().await;
    s.tamper(|tx| {
        let mut config = load::<Config>(tx, CONFIG)?.unwrap();
        config.span.end = Some(Key::Utf8(String::new()));
        let used = encoded_length(&config, METADATA_BYTES)?;
        config.span.end = Some(Key::Utf8("z".repeat(METADATA_BYTES - used)));
        assert_eq!(encoded_length(&config, METADATA_BYTES)?, METADATA_BYTES);
        tx.put_serialized(CONFIG, &config)
    })
    .await;
    let before = s.f.dump().await;
    assert_eq!(
        s.collect(100, None, 1).await,
        ParticipantReply::Rejected(Fault::ResourceLimit)
    );
    assert_eq!(s.f.dump().await, before);
    assert!(s.f.machine().read_at(ts(1), s.f.key(1)).await.is_ok());
}

#[tokio::test]
async fn vs16_collection_refuses_uninitialized_ranges_and_fences_empty_search_ranges() {
    let mut s = S::new().await;
    let mut group = s.f.group.clone();
    group.group_id = nabedra_rt::ids::uuid_v4();
    let mut replica = Replica {
        machine: ParticipantMachine::new(s.f.pool.group(group).await.unwrap()).unwrap(),
        shared: s.f.shared().clone(),
        index: 0,
    };
    let command = ParticipantCommand::CollectVersions(s.collection(100, None, 1));
    assert_eq!(
        replica.submit(command).await,
        ParticipantReply::Rejected(Fault::NotInitialized)
    );
    assert_eq!(s.collect(100, None, 1).await, collected(0, 0, 0, None));
    assert!(s.f.machine().read_at(ts(99), s.f.key(1)).await.is_err());
    assert!(s.f.machine().read_at(ts(100), s.f.key(1)).await.is_ok());
}


#[tokio::test]
async fn vs16_collection_lowers_a_cut_when_the_feed_changed_after_the_log_read() {
    let mut s = S::new().await;
    put(&mut s, 1, 10, None, Some(1)).await;
    s.collect(10, None, 1).await;
    let mut command = s.collection(20, None, 1);
    command.through = s.last();
    command.after = Some(Key::Int64(1));
    command.vector_after = Some(CollectionVectorCursor {
        column: PLAIN,
        at: u64::MAX,
    });
    put(&mut s, 1, 12, Some(10), Some(2)).await;
    put(&mut s, 1, 15, Some(12), Some(3)).await;
    // A later marker must not hide the minimum of the intervening writes.
    assert_eq!(s.close(18).await, SearchReply::Closed { floor: ts(18) });

    for obsolete in [1, 0] {
        assert!(matches!(
            s.f.submit(ParticipantCommand::CollectVersions(command.clone())).await,
            ParticipantReply::VersionsCollected { lowered_to: Some(cut), versions, vectors, .. }
                if cut == ts(12) && versions == obsolete && vectors == obsolete
        ));
        assert!(s.f.machine().read_at(ts(11), s.f.key(1)).await.is_err());
        assert_eq!(s.at(1, 12).await.vectors[&PLAIN], (12, vec![2; 8]));
        assert_eq!(s.count(VECTOR).await, 2);
    }
    // A fresh bound can move past the old minimum after the records are purged.
    assert_eq!(s.collect(20, None, 1).await, collected(1, 1, 1, None));
    assert_eq!(s.count(VECTOR).await, 1);
}

#[tokio::test]
async fn vs16_collection_reserves_the_last_read_for_the_next_head() {
    let mut s = S::new().await;
    let anchor = row::COLLECT_READS as u64;
    put(&mut s, 1, anchor, None, None).await;
    let writes = vec![s.f.queued_put(2, None, serde_json::json!({"id": 2}))];
    let plan = s.f.queued_plan(anchor + 1, &writes);
    assert!(matches!(
        s.f.prepare(&plan, writes).await,
        ParticipantReply::PreparedPage { .. }
    ));
    let logical = row::logical_key(&s.f.key(1)).unwrap();
    let add_version = |tx: &mut GroupTransaction<'_>, logical: &[u8], at: u64| {
        let mut key = row::tagged(VALUE, logical, 8)?;
        key.extend_from_slice(&(!at).to_be_bytes());
        tx.put_serialized(&key, &Version::plain(None))
    };
    let seed = logical.clone();
    s.tamper(move |tx| {
        for at in 5..anchor {
            add_version(tx, &seed, at)?;
        }
        Ok(())
    })
    .await;
    // The first row uses every read except the seek that names the intent's head.
    let probe = |s: &S, next| {
        let store = s.f.machine().store().clone();
        let command = s.collection(anchor, None, 2);
        async move {
            store
                .read(BUDGET, move |view| {
                    let page = row::scan_collection(view, &command)?;
                    assert_eq!(page.next, Some(Key::Int64(next)));
                    assert!(page.has_deletes());
                    view.copy_output(b"")
                })
                .await
                .unwrap();
        }
    };
    probe(&s, 2).await;
    // One more old version leaves too few reads to finish the first row.
    s.tamper(move |tx| add_version(tx, &logical, 4)).await;
    probe(&s, 1).await;
}

#[tokio::test]
async fn vs16_collection_counts_each_seek_before_skipping_newer_vectors() {
    let mut s = S::new().await;
    let anchor = row::COLLECT_READS as u64;
    put(&mut s, 1, anchor, None, Some(1)).await;
    put(&mut s, 1, anchor + 1, Some(anchor), Some(2)).await;
    let logical = row::logical_key(&s.f.key(1)).unwrap();
    s.tamper(move |tx| {
        for at in 6..anchor {
            let mut key = row::tagged(VALUE, &logical, 8)?;
            key.extend_from_slice(&(!at).to_be_bytes());
            tx.put_serialized(&key, &Version::plain(None))?;
        }
        Ok(())
    })
    .await;
    let mut command = s.collection(anchor, None, 2);
    let first =
        s.f.submit(ParticipantCommand::CollectVersions(command.clone()))
            .await;
    let ParticipantReply::VersionsCollected {
        rows: 0,
        next,
        vector_after,
        ..
    } = first
    else {
        panic!("{first:?}");
    };
    assert_eq!(next, Some(Key::Int64(1)));
    assert_eq!(
        vector_after,
        Some(CollectionVectorCursor {
            column: PLAIN,
            at: u64::MAX
        })
    );
    command.after = next;
    command.vector_after = vector_after;
    assert_eq!(
        s.f.submit(ParticipantCommand::CollectVersions(command))
            .await,
        collected(1, 0, 0, None)
    );
    assert_eq!(s.count(VECTOR).await, 2);
}

#[tokio::test]
async fn vs16_collection_resumes_vectors_on_the_exact_head_only() {
    let mut s = S::new().await;
    put(&mut s, 2, 10, None, Some(1)).await;
    put(&mut s, 2, 11, Some(10), Some(2)).await;
    let vector_after = Some(CollectionVectorCursor {
        column: PLAIN,
        at: u64::MAX,
    });
    for (key, expected) in [(2, collected(1, 0, 0, None)), (1, collected(1, 1, 1, None))] {
        let mut command = s.collection(11, Some(Key::Int64(key)), 1);
        command.vector_after = vector_after;
        assert_eq!(
            s.f.submit(ParticipantCommand::CollectVersions(command))
                .await,
            expected
        );
    }
}

#[tokio::test]
async fn vs16_collection_wide_bookmark_excludes_reclaimed_heads() {
    let mut s = S::new().await;
    put(&mut s, 1, 10, None, None).await;
    let delete = s.write(1, Some(10), None, Vec::new());
    assert_eq!(s.direct(11, delete).await, applied(11));
    let mut write = s.write(2, None, Some(serde_json::json!({"id": 2})), Vec::new());
    write.key = MvccKey::Row {
        table_id: s.f.table,
        primary_key: Key::Utf8("z".repeat(61 << 10)),
    };
    assert_eq!(s.direct(12, write).await, applied(12));
    assert!(matches!(
        s.collect(12, None, 1).await,
        ParticipantReply::VersionsCollectedWide {
            rows: 1,
            advance: 0,
            versions: 2,
            ..
        }
    ));
}

#[tokio::test]
async fn vs16_collection_recovers_a_raced_cut_after_restart_and_snapshot_install() {
    let fs = FaultFs::new();
    let mut s = S::on(Some(&fs)).await;
    put(&mut s, 1, 10, None, Some(1)).await;
    s.collect(10, None, 1).await;
    let mut command = s.collection(20, None, 1);
    command.through = s.last();
    put(&mut s, 1, 12, Some(10), Some(2)).await;
    put(&mut s, 1, 15, Some(12), Some(3)).await;
    let command = ParticipantCommand::CollectVersions(command);

    let mut copy = s.f.replica_of_inactive().await;
    let snapshot = s.f.machine().store().export_snapshot(BUDGET).await.unwrap();
    copy.machine.store().install_snapshot(snapshot, BUDGET).await.unwrap();
    copy.index = s.f.replica.index;

    let Fixture { replica, pool, pool_identity, group, dir, .. } = s.f;
    let index = replica.index;
    drop((replica, pool));
    let shared = shared();
    let pool = open_on(&dir, &fs.crash(), &pool_identity, &shared);
    let mut restarted = Replica {
        machine: ParticipantMachine::new(pool.group(group).await.unwrap()).unwrap(),
        shared,
        index,
    };
    let reply = restarted.submit(command.clone()).await;
    assert!(matches!(
        reply,
        ParticipantReply::VersionsCollected { lowered_to: Some(cut), versions: 1, .. }
            if cut == ts(12)
    ));
    assert_eq!(copy.submit(command).await, reply);
    assert_eq!(copy.dump().await, restarted.dump().await);
}

/// Review proof (rv-gc H2): when a pin holds the first version, all
/// vectors newer than the anchor are still referenced by their own versions.
#[tokio::test]
async fn vs16_collection_retained_history_timings() {
    for n in [1000u64, 2000, 4000, 8000] {
        let mut s = S::new().await;
        let mut expected = None;
        for i in 0..n {
            let at = 10 + i;
            put(&mut s, 1, at, expected, Some((i % 100) as u8)).await;
            expected = Some(at);
        }
        let started = nabedra_rt::time::now();
        assert_eq!(s.collect(10, None, 1).await, collected(1, 0, 0, None));
        eprintln!(
            "retained_versions={n} one_page_apply={:?}",
            nabedra_rt::time::elapsed(started)
        );
    }
}

#[tokio::test]
async fn vs16_collection_caps_reads_even_when_one_row_has_thousands_of_obsolete_versions() {
    let mut s = S::new().await;
    let mut expected = None;
    for at in 10..3010 {
        put(&mut s, 1, at, expected, Some((at % 100) as u8)).await;
        expected = Some(at);
    }
    let mut command = s.collection(3009, None, 1);
    let probe = command.clone();
    s.f.machine()
        .store()
        .read(BUDGET, move |view| {
            let page = row::scan_collection(view, &probe)?;
            assert!(page.has_deletes());
            assert!(page.reads <= row::COLLECT_READS);
            assert_eq!(page.next, Some(Key::Int64(1)));
            view.copy_output(b"")
        })
        .await
        .unwrap();
    let first =
        s.f.submit(ParticipantCommand::CollectVersions(command.clone()))
            .await;
    let ParticipantReply::VersionsCollected {
        versions,
        vectors,
        next,
        ..
    } = first
    else {
        panic!("{first:?}");
    };
    assert!(
        versions + vectors < 2048,
        "one native read per deleted key: versions={versions}, vectors={vectors}"
    );
    assert_eq!(next, Some(Key::Int64(1)));
    command.after = next;
    let mut finished = false;
    for _ in 0..4 {
        let ParticipantReply::VersionsCollected {
            next, vector_after, ..
        } =
            s.f.submit(ParticipantCommand::CollectVersions(command.clone()))
                .await
        else {
            panic!("unreadable collection continuation");
        };
        command.after = next;
        command.vector_after = vector_after;
        if command.after.is_none() {
            finished = true;
            break;
        }
    }
    assert!(finished);
    assert_eq!(s.count(VALUE).await, 1);
    assert_eq!(s.count(VECTOR).await, 1);
}

#[tokio::test]
async fn vs16_collection_removes_a_deleted_row_only_below_the_cut() {
    let mut s = S::new().await;
    put(&mut s, 1, 10, None, Some(1)).await;
    let delete = s.write(1, Some(10), None, Vec::new());
    assert_eq!(s.direct(11, delete).await, applied(11));

    assert_eq!(s.collect(11, None, 1).await, collected(1, 1, 1, None));
    assert_eq!(s.count(HEAD).await, 1);
    assert_eq!(s.count(VALUE).await, 1);
    assert_eq!(s.at(1, 11).await.version, Some(11));

    let stage = vec![s.put_row(
        1,
        Some(11),
        serde_json::json!({"id": 1}),
        vec![s.set(PLAIN, s.dense(2))],
    )];
    let plan = s.f.queued_plan(16, &stage);
    assert!(matches!(
        s.f.prepare(&plan, stage).await,
        ParticipantReply::PreparedPage { .. }
    ));
    assert_eq!(s.collect(12, None, 1).await, collected(1, 0, 0, None));
    assert_eq!(s.count(HEAD).await, 1);
    // Abort the only remaining reference to the tombstone.
    s.abort(&plan).await;

    assert_eq!(s.collect(12, None, 1).await, collected(1, 1, 0, None));
    assert_eq!(s.count(HEAD).await, 0);
    assert_eq!(s.count(VALUE).await, 0);
    assert_eq!(s.count(VECTOR).await, 0);
    assert_eq!(s.at(1, 12).await.version, None);
    put(&mut s, 1, 17, None, Some(3)).await;
}

#[tokio::test]
async fn vs16_collection_conflicts_with_an_expected_version_of_a_reclaimed_delete() {
    let mut s = S::new().await;
    put(&mut s, 1, 10, None, Some(1)).await;
    let delete = s.write(1, Some(10), None, Vec::new());
    assert_eq!(s.direct(11, delete).await, applied(11));
    let tombstone = s.at(1, 11).await.version;
    assert_eq!(tombstone, Some(11));
    s.collect(12, None, 1).await;

    let stale = s.write(1, tombstone, Some(serde_json::json!({"id": 1})), Vec::new());
    assert_eq!(s.direct(13, stale).await, rejected(Fault::Conflict));
    assert_eq!(s.at(1, 13).await.version, None);
    put(&mut s, 1, 14, None, Some(2)).await;
}

#[tokio::test]
async fn vs16_collection_keeps_a_head_and_vector_reinserted_above_the_cut() {
    let mut s = S::new().await;
    put(&mut s, 1, 10, None, Some(1)).await;
    let delete = s.write(1, Some(10), None, Vec::new());
    assert_eq!(s.direct(11, delete).await, applied(11));
    put(&mut s, 1, 13, Some(11), Some(2)).await;

    assert_eq!(s.collect(12, None, 1).await, collected(1, 1, 1, None));
    assert_eq!(s.count(HEAD).await, 1);
    assert_eq!(s.count(VECTOR).await, 1);
    assert_eq!(s.at(1, 12).await.version, Some(11));
    let newest = s.get(1).await;
    assert_eq!(newest.version, Some(13));
    assert_eq!(newest.vectors[&PLAIN], (13, vec![2; 8]));
}

#[tokio::test]
async fn vs16_collection_resumes_a_shifted_wide_bookmark() {
    let mut s = S::new().await;
    put(&mut s, 1, 10, None, None).await;
    let wide = Key::Utf8("z".repeat(70 << 10));
    for (at, expected) in [(11, None), (12, Some(11))] {
        let mut write = s.write(
            2,
            expected,
            Some(serde_json::json!({"id": 2})),
            vec![s.set(PLAIN, s.dense(at as u8))],
        );
        write.key = MvccKey::Row {
            table_id: s.f.table,
            primary_key: wide.clone(),
        };
        assert_eq!(s.direct(at, write).await, applied(at));
    }
    let ParticipantReply::VersionsCollectedWide {
        digest, advance, ..
    } = s.collect(12, None, 1).await
    else {
        panic!("expected a wide bookmark");
    };
    // This new head shifts the ordinal before the bookmark. Continue from
    // the conservative key in the new view and reach the wide row this sweep.
    put(&mut s, 0, 13, None, None).await;
    let table = s.f.table;
    let raw =
        s.f.machine()
            .store()
            .read(BUDGET, move |view| {
                let resumed = row::wide_cursor(view, table, None, advance, digest)?;
                view.encode(&resumed)
            })
            .await
            .unwrap();
    let resumed: Option<(Key, bool)> = serde_json::from_slice(raw.as_slice()).unwrap();
    assert_eq!(resumed, Some((Key::Int64(1), false)));
    assert!(matches!(
        s.collect(12, resumed.map(|(key, _)| key), 1).await,
        ParticipantReply::VersionsCollectedWide { .. }
    ));
    assert_eq!(s.collect(12, Some(wide), 1).await, collected(1, 1, 1, None));
}
