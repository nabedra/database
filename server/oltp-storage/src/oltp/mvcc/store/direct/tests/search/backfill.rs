use super::*;
use crate::oltp::mvcc::store::{
    backfill::{Backfill, BackfillTarget, HEADS_PER_PAGE},
    embed::{EMBED_ATTEMPTS, LEASE_REPLY_BYTES, LEASE_REPLY_ENVELOPE, LEASE_REPLY_LIMIT_REASON},
    row::{Version, logical_key, put_version, tagged},
};

fn row(key: i64, body: &str) -> serde_json::Value {
    serde_json::json!({"id": key, "body": body})
}

impl S {
    pub(super) fn page(&self, at: u64) -> Backfill {
        BackfillTarget {
            authority: self.f.authority,
            table_id: self.f.table,
            routing_epoch: 1,
            schema_epoch: self.epoch,
            search_epoch: self.search_epoch,
            column: EMBEDDED,
        }
        .at(ts(at))
    }

    pub(super) async fn backfill(&mut self, page: Backfill) -> SearchReply {
        search_reply(self.f.submit(ParticipantCommand::Backfill(page)).await)
    }

    async fn add_embedding(&mut self) {
        assert!(matches!(
            self.fence(vec![embedded(EMBEDDED)]).await,
            SearchReply::Fenced { .. }
        ));
    }
}

#[tokio::test]
async fn vs14_backfill_probes_report_only_unfinished_embedded_incarnations() {
    let mut s = S::new().await;
    let other = EMBEDDED + 3;
    let mut installed = columns();
    installed.push(embedded(other));
    assert!(matches!(
        s.fence(installed).await,
        SearchReply::Fenced { .. }
    ));
    for (expected, finish) in [
        (vec![EMBEDDED, other], Some(EMBEDDED)),
        (vec![other], Some(other)),
        (vec![], None),
    ] {
        let probe = fence::probe(&s);
        let SearchReply::Schema(probe) = search_reply(s.f.submit(probe).await) else {
            panic!("expected the installed fence and its backfill state");
        };
        assert_eq!(probe.unfinished_backfill, expected);
        let handle = ParticipantHandle::new(s.f.machine().clone(), Arc::new(read_paths::ReadOnly));
        let target = handle.backfill_target().await.unwrap();
        if let Some(finish) = finish {
            let target = target.unwrap();
            assert_eq!(target.column, finish);
            assert_eq!(target.table_id, s.f.table);
            assert_eq!(target.authority, s.f.authority);
            assert_eq!(target.schema_epoch, s.epoch);
            assert_eq!(target.search_epoch, s.search_epoch);
            assert_eq!(target.routing_epoch, 1);
            assert_eq!(
                s.backfill(target.at(ts(10))).await,
                SearchReply::Backfilled { complete: true }
            );
        } else {
            assert!(target.is_none());
        }
    }
}

#[tokio::test]
async fn vs14_backfill_scheduling_checks_metadata_and_each_admission_gate() {
    let mut s = S::new().await;
    let handle = ParticipantHandle::new(s.f.machine().clone(), Arc::new(read_paths::ReadOnly));
    let raw =
        s.f.machine()
            .store()
            .read(BUDGET, |view| {
                let raw = view.pinned(CONFIG)?.unwrap();
                view.copy_output(&raw)
            })
            .await
            .unwrap();
    let raw = raw.as_slice().to_vec();
    let original = serde_json::from_slice::<Config>(&raw).unwrap();
    for len in [METADATA_BYTES, METADATA_BYTES + 1] {
        let mut padded = raw.clone();
        padded.resize(len, b' ');
        s.tamper(move |tx| tx.put(CONFIG, &padded)).await;
        let target = handle.backfill_target().await;
        if len == METADATA_BYTES {
            assert_eq!(target.unwrap().unwrap().column, EMBEDDED);
        } else {
            assert!(target.is_err());
        }
    }
    for pause in [false, true] {
        let mut config = original.clone();
        if pause {
            config.direct_pause = Some(Uuid::nil());
        } else {
            config.direct_schema.as_mut().unwrap().lifecycle = None;
        }
        s.tamper(move |tx| tx.put_serialized(CONFIG, &config)).await;
        assert!(handle.backfill_target().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn vs14_backfill_accepts_heads_at_the_metadata_limit() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    assert_eq!(
        s.direct(10, s.write(1, None, Some(row(1, "old")), Vec::new()))
            .await,
        applied(10)
    );
    s.add_embedding().await;
    let logical = logical_key(&s.f.key(1)).unwrap();
    for len in [METADATA_BYTES + 1, METADATA_BYTES] {
        let key = tagged(HEAD, &logical, 0).unwrap();
        s.tamper(move |tx| {
            let mut raw = tx.pinned(&key)?.unwrap().to_vec();
            raw.resize(len, b' ');
            tx.put(&key, &raw)
        })
        .await;
        let command = OwnedCommand::new_owned(
            ParticipantCommand::Backfill(s.page(20)),
            s.f.shared(),
            ByteClass::Data,
        )
        .unwrap();
        let index = s.f.replica.index;
        let result =
            s.f.machine()
                .apply(
                    ApplyMeta {
                        position: position(index),
                        command_digest: digest(0),
                        membership: None,
                    },
                    command,
                )
                .await;
        if len == METADATA_BYTES {
            let reply = serde_json::from_slice(result.unwrap().as_slice()).unwrap();
            assert_eq!(
                search_reply(reply),
                SearchReply::Backfilled { complete: true }
            );
        } else {
            assert!(result.is_err());
        }
    }
}

const TARGET_BYTES: usize = 512 << 10;

async fn seed_page_rows(s: &mut S, rows: Vec<(MvccKey, Option<usize>)>) {
    s.tamper(move |tx| {
        for (key, cost) in rows {
            let logical = logical_key(&key)?;
            let value = match cost {
                Some(cost) => {
                    let empty = RawValue::from_string(r#"{"body":""}"#.to_owned()).unwrap();
                    let base = logical.len()
                        + serde_json::to_vec(&Version::plain(Some(&empty)))
                            .unwrap()
                            .len();
                    RawValue::from_string(format!(r#"{{"body":"{}"}}"#, "x".repeat(cost - base)))
                        .unwrap()
                }
                None => RawValue::from_string("{}".to_owned()).unwrap(),
            };
            put_version(tx, &logical, ts(10), &Version::plain(Some(&value)))?;
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn vs14_backfill_can_use_the_entire_rewrite_page_budget() {
    let mut s = S::new().await;
    let rows = vec![
        (s.f.key(1), Some(200 << 10)),
        (s.f.key(2), Some(TARGET_BYTES - (200 << 10))),
        (s.f.key(3), None),
    ];
    seed_page_rows(&mut s, rows).await;
    assert_eq!(
        s.backfill(s.page(20)).await,
        SearchReply::Backfilled { complete: true }
    );
    for key in [1, 2] {
        assert_eq!(s.get(key).await.version, Some(20));
    }
    assert_eq!(s.get(3).await.version, Some(10));
}

#[tokio::test]
async fn vs14_backfill_isolates_wide_rows_after_the_first_position() {
    for (first, oversized) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut s = S::on(None).await;
        let table_id = s.f.table;
        let key = |primary_key| MvccKey::Row {
            table_id,
            primary_key,
        };
        let base = logical_key(&key(Key::Utf8(String::new()))).unwrap().len();
        let wide = key(Key::Utf8(
            "a".repeat(TARGET_BYTES - base + usize::from(oversized)),
        ));
        let rows = if first {
            vec![(wide, None), (key(Key::Utf8("z".to_owned())), None)]
        } else {
            vec![(key(Key::Int64(1)), None), (wide, None)]
        };
        seed_page_rows(&mut s, rows).await;
        assert_eq!(
            s.backfill(s.page(20)).await,
            SearchReply::Backfilled {
                complete: !oversized
            },
            "wide row first={first}, oversized={oversized}"
        );
    }
}

#[tokio::test]
async fn vs14_backfill_isolates_a_large_rewrite_on_a_narrow_key() {
    let mut s = S::new().await;
    let rows = vec![(s.f.key(1), Some(TARGET_BYTES + 1)), (s.f.key(2), None)];
    seed_page_rows(&mut s, rows).await;
    assert_eq!(
        s.backfill(s.page(20)).await,
        SearchReply::Backfilled { complete: false }
    );
    assert_eq!(s.get(1).await.version, Some(20));
    assert_eq!(
        s.backfill(s.page(21)).await,
        SearchReply::Backfilled { complete: true }
    );
}

#[tokio::test]
async fn vs14_backfill_terminal_failure_belongs_to_the_target_incarnation() {
    let mut s = S::on(None).await;
    let other = EMBEDDED + 3;
    let mut installed = columns();
    installed.push(embedded(other));
    assert!(matches!(
        s.fence(installed).await,
        SearchReply::Fenced { .. }
    ));
    let logical = logical_key(&s.f.key(1)).unwrap();
    // The limits include both quotes and one byte beyond the source JSON.
    let body = "x".repeat(LEASE_REPLY_BYTES - LEASE_REPLY_ENVELOPE - 2);
    let value = serde_json::value::to_raw_value(&row(1, &body)).unwrap();
    s.tamper(move |tx| put_version(tx, &logical, ts(10), &Version::plain(Some(&value))))
        .await;
    assert_eq!(
        s.backfill(s.page(20)).await,
        SearchReply::Backfilled { complete: true }
    );
    let row = s.get(1).await;
    assert_eq!(row.source, BTreeMap::from([(EMBEDDED, 20)]));
    assert_eq!(row.records.len(), 1);
    assert_eq!(
        row.records[&EMBEDDED].failed.as_deref(),
        Some(LEASE_REPLY_LIMIT_REASON)
    );
}

#[tokio::test]
async fn vec_g07_backfill_reads_the_head_and_preserves_covered_rows() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    for key in 1..=7 {
        let value = if key == 7 {
            serde_json::json!({"id": key, "body": null})
        } else {
            row(key, "old")
        };
        assert_eq!(
            s.direct(10, s.write(key, None, Some(value), vec![])).await,
            applied(10)
        );
    }
    s.add_embedding().await;

    let page = s.page(30);
    // Interleave writes after the job took its binding. Delete, a source
    // change, and an unrelated change must use the apply-time row.
    assert_eq!(
        s.direct(20, s.write(1, Some(10), None, vec![])).await,
        applied(20)
    );
    assert_eq!(
        s.direct(21, s.write(2, Some(10), Some(row(2, "new")), vec![]))
            .await,
        applied(21)
    );
    let modified = serde_json::json!({"id": 3, "body": "old", "extra": 42});
    assert_eq!(
        s.direct(22, s.write(3, Some(10), Some(modified.clone()), vec![]))
            .await,
        applied(22)
    );
    assert_eq!(
        s.direct(23, s.write(4, Some(10), Some(row(4, "vector")), vec![]))
            .await,
        applied(23)
    );
    assert_eq!(
        s.embed(s.set_vector(4, 23, 23, 24)).await,
        SearchReply::Set { commit_ts: ts(24) }
    );
    assert_eq!(
        s.direct(25, s.write(5, Some(10), Some(row(5, "failure")), vec![]))
            .await,
        applied(25)
    );
    for attempt in 0..EMBED_ATTEMPTS {
        s.fail(5, 25, 25, attempt).await;
    }

    let old = [1, 2, 4, 5, 7];
    let mut before = Vec::new();
    for key in &old {
        before.push(s.get(*key).await);
    }
    assert_eq!(
        s.backfill(page).await,
        SearchReply::Backfilled { complete: true }
    );
    for (key, expected) in old.into_iter().zip(before) {
        assert_eq!(s.get(key).await, expected, "head {key}");
    }
    let updated = s.get(3).await;
    assert_eq!(updated.value, Some(modified));
    assert_eq!(updated.source[&EMBEDDED], 30);
    assert_eq!(updated.records[&EMBEDDED], EmbedRecord::fresh(ts(30)));
    assert_eq!(
        s.get(6).await.records[&EMBEDDED],
        EmbedRecord::fresh(ts(30))
    );
    assert_eq!(s.backfill(s.page(31)).await, SearchReply::Obsolete);
}

#[tokio::test]
async fn vec_g07_backfill_does_not_advance_past_an_uncovered_newer_head() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    assert_eq!(
        s.direct(10, s.write(1, None, Some(row(1, "old")), vec![]))
            .await,
        applied(10)
    );
    s.add_embedding().await;
    let stale = s.page(20);
    let modified = serde_json::json!({"id": 1, "body": "old", "extra": 42});
    assert_eq!(
        s.direct(21, s.write(1, Some(10), Some(modified.clone()), vec![]))
            .await,
        applied(21)
    );
    assert_eq!(
        s.backfill(stale).await,
        SearchReply::Rejected(Fault::Conflict)
    );
    assert!(s.get(1).await.records.is_empty());
    assert_eq!(
        s.backfill(s.page(22)).await,
        SearchReply::Backfilled { complete: true }
    );
    let got = s.get(1).await;
    assert_eq!(got.value, Some(modified));
    assert_eq!(got.source[&EMBEDDED], 22);
}

#[tokio::test]
async fn vec_g07_backfill_honors_fences_and_bounds_pages() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    for key in 0..i64::try_from(HEADS_PER_PAGE + 1).unwrap() {
        assert_eq!(
            s.direct(10, s.write(key, None, Some(row(key, "old")), vec![]))
                .await,
            applied(10)
        );
    }
    s.add_embedding().await;
    let first = s.page(20);
    let mut stale = first;
    stale.target.authority.run_id = nabedra_rt::ids::uuid_v4();
    assert_eq!(
        s.backfill(stale).await,
        SearchReply::Rejected(Fault::StaleAuthority)
    );
    for stale in [
        BackfillTarget {
            routing_epoch: 2,
            ..first.target
        },
        BackfillTarget {
            schema_epoch: s.epoch + 1,
            ..first.target
        },
        BackfillTarget {
            search_epoch: s.search_epoch + 1,
            ..first.target
        },
    ] {
        assert_eq!(
            s.backfill(stale.at(ts(20))).await,
            SearchReply::Rejected(Fault::StaleEpoch)
        );
    }
    let wrong_table = BackfillTarget {
        table_id: nabedra_rt::ids::uuid_v4(),
        ..first.target
    };
    assert_eq!(
        s.backfill(wrong_table.at(ts(20))).await,
        SearchReply::Rejected(Fault::InvalidBinding)
    );
    assert!(matches!(s.close(21).await, SearchReply::Closed { .. }));
    assert_eq!(
        s.backfill(first).await,
        SearchReply::Rejected(Fault::Conflict)
    );
    let split_id = nabedra_rt::ids::uuid_v4();
    let pause = |paused| {
        ParticipantCommand::DirectPause(DirectPause {
            authority: s.f.authority,
            split_id,
            paused,
        })
    };
    let pause_on = pause(true);
    let pause_off = pause(false);
    s.f.submit(pause_on).await;
    assert_eq!(
        s.backfill(s.page(22)).await,
        SearchReply::Rejected(Fault::SplitInProgress)
    );
    s.f.submit(pause_off).await;

    assert_eq!(
        s.backfill(s.page(23)).await,
        SearchReply::Backfilled { complete: false }
    );
    assert_eq!(s.get(0).await.source[&EMBEDDED], 23);
    assert!(
        s.get(i64::try_from(HEADS_PER_PAGE).unwrap())
            .await
            .records
            .is_empty()
    );
}

#[tokio::test]
async fn vec_g07_backfill_cannot_cross_a_prepared_write_or_publish_early() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    for key in 1..=3 {
        assert_eq!(
            s.direct(10, s.write(key, None, Some(row(key, "old")), vec![]))
                .await,
            applied(10)
        );
    }
    s.add_embedding().await;
    let ParticipantCommand::SearchFence(mut publish) = s.fence_command(2, vec![embedded(EMBEDDED)])
    else {
        unreachable!()
    };
    publish.serving = vec![EMBEDDED];

    let writes = vec![s.put_row(2, Some(10), row(2, "old"), Vec::new())];
    let plan = s.f.queued_plan(11, &writes);
    let prepared = s.f.prepare(&plan, writes).await;
    assert!(
        matches!(prepared, ParticipantReply::PreparedPage { .. }),
        "{prepared:?}"
    );
    assert_eq!(
        search_reply(
            s.f.submit(ParticipantCommand::SearchFence(publish.clone()))
                .await
        ),
        SearchReply::Rejected(Fault::Incomplete)
    );
    assert_eq!(
        s.backfill(s.page(20)).await,
        SearchReply::Backfilled { complete: false }
    );
    assert_eq!(s.get(1).await.source[&EMBEDDED], 20);
    assert!(s.get(3).await.records.is_empty());
    assert_eq!(
        s.backfill(s.page(21)).await,
        SearchReply::Rejected(Fault::Incomplete)
    );
    s.abort(&plan).await;
    assert_eq!(
        s.backfill(s.page(22)).await,
        SearchReply::Backfilled { complete: true }
    );
    assert_eq!(s.get(2).await.source[&EMBEDDED], 22);
    assert_eq!(s.get(3).await.source[&EMBEDDED], 22);
    let reply = search_reply(s.f.submit(ParticipantCommand::SearchFence(publish)).await);
    let SearchReply::Fenced { epoch, direct } = reply else {
        panic!("completed column did not publish: {reply:?}");
    };
    s.search_epoch = epoch;
    s.epoch = direct.unwrap().epoch;
    assert_eq!(s.backfill(s.page(24)).await, SearchReply::Obsolete);
}

#[tokio::test]
async fn vec_g07_backfill_split_children_revisit_uncovered_rows() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    for key in -20..5 {
        assert_eq!(
            s.direct(10, s.write(key, None, Some(row(key, "old")), vec![]))
                .await,
            applied(10)
        );
    }
    s.add_embedding().await;
    assert_eq!(
        s.backfill(s.page(20)).await,
        SearchReply::Backfilled { complete: false }
    );
    let mut split = copies::freeze(&mut s, 30).await;
    let page = s.page(40);
    assert_eq!(
        s.backfill(page).await,
        SearchReply::Rejected(Fault::SplitInProgress)
    );
    copies::import(&s, &mut split, 64 << 10).await;
    for child in &mut split.children {
        let page = BackfillTarget {
            routing_epoch: 2,
            schema_epoch: 1,
            ..page.target
        };
        let mut complete = false;
        for at in 40..44 {
            let reply = search_reply(
                child
                    .submit(ParticipantCommand::Backfill(page.at(ts(at))))
                    .await,
            );
            let SearchReply::Backfilled { complete: done } = reply else {
                panic!("child could not backfill: {reply:?}");
            };
            if done {
                complete = true;
                break;
            }
        }
        assert!(complete);
    }
    let mut records = BTreeMap::new();
    for child in &split.children {
        for item in child.machine.embed_records(None, 128).await.unwrap() {
            let MvccKey::Row {
                primary_key: Key::Int64(key),
                ..
            } = item.key
            else {
                panic!("expected integer row key");
            };
            assert!(records.insert(key, item.record).is_none());
        }
    }
    assert_eq!(records.len(), 25);
    assert_eq!(records[&-20].id, ts(20));
    assert!(records[&4].id >= ts(40));
}

#[tokio::test]
async fn vec_g07_backfill_resumes_in_a_new_term_after_a_crash() {
    let mut reference = S::plain(Some(&FaultFs::new())).await;
    let rows = i64::try_from(HEADS_PER_PAGE + 1).unwrap();
    let mut log = vec![reference.f.first_fence.clone(), reference.f.activation()];
    for key in 0..rows {
        log.push(ParticipantCommand::Direct(reference.commit(
            10,
            vec![reference.write(key, None, Some(row(key, "old")), vec![])],
        )));
    }
    log.push(reference.fence_command(1, vec![embedded(EMBEDDED)]));
    reference.epoch = 2;
    reference.search_epoch = 1;
    log.push(ParticipantCommand::Backfill(reference.page(20)));

    let fs = FaultFs::new();
    let dir = Dir(std::env::temp_dir().join(format!(
        "search-backfill-restart-{}",
        nabedra_rt::ids::uuid_v4()
    )));
    fs.create_dir_all_durable(&dir.0);
    let pool_identity = PoolIdentity {
        worker_id: nabedra_rt::ids::uuid_v4(),
        pool_id: nabedra_rt::ids::uuid_v4(),
        ..reference.f.pool_identity.clone()
    };
    let group = reference.f.group.clone();
    let resources = shared();
    let pool = open_on(&dir, &fs, &pool_identity, &resources);
    let machine = ParticipantMachine::new(pool.group(group.clone()).await.unwrap()).unwrap();
    let next = log.len() as u64;
    let mut reply = None;
    for (index, command) in log.into_iter().enumerate() {
        reply = Some(apply_at(&machine, &resources, index as u64, command).await);
    }
    assert_eq!(
        search_reply(reply.unwrap()),
        SearchReply::Backfilled { complete: false }
    );
    drop((machine, pool, resources));
    let fs = fs.crash();
    let shared = shared();
    let pool = open_on(&dir, &fs, &pool_identity, &shared);
    let machine = ParticipantMachine::new(pool.group(group).await.unwrap()).unwrap();
    let page = ParticipantCommand::Backfill(reference.page(21));
    let command = OwnedCommand::new_owned(page, &shared, ByteClass::Data).unwrap();
    let reply = machine
        .apply(
            ApplyMeta {
                position: AppliedPosition {
                    term: 2,
                    node_id: 1,
                    index: next,
                },
                command_digest: nabedra_oltp_types::owned::serialized_digest(&command).unwrap(),
                membership: None,
            },
            command,
        )
        .await
        .unwrap();
    assert_eq!(
        search_reply(serde_json::from_slice(reply.as_slice()).unwrap()),
        SearchReply::Backfilled { complete: true },
        "the new leader should only have the final head left to visit",
    );
    let records = machine.embed_records(None, 128).await.unwrap();
    assert_eq!(records.len(), rows as usize);
    assert_eq!(records[0].record, EmbedRecord::fresh(ts(20)));
    assert_eq!(records.last().unwrap().record, EmbedRecord::fresh(ts(21)));
}

#[tokio::test]
async fn vec_g07_backfill_page_bounds_row_bytes_and_leaves_plain_bytes_alone() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    let body = "x".repeat(300 << 10);
    for key in 1..=2 {
        assert_eq!(
            s.direct(10, s.write(key, None, Some(row(key, &body)), vec![]))
                .await,
            applied(10)
        );
    }
    assert_eq!(
        s.backfill(s.page(20)).await,
        SearchReply::Rejected(Fault::DirectInactive)
    );
    assert_eq!(s.get(1).await.version, Some(10));
    assert!(
        s.f.machine()
            .embed_records(None, 8)
            .await
            .unwrap()
            .is_empty()
    );

    assert!(matches!(
        s.fence(vec![
            column(PLAIN, VectorKind::Dense, 2),
            embedded(EMBEDDED)
        ])
        .await,
        SearchReply::Fenced { .. }
    ));
    let page = s.page(20);
    assert_eq!(
        s.backfill(
            BackfillTarget {
                column: PLAIN,
                ..page.target
            }
            .at(ts(20))
        )
        .await,
        SearchReply::Obsolete
    );
    assert_eq!(
        s.backfill(page).await,
        SearchReply::Backfilled { complete: false }
    );
    assert_eq!(s.get(1).await.source[&EMBEDDED], 20);
    assert!(s.get(2).await.records.is_empty());
    assert_eq!(
        s.backfill(s.page(21)).await,
        SearchReply::Backfilled { complete: true }
    );
    assert_eq!(s.get(2).await.source[&EMBEDDED], 21);
}

#[tokio::test]
async fn vec_g07_backfill_readd_cannot_reuse_a_completed_incarnation() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    assert_eq!(
        s.direct(10, s.write(1, None, Some(row(1, "old")), vec![]))
            .await,
        applied(10)
    );
    s.add_embedding().await;
    let old_job = s.page(20);
    assert_eq!(
        s.backfill(old_job).await,
        SearchReply::Backfilled { complete: true }
    );

    assert!(matches!(
        s.fence(Vec::new()).await,
        SearchReply::Fenced { .. }
    ));
    let new_id = EMBEDDED + 1;
    assert!(matches!(
        s.fence(vec![embedded(new_id)]).await,
        SearchReply::Fenced { .. }
    ));
    assert_eq!(
        s.backfill(old_job).await,
        SearchReply::Rejected(Fault::StaleEpoch)
    );
    let current = s.page(21);
    assert_eq!(s.backfill(current).await, SearchReply::Obsolete);
    assert_eq!(
        s.backfill(
            BackfillTarget {
                column: new_id,
                ..current.target
            }
            .at(ts(21))
        )
        .await,
        SearchReply::Backfilled { complete: true }
    );
    let head = s.get(1).await;
    assert_eq!(head.source, BTreeMap::from([(new_id, 21)]));
    assert_eq!(
        head.records,
        BTreeMap::from([(new_id, EmbedRecord::fresh(ts(21)))])
    );
}

#[tokio::test]
async fn vec_g07_backfill_seeds_a_wide_key_written_before_search() {
    let mut s = S::plain(None).await;
    let write = |key: String| PreparedWrite {
        key: MvccKey::Row {
            table_id: s.f.table,
            primary_key: Key::Utf8(key.clone()),
        },
        change: Change::Put(s.f.json(serde_json::json!({"id": key, "body": "old"}))),
        ..s.f.queued_put(1, None, serde_json::Value::Null)
    };
    let writes = vec![write("k".repeat(6 << 20)), write("z".to_owned())];
    let plan = s.f.queued_plan(9, &writes);
    let prepared = s.f.prepare(&plan, writes).await;
    assert!(
        matches!(prepared, ParticipantReply::PreparedPage { .. }),
        "{prepared:?}"
    );
    s.f.seal_and_resolve(&plan, 10).await;

    s.add_embedding().await;
    assert_eq!(
        s.backfill(s.page(20)).await,
        SearchReply::Backfilled { complete: false }
    );
    assert_eq!(
        s.backfill(s.page(21)).await,
        SearchReply::Backfilled { complete: true }
    );
    let first = s.f.machine().embed_records(None, 2).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].record.source_version, ts(20));
    assert_eq!(first[0].record.failed.as_deref(), Some("row exceeds its read budget"));
    let after = Some((first[0].key.clone(), EMBEDDED));
    let next = s.f.machine().embed_records(after, 2).await.unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].record, EmbedRecord::fresh(ts(21)));
}

// rv-eb proof: a committed Backfill page whose single rewrite exceeds
// APPLY_BUDGET fails at apply on every voter. hosted.rs retries the apply and
// then fails the group's Raft storage, so the entry halts the range. The
// queued path accepts the 10 MiB key; the rewrite needs about five copies of
// it. With keys bounded by the 8 MiB request body (and two dropped columns'
// records) the same test passes, so this is a missing apply-side bound, not a
// client-reachable bug today. Fails at the first backfill page.
#[tokio::test]
async fn rv_eb_wide_key_rewrite_must_fit_the_apply_budget() {
    let mut s = S::plain(None).await;
    let write = PreparedWrite {
        key: MvccKey::Row {
            table_id: s.f.table,
            primary_key: Key::Utf8("k".repeat(10 << 20)),
        },
        change: Change::Put(s.f.json(serde_json::json!({"id": 0, "body": "old"}))),
        ..s.f.queued_put(1, None, serde_json::Value::Null)
    };
    let writes = vec![write];
    let plan = s.f.queued_plan(9, &writes);
    let prepared = s.f.prepare(&plan, writes).await;
    assert!(
        matches!(prepared, ParticipantReply::PreparedPage { .. }),
        "{prepared:?}"
    );
    s.f.seal_and_resolve(&plan, 10).await;

    let (a, b, c) = (EMBEDDED, EMBEDDED + 1, EMBEDDED + 2);
    assert!(matches!(
        s.fence(vec![embedded(a), embedded(b)]).await,
        SearchReply::Fenced { .. }
    ));
    for (column, at) in [(a, 20), (b, 21)] {
        let page = BackfillTarget { column, ..s.page(at).target }.at(ts(at));
        assert_eq!(s.backfill(page).await, SearchReply::Backfilled { complete: true });
    }
    assert!(matches!(s.fence(Vec::new()).await, SearchReply::Fenced { .. }));
    assert!(matches!(s.fence(vec![embedded(c)]).await, SearchReply::Fenced { .. }));

    let page = BackfillTarget { column: c, ..s.page(30).target }.at(ts(30));
    let command = OwnedCommand::new_owned(
        ParticipantCommand::Backfill(page),
        s.f.shared(),
        ByteClass::Data,
    )
    .unwrap();
    let index = s.f.replica.index;
    let digest = nabedra_oltp_types::owned::serialized_digest(&command).unwrap();
    let result = s
        .f
        .machine()
        .apply(
            ApplyMeta {
                position: AppliedPosition {
                    term: 1,
                    node_id: 1,
                    index,
                },
                command_digest: digest,
                membership: None,
            },
            command,
        )
        .await;
    assert!(
        result.is_ok(),
        "a committed backfill page failed to apply: {:?}",
        result.err()
    );
}

#[tokio::test]
async fn vec_g07_backfill_fails_unleasable_sources_and_reaches_later_rows() {
    let mut s = S::plain(None).await;
    for (key, value) in [
        (1, row(1, &"x".repeat(2 << 20))),
        (2, serde_json::json!({"id": 2, "body": "small", "padding": "x".repeat(4 << 20)})),
        (3, row(3, "small")),
    ] {
        let writes = vec![PreparedWrite {
            change: Change::Put(s.f.json(value)),
            ..s.f.queued_put(key, None, serde_json::Value::Null)
        }];
        let plan = s.f.queued_plan(9, &writes);
        assert!(matches!(s.f.prepare(&plan, writes).await, ParticipantReply::PreparedPage { .. }));
        s.f.seal_and_resolve(&plan, 10).await;
    }
    s.add_embedding().await;
    for (at, complete) in [(20, false), (21, false), (22, true)] {
        assert_eq!(s.backfill(s.page(at)).await, SearchReply::Backfilled { complete });
    }
    let records = s.f.machine().embed_records(None, 8).await.unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(
        records[0].record.failed.as_deref(),
        Some("embedding source exceeds the lease reply budget")
    );
    assert_eq!(records[1].record.failed.as_deref(), Some("row exceeds its read budget"));
    assert_eq!(records[2].record, EmbedRecord::fresh(ts(22)));
    assert_eq!(
        s.embed(s.set_vector(3, 22, 22, 23)).await,
        SearchReply::Set { commit_ts: ts(23) }
    );
}

#[tokio::test]
async fn vec_g07_backfill_fails_over_budget_rewrites_and_reaches_later_rows() {
    let mut s = S::plain(None).await;
    let wide = MvccKey::Row {
        table_id: s.f.table,
        primary_key: Key::Utf8("k".repeat(10 << 20)),
    };
    let later = MvccKey::Row {
        table_id: s.f.table,
        primary_key: Key::Utf8("z".to_owned()),
    };
    let writes = [&wide, &later].into_iter().map(|key| PreparedWrite {
        key: key.clone(),
        ..s.f.queued_put(1, None, serde_json::json!({"body": "small"}))
    }).collect::<Vec<_>>();
    let plan = s.f.queued_plan(9, &writes);
    assert!(matches!(s.f.prepare(&plan, writes).await, ParticipantReply::PreparedPage { .. }));
    s.f.seal_and_resolve(&plan, 10).await;
    s.add_embedding().await;

    assert_eq!(s.backfill(s.page(20)).await, SearchReply::Backfilled { complete: false });
    assert_eq!(s.backfill(s.page(21)).await, SearchReply::Backfilled { complete: true });
    let records = s.f.machine().embed_records(None, 8).await.unwrap();
    let failure = &records[0];
    assert_eq!(failure.key, wide);
    assert_eq!(failure.record.source_version, ts(10));
    assert_eq!(
        failure.record.failed.as_deref(),
        Some("embedding backfill rewrite exceeds the apply budget")
    );
    let records = s.f.machine().embed_records(Some((wide, EMBEDDED)), 8).await.unwrap();
    assert_eq!(records[0].key, later);
    assert_eq!(records[0].record, EmbedRecord::fresh(ts(21)));
}

#[tokio::test]
async fn vec_g07_backfill_freeze_must_cover_the_rewrite_timestamp() {
    let mut s = S::plain(None).await;
    assert_eq!(s.direct(10, s.write(1, None, Some(row(1, "old")), vec![])).await, applied(10));
    s.add_embedding().await;
    assert_eq!(s.backfill(s.page(30)).await, SearchReply::Backfilled { complete: true });

    let freeze = ParticipantCommand::SplitFreeze {
        authority: s.f.authority,
        children: Box::new(split_bindings(&s.f, nabedra_rt::ids::uuid_v4(), 29)),
    };
    assert_eq!(s.f.submit(freeze).await, ParticipantReply::Rejected(Fault::DirectCommitAboveCut));
    let mut split = copies::freeze(&mut s, 30).await;
    copies::import(&s, &mut split, 64 << 10).await;
    let source = split.children[0].machine.embed_records(None, 8).await.unwrap();
    assert_eq!(source.len(), 1);
    assert_eq!(source[0].record, EmbedRecord::fresh(ts(30)));
}

#[tokio::test]
async fn vec_g07_backfill_emits_the_feed_row_and_lowers_a_stale_collection_cut() {
    use crate::oltp::mvcc::store::feed::{ChangePage, RowChange};

    let mut s = S::plain(None).await;
    assert_eq!(s.direct(10, s.write(1, None, Some(row(1, "old")), vec![])).await, applied(10));
    s.add_embedding().await;
    let mut collect = s.collection(50, None, 1);
    collect.through = s.last();

    assert_eq!(s.backfill(s.page(30)).await, SearchReply::Backfilled { complete: true });
    let feed = s.f.machine().change_page(collect.through, 8, 64 << 10).await.unwrap();
    match feed.payload().unwrap() {
        ChangePage::Changes { entries, .. } => {
            assert_eq!(entries.len(), 1);
            assert!(matches!(&entries[0].changes[..], [RowChange::Row {
                key, commit_ts, row: Some(row),
            }] if *key == s.f.key(1) && *commit_ts == ts(30)
                && row.search.as_ref().and_then(|image| image.source.get(EMBEDDED)) == Some(ts(30))));
        }
        other => panic!("backfill change missing: {other:?}"),
    }
    assert!(matches!(
        s.f.submit(ParticipantCommand::CollectVersions(collect)).await,
        ParticipantReply::VersionsCollected { lowered_to: Some(cut), .. } if cut == ts(30)
    ));
}
