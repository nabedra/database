use super::*;
use crate::oltp::{
    backup::{
        history::{GroupImageScope, HistoryReader, HistoryScope, HistoryWriter},
        restore::{OfflineRestoreTarget, RestorePlanValidator, VerifiedRestorePlan},
    },
    pool::GroupStore,
};
use nabedra_oltp_types::{
    authority::{ArchiveClosureStatement, BackupOwnerRef, identity_inventory_seed},
    owned::serialized_digest,
    types::StoragePin,
};

fn verified_restore_plan(s: &S, cut: CommitTs) -> VerifiedRestorePlan {
    let identity = &s.f.group;
    let scope = HistoryScope {
        format_version: 1,
        archive_id: Uuid::from_u128(1),
        logical_cluster: identity.cluster_id,
        database: identity.database.clone(),
        control_group: Uuid::from_u128(2),
        timestamp_group: Uuid::from_u128(3),
        catalog_group: s.f.catalog_group_id,
        initial_status_group: Uuid::from_u128(4),
        status_partitions: Vec::new(),
        base_exclusive: None,
        cut,
        maximum_timestamp: cut,
        previous_segment: None,
    };
    let position = position(1);
    let status = GroupIdentity {
        group_id: scope.initial_status_group,
        kind: GroupKind::Status { bucket: 0 },
        ..identity.clone()
    };
    let closure = ArchiveClosureStatement {
        timestamps: GroupIdentity {
            group_id: scope.timestamp_group,
            kind: GroupKind::Timestamps,
            ..identity.clone()
        },
        identity_count: Some(0),
        identity_root: Some(identity_inventory_seed(&status, position).unwrap()),
        status,
        authority: s.f.authority,
        owner: BackupOwnerRef {
            backup_id: scope.archive_id,
            attempt: 1,
        },
        pin: StoragePin {
            pin_id: Uuid::from_u128(5),
            read_ts: cut,
            allocator_epoch: 1,
        },
        archive_id: scope.archive_id,
        base_exclusive: None,
        status_applied_at: position,
        committed_count: 0,
        decision_root: serialized_digest(&b"nabedra/archive-decisions/v1".as_slice()).unwrap(),
        allocation_count: 0,
        allocation_root: digest(6),
        point_history: None,
    };
    let shared = s.f.shared();
    let mut writer = HistoryWriter::new(|_, _, _| Ok(None), Vec::new()).unwrap();
    writer.write(&HistoryFrame::Scope(scope), shared).unwrap();
    writer
        .write(&HistoryFrame::StatusClosure(closure), shared)
        .unwrap();
    let (bytes, _) = writer.finish(shared).unwrap();
    let mut reader = HistoryReader::new(|_, _, _| Ok(None), bytes.as_slice()).unwrap();
    while reader.next(shared).unwrap().is_some() {}
    let mut plan = RestorePlanValidator::new(cut);
    plan.include(&reader.verified().unwrap()).unwrap();
    plan.finish().unwrap()
}

fn owned(shared: &WorkerSharedResources, image: CommittedImage) -> OwnedImage {
    let frame =
        OwnedCommand::new_owned(HistoryFrame::Image(image), shared, ByteClass::Data).unwrap();
    OwnedImage::from_base(frame, shared).unwrap()
}

fn restore_schema() -> SearchSchema {
    SearchSchema {
        epoch: 1,
        high: MULTI,
        columns: columns(),
        serving: Vec::new(),
        text: Vec::new(),
        names: Vec::new(),
    }
}

async fn open_offline_target(
    s: &S,
    cut: CommitTs,
) -> (Dir, Arc<OfflineRestoreTarget>, GroupStore, Replica) {
    let dir =
        Dir(std::env::temp_dir().join(format!("offline-restore-{}", nabedra_rt::ids::uuid_v4())));
    std::fs::create_dir(&dir.0).unwrap();
    let target =
        Arc::new(OfflineRestoreTarget::claim(&dir.0, &verified_restore_plan(s, cut)).unwrap());
    let identity = target.statement().target_pool.clone();
    let target_shared = shared();
    let pool = OltpPool::open_development(
        target.stage().join("pool"),
        identity.clone(),
        target_shared.clone(),
    )
    .unwrap();
    let store = pool
        .group(GroupIdentity {
            cluster_id: identity.cluster_id,
            ..s.f.group.clone()
        })
        .await
        .unwrap();
    let restored = Replica {
        machine: ParticipantMachine::new(store.clone()).unwrap(),
        shared: target_shared,
        index: 0,
    };
    (dir, target, store, restored)
}

#[tokio::test]
async fn vs16_offline_restore_binds_its_schema_cut_and_replayed_images() {
    let mut s = S::new().await;
    let first = s.write(
        1,
        None,
        Some(row(1, "first")),
        vec![s.set(PLAIN, s.dense(1))],
    );
    assert_eq!(s.direct(10, first).await, applied(10));
    let at_cut = s.write(2, None, Some(row(2, "cut")), Vec::new());
    assert_eq!(s.direct(20, at_cut).await, applied(20));
    let later = s.write(3, None, Some(row(3, "later")), Vec::new());
    assert_eq!(s.direct(21, later).await, applied(21));
    let source = images(&s, 21).await;
    let image_of = |key| {
        source
            .iter()
            .find(|image| image.key == s.f.key(key))
            .unwrap()
            .clone()
    };
    let first = image_of(1);
    let schema = restore_schema();
    let cut = ts(20);
    let scope = GroupImageScope {
        group: s.f.group.clone(),
        schema_epoch: 1,
        routing_epoch: 1,
        span: full_span(),
    };

    let (_dir, target, store, mut restored) = open_offline_target(&s, cut).await;
    let target_shared = restored.shared.clone();
    for _ in 0..2 {
        restore::install_search_schema(
            &store,
            target.clone(),
            scope.clone(),
            Some(scope.clone()),
            schema.clone(),
        )
        .await
        .unwrap();
    }
    let before = restored.dump().await;
    assert!(before.iter().any(|(key, _)| key == restore::RESTORE_SEARCH));

    let conflicting_schema = SearchSchema {
        epoch: 2,
        ..schema.clone()
    };
    let error = restore::install_search_schema(
        &store,
        target.clone(),
        scope.clone(),
        Some(scope.clone()),
        conflicting_schema,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::ValidationError);
    assert_eq!(restored.dump().await, before);

    let import = |images: Vec<CommittedImage>| {
        restore::install_images(
            &store,
            target.clone(),
            scope.clone(),
            Some(scope.clone()),
            images
                .into_iter()
                .map(|image| owned(&target_shared, image))
                .collect(),
        )
    };
    import(vec![image_of(3), first.clone(), image_of(2)])
        .await
        .unwrap();
    let installed = restored.dump().await;
    assert_eq!(count_tag(&installed, VALUE), 2);
    import(vec![first.clone()]).await.unwrap();
    assert_eq!(
        restored.dump().await,
        installed,
        "exact replays are idempotent"
    );

    let conflicting_value = CommittedImage {
        value: Some(s.f.json(row(1, "changed"))),
        ..first.clone()
    };
    let mut conflicting_source = first;
    let search = conflicting_source.search.as_mut().unwrap();
    assert_eq!(search.source.get(EMBEDDED), Some(ts(10)));
    search.source.0.insert(EMBEDDED, ts(9));
    for conflict in [conflicting_value, conflicting_source] {
        assert!(import(vec![conflict]).await.is_err());
        assert_eq!(
            restored.dump().await,
            installed,
            "conflicting replay must be atomic"
        );
    }

    assert!(matches!(
        restored.submit(s.f.fence(1, 1, full_span())).await,
        ParticipantReply::Fenced(_)
    ));
    assert!(matches!(
        restored.submit(s.f.activation()).await,
        ParticipantReply::DirectSchema(_)
    ));
    let fence = s.fence_from(0, 7, columns());
    assert!(matches!(
        search_reply(restored.submit(fence).await),
        SearchReply::Fenced { .. }
    ));
    assert_eq!(
        got(&restored.machine, s.f.key(1), 20)
            .await
            .unwrap()
            .vectors[&PLAIN]
            .1,
        [1; 8]
    );
    assert_eq!(
        got(&restored.machine, s.f.key(2), 20)
            .await
            .unwrap()
            .version,
        Some(20)
    );
    assert_eq!(
        got(&restored.machine, s.f.key(3), 21)
            .await
            .unwrap()
            .version,
        None
    );
}

#[tokio::test]
async fn vs16_offline_restore_rejects_conflicting_vector_images_in_one_batch() {
    let mut s = S::new().await;
    let plain = s.write(1, None, Some(serde_json::json!({"id": 1})), Vec::new());
    assert_eq!(s.direct(10, plain).await, applied(10));
    for (key, at) in [(2, 20), (3, 30), (4, 31)] {
        let write = s.write(
            key,
            None,
            Some(row(key, "body")),
            vec![
                s.set(PLAIN, s.dense(1)),
                s.set(MULTI, s.value(VectorKind::Multi, &[2; 8])),
            ],
        );
        assert_eq!(s.direct(at, write).await, applied(at));
    }
    let source = images(&s, 31).await;
    let image_of = |key| {
        source
            .iter()
            .find(|image| image.key == s.f.key(key))
            .unwrap()
            .clone()
    };
    let (other, prior, fresh, future) = (image_of(1), image_of(2), image_of(3), image_of(4));
    let scope = GroupImageScope {
        group: s.f.group.clone(),
        schema_epoch: 1,
        routing_epoch: 1,
        span: full_span(),
    };
    let (_dir, target, store, restored) = open_offline_target(&s, ts(30)).await;
    let schema = restore_schema();
    restore::install_search_schema(
        &store,
        target.clone(),
        scope.clone(),
        Some(scope.clone()),
        schema.clone(),
    )
    .await
    .unwrap();

    let import = |images: Vec<CommittedImage>| {
        restore::install_images(
            &store,
            target.clone(),
            scope.clone(),
            Some(scope.clone()),
            images
                .into_iter()
                .map(|image| owned(&restored.shared, image))
                .collect(),
        )
    };
    let conflicts = |image: &CommittedImage| {
        let mut bytes = image.clone();
        bytes.search.as_mut().unwrap().vectors[0].value = s.dense(2);
        let mut blobs = image.clone();
        blobs.search.as_mut().unwrap().blobs.0.insert(PLAIN, ts(9));
        let mut sources = image.clone();
        sources
            .search
            .as_mut()
            .unwrap()
            .source
            .0
            .insert(EMBEDDED, ts(9));
        [
            ("vector bytes", bytes),
            ("blob version", blobs),
            ("source version", sources),
        ]
    };

    import(vec![prior.clone(), prior.clone()]).await.unwrap();
    let installed = restored.dump().await;
    assert_eq!(count_tag(&installed, VALUE), 1);
    assert_eq!(count_tag(&installed, VECTOR), 2);
    assert_eq!(count_tag(&installed, EMBED), 1);
    import(vec![prior.clone(), prior.clone()]).await.unwrap();
    assert_eq!(restored.dump().await, installed);

    for (label, conflict) in conflicts(&prior) {
        let error = import(vec![other.clone(), conflict]).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::OutcomeUnknown, "{label}");
        assert_eq!(restored.dump().await, installed, "prior {label} conflict");
    }

    for (label, conflict) in conflicts(&fresh) {
        assert_eq!(conflict.key, fresh.key);
        assert_eq!(conflict.commit_ts, fresh.commit_ts);
        assert_eq!(conflict.value, fresh.value);
        assert_ne!(conflict.search, fresh.search);
        assert!(conflict.complete());
        assert!(conflict.search.as_ref().unwrap().fits(&schema));
        for batch in [
            vec![other.clone(), fresh.clone(), conflict.clone()],
            vec![conflict, fresh.clone(), other.clone()],
        ] {
            let result = import(batch).await;
            let unchanged = restored.dump().await == installed;
            assert!(
                result.is_err() && unchanged,
                "same-batch {label} conflict must reject atomically: {result:?}, unchanged={unchanged}"
            );
            assert_eq!(result.unwrap_err().code, ErrorCode::OutcomeUnknown);
        }
    }

    let mut reversed = fresh.clone();
    reversed.search.as_mut().unwrap().vectors.reverse();
    let mut mislabeled = fresh.clone();
    mislabeled.search.as_mut().unwrap().vectors[1].column = PLAIN;
    for malformed in [reversed, mislabeled] {
        assert!(!malformed.complete());
        let error = import(vec![other.clone(), malformed]).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::ValidationError);
        assert_eq!(restored.dump().await, installed);
    }

    let [(_, future_vector), ..] = conflicts(&future);
    import(vec![future.clone(), future_vector]).await.unwrap();
    assert_eq!(
        restored.dump().await,
        installed,
        "above-cut vectors are ignored"
    );
    let future_json = CommittedImage {
        value: Some(s.f.json(row(4, "different"))),
        ..future.clone()
    };
    let error = import(vec![other.clone(), future, future_json])
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::OutcomeUnknown);
    assert_eq!(
        restored.dump().await,
        installed,
        "above-cut JSON conflicts still reject"
    );

    assert!(other.search.is_none());
    let explicit_empty = CommittedImage {
        search: Some(Box::new(RowImage {
            blobs: Default::default(),
            vectors: Vec::new(),
            source: Default::default(),
            records: Vec::new(),
        })),
        ..other.clone()
    };
    let mut binary = fresh.clone();
    let vector = &mut binary.search.as_mut().unwrap().vectors[0].value;
    let bytes = vector.to_bytes().unwrap();
    let owner =
        s.f.shared()
            .reserve_scratch(ByteClass::Data, bytes.len() + 128)
            .unwrap();
    *vector = VectorValue::from_binary(vector.kind, &bytes, Arc::new(owner)).unwrap();

    let batch = vec![other, explicit_empty, fresh.clone(), binary];
    import(batch.clone()).await.unwrap();
    let replayed = restored.dump().await;
    assert_eq!(
        count_tag(&replayed, VALUE),
        3,
        "include the row exactly at the restore cut"
    );
    assert_eq!(count_tag(&replayed, VECTOR), 4);
    assert_eq!(count_tag(&replayed, EMBED), 2);
    import(batch.into_iter().rev().collect()).await.unwrap();
    assert_eq!(
        restored.dump().await,
        replayed,
        "reverse-order replay is idempotent"
    );

    let mut with_record = fresh.clone();
    with_record
        .search
        .as_mut()
        .unwrap()
        .records
        .push(crate::oltp::mvcc::store::row::RecordImage {
            column: EMBEDDED,
            record: EmbedRecord {
                source_version: fresh.commit_ts,
                id: ts(100),
                attempts: 0,
                limit: 3,
                generation: 1,
                failed: None,
            },
        });
    assert!(with_record.complete());
    import(vec![fresh, with_record]).await.unwrap();
    assert_eq!(
        restored.dump().await,
        replayed,
        "offline restore keeps its derived embedding record"
    );
}
