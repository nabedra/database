use super::*;
use crate::{
    oltp::{
        mvcc::{
            MvccKey,
            store::{
                KeySpan,
                lifecycle::{GuardMode, LifecycleBinding, VerifiedLifecycleGuard},
                lineage::{SplitBinding, child_digest},
                row::RowImage,
                split_closure::SplitChildImage,
            },
        },
        pool::SharedResourceConfig,
    },
    protocol::Key,
};
use nabedra_resources::config::WorkerResources;

fn shared() -> Arc<WorkerSharedResources> {
    WorkerSharedResources::new(
        1,
        WorkerResources::default(),
        SharedResourceConfig::default(),
    )
    .unwrap()
}

fn id(value: u128) -> Uuid {
    Uuid::from_u128(value)
}

fn ts(value: u64) -> Timestamp {
    Timestamp::new(value).unwrap()
}

fn scope() -> HistoryScope {
    HistoryScope {
        format_version: 1,
        archive_id: id(1),
        logical_cluster: id(2),
        database: Text::try_from("archive-test").unwrap(),
        control_group: id(3),
        timestamp_group: id(4),
        catalog_group: id(5),
        initial_status_group: id(6),
        status_partitions: Vec::new(),
        base_exclusive: None,
        cut: ts(20),
        maximum_timestamp: ts(20),
        previous_segment: None,
    }
}

fn group_scope(catalog: bool) -> GroupImageScope {
    let scope = scope();
    GroupImageScope {
        group: GroupIdentity {
            cluster_id: scope.logical_cluster,
            database: scope.database,
            group_id: if catalog { scope.catalog_group } else { id(7) },
            kind: if catalog {
                GroupKind::Catalog
            } else {
                GroupKind::Data {
                    table_id: id(8),
                    shard_id: id(9),
                }
            },
            group_format_version: GROUP_FORMAT_VERSION,
        },
        schema_epoch: 1,
        routing_epoch: 1,
        span: KeySpan {
            start: None,
            end: None,
        },
    }
}

fn schema(epoch: u64) -> SearchSchema {
    SearchSchema {
        epoch,
        columns: Vec::new(),
        high: 0,
        serving: Vec::new(),
        text: Vec::new(),
        names: Vec::new(),
    }
}

fn image(key: i64) -> CommittedImage {
    CommittedImage {
        key: MvccKey::Row {
            table_id: id(8),
            primary_key: Key::Int64(key),
        },
        commit_ts: ts(10),
        value: None,
        search: None,
    }
}

#[test]
fn vs16_archive_owns_group_boundaries_and_search_schemas() {
    let shared = shared();
    let owner_bytes = |frame| {
        OwnedCommand::new_owned(frame, &shared, ByteClass::Data)
            .unwrap()
            .decode_owner()
            .unwrap()
            .bytes()
    };
    let envelope = owner_bytes(HistoryFrame::EndSplitChild { group_id: id(7) });
    let mut group = group_scope(false);
    let start = "a".repeat(128);
    let end = "z".repeat(128);
    let span_bytes = start.capacity() + end.capacity();
    group.span = KeySpan {
        start: Some(Key::Utf8(start)),
        end: Some(Key::Utf8(end)),
    };
    assert!(owner_bytes(HistoryFrame::BeginGroup(group)) >= envelope + span_bytes);

    let schema = schema(1);
    let schema_bytes = serde_json::to_vec(&schema).unwrap().len();
    for frame in [
        HistoryFrame::GroupSearch(Box::new(schema.clone())),
        HistoryFrame::SplitSearch(Box::new(schema)),
    ] {
        assert!(owner_bytes(frame) >= envelope + schema_bytes);
    }
}

#[test]
fn vs16_archive_rejects_an_image_with_an_unowned_value() {
    let shared = shared();
    for wrap in [
        HistoryFrame::Image as fn(CommittedImage) -> HistoryFrame,
        HistoryFrame::SplitImage,
    ] {
        let mut key = String::with_capacity(8 << 10);
        key.push_str("row");
        // Give the envelope enough heap to attach the raw value. A frame built
        // via new_owned still requires every dynamic field to arrive charged.
        let mut unowned = image(1);
        unowned.key = MvccKey::Row {
            table_id: id(8),
            primary_key: Key::Utf8(key),
        };
        unowned.value = Some(serde_json::from_str(r#"{"id":"row"}"#).unwrap());
        assert!(OwnedCommand::new_owned(wrap(unowned), &shared, ByteClass::Data).is_err());
    }
}

#[test]
fn vs16_archive_image_clones_retain_and_release_their_metadata_charge() {
    let shared = shared();
    for search in [false, true] {
        let mut image = image(1);
        image.value = Some(CanonicalJson::from_serializable(&shared, &1, 16).unwrap());
        if search {
            image.search = Some(Box::new(RowImage {
                blobs: Default::default(),
                vectors: Vec::new(),
                source: Default::default(),
                records: Vec::new(),
            }));
        }
        let key = image.key.clone();
        let source =
            OwnedCommand::new_owned(HistoryFrame::Image(image), &shared, ByteClass::Data).unwrap();
        let before = shared.working_decode_bytes();
        let cloned = OwnedImage::from_base(source.clone(), &shared).unwrap();
        assert_eq!(cloned.image().unwrap().key, key);
        let delta = if search { 8 << 10 } else { 1024 };
        assert_eq!(shared.working_decode_bytes(), before + delta);
        drop(cloned);
        assert_eq!(shared.working_decode_bytes(), before);
    }
}

fn start_group(catalog: bool, shared: &WorkerSharedResources) -> HistoryWriter<Vec<u8>> {
    let mut writer = HistoryWriter::new(|_, _, _| Ok(None), Vec::new()).unwrap();
    writer.write(&HistoryFrame::Scope(scope()), shared).unwrap();
    writer
        .write(&HistoryFrame::BeginGroup(group_scope(catalog)), shared)
        .unwrap();
    writer
}

#[test]
fn vs16_group_search_schema_is_valid_and_arrives_once_before_any_image() {
    let shared = shared();
    let valid = || HistoryFrame::GroupSearch(Box::new(schema(1)));

    let mut writer = start_group(true, &shared);
    assert!(
        writer.write(&valid(), &shared).is_err(),
        "catalog cannot carry a search schema"
    );
    drop(writer);

    let mut writer = start_group(false, &shared);
    assert!(
        writer
            .write(&HistoryFrame::GroupSearch(Box::new(schema(0))), &shared)
            .is_err()
    );
    writer.write(&valid(), &shared).unwrap();
    assert!(writer.write(&valid(), &shared).is_err(), "duplicate schema");
    drop(writer);

    let mut writer = start_group(false, &shared);
    writer
        .write(&HistoryFrame::Image(image(1)), &shared)
        .unwrap();
    assert!(
        writer.write(&valid(), &shared).is_err(),
        "schema after the first image"
    );
}

fn split_progress(first: &CommittedImage, second: &CommittedImage) -> SplitProgress {
    let scope = scope();
    let source = group_scope(false).group;
    let split_id = id(10);
    let authority = Authority {
        run_id: id(11),
        owner_term: 1,
    };
    let guard = VerifiedLifecycleGuard::model_for_test(
        LifecycleBinding {
            guard_id: split_id,
            catalog_group_id: scope.catalog_group,
            table_id: id(8),
            lifecycle_version: Some(ts(1)),
            schema_epoch: 1,
            txn: TxnId {
                request_id: split_id,
                attempt: 1,
            },
            request: RequestBinding {
                run_id: authority.run_id,
                request_id: split_id,
                digest: Digest::from_bytes([1; 32]),
                accepted_context: Digest::from_bytes([2; 32]),
            },
            read_ts: ts(2),
            authority,
        },
        GuardMode::Exclusive,
    )
    .into_sealed();
    let span = KeySpan {
        start: None,
        end: None,
    };
    let split_key = Key::Int64(3);
    let spans = [
        KeySpan {
            start: None,
            end: Some(split_key.clone()),
        },
        KeySpan {
            start: Some(split_key),
            end: None,
        },
    ];
    let position = AppliedPosition {
        term: 1,
        node_id: 1,
        index: 1,
    };
    let children = spans
        .into_iter()
        .zip([first, second])
        .enumerate()
        .map(|(index, (target_span, image))| {
            let target =
                crate::oltp::mvcc::planner::split::child_group(&source, split_id, index).unwrap();
            let binding = SplitBinding {
                split_id,
                source: source.clone(),
                source_span: span.clone(),
                source_schema_epoch: 1,
                source_routing_epoch: 1,
                target: target.clone(),
                target_span: target_span.clone(),
                read_ts: scope.cut,
                guard: guard.clone(),
            };
            SplitChildImage {
                group: target,
                span: target_span,
                binding: child_digest(&binding).unwrap(),
                image_count: 1,
                image_root: fold_image(image_seed().unwrap(), image).unwrap(),
                imported_at: position,
            }
        })
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let row = CatalogSplitClosed {
        split_id,
        guard,
        source,
        source_span: span,
        source_schema_epoch: 1,
        source_routing_epoch: 1,
        source_frozen_at: position,
        source_pin: StoragePin {
            pin_id: id(12),
            read_ts: scope.cut,
            allocator_epoch: 1,
        },
        source_root: image_seed().unwrap(),
        source_pages: 1,
        source_images: 2,
        published_routing_epoch: 2,
        children,
        restored: None,
    };
    row.validate(id(8), split_id).unwrap();
    SplitProgress::new(row).unwrap()
}

#[test]
fn vs16_split_archive_search_schema_arrives_once_before_each_childs_rows() {
    let first = image(1);
    let second = image(4);
    let mut split = split_progress(&first, &second);
    let [left, right] = split
        .row
        .children
        .each_ref()
        .map(|child| child.group.group_id);

    assert!(
        split.search(&schema(0)).is_err(),
        "invalid schema before images"
    );
    split.image(&first).unwrap();
    assert!(split.search(&schema(1)).is_err(), "late schema");
    assert!(!split.end_child(left).unwrap());

    split.search(&schema(1)).unwrap();
    assert!(split.search(&schema(1)).is_err(), "duplicate schema");
    split.image(&second).unwrap();
    assert!(split.end_child(right).unwrap());
}

#[test]
fn vs16_split_archive_checks_each_childs_identity_and_content() {
    let first = image(1);
    let second = image(4);
    let mut split = split_progress(&first, &second);
    let [left, right] = split
        .row
        .children
        .each_ref()
        .map(|child| child.group.group_id);

    assert!(split.end_child(left).is_err(), "declared row is missing");
    assert!(
        split.image(&second).is_err(),
        "row belongs to the right child"
    );
    split.image(&image(2)).unwrap();
    assert!(split.end_child(left).is_err(), "wrong child digest");
    assert!(split.image(&first).is_err(), "no room for an extra row");

    let mut split = split_progress(&first, &second);
    split.image(&first).unwrap();
    assert!(split.end_child(right).is_err(), "wrong child identity");
    assert!(!split.end_child(left).unwrap());
    split.image(&second).unwrap();
    assert!(split.end_child(right).unwrap());
}
