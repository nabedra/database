use super::*;
use crate::oltp::mvcc::store::{
    archive::{ArchiveEffect, ArchiveEffects},
    row,
};
use nabedra_oltp_types::types::ParticipantPlan;

fn archived_image(s: &S, row_charged: bool, vector_charged: bool) -> CommittedImage {
    let value = if row_charged {
        s.f.json(row(1, "word"))
    } else {
        serde_json::from_str(r#"{"body":"word","id":1}"#).unwrap()
    };
    let vector = if vector_charged {
        s.dense(0)
    } else {
        serde_json::from_str(r#"{"kind":"dense","data":"AAAAAAAAAAA="}"#).unwrap()
    };
    CommittedImage {
        key: s.f.key(1),
        commit_ts: ts(10),
        value: Some(value),
        search: Some(Box::new(RowImage {
            blobs: row::Columns(BTreeMap::from([(PLAIN, ts(10))])),
            vectors: vec![row::VectorImage {
                column: PLAIN,
                value: vector,
            }],
            source: row::Columns::default(),
            records: Vec::new(),
        })),
    }
}

fn image_page(s: &S, images: Vec<CommittedImage>) -> ImagePage {
    ImagePage::Images {
        group: s.f.group.clone(),
        read_ts: ts(10),
        images: Page::new(images).unwrap(),
        after: None,
        exhausted: true,
        search: None,
    }
}

fn split_page(s: &S, images: Vec<CommittedImage>) -> SplitPage {
    let [binding, _] = split_bindings(&s.f, Uuid::from_u128(61), 10);
    SplitPage {
        previous_root: lineage::initial_root(&binding).unwrap(),
        binding,
        page_index: 0,
        previous_after: None,
        images: Page::new(images).unwrap(),
        after: None,
        exhausted: true,
        search: None,
    }
}

fn search_schema() -> SearchSchema {
    SearchSchema {
        epoch: 1,
        high: MULTI,
        columns: columns(),
        serving: vec![PLAIN],
        text: Vec::new(),
        names: Vec::new(),
    }
}

#[tokio::test]
async fn vs16_image_request_owns_span_continuation_and_search_schema() {
    let s = S::plain(Some(&FaultFs::new())).await;
    let shared = s.f.shared();
    let command = |span, after, search| {
        OwnedCommand::new_owned(
            ImageRequest {
                read_ts: ts(10),
                schema_epoch: 1,
                routing_epoch: 1,
                span,
                after,
                max_items: 1,
                max_bytes: 64 << 10,
                search,
            },
            shared,
            ByteClass::Data,
        )
        .unwrap()
        .decode_owner()
        .unwrap()
        .bytes()
    };
    let envelope = command(full_span(), None, None);
    let span = KeySpan {
        start: Some(Key::Utf8("a".repeat(128))),
        end: Some(Key::Utf8("z".repeat(128))),
    };
    let after = MvccKey::Row {
        table_id: s.f.table,
        primary_key: Key::Utf8("b".repeat(256)),
    };
    let schema = Box::new(search_schema());
    let schema_bytes = schema.heap_bytes();
    let cursor = after.heap_bytes();
    assert!(command(span, Some(after), Some(schema)) >= envelope + 256 + cursor + schema_bytes);
}

#[tokio::test]
async fn vs16_image_page_owns_every_reserved_record_slot() {
    let s = S::plain(Some(&FaultFs::new())).await;
    let owner = |images| {
        OwnedCommand::new_owned(image_page(&s, images), s.f.shared(), ByteClass::Data)
            .unwrap()
            .decode_owner()
            .unwrap()
            .bytes()
    };
    let empty = owner(Vec::new());
    let reserved = Vec::with_capacity(7);
    let slots = reserved.capacity();
    assert_eq!(
        owner(reserved),
        empty + slots * std::mem::size_of::<CommittedImage>()
    );
}

#[tokio::test]
async fn vs16_image_page_owns_schema_and_cursor_in_addition_to_record_slots() {
    let s = S::plain(Some(&FaultFs::new())).await;
    let page = |after, search| ImagePage::Images {
        group: s.f.group.clone(),
        read_ts: ts(10),
        images: Page::new(Vec::with_capacity(3)).unwrap(),
        after,
        exhausted: true,
        search,
    };
    let bytes = |page| {
        OwnedCommand::new_owned(page, s.f.shared(), ByteClass::Data)
            .unwrap()
            .decode_owner()
            .unwrap()
            .bytes()
    };
    let empty = bytes(page(None, None));
    let cursor = MvccKey::Row {
        table_id: s.f.table,
        primary_key: Key::Utf8("z".repeat(512)),
    };
    let cursor_bytes = cursor.heap_bytes();
    let schema = Box::new(SplitSearch {
        schema: search_schema(),
        closed_floor: None,
    });
    let schema_bytes = schema.heap_bytes();
    assert_eq!(
        bytes(page(Some(cursor), Some(schema))),
        empty + cursor_bytes + schema_bytes
    );
}

#[tokio::test]
async fn vs16_image_pages_require_charged_rows_and_vectors() {
    let s = S::plain(Some(&FaultFs::new())).await;
    for (row_charged, vector_charged) in
        [(true, true), (true, false), (false, true), (false, false)]
    {
        let images = || {
            let mut rows = Vec::with_capacity(128);
            rows.push(archived_image(&s, row_charged, vector_charged));
            rows
        };
        let page = OwnedCommand::new_owned(image_page(&s, images()), s.f.shared(), ByteClass::Data);
        let split = OwnedCommand::new_owned(
            ParticipantCommand::SplitImportPage {
                authority: s.f.authority,
                page: Box::new(split_page(&s, images())),
            },
            s.f.shared(),
            ByteClass::Data,
        );
        let both_charged = row_charged && vector_charged;
        assert_eq!(
            page.is_ok(),
            both_charged,
            "archive image, row {row_charged}, vector {vector_charged}"
        );
        assert_eq!(
            split.is_ok(),
            both_charged,
            "split image, row {row_charged}, vector {vector_charged}"
        );
    }
}

#[tokio::test]
async fn vs16_split_page_owns_binding_slots_cursor_schema_and_vectors() {
    let s = S::plain(Some(&FaultFs::new())).await;
    let mut images = Vec::with_capacity(3);
    images.push(archived_image(&s, true, true));
    let image_bytes = images.capacity() * std::mem::size_of::<CommittedImage>()
        + images[0].search.as_ref().unwrap().heap_bytes().unwrap();
    let mut page = split_page(&s, images);
    let cursor = MvccKey::Row {
        table_id: s.f.table,
        primary_key: Key::Utf8("y".repeat(128)),
    };
    let search = SplitSearch {
        schema: search_schema(),
        closed_floor: None,
    };
    let expected = page.binding.heap_bytes().unwrap()
        + image_bytes
        + cursor.heap_bytes()
        + search.heap_bytes();
    page.after = Some(cursor);
    page.search = Some(Box::new(search));
    assert_eq!(page.heap_bytes().unwrap(), expected);
}

#[tokio::test]
async fn vs16_archive_page_retains_its_search_schema_charge_with_a_cursor() {
    let s = S::new().await;
    let cursor = Some(s.f.key(1));
    let machine = s.f.machine();
    let plain = machine
        .committed_image_page(request_at(
            &s,
            12,
            64 << 10,
            cursor.clone(),
            Some(ImageRequest::plain_search_cut()),
        ))
        .await
        .unwrap();
    let with_search = machine
        .committed_image_page(request(&s, 12, 64 << 10, cursor))
        .await
        .unwrap();
    let ImagePage::Images {
        images,
        search: Some(search),
        ..
    } = with_search.payload().unwrap()
    else {
        panic!("expected an image page with its search schema");
    };
    assert!(images.is_empty());
    assert_eq!(
        with_search.decode_owner().unwrap().bytes(),
        plain.decode_owner().unwrap().bytes() + search.heap_bytes()
    );
}

fn effects(s: &S, items: Vec<ArchiveEffect>) -> ArchiveEffects {
    ArchiveEffects {
        group: s.f.group.clone(),
        txn: TxnId {
            request_id: Uuid::from_u128(62),
            attempt: 1,
        },
        manifest: ManifestRef {
            status_group_id: Uuid::from_u128(63),
            digest: digest(1),
            participant_count: 1,
        },
        commit_ts: ts(10),
        plan: ParticipantPlan {
            group: s.f.group.clone(),
            schema_epoch: 1,
            routing_epoch: 1,
            read_ts: ts(9),
            write_root: digest(2),
            write_count: 1,
            page_count: 1,
        },
        span: full_span(),
        next_ordinal: 1,
        complete: true,
        effects: Page::new(items).unwrap(),
    }
}

fn effect(s: &S, row_charged: bool, vector_charged: bool) -> ArchiveEffect {
    let image = archived_image(s, row_charged, vector_charged);
    ArchiveEffect {
        ordinal: 0,
        key: image.key,
        value: image.value,
        search: image.search,
    }
}

#[tokio::test]
async fn vs16_archive_effects_own_slots_and_attach_every_row_and_vector() {
    let s = S::plain(Some(&FaultFs::new())).await;
    let shared = s.f.shared();
    let charge = |items| {
        OwnedCommand::new_owned(effects(&s, items), shared, ByteClass::Data)
            .unwrap()
            .decode_owner()
            .unwrap()
            .bytes()
    };
    let retained = Vec::with_capacity(3);
    let slots = retained.capacity();
    assert_eq!(
        charge(retained),
        charge(Vec::new()) + slots * std::mem::size_of::<ArchiveEffect>()
    );

    for (row_charged, vector_charged) in [(true, true), (true, false), (false, true)] {
        let mut items = Vec::with_capacity(128);
        items.push(effect(&s, row_charged, vector_charged));
        let result = OwnedCommand::new_owned(effects(&s, items), shared, ByteClass::Data);
        assert_eq!(
            result.is_ok(),
            row_charged && vector_charged,
            "row {row_charged}, vector {vector_charged}"
        );
    }

    let owned = OwnedCommand::new_with_owner(
        effects(&s, vec![effect(&s, false, false)]),
        Arc::new(shared.reserve_scratch(ByteClass::Data, 16 << 10).unwrap()),
    )
    .unwrap();
    let effect = &owned.payload().unwrap().effects[0];
    assert!(effect.value.as_ref().unwrap().is_charged());
    assert!(
        effect.search.as_ref().unwrap().vectors[0]
            .value
            .is_charged()
    );
}

#[tokio::test]
async fn vs16_split_stage_refuses_orphaned_vector_or_embedding_entries() {
    let s = S::plain(Some(&FaultFs::new())).await;
    for (index, tag) in [row::VECTOR, EMBED].into_iter().enumerate() {
        let [binding, _] = split_bindings(&s.f, Uuid::from_u128(70 + 2 * index as u128), 10);
        let store = s.f.pool.group(binding.target.clone()).await.unwrap();
        let mut child = Replica {
            machine: ParticipantMachine::new(store.clone()).unwrap(),
            shared: s.f.shared().clone(),
            index: 0,
        };
        assert!(matches!(
            child
                .submit(s.f.fence(1, 2, binding.target_span.clone()))
                .await,
            ParticipantReply::Fenced(_)
        ));
        let logical = row::logical_key(&s.f.key(1)).unwrap();
        let key =
            row::column_key(tag, &logical, PLAIN, (tag == row::VECTOR).then_some(ts(7))).unwrap();
        store
            .transaction(
                ApplyMeta {
                    position: position(child.index),
                    command_digest: digest(1),
                    membership: None,
                },
                BUDGET,
                move |tx| {
                    tx.put(&key, b"orphaned")?;
                    Ok(Transition::Commit(tx.copy_output(b"null")?))
                },
            )
            .await
            .unwrap();
        child.index += 1;
        let before = child.dump().await;
        assert_eq!(
            child
                .submit(ParticipantCommand::SplitStage {
                    authority: s.f.authority,
                    binding: Box::new(binding)
                })
                .await,
            ParticipantReply::Rejected(Fault::Conflict)
        );
        assert_eq!(child.dump().await, before);
    }
}
