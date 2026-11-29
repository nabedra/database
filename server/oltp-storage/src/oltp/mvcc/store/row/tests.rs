use super::*;
use crate::oltp::{mvcc::vector::VectorKind, pool::ByteClass};

#[test]
fn vs17_tagged_keys_reserve_the_space_for_their_suffix() {
    let logical = [0xab; 42];
    let key = tagged(VECTOR, &logical, 10).unwrap();
    assert_eq!(key.capacity(), 1 + logical.len() + 10);
    assert_eq!(key, [&[VECTOR], logical.as_slice()].concat());
}

#[test]
fn vs17_row_write_budget_covers_all_record_keys_and_headers() {
    let key = 73;
    assert_eq!(
        write_cost(None, key),
        (MAX_SEARCH_COLUMNS + 2) * (key + 256)
    );
}

#[test]
fn vs16_row_images_validate_embedding_order_and_terminal_provenance() {
    let at = CommitTs::new(10).unwrap();
    let record = |column| RecordImage {
        column,
        record: EmbedRecord::fresh(at),
    };
    let terminal = RecordImage {
        column: 2,
        record: EmbedRecord::terminal(at, embed::BACKFILL_APPLY_LIMIT_REASON).unwrap(),
    };
    let image = RowImage {
        blobs: Columns::default(),
        vectors: Vec::new(),
        source: Columns(BTreeMap::from([(1, at)])),
        records: vec![record(1), terminal],
    };
    assert!(image.complete(at));

    let mut reversed = image.clone();
    reversed.records.swap(0, 1);
    let mut duplicate = image.clone();
    duplicate.records = vec![record(1), record(1)];
    let mut missing_source = image.clone();
    missing_source.records[1] = record(2);
    let mut future = image;
    future.records[1].record.source_version = CommitTs::new(11).unwrap();
    for invalid in [reversed, duplicate, missing_source, future] {
        assert!(!invalid.complete(at), "{invalid:?}");
    }
}

#[tokio::test]
async fn vs17_search_row_owns_both_payloads_and_charges_image_capacity() {
    let fixture = super::super::tests::Fixture::open(Some(&nabedra_kv::fs::FaultFs::new())).await;
    let owner = Arc::new(
        fixture
            .machine
            .store()
            .resources()
            .reserve_scratch(ByteClass::Data, 64 << 10)
            .unwrap(),
    );
    let value: super::super::super::CanonicalJson = serde_json::from_str(r#"{"id":1}"#).unwrap();
    let vector: VectorValue =
        serde_json::from_str(r#"{"kind":"dense","data":"AQEBAQEBAQE="}"#).unwrap();
    assert_eq!(vector.kind, VectorKind::Dense);
    let raw_bytes = value.heap_bytes().unwrap();
    let vector_bytes = vector.heap_bytes().unwrap();
    assert!(raw_bytes > 0 && vector_bytes > 0);
    let mut image = RowImage {
        blobs: Columns::default(),
        source: Columns::default(),
        vectors: Vec::with_capacity(3),
        records: Vec::with_capacity(2),
    };
    image.vectors.push(VectorImage {
        column: 1,
        value: vector,
    });
    let image_bytes = 1024
        + image.vectors.capacity() * size_of::<VectorImage>()
        + image.records.capacity() * (size_of::<RecordImage>() + 256)
        + vector_bytes;
    assert_eq!(image.heap_bytes().unwrap(), image_bytes);
    assert!(!image.is_charged());
    let row = SearchRow::Row {
        version: None,
        value: Some(value.clone()),
        search: Some(Box::new(image)),
    };
    assert_eq!(row.heap_bytes().unwrap(), raw_bytes + image_bytes);
    assert!(!row.fields_attached());
    value.attach_charge(owner.clone()).unwrap();
    assert!(!row.fields_attached());
    row.attach_fields(owner).unwrap();
    assert!(row.fields_attached());
}

#[tokio::test]
async fn vs17_row_image_budget_depends_on_live_records_and_sources() {
    let fixture = super::super::tests::Fixture::open(Some(&nabedra_kv::fs::FaultFs::new())).await;
    fixture
        .machine
        .store()
        .read(APPLY, |view| {
            let value = RawValue::from_string(r#"{"body":"text"}"#.to_owned()).unwrap();
            let plain = Version::plain(Some(&value));
            let tombstone = Version::plain(None);
            assert_eq!(image_cost(view, b"", &plain, false)?, Some(0));
            assert_eq!(image_cost(view, b"", &tombstone, true)?, Some(0));
            assert_eq!(
                image_cost(view, b"", &plain, true)?,
                Some(2048 + MAX_SEARCH_COLUMNS * 768)
            );
            let mut sourced = plain;
            sourced.source.0.insert(1, CommitTs::new(10).unwrap());
            sourced.source.0.insert(2, CommitTs::new(10).unwrap());
            assert_eq!(image_cost(view, b"", &sourced, false)?, Some(2048 + 2 * 64));
            view.copy_output(b"")
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn vs14_backfill_accepts_sources_at_the_read_and_reply_limits() {
    let fixture = super::super::tests::Fixture::open(Some(&nabedra_kv::fs::FaultFs::new())).await;
    fixture
        .machine
        .store()
        .log_transaction(APPLY, |tx| {
            let schema = SearchSchema {
                epoch: 1,
                columns: Vec::new(),
                high: 1,
                serving: Vec::new(),
                text: Vec::new(),
                names: Vec::new(),
            };
            let at = CommitTs::new(10).unwrap();
            let reply_limit = embed::LEASE_REPLY_BYTES - embed::LEASE_REPLY_ENVELOPE;
            let read_overhead = 2048 + MAX_SEARCH_COLUMNS * 768 + 256;
            for (value_len, text_len, expected) in [
                (embed::LEASE_READ_BYTES - read_overhead, 3, None),
                (
                    embed::LEASE_READ_BYTES - read_overhead + 1,
                    3,
                    Some(embed::LEASE_READ_LIMIT_REASON),
                ),
                (reply_limit + 9, reply_limit - 1, None),
                (
                    reply_limit + 9,
                    reply_limit,
                    Some(embed::LEASE_REPLY_LIMIT_REASON),
                ),
            ] {
                let raw =
                    RawValue::from_string(format!(r#""{}""#, "x".repeat(value_len - 2))).unwrap();
                let text = &raw.get()[..text_len];
                let version = Version::plain(Some(&raw));
                assert_eq!(
                    backfill_failure(tx, &schema, b"", &version, 1, at, text)?,
                    expected
                );
            }
            Ok(Transition::Commit(tx.copy_output(b"")?))
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn vs16_collection_deletes_fit_the_budget_and_forget_a_row_atomically() {
    let fixture = super::super::tests::Fixture::open(Some(&nabedra_kv::fs::FaultFs::new())).await;
    fixture
        .machine
        .store()
        .read(APPLY, |view| {
            let mut page = CollectionPage::new();
            assert!(!page.has_deletes());

            let cost = view.delete_cost(1);
            page.bytes = COLLECT_BYTES - cost;
            assert!(page.delete(view, vec![1]));
            assert!(page.has_deletes());
            assert_eq!(page.bytes, COLLECT_BYTES);
            assert!(!page.delete(view, vec![2]));

            let pair_cost = view.delete_cost(1) + view.delete_cost(2);
            let mut page = CollectionPage::new();
            page.bytes = COLLECT_BYTES - pair_cost + 1;
            assert!(!page.forget_row(view, &[1], &[2, 3]));
            assert!(!page.has_deletes());
            assert_eq!(page.removed_heads, 0);
            page.bytes -= 1;
            assert!(page.forget_row(view, &[1], &[2, 3]));
            assert_eq!(page.bytes, COLLECT_BYTES);
            assert_eq!(page.deletes, [vec![1], vec![2, 3]]);
            assert_eq!((page.removed_heads, page.versions), (1, 1));

            let mut page = CollectionPage::new();
            let head = vec![0; COLLECT_BYTES];
            assert!(page.forget_row(view, &head, &[2, 3]));
            assert_eq!(
                page.bytes,
                view.delete_cost(head.len()) + view.delete_cost(2)
            );
            assert_eq!(page.removed_heads, 1);
            view.copy_output(b"")
        })
        .await
        .unwrap();
}
