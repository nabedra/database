use super::*;
use crate::oltp::mvcc::vector::{FRAME_BYTES, MAX_SEARCH_COLUMNS, MAX_VECTOR_BYTES};
use nabedra_oltp_types::owned::OwnedPayload;

async fn retained_vectors(s: &S, blobs: row::Columns) -> Result<usize, ProtocolError> {
    let logical = row::logical_key(&s.f.key(1)).unwrap();
    let raw =
        s.f.machine()
            .store()
            .read(BUDGET, move |view| {
                let version = row::Version {
                    blobs,
                    ..row::Version::plain(None)
                };
                let vectors = row::ReadVectors::load(view, &logical, &version)?;
                view.encode(&vectors.retained_bytes())
            })
            .await?;
    Ok(serde_json::from_slice(raw.as_slice()).unwrap())
}

#[tokio::test]
async fn vs18_vector_reads_count_every_retained_image_and_enforce_the_column_limit() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    let logical = row::logical_key(&s.f.key(1)).unwrap();
    let vector = s.dense(0);
    let mut frame = [0; FRAME_BYTES + 8];
    vector.frame(&mut frame).unwrap();
    let limit = MAX_SEARCH_COLUMNS as ColumnId;
    s.tamper(move |tx| {
        for column in 1..=limit + 1 {
            tx.put(
                &row::column_key(row::VECTOR, &logical, column, Some(ts(10)))?,
                &frame,
            )?;
        }
        Ok(())
    })
    .await;
    let columns = |count| row::Columns((1..=count).map(|id| (id, ts(10))).collect());
    let one = VectorValue::retained_bytes(8) + std::mem::size_of::<row::VectorImage>();
    assert_eq!(
        retained_vectors(&s, columns(limit)).await.unwrap(),
        MAX_SEARCH_COLUMNS * one
    );
    assert!(retained_vectors(&s, columns(limit + 1)).await.is_err());
}

fn sparse_frame(bytes: usize) -> Vec<u8> {
    let mut frame = vec![0; FRAME_BYTES + bytes];
    frame[0] = VectorKind::Sparse.code();
    for (index, field) in frame[FRAME_BYTES..FRAME_BYTES + bytes / 2]
        .chunks_exact_mut(4)
        .enumerate()
    {
        field.copy_from_slice(&(index as u32).to_le_bytes());
    }
    let crc = nabedra_kv::crc::extend(nabedra_kv::crc::crc32c(&frame[..1]), &frame[FRAME_BYTES..]);
    frame[1..FRAME_BYTES].copy_from_slice(&crc.to_le_bytes());
    frame
}

#[tokio::test]
async fn vs18_vector_reads_admit_a_maximum_size_frame_and_refuse_oversize() {
    // FaultFs development segments are 1 MiB, smaller than a framed maximum vector.
    let mut s = S::plain(None).await;
    let logical = row::logical_key(&s.f.key(1)).unwrap();
    let key = row::column_key(row::VECTOR, &logical, SPARSE, Some(ts(10))).unwrap();
    let columns = || row::Columns(BTreeMap::from([(SPARSE, ts(10))]));
    let at_limit = key.clone();
    s.tamper(move |tx| tx.put(&at_limit, &sparse_frame(MAX_VECTOR_BYTES)))
        .await;
    assert!(retained_vectors(&s, columns()).await.is_ok());
    s.tamper(move |tx| tx.put(&key, &sparse_frame(MAX_VECTOR_BYTES + 8)))
        .await;
    assert!(retained_vectors(&s, columns()).await.is_err());
}

#[test]
fn vs18_scan_page_charges_reserved_slots_and_attaches_decoded_fields() {
    let shared = shared();
    let wrap = |records| ScanPage::Records {
        records: Page::new(records).unwrap(),
        exhausted: true,
    };
    let bytes = |records| {
        OwnedCommand::new_owned(wrap(records), &shared, ByteClass::Data)
            .unwrap()
            .decode_owner()
            .unwrap()
            .bytes()
    };
    let reserved = Vec::with_capacity(3);
    let count = reserved.capacity();
    assert_eq!(
        bytes(reserved),
        bytes(Vec::new()) + count * std::mem::size_of::<ScanRecord>()
    );

    let raw = wrap(vec![ScanRecord {
        key: MvccKey::Row {
            table_id: Uuid::from_u128(1),
            primary_key: Key::Int64(1),
        },
        version: Some(ts(10)),
        value: Some(serde_json::from_str(r#"{"id":1}"#).unwrap()),
        vectors: vec![row::VectorImage {
            column: PLAIN,
            value: serde_json::from_str(r#"{"kind":"dense","data":"AAAAAAAAAAA="}"#).unwrap(),
        }],
    }]);
    let owner = Arc::new(shared.reserve_scratch(ByteClass::Data, 16 << 10).unwrap());
    assert!(!raw.fields_attached());
    let owned = OwnedCommand::new_with_owner(raw, owner).unwrap();
    let ScanPage::Records { records, .. } = owned.payload().unwrap() else {
        unreachable!()
    };
    assert!(records[0].value.as_ref().unwrap().is_charged());
    assert!(records[0].vectors[0].value.is_charged());
}

#[tokio::test]
async fn vs18_latest_snapshot_distinguishes_frozen_source_and_staged_child() {
    let mut s = S::new().await;
    let split = super::super::copies::freeze(&mut s, 10).await;
    let child = &split.children[0];
    for (machine, barrier, is_source) in [
        (s.f.machine(), s.last(), true),
        (&child.machine, child.index - 1, false),
    ] {
        let handle = ParticipantHandle::new(machine.clone(), Arc::new(ReadOnly));
        let snapshot = handle
            .direct_snapshot(barrier, s.f.table, Key::Int64(1), Uuid::from_u128(1), true)
            .await
            .unwrap()
            .unwrap();
        let latest = snapshot.latest.unwrap();
        assert!(if is_source {
            matches!(latest, LatestRead::SplitInProgress)
        } else {
            matches!(latest, LatestRead::NotOwned)
        });
        assert!(snapshot.vectors.is_empty());
    }
}
