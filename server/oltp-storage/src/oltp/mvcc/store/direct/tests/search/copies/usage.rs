use super::*;
use crate::oltp::mvcc::{
    store::{row, split_usage::ShardUsage},
    vector::FRAME_BYTES,
};
use serde_json::json;

#[tokio::test]
async fn vs08_plain_range_finishes_usage_without_a_vector_pass() {
    let mut s = S::plain(Some(&FaultFs::new())).await;
    assert_eq!(
        s.direct(10, s.write(1, None, Some(json!({"id":1})), Vec::new()))
            .await,
        applied(10)
    );
    let bytes = s
        .records(VALUE)
        .await
        .iter()
        .map(|(key, value)| key.len() + value.len() + 26)
        .sum::<usize>();
    let observed =
        s.f.machine()
            .observe_split_usage(s.f.authority, 1, None)
            .await
            .unwrap();
    assert!(matches!(observed, ShardUsage::Observed { bytes: got, .. } if got == bytes as u64));
}

#[tokio::test]
async fn vs08_vector_usage_accounts_for_only_new_bytes_and_bounds_the_largest_image() {
    let mut s = S::new().await;
    for key in [1, 2] {
        let write = s.write(
            key,
            None,
            Some(json!({"id":key,"body":"x".repeat(540 << 10)})),
            vec![
                s.set(PLAIN, s.dense(key as u8)),
                s.set(SPARSE, s.value(VectorKind::Sparse, &[0; 8])),
            ],
        );
        assert_eq!(
            s.direct(10 + key as u64, write).await,
            applied(10 + key as u64)
        );
    }
    let raw =
        s.f.machine()
            .store()
            .read(BUDGET, |view| {
                let mut lengths = Vec::new();
                for tag in [VALUE, row::VECTOR] {
                    let mut cursor = vec![tag];
                    let mut records = Vec::new();
                    while let Some(record) = view.first_from(&[tag], &cursor)? {
                        records.push((record.key().len(), record.value().len()));
                        cursor.clear();
                        cursor.extend_from_slice(record.key());
                        cursor.push(0);
                    }
                    lengths.push(records);
                }
                view.encode(&lengths)
            })
            .await
            .unwrap();
    let [rows, vectors]: [Vec<(usize, usize)>; 2] = serde_json::from_slice(raw.as_slice()).unwrap();
    assert_eq!(vectors.len(), 4);
    let bytes = rows
        .iter()
        .chain(&vectors)
        .map(|(key, value)| key + value + 26)
        .sum::<usize>();
    let row_ceiling = rows
        .iter()
        .map(|(key, value)| 6 * key + value + (64 << 10))
        .max()
        .unwrap();
    let frame = vectors[0].1;
    let vector_ceiling = 2 * (frame * 4 / 3 + 512);
    let machine = s.f.machine();
    let ShardUsage::Scanning(state) = machine
        .observe_split_usage(s.f.authority, 1, None)
        .await
        .unwrap()
    else {
        panic!("search range must account for its vectors after its rows");
    };
    let ShardUsage::Observed {
        bytes: used,
        largest_image,
        ..
    } = machine
        .observe_split_usage(s.f.authority, 1, Some(state))
        .await
        .unwrap()
    else {
        panic!("small vectors fit in one page even after more than 1 MiB of row values");
    };
    assert_eq!(used, bytes as u64);
    assert_eq!(largest_image, row_ceiling + vector_ceiling);
}

#[tokio::test]
async fn vs08_vector_usage_continues_after_a_full_native_page() {
    let mut s = S::new().await;
    assert_eq!(
        s.direct(10, s.write(1, None, Some(json!({"id":1})), Vec::new()))
            .await,
        applied(10)
    );
    let logical = row::logical_key(&s.f.key(1)).unwrap();
    for suffix in 1..=4 {
        let key = row::column_key(row::VECTOR, &logical, SPARSE, Some(ts(suffix))).unwrap();
        let mut value = vec![0; FRAME_BYTES + (768 << 10)];
        value[0] = VectorKind::Sparse.code();
        let crc =
            nabedra_kv::crc::extend(nabedra_kv::crc::crc32c(&value[..1]), &value[FRAME_BYTES..]);
        value[1..FRAME_BYTES].copy_from_slice(&crc.to_le_bytes());
        s.tamper(move |tx| tx.put(&key, &value)).await;
    }
    let machine = s.f.machine();
    let ShardUsage::Scanning(state) = machine
        .observe_split_usage(s.f.authority, 1, None)
        .await
        .unwrap()
    else {
        panic!("expected the vector pass");
    };
    let ShardUsage::Scanning(state) = machine
        .observe_split_usage(s.f.authority, 1, Some(state))
        .await
        .unwrap()
    else {
        panic!("expected to continue after the first page of vector bytes");
    };
    assert!(matches!(
        machine
            .observe_split_usage(s.f.authority, 1, Some(state))
            .await
            .unwrap(),
        ShardUsage::Observed { .. }
    ));
}
