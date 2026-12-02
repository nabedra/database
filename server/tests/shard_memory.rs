//! One test per process so unrelated tests cannot affect the allocator peak.
use nabedra_database_server::{
    partition_size::MAX_DECODED_PARTITION_BYTES,
    protocol::{ColumnType, Row, Scalar, TableDescriptor, TableFormat},
    snapshot::{decode_partition, encode_partition_range},
    storage::{KeyRange, PartitionFile},
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use uuid::Uuid;

struct Meter;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let previous = LIVE.fetch_add(layout.size(), SeqCst);
            PEAK.fetch_max(previous + layout.size(), SeqCst);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), SeqCst);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Meter = Meter;

#[test]
fn decoded_heap_stays_within_one_shard_budget() {
    for (count, string_bytes) in [(65_536, 0), (12, 1 << 20)] {
        let mut table = TableDescriptor {
            id: Uuid::from_u128(1),
            name: "measure".into(),
            schema: [("id".into(), ColumnType::Int64)].into(),
            key: "id".into(),
            format: TableFormat::Parquet,
            nullable_columns: Default::default(),
            column_ids: [("id".into(), 1)].into(),
        };
        if string_bytes > 0 {
            table.schema.insert("s".into(), ColumnType::Utf8);
            table.nullable_columns.insert("s".into());
            table.column_ids.insert("s".into(), 2);
        }
        let rows = (0..count)
            .map(|id| {
                let mut row = Row::from([("id".into(), Scalar::Int64(id as i64))]);
                if string_bytes > 0 {
                    let s = if id == 0 {
                        Scalar::Null
                    } else {
                        Scalar::Utf8("s".repeat(string_bytes))
                    };
                    row.insert("s".into(), s);
                }
                row
            })
            .collect();
        let range = KeyRange {
            lower: None,
            upper: None,
        };
        let files = encode_partition_range(&table, rows, range, Default::default()).unwrap();
        assert!(files.len() > 1);
        let mut total = 0;
        for file in files {
            let part = PartitionFile {
                object: String::new(),
                range: file.range,
                byte_size: file.bytes.len() as u64,
                payload_bytes: file.payload_bytes,
                row_count: file.row_count,
            };
            // The input buffer already exists when decoding starts. Keep it
            // live so releasing encoded bytes cannot hide decoded allocations.
            let input = bytes::Bytes::from(file.bytes);
            let base = LIVE.load(SeqCst);
            PEAK.store(base, SeqCst);
            let rows = decode_partition(&table, input.clone(), &part).unwrap();
            let peak = PEAK.load(SeqCst) - base;
            assert_eq!(rows.len() as u64, part.row_count);
            assert!(
                peak <= MAX_DECODED_PARTITION_BYTES,
                "decoded heap peak {peak}"
            );
            println!(
                "rows={} encoded={} decoded_heap_peak={peak}",
                rows.len(),
                input.len()
            );
            total += rows.len();
        }
        assert_eq!(total, count);
    }
}
