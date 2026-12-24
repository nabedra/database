use super::{
    codec::MAX_ENTRIES,
    keys::{Endpoint, MAX_KEY_OBJECT_BYTES},
    *,
};
use crate::{
    config::WorkerResources,
    protocol::{ColumnType, MAX_CATALOG_BYTES, Row, Scalar, Schema, TableDescriptor, TableFormat},
    snapshot,
    storage::{Catalog, CatalogEntry, Download, Namespace, PartitionFile, TableData},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::Mutex,
};

pub(super) const TABLE: Uuid = Uuid::from_u128(1);
const COMMIT: Uuid = Uuid::from_u128(2);
const ALL: KeyRange = KeyRange {
    lower: None,
    upper: None,
};
const PREFIX: &str = "range-index-test";

#[derive(Default)]
pub(super) struct MemoryStore(Mutex<Objects>);

#[derive(Default)]
struct Objects {
    contents: BTreeMap<String, Vec<u8>>,
    creates: Vec<String>,
    reads: Vec<String>,
    ambiguous_create: bool,
    read_fault_after_create: Option<(String, ReadFault)>,
}

enum ReadFault {
    Fail,
    Pause(Arc<tokio::sync::Notify>),
}

impl ObjectStore for MemoryStore {
    async fn get(&self, key: &str) -> Result<Download, StorageError> {
        let fault = {
            let mut objects = self.0.lock().unwrap();
            objects.reads.push(key.to_owned());
            if !objects.creates.is_empty()
                && objects
                    .read_fault_after_create
                    .as_ref()
                    .is_some_and(|(path, _)| path == key)
            {
                objects.read_fault_after_create.take().unwrap().1
            } else {
                let bytes = objects.contents.get(key).ok_or(StorageError::NotFound)?;
                return Ok(Download::from_bytes(bytes.clone(), "test-etag".into()));
            }
        };
        match fault {
            ReadFault::Fail => Err(StorageError::Unavailable),
            ReadFault::Pause(signal) => {
                signal.notify_one();
                std::future::pending().await
            }
        }
    }

    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        assert!(matches!(condition, WriteCondition::Create));
        let mut objects = self.0.lock().unwrap();
        objects.creates.push(key.to_owned());
        if objects.contents.contains_key(key) {
            return Err(StorageError::Conflict);
        }
        objects.contents.insert(key.to_owned(), bytes);
        if std::mem::take(&mut objects.ambiguous_create) {
            return Err(StorageError::Ambiguous);
        }
        Ok("test-etag".into())
    }
}

pub(super) fn storage() -> Storage<MemoryStore> {
    Storage::new(MemoryStore::default(), Namespace::new(PREFIX).unwrap())
}

fn shard(ordinal: u32, lower: Option<Key>, upper: Option<Key>) -> IndexedShard {
    IndexedShard {
        file: PartitionFile {
            object: ObjectKey::partition(TABLE, COMMIT, ordinal).as_str().into(),
            range: KeyRange { lower, upper },
            row_count: 7,
            byte_size: 1,
            payload_bytes: 4096,
        },
        object_sha256: ObjectHash::digest(&[ordinal as u8]),
    }
}

fn int_shards(count: usize) -> Vec<IndexedShard> {
    (0..count)
        .map(|index| {
            let lower = (index != 0).then_some(Key::Int64(index as i64));
            let upper = (index + 1 != count).then_some(Key::Int64(index as i64 + 1));
            shard(index as u32, lower, upper)
        })
        .collect()
}

fn rewritten(shard: &IndexedShard, ordinal: u32) -> IndexedShard {
    let mut rewritten = shard.clone();
    rewritten.file.object = ObjectKey::partition(TABLE, Uuid::from_u128(3), ordinal)
        .as_str()
        .into();
    rewritten.object_sha256 = ObjectHash::digest(&[42]);
    rewritten
}

fn qualified(key: &ObjectKey) -> String {
    format!("{PREFIX}/{}", key.as_str())
}

fn page_key(hash: ObjectHash) -> String {
    qualified(&ObjectKey::range_index_page(TABLE, hash.as_bytes()))
}

fn page(storage: &Storage<MemoryStore>, head: &RangeIndexHead) -> Page {
    let objects = storage.backend().0.lock().unwrap();
    let bytes = objects.contents.get(&page_key(head.root)).unwrap();
    Page::decode(bytes, TABLE, head.key_type).unwrap()
}

fn raw_page(storage: &Storage<MemoryStore>, bytes: Vec<u8>) -> ObjectHash {
    let hash = ObjectHash::digest(&bytes);
    storage
        .backend()
        .0
        .lock()
        .unwrap()
        .contents
        .insert(page_key(hash), bytes);
    hash
}

fn store_page(storage: &Storage<MemoryStore>, page: &Page) -> ObjectHash {
    raw_page(storage, page.encode().unwrap())
}

async fn open<'a>(
    storage: &'a Storage<MemoryStore>,
    head: &RangeIndexHead,
) -> RangeIndex<'a, MemoryStore> {
    storage
        .open_range_index(TABLE, head, head.key_type)
        .await
        .unwrap()
}

#[tokio::test]
async fn large_manifest_routes_and_streams_from_a_small_pinned_head() {
    // Exactly fill both a leaf and the first internal page. The next split
    // must write two pages at each old height and a new root.
    let count = MAX_ENTRIES * MAX_ENTRIES;
    let shards = int_shards(count);
    let st = storage();
    let head = st
        .build_range_index(TABLE, KeyType::Int64, &shards)
        .await
        .unwrap();
    let totals = st.range_index_totals(TABLE, &head).await.unwrap();
    assert_eq!(totals.shard_count.as_u64(), Some(count as u64));
    assert_eq!(totals.row_count.as_u64(), Some(count as u64 * 7));
    assert_eq!(totals.payload_bytes.as_u64(), Some(count as u64 * 4096));

    let mut legacy = Catalog::empty();
    legacy.tables.insert(
        "large".into(),
        CatalogEntry {
            id: TABLE,
            schema: Schema::from([("id".into(), ColumnType::Int64)]),
            key: "id".into(),
            format: TableFormat::Parquet,
            data: TableData::Partitioned {
                files: shards.iter().map(|shard| shard.file.clone()).collect(),
            },
            row_count: totals.row_count.as_u64().unwrap(),
        },
    );
    assert!(serde_json::to_vec(&legacy).unwrap().len() > MAX_CATALOG_BYTES);
    let wire = serde_json::to_vec(&head).unwrap();
    assert!(wire.len() < 300);
    let head: RangeIndexHead = serde_json::from_slice(&wire).unwrap();
    {
        let mut objects = st.backend().0.lock().unwrap();
        assert!(objects.contents.values().map(Vec::len).sum::<usize>() > MAX_CATALOG_BYTES);
        assert!(
            objects
                .contents
                .values()
                .all(|bytes| bytes.len() <= MAX_RANGE_INDEX_PAGE_BYTES)
        );
        objects.reads.clear();
    }

    let pinned = open(&st, &head).await;
    pinned.verify_metadata().await.unwrap();
    {
        let mut objects = st.backend().0.lock().unwrap();
        assert_eq!(
            objects
                .reads
                .iter()
                .filter(|key| **key == page_key(head.root))
                .count(),
            1
        );
        objects.reads.clear();
    }
    for (key, ordinal) in [
        (i64::MIN, 0),
        (MAX_ENTRIES as i64 - 1, MAX_ENTRIES - 1),
        (MAX_ENTRIES as i64, MAX_ENTRIES),
        (MAX_ENTRIES as i64 + 1, MAX_ENTRIES + 1),
        (i64::MAX, count - 1),
    ] {
        let routed = pinned.route(&Key::Int64(key)).await.unwrap().unwrap();
        assert_eq!(routed.shard, shards[ordinal]);
    }
    assert_eq!(st.backend().0.lock().unwrap().reads.len(), 5);
    assert_eq!(pinned.route(&Key::Utf8("wrong".into())).await, Err(INVALID));
    assert_eq!(pinned.seek_row(&totals.row_count).await.unwrap(), None);

    let key = (MAX_ENTRIES * 2) as i64;
    let middle = KeyRange {
        lower: Some(Key::Int64(key)),
        upper: Some(Key::Int64(key + 3)),
    };
    let mut cursor = pinned.cursor(&middle).unwrap();
    let limit = NonZeroUsize::new(2).unwrap();
    let first = cursor.next_page(limit).await.unwrap();
    let last = cursor.next_page(limit).await.unwrap();
    assert_eq!(
        first
            .iter()
            .chain(&last)
            .map(|shard| shard.shard.file.range.lower.clone())
            .collect::<Vec<_>>(),
        [key, key + 1, key + 2].map(|key| Some(Key::Int64(key)))
    );
    assert!(cursor.next_page(limit).await.unwrap().is_empty());
    assert_eq!(
        pinned
            .cursor_from(&ALL, &Key::Int64(key))
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .shard,
        shards[key as usize]
    );

    let full_leaf = KeyRange {
        lower: Some(Key::Int64(key)),
        upper: Some(Key::Int64(key + MAX_ENTRIES as i64)),
    };
    st.backend().0.lock().unwrap().reads.clear();
    assert_eq!(
        pinned
            .range_totals(&full_leaf)
            .await
            .unwrap()
            .shard_count
            .as_u64(),
        Some(MAX_ENTRIES as u64)
    );
    assert!(st.backend().0.lock().unwrap().reads.is_empty());

    let Page::Internal(old_children) = page(&st, &head) else {
        panic!("root must be internal");
    };
    let index = count / 2;
    let start = Key::Int64(index as i64);
    let replacement = rewritten(&shards[index], index as u32);
    st.backend().0.lock().unwrap().creates.clear();
    let next = pinned
        .splice(&replacement.file.range, std::slice::from_ref(&replacement))
        .await
        .unwrap();
    {
        let objects = st.backend().0.lock().unwrap();
        assert_eq!(objects.creates.len(), 2);
        assert!(
            objects
                .creates
                .iter()
                .all(|key| objects.contents[key].len() <= MAX_RANGE_INDEX_PAGE_BYTES)
        );
    }
    let Page::Internal(new_children) = page(&st, &next) else {
        panic!("root must be internal");
    };
    let changed = index / MAX_ENTRIES;
    assert_ne!(old_children[changed].hash, new_children[changed].hash);
    assert_eq!(old_children[..changed], new_children[..changed]);
    assert_eq!(old_children[changed + 1..], new_children[changed + 1..]);
    assert_eq!(
        open(&st, &next)
            .await
            .route(&start)
            .await
            .unwrap()
            .unwrap()
            .shard,
        replacement
    );
    assert_eq!(
        pinned.route(&start).await.unwrap().unwrap().shard,
        shards[index]
    );

    // Give the replacement two nonempty integer intervals by widening the
    // edited span across two shards and replacing it with three ranges. The
    // first interval extends to negative infinity, which contains many keys.
    let first_two = [
        shard(count as u32, None, Some(Key::Int64(0))),
        shard(count as u32 + 1, Some(Key::Int64(0)), Some(Key::Int64(1))),
        shard(count as u32 + 2, Some(Key::Int64(1)), Some(Key::Int64(2))),
    ];
    st.backend().0.lock().unwrap().creates.clear();
    let first_span = KeyRange {
        lower: None,
        upper: Some(Key::Int64(2)),
    };
    let split = pinned.splice(&first_span, &first_two).await.unwrap();
    let totals = st.range_index_totals(TABLE, &split).await.unwrap();
    assert_eq!(totals.shard_count.as_u64(), Some(count as u64 + 1));
    assert_eq!(st.backend().0.lock().unwrap().creates.len(), 5);
    let expanded = open(&st, &split).await;
    expanded.verify_metadata().await.unwrap();
    assert_eq!(
        expanded.route(&Key::Int64(0)).await.unwrap().unwrap().shard,
        first_two[1]
    );
    assert_eq!(
        expanded.route(&Key::Int64(1)).await.unwrap().unwrap().shard,
        first_two[2]
    );
    assert_eq!(
        expanded.route(&Key::Int64(2)).await.unwrap().unwrap().shard,
        shards[2]
    );

    let mut all = expanded.cursor(&ALL).unwrap();
    let mut seen = 0;
    while let Some(shard) = all.next().await.unwrap() {
        let expected = first_two.get(seen).unwrap_or_else(|| &shards[seen - 1]);
        assert_eq!(&shard.shard, expected);
        seen += 1;
    }
    assert_eq!(seen, count + 1);
}

#[tokio::test]
async fn cross_page_delete_and_replanning_preserve_other_shards() {
    let st = storage();
    let shards = int_shards(MAX_ENTRIES * 3);
    let base = st
        .build_range_index(TABLE, KeyType::Int64, &shards)
        .await
        .unwrap();
    let reader = open(&st, &base).await;
    let left = MAX_ENTRIES - 1;
    let mut merged = rewritten(&shards[left + 1], 0);
    merged
        .file
        .range
        .lower
        .clone_from(&shards[left].file.range.lower);
    let right = MAX_ENTRIES * 2 + 1;
    let other = rewritten(&shards[right], 1);

    // Stage both plans from the captured base. A CAS loser would discard its
    // staged head and replan from the winner's captured ranges.
    let loser = reader
        .splice(&other.file.range, std::slice::from_ref(&other))
        .await
        .unwrap();
    let winner = reader
        .splice(&merged.file.range, std::slice::from_ref(&merged))
        .await
        .unwrap();
    assert_ne!(winner.root, loser.root);
    let winning = open(&st, &winner).await;
    winning.verify_metadata().await.unwrap();
    let key = Key::Int64(right as i64);
    assert_eq!(
        winning.route(&key).await.unwrap().unwrap().shard,
        shards[right]
    );
    let final_head = winning
        .splice(&other.file.range, std::slice::from_ref(&other))
        .await
        .unwrap();
    let final_index = open(&st, &final_head).await;
    final_index.verify_metadata().await.unwrap();
    assert_eq!(final_index.route(&key).await.unwrap().unwrap().shard, other);
    for key in [Key::Int64(left as i64), Key::Int64(left as i64 + 1)] {
        assert_eq!(
            final_index.route(&key).await.unwrap().unwrap().shard,
            merged
        );
    }

    // Erase the entire tail across pages. The rewritten leftmost leaf
    // becomes the root, without a write for a transient single-child root.
    let mut last = shards[1].clone();
    last.file.range.upper = None;
    st.backend().0.lock().unwrap().creates.clear();
    let erase = final_index
        .splice(&last.file.range, std::slice::from_ref(&last))
        .await
        .unwrap();
    assert!(matches!(page(&st, &erase), Page::Leaf(_)));
    assert_eq!(st.backend().0.lock().unwrap().creates.len(), 1);
    let remaining = open(&st, &erase).await;
    assert_eq!(
        remaining
            .route(&Key::Int64(i64::MAX))
            .await
            .unwrap()
            .unwrap()
            .shard,
        last
    );
    let empty = remaining.splice(&ALL, &[]).await.unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        st.range_index_totals(TABLE, &empty).await.unwrap(),
        RangeIndexTotals::default()
    );
    assert!(
        open(&st, &empty)
            .await
            .cursor(&ALL)
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn external_bounds_are_charged_together_and_follow_the_returned_shard() {
    let st = storage();
    let key_bytes = 384 * 1024;
    let lower = Key::Utf8("a".repeat(key_bytes));
    let upper = Key::Utf8("c".repeat(key_bytes));
    let key = Key::Utf8("b".into());
    let shards = [
        shard(0, None, Some(lower.clone())),
        shard(1, Some(lower), Some(upper.clone())),
        shard(2, Some(upper), None),
    ];
    let head = st
        .build_range_index(TABLE, KeyType::Utf8, &shards)
        .await
        .unwrap();
    let scheduler = ResourceScheduler::new(vec![(
        0,
        WorkerResources {
            max_threads: 1,
            memory_limit_bytes: 8 << 20,
            task_memory_limit_bytes: 4 << 20,
            control_memory_reserve_bytes: 1 << 20,
        },
    )])
    .unwrap();

    let scratch =
        RangeIndexScratch::reserve(&scheduler, RangeIndexScratch::MINIMUM_BYTES, true).unwrap();
    let index = st
        .open_range_index_charged(TABLE, &head, head.key_type, scratch)
        .await
        .unwrap();
    let root_bytes = scheduler.usage()[0].2;
    assert_eq!(
        index.route(&key).await.unwrap_err(),
        StorageError::LimitExceeded
    );
    assert_eq!(scheduler.usage()[0].2, root_bytes);
    let mut scan = index.cursor(&ALL).unwrap();
    let window = NonZeroUsize::new(8).unwrap();
    let first = scan.next_page(window).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].endpoint_bytes(), key_bytes as u64);
    drop(first);
    assert_eq!(
        scan.next_page(window).await.unwrap_err(),
        StorageError::LimitExceeded
    );
    assert_eq!(scheduler.usage()[0].2, root_bytes);
    let object = scan.next_object().await.unwrap().unwrap();
    assert_eq!(object.as_str(), shards[1].file.object);
    assert_eq!(scheduler.usage()[0].2, root_bytes);
    drop(scan);
    drop(index);

    let scratch = RangeIndexScratch::reserve(&scheduler, 2 << 20, true).unwrap();
    let index = st
        .open_range_index_charged(TABLE, &head, head.key_type, scratch)
        .await
        .unwrap();
    let located = index.route(&key).await.unwrap().unwrap();
    drop(index);
    assert_eq!(located.shard, shards[1]);
    assert_eq!(scheduler.usage()[0].2, (2 * key_bytes) as u64);
    drop(located);
    assert_eq!(scheduler.usage()[0].2, 0);
}

#[tokio::test]
async fn external_keys_route_across_authenticated_chunks() {
    let st = storage();
    let prefix = format!("{}é{}", "x".repeat(16 * 1024 - 1), "x".repeat(64 * 1024));
    let lower = Key::Utf8(format!("{prefix}a"));
    let upper = Key::Utf8(format!("{prefix}b"));
    let shards = [
        shard(0, None, Some(lower.clone())),
        shard(1, Some(lower.clone()), Some(upper.clone())),
        shard(2, Some(upper.clone()), None),
    ];
    let head = st
        .build_range_index(TABLE, KeyType::Utf8, &shards)
        .await
        .unwrap();
    let pinned = open(&st, &head).await;
    pinned.verify_metadata().await.unwrap();
    assert_eq!(
        pinned
            .route(&Key::Utf8(prefix.clone()))
            .await
            .unwrap()
            .unwrap()
            .shard,
        shards[0]
    );
    assert_eq!(
        pinned.route(&lower).await.unwrap().unwrap().shard,
        shards[1]
    );
    assert_eq!(
        pinned.route(&upper).await.unwrap().unwrap().shard,
        shards[2]
    );
    let first = pinned.first_shard().await.unwrap().unwrap();
    assert_eq!(first.lower_position, RangeIndexPosition::first());
    let second_position = first.upper_position.unwrap();
    let checkpoint = serde_json::to_vec(&Some(second_position.clone())).unwrap();
    assert!(checkpoint.len() < 256);
    let restored: Option<RangeIndexPosition> = serde_json::from_slice(&checkpoint).unwrap();
    assert_eq!(restored.as_ref(), Some(&second_position));
    assert_eq!(
        pinned
            .at_position(restored.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap()
            .shard,
        shards[1]
    );
    assert_eq!(
        pinned
            .seek_row_position(&ExactCount::from(7))
            .await
            .unwrap(),
        Some((second_position, 0))
    );
    assert_eq!(
        pinned
            .route(&Key::Utf8(format!("{prefix}c")))
            .await
            .unwrap()
            .unwrap()
            .shard,
        shards[2]
    );
    let mut cursor = pinned.cursor(&ALL).unwrap();
    assert_eq!(cursor.next_page(NonZeroUsize::MAX).await.unwrap().len(), 1);
    assert_eq!(
        cursor.next_page(NonZeroUsize::MAX).await.unwrap()[0].shard,
        shards[1]
    );
    assert_eq!(
        cursor.next_page(NonZeroUsize::MAX).await.unwrap()[0].shard,
        shards[2]
    );
    let replacement = rewritten(&shards[1], 1);
    st.backend().0.lock().unwrap().creates.clear();
    pinned
        .splice(&replacement.file.range, std::slice::from_ref(&replacement))
        .await
        .unwrap();
    assert_eq!(st.backend().0.lock().unwrap().creates.len(), 1);

    let Page::Leaf(entries) = page(&st, &head) else {
        panic!("single leaf expected");
    };
    let Some(Endpoint::External(reference)) = entries[0].upper else {
        panic!("separator must be stored outside the page");
    };
    {
        let mut objects = st.backend().0.lock().unwrap();
        let ext: Vec<_> = objects
            .contents
            .iter()
            .filter(|(key, _)| key.contains("/index-keys/"))
            .collect();
        assert!(ext.len() > 2);
        assert!(
            ext.iter()
                .all(|(_, bytes)| bytes.len() <= MAX_KEY_OBJECT_BYTES)
        );
        let key = qualified(&ObjectKey::range_index_key(
            TABLE,
            reference.first.as_bytes(),
        ));
        // Keep the chunk structurally valid with a different UTF-8 data byte.
        *objects.contents.get_mut(&key).unwrap().last_mut().unwrap() ^= 1;
    }
    assert_eq!(pinned.verify_metadata().await, Err(INVALID));
}

#[tokio::test]
async fn malformed_page_content_and_head_descriptors_fail_closed() {
    let st = storage();
    let shards = int_shards(3);
    let head = st
        .build_range_index(TABLE, KeyType::Int64, &shards)
        .await
        .unwrap();
    assert!(
        st.open_range_index(TABLE, &head, KeyType::Utf8)
            .await
            .is_err()
    );
    let json = serde_json::to_value(&head).unwrap();
    assert_eq!(json["layout"], "range_index_v3");
    let mut wrong = json.clone();
    wrong["root"] = serde_json::Value::String(head.root.to_string().to_uppercase());
    assert!(serde_json::from_value::<RangeIndexHead>(wrong).is_err());
    let mut wrong = json.clone();
    wrong["layout"] = serde_json::Value::String("range_index_v1".into());
    assert!(serde_json::from_value::<RangeIndexHead>(wrong).is_err());
    let mut wrong = json;
    wrong["totals"]["shard_count"] = serde_json::json!(4);
    let wrong = serde_json::from_value::<RangeIndexHead>(wrong).unwrap();
    assert_eq!(
        st.open_range_index(TABLE, &wrong, KeyType::Int64)
            .await
            .err(),
        Some(INVALID)
    );

    let Page::Leaf(valid) = page(&st, &head) else {
        panic!("single leaf expected");
    };
    for bad_lower in [
        Some(Endpoint::Int(0)),
        Some(Endpoint::Int(2)),
        None,
        Some(Endpoint::Text("1".into())),
    ] {
        let mut entries = valid.clone();
        entries[1].lower = bad_lower;
        let mut bad = head.clone();
        bad.root = store_page(&st, &Page::Leaf(entries));
        assert_eq!(
            st.open_range_index(TABLE, &bad, head.key_type).await.err(),
            Some(INVALID)
        );
    }
    let mut equal = valid.clone();
    equal[0].upper = Some(Endpoint::Int(2));
    equal[1].lower = Some(Endpoint::Int(2));
    let mut wrong = head.clone();
    wrong.root = store_page(&st, &Page::Leaf(equal));
    assert_eq!(
        st.open_range_index(TABLE, &wrong, head.key_type)
            .await
            .err(),
        Some(INVALID)
    );

    let valid_bytes = Page::Leaf(valid.clone()).encode().unwrap();
    for (offset, value) in [(0, 0), (4, 1), (5, 0), (7, u8::MAX), (8, u8::MAX), (12, 1)] {
        let mut bytes = valid_bytes.clone();
        bytes[offset] = value;
        let mut wrong = head.clone();
        wrong.root = raw_page(&st, bytes);
        assert_eq!(
            st.open_range_index(TABLE, &wrong, head.key_type)
                .await
                .err(),
            Some(INVALID)
        );
    }
    let mut wrong = head.clone();
    wrong.root = raw_page(&st, vec![0; MAX_RANGE_INDEX_PAGE_BYTES + 1]);
    assert_eq!(
        st.open_range_index(TABLE, &wrong, head.key_type)
            .await
            .err(),
        Some(INVALID)
    );

    // A changed shard digest leaves the page parseable with identical
    // ordering and totals, so only the page SHA can reject the wrong body.
    let mut changed = valid;
    changed[0].object_sha256 = ObjectHash::digest(b"replacement");
    st.backend()
        .0
        .lock()
        .unwrap()
        .contents
        .insert(page_key(head.root), Page::Leaf(changed).encode().unwrap());
    assert_eq!(
        st.open_range_index(TABLE, &head, head.key_type).await.err(),
        Some(INVALID)
    );

    assert_eq!(shards[0].verify_bytes(&[0]), Ok(()));
    assert_eq!(shards[0].verify_bytes(&[1]), Err(INVALID));
    assert_eq!(shards[0].verify_bytes(&[]), Err(INVALID));
}

#[tokio::test]
async fn subtree_summary_mismatch_only_surfaces_on_audited_paths() {
    let st = storage();
    let shards = int_shards(MAX_ENTRIES * 3);
    let original = st
        .build_range_index(TABLE, KeyType::Int64, &shards)
        .await
        .unwrap();
    let Page::Internal(mut children) = page(&st, &original) else {
        panic!("internal page expected");
    };
    children[1].totals.row_count = StoredCount::Inline(MAX_ENTRIES as u64 * 7 + 1);
    children[2].totals.row_count = StoredCount::Inline(MAX_ENTRIES as u64 * 7 - 1);
    let mut broken = original.clone();
    broken.root = store_page(&st, &Page::Internal(children));
    let index = open(&st, &broken).await;
    let last_valid = Key::Int64(MAX_ENTRIES as i64 - 1);
    assert!(index.route(&last_valid).await.unwrap().is_some());
    assert_eq!(
        index.route(&Key::Int64(MAX_ENTRIES as i64)).await,
        Err(INVALID)
    );
    assert_eq!(index.verify_metadata().await, Err(INVALID));
    let mut cursor = index.cursor_from(&ALL, &last_valid).unwrap();
    assert_eq!(cursor.next_page(NonZeroUsize::MAX).await, Err(INVALID));
    assert_eq!(
        cursor.next().await.unwrap().unwrap().shard.file.range.lower,
        Some(last_valid)
    );
}

#[tokio::test]
async fn seek_and_splice_a_physical_shard_after_synthetic_wide_prefixes() {
    let st = storage();
    let table = TableDescriptor {
        id: TABLE,
        name: "items".into(),
        schema: [("id".into(), ColumnType::Utf8)].into(),
        key: "id".into(),
        format: TableFormat::Parquet,
        nullable_columns: Default::default(),
        column_ids: Default::default(),
    };
    let rows = ["m", "z"].map(|value| Row::from([("id".into(), Scalar::Utf8(value.into()))]));
    let bytes = snapshot::encode(&table, &rows).unwrap();
    let first_key = Key::Utf8("m".into());
    let lower = Some(Endpoint::Text("m".into()));
    let object = ObjectKey::partition(TABLE, COMMIT, 0);
    let mut shard = shard(0, Some(first_key.clone()), None);
    shard.file.row_count = rows.len() as u64;
    shard.file.payload_bytes = snapshot::validate_rows(&table, &rows).unwrap() as u64;
    shard.file.byte_size = bytes.len() as u64;
    shard.object_sha256 = ObjectHash::digest(&bytes);
    st.put(&object, bytes.clone(), WriteCondition::Create)
        .await
        .unwrap();
    let replacement_object = ObjectKey::partition(TABLE, Uuid::from_u128(3), 0);
    st.put(&replacement_object, bytes, WriteCondition::Create)
        .await
        .unwrap();
    let mut replacement = shard.clone();
    replacement.file.object = replacement_object.as_str().into();
    let io = IndexStore {
        storage: &st,
        table_id: TABLE,
        key_type: KeyType::Utf8,
    };
    let right_leaf = Page::Leaf(vec![Leaf {
        lower: lower.clone(),
        upper: None,
        object: shard.file.object.clone(),
        object_sha256: shard.object_sha256,
        row_count: shard.file.row_count,
        payload_bytes: shard.file.payload_bytes,
        byte_size: shard.file.byte_size,
    }]);
    let right = Child {
        lower,
        hash: store_page(&st, &right_leaf),
        totals: right_leaf.summarize(&io, true).await.unwrap(),
    };

    // The left child's summary represents the boundary without generating
    // billions of files. Its body is intentionally absent. The right child's
    // index metadata and bounded Parquet payload are both real.
    for prefix in [u32::MAX as u64, (1 << 53) - 1, u64::MAX] {
        let word = StoredCount::Inline(prefix);
        let left = Child {
            lower: None,
            hash: ObjectHash::digest(b"synthetic prefix"),
            totals: StoredRangeIndexTotals {
                shard_count: word,
                row_count: word,
                payload_bytes: word,
            },
        };
        let root = Page::Internal(vec![left.clone(), right.clone()]);
        let head = RangeIndexHead::new(
            store_page(&st, &root),
            root.summarize(&io, true).await.unwrap(),
            KeyType::Utf8,
        );
        let wire = serde_json::to_vec(&head).unwrap();
        assert!(wire.len() < 400);
        let head: RangeIndexHead = serde_json::from_slice(&wire).unwrap();
        let pinned = open(&st, &head).await;
        let rank = ExactCount::from(prefix) + &ExactCount::ONE;
        let totals = pinned.totals().await.unwrap();
        assert_eq!(totals.shard_count, rank);
        assert_eq!(totals.row_count, rank.clone() + &ExactCount::ONE);
        assert_eq!(
            totals.payload_bytes,
            ExactCount::from(prefix) + &shard.file.payload_bytes.into()
        );
        let (located, offset) = pinned.seek_row(&rank).await.unwrap().unwrap();
        assert_eq!(located.shard, shard);
        assert_eq!(offset, 1);
        assert!(pinned.seek_row(&totals.row_count).await.unwrap().is_none());
        let mut cursor = pinned.cursor_from(&ALL, &first_key).unwrap();
        assert_eq!(cursor.next().await.unwrap(), Some(located));
        assert!(cursor.next().await.unwrap().is_none());
        let stored = st
            .read(&object, shard.file.byte_size as usize)
            .await
            .unwrap();
        shard.verify_bytes(&stored.bytes).unwrap();
        assert_eq!(
            snapshot::decode_partition(&table, stored.bytes.into(), &shard.file).unwrap(),
            rows
        );
        assert_eq!(pinned.verify_metadata().await, Err(INVALID));

        let rewritten = pinned
            .splice(&shard.file.range, std::slice::from_ref(&replacement))
            .await
            .unwrap();
        let Page::Internal(children) = page(&st, &rewritten) else {
            panic!("internal page expected");
        };
        assert_eq!(children[0], left);
        assert_eq!(
            open(&st, &rewritten)
                .await
                .route(&first_key)
                .await
                .unwrap()
                .unwrap()
                .shard,
            replacement
        );
    }
}

#[tokio::test]
async fn deep_paths_resume_after_evicted_ancestors_and_allow_mutation() {
    let st = storage();
    let shards = int_shards(4);
    let base = st
        .build_range_index(TABLE, KeyType::Int64, &shards)
        .await
        .unwrap();
    let scheduler = ResourceScheduler::new(vec![(
        0,
        WorkerResources {
            max_threads: 1,
            memory_limit_bytes: 3 << 30,
            task_memory_limit_bytes: 1 << 30,
            control_memory_reserve_bytes: 256 << 20,
        },
    )])
    .unwrap();
    let scratch =
        RangeIndexScratch::reserve(&scheduler, RangeIndexScratch::MINIMUM_BYTES, true).unwrap();
    let leaf = st
        .open_range_index_charged(TABLE, &base, base.key_type, scratch)
        .await
        .unwrap();
    assert!(scheduler.usage()[0].2 < RangeIndexScratch::MINIMUM_BYTES);
    drop(leaf);
    assert_eq!(scheduler.usage()[0].2, 0);
    let Page::Leaf(entries) = page(&st, &base) else {
        panic!("one leaf expected");
    };
    let mut children = Vec::new();
    for leaf in entries {
        let lower = leaf.lower.clone();
        let totals = StoredRangeIndexTotals {
            shard_count: StoredCount::Inline(1),
            row_count: StoredCount::Inline(leaf.row_count),
            payload_bytes: StoredCount::Inline(leaf.payload_bytes),
        };
        let mut child = Child {
            lower,
            hash: store_page(&st, &Page::Leaf(vec![leaf])),
            totals,
        };
        for _ in 0..65 {
            child.hash = store_page(&st, &Page::Internal(vec![child.clone()]));
        }
        children.push(child);
    }
    let deep_pair = Child {
        lower: None,
        hash: store_page(&st, &Page::Internal(children.drain(..2).collect())),
        totals: StoredRangeIndexTotals {
            shard_count: StoredCount::Inline(2),
            row_count: StoredCount::Inline(14),
            payload_bytes: StoredCount::Inline(8192),
        },
    };
    children.insert(0, deep_pair);
    let mut deep = base;
    deep.root = store_page(&st, &Page::Internal(children));
    let scratch =
        RangeIndexScratch::reserve(&scheduler, RangeIndexScratch::MINIMUM_BYTES, true).unwrap();
    let index = st
        .open_range_index_charged(TABLE, &deep, deep.key_type, scratch)
        .await
        .unwrap();
    assert_eq!(scheduler.usage()[0].2, RangeIndexScratch::MINIMUM_BYTES);
    index.verify_metadata().await.unwrap();
    let mut cursor = index.cursor(&ALL).unwrap();
    for expected in &shards {
        assert_eq!(&cursor.next().await.unwrap().unwrap().shard, expected);
    }
    assert!(cursor.next().await.unwrap().is_none());
    let resume_at = Key::Int64(2);
    let mut resumed = index.cursor_from(&ALL, &resume_at).unwrap();
    assert_eq!(resumed.next().await.unwrap().unwrap().shard, shards[2]);
    assert_eq!(resumed.next().await.unwrap().unwrap().shard, shards[3]);
    assert!(resumed.next().await.unwrap().is_none());
    assert_eq!(
        index.shard_before(&resume_at).await.unwrap().unwrap().shard,
        shards[1]
    );
    let replacement = rewritten(&shards[3], 3);
    let next = index
        .splice(&replacement.file.range, std::slice::from_ref(&replacement))
        .await
        .unwrap();
    drop(resumed);
    drop(cursor);
    drop(index);
    assert_eq!(scheduler.usage()[0].2, 0);
    let index = open(&st, &next).await;
    assert_eq!(
        index
            .route(&Key::Int64(i64::MAX))
            .await
            .unwrap()
            .unwrap()
            .shard,
        replacement
    );
    index.verify_metadata().await.unwrap();
}

#[tokio::test]
async fn wide_comb_rewrite_reloads_evicted_parents_with_minimum_grant() {
    const DEPTH: usize = 65;
    const SIBLINGS: usize = MAX_ENTRIES - 1;
    const SHARDS: usize = DEPTH * SIBLINGS + 1;
    // The string contents alone exceed the grant if every ancestor lives
    // until the tail leaf is written. Each ancestor also has decoded child
    // records and would retain cloned output metadata for every prefix sibling.
    assert!(DEPTH * SIBLINGS * INLINE_KEY_BYTES > RangeIndexScratch::MINIMUM_BYTES as usize);
    fn fence(index: usize) -> Option<Key> {
        (index != 0 && index < SHARDS)
            .then(|| Key::Utf8(format!("{index:012}{}", "x".repeat(INLINE_KEY_BYTES - 12))))
    }

    let st = storage();
    let io = IndexStore {
        storage: &st,
        table_id: TABLE,
        key_type: KeyType::Utf8,
    };
    let store_shard = async |ordinal: usize| {
        let part = shard(ordinal as u32, fence(ordinal), fence(ordinal + 1));
        let leaf = Page::Leaf(vec![Leaf {
            lower: io
                .encode_bound(part.file.range.lower.as_ref())
                .await
                .unwrap(),
            upper: io
                .encode_bound(part.file.range.upper.as_ref())
                .await
                .unwrap(),
            object: part.file.object.clone(),
            object_sha256: part.object_sha256,
            row_count: part.file.row_count,
            byte_size: part.file.byte_size,
            payload_bytes: part.file.payload_bytes,
        }]);
        Child {
            lower: leaf.lower().clone(),
            hash: store_page(&st, &leaf),
            totals: leaf.summarize(&io, false).await.unwrap(),
        }
    };
    let mut tail = store_shard(SHARDS - 1).await;
    let mut evicted_parent = tail.hash;
    for level in (0..DEPTH).rev() {
        let mut children = Vec::with_capacity(MAX_ENTRIES);
        for ordinal in level * SIBLINGS..(level + 1) * SIBLINGS {
            children.push(store_shard(ordinal).await);
        }
        evicted_parent = tail.hash;
        children.push(tail);
        let page = Page::Internal(children);
        tail = Child {
            lower: page.lower().clone(),
            hash: store_page(&st, &page),
            totals: page.summarize(&io, false).await.unwrap(),
        };
    }
    let head = RangeIndexHead::new(tail.hash, tail.totals, KeyType::Utf8);
    let original = shard((SHARDS - 1) as u32, fence(SHARDS - 1), None);
    let replacement = rewritten(&original, (SHARDS - 1) as u32);
    let scheduler = ResourceScheduler::new(vec![(
        0,
        WorkerResources {
            max_threads: 1,
            memory_limit_bytes: 3 << 30,
            task_memory_limit_bytes: 1 << 30,
            control_memory_reserve_bytes: 256 << 20,
        },
    )])
    .unwrap();
    let open = || async {
        let scratch =
            RangeIndexScratch::reserve(&scheduler, RangeIndexScratch::MINIMUM_BYTES, false)
                .unwrap();
        st.open_range_index_charged(TABLE, &head, head.key_type, scratch)
            .await
            .unwrap()
    };
    let index = open().await;
    {
        let mut objects = st.backend().0.lock().unwrap();
        objects.creates.clear();
        objects.read_fault_after_create = Some((page_key(evicted_parent), ReadFault::Fail));
    }
    // The evicted parent must be fetched after staging the new leaf. The
    // original stack retained all ancestors and ignored this injected fault.
    assert_eq!(
        index
            .splice(&replacement.file.range, std::slice::from_ref(&replacement))
            .await,
        Err(StorageError::Unavailable)
    );
    assert_eq!(scheduler.usage()[0].2, RangeIndexScratch::MINIMUM_BYTES);
    assert!(!st.backend().0.lock().unwrap().creates.is_empty());
    drop(index);
    assert_eq!(scheduler.usage()[0].2, 0);

    let paused = Arc::new(tokio::sync::Notify::new());
    {
        let mut objects = st.backend().0.lock().unwrap();
        objects.creates.clear();
        objects.read_fault_after_create =
            Some((page_key(evicted_parent), ReadFault::Pause(paused.clone())));
    }
    let rewrite = async {
        let index = open().await;
        index
            .splice(&replacement.file.range, std::slice::from_ref(&replacement))
            .await
    };
    tokio::select! {
        outcome = rewrite => panic!("rewrite finished ahead of the pause: {outcome:?}"),
        result = nabedra_rt::time::timeout(std::time::Duration::from_secs(5), paused.notified()) => result.unwrap(),
    }
    assert_eq!(scheduler.usage()[0].2, 0);

    let index = open().await;
    let key = fence(SHARDS - 1).unwrap();
    assert_eq!(index.route(&key).await.unwrap().unwrap().shard, original);
    let changed = index
        .splice(&replacement.file.range, std::slice::from_ref(&replacement))
        .await
        .unwrap();
    drop(index);
    assert_eq!(scheduler.usage()[0].2, 0);
    let updated = st
        .open_range_index(TABLE, &changed, changed.key_type)
        .await
        .unwrap();
    updated.verify_metadata().await.unwrap();
    assert_eq!(
        updated.route(&key).await.unwrap().unwrap().shard,
        replacement
    );
    assert_eq!(
        updated.totals().await.unwrap().shard_count.as_u64(),
        Some(SHARDS as u64)
    );
    let (Page::Internal(before), Page::Internal(after)) = (page(&st, &head), page(&st, &changed))
    else {
        panic!("comb root changed shape");
    };
    assert_eq!(before[..SIBLINGS], after[..SIBLINGS]);
}

#[tokio::test]
async fn create_reconciles_matching_bytes_and_rejects_conflicting_bytes() {
    let st = storage();
    st.backend().0.lock().unwrap().ambiguous_create = true;
    let head = st
        .build_range_index(TABLE, KeyType::Int64, &[])
        .await
        .unwrap();
    let again = st
        .build_range_index(TABLE, KeyType::Int64, &[])
        .await
        .unwrap();
    // Both have a page of their own, which nobody can remove because of the other.
    assert_ne!(head, again);
    let pinned = open(&st, &head).await;
    assert_eq!(pinned.route(&Key::Int64(0)).await.unwrap(), None);
    let count = MAX_ENTRIES + 1;
    let inserted = pinned.splice(&ALL, &int_shards(count)).await.unwrap();
    assert_eq!(
        st.range_index_totals(TABLE, &inserted)
            .await
            .unwrap()
            .shard_count
            .as_u64(),
        Some(count as u64)
    );
    let key = page_key(head.root);
    {
        let mut objects = st.backend().0.lock().unwrap();
        assert_eq!(
            objects.creates.iter().collect::<BTreeSet<_>>().len(),
            objects.contents.len()
        );
        objects
            .contents
            .insert(key, b"different named bytes".to_vec());
    }
    let opened = st.open_range_index(TABLE, &head, KeyType::Int64).await;
    assert_eq!(opened.err(), Some(INVALID));
}
