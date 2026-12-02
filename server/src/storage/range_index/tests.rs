use super::{
    codec::MAX_ENTRIES,
    keys::{Endpoint, MAX_KEY_OBJECT_BYTES},
    *,
};
use crate::{
    protocol::{MAX_CATALOG_BYTES, TableFormat},
    storage::{Catalog, CatalogEntry, Download, Namespace, PartitionFile, TableData},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::Mutex,
};

const TABLE: Uuid = Uuid::from_u128(1);
const COMMIT: Uuid = Uuid::from_u128(2);
const ALL: KeyRange = KeyRange {
    lower: None,
    upper: None,
};
const PREFIX: &str = "range-index-test";

#[derive(Default)]
struct MemoryStore(Mutex<Objects>);

#[derive(Default)]
struct Objects {
    contents: BTreeMap<String, Vec<u8>>,
    creates: Vec<String>,
    reads: Vec<String>,
    ambiguous_create: bool,
}

impl ObjectStore for MemoryStore {
    async fn get(&self, key: &str) -> Result<Download, StorageError> {
        let mut objects = self.0.lock().unwrap();
        objects.reads.push(key.to_owned());
        let bytes = objects.contents.get(key).ok_or(StorageError::NotFound)?;
        Ok(Download::from_bytes(bytes.clone(), "test-etag".into()))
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

fn storage() -> Storage<MemoryStore> {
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
        .build_range_index(TABLE, ColumnType::Int64, &shards)
        .await
        .unwrap();
    assert_eq!(head.height, 1);
    assert_eq!(head.shard_count, count as u64);
    assert_eq!(head.row_count, count as u64 * 7);
    assert_eq!(head.payload_bytes, count as u64 * 4096);

    let mut legacy = Catalog::empty();
    legacy.tables.insert(
        "large".into(),
        CatalogEntry {
            id: TABLE,
            schema: BTreeMap::from([("id".into(), ColumnType::Int64)]),
            key: "id".into(),
            format: TableFormat::Parquet,
            data: TableData::Partitioned {
                files: shards.iter().map(|shard| shard.file.clone()).collect(),
            },
            row_count: head.row_count,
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
        assert_eq!(routed.ordinal, ordinal as u64);
        assert_eq!(routed.shard, shards[ordinal]);
    }
    assert_eq!(st.backend().0.lock().unwrap().reads.len(), 5);
    assert_eq!(pinned.route(&Key::Utf8("wrong".into())).await, Err(INVALID));
    assert_eq!(pinned.shard_at(count as u64).await.unwrap(), None);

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
            .map(|shard| shard.ordinal)
            .collect::<Vec<_>>(),
        vec![key as u64, key as u64 + 1, key as u64 + 2]
    );
    assert!(cursor.next_page(limit).await.unwrap().is_empty());
    assert_eq!(
        pinned
            .cursor_from(&ALL, key as u64)
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .ordinal,
        key as u64
    );

    let full_leaf = KeyRange {
        lower: Some(Key::Int64(key)),
        upper: Some(Key::Int64(key + MAX_ENTRIES as i64)),
    };
    st.backend().0.lock().unwrap().reads.clear();
    assert_eq!(
        pinned.range_totals(&full_leaf).await.unwrap().shard_count,
        MAX_ENTRIES as u64
    );
    assert!(st.backend().0.lock().unwrap().reads.is_empty());

    let Page::Internal(old_children) = page(&st, &head) else {
        panic!("root must be internal");
    };
    let index = count / 2;
    let start = index as u64;
    let replacement = rewritten(&shards[index], index as u32);
    st.backend().0.lock().unwrap().creates.clear();
    let next = pinned
        .splice(start..start + 1, std::slice::from_ref(&replacement))
        .await
        .unwrap();
    {
        let objects = st.backend().0.lock().unwrap();
        assert_eq!(objects.creates.len(), usize::from(head.height) + 1);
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
            .shard_at(start)
            .await
            .unwrap()
            .unwrap()
            .shard,
        replacement
    );
    assert_eq!(
        pinned.shard_at(start).await.unwrap().unwrap().shard,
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
    let split = pinned.splice(0..2, &first_two).await.unwrap();
    assert_eq!(split.height, 2);
    assert_eq!(split.shard_count, head.shard_count + 1);
    assert_eq!(st.backend().0.lock().unwrap().creates.len(), 5);
    let expanded = open(&st, &split).await;
    expanded.verify_metadata().await.unwrap();
    assert_eq!(
        expanded
            .route(&Key::Int64(0))
            .await
            .unwrap()
            .unwrap()
            .ordinal,
        1
    );
    assert_eq!(
        expanded.route(&Key::Int64(1)).await.unwrap().unwrap().shard,
        first_two[2]
    );
    assert_eq!(
        expanded
            .route(&Key::Int64(2))
            .await
            .unwrap()
            .unwrap()
            .ordinal,
        3
    );

    let mut all = expanded.cursor(&ALL).unwrap();
    let mut seen = 0;
    while let Some(shard) = all.next().await.unwrap() {
        assert_eq!(shard.ordinal, seen);
        seen += 1;
    }
    assert_eq!(seen, split.shard_count);
}

#[tokio::test]
async fn cross_page_delete_and_replanning_preserve_other_shards() {
    let st = storage();
    let shards = int_shards(MAX_ENTRIES * 3);
    let base = st
        .build_range_index(TABLE, ColumnType::Int64, &shards)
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
    // staged head and replan from the winner's shifted ordinals.
    let loser = reader
        .splice(right as u64..right as u64 + 1, std::slice::from_ref(&other))
        .await
        .unwrap();
    let winner = reader
        .splice(left as u64..left as u64 + 2, std::slice::from_ref(&merged))
        .await
        .unwrap();
    assert_ne!(winner.root, loser.root);
    let winning = open(&st, &winner).await;
    winning.verify_metadata().await.unwrap();
    let key = Key::Int64(right as i64);
    let ordinal = winning.route(&key).await.unwrap().unwrap().ordinal;
    assert_eq!(ordinal, right as u64 - 1);
    let final_head = winning
        .splice(ordinal..ordinal + 1, std::slice::from_ref(&other))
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
        .splice(1..final_head.shard_count, &[last.clone()])
        .await
        .unwrap();
    assert_eq!(erase.height, 0);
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
    let empty = remaining.splice(0..2, &[]).await.unwrap();
    assert_eq!(empty.totals(), RangeIndexTotals::default());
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
        .build_range_index(TABLE, ColumnType::Utf8, &shards)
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
            .ordinal,
        0
    );
    assert_eq!(
        pinned.route(&lower).await.unwrap().unwrap().shard,
        shards[1]
    );
    assert_eq!(
        pinned.route(&upper).await.unwrap().unwrap().shard,
        shards[2]
    );
    assert_eq!(
        pinned
            .route(&Key::Utf8(format!("{prefix}c")))
            .await
            .unwrap()
            .unwrap()
            .ordinal,
        2
    );
    let mut cursor = pinned.cursor(&ALL).unwrap();
    assert_eq!(cursor.next_page(NonZeroUsize::MAX).await.unwrap().len(), 1);
    assert_eq!(
        cursor.next_page(NonZeroUsize::MAX).await.unwrap()[0].ordinal,
        1
    );
    assert_eq!(
        cursor.next_page(NonZeroUsize::MAX).await.unwrap()[0].ordinal,
        2
    );
    let replacement = rewritten(&shards[1], 1);
    st.backend().0.lock().unwrap().creates.clear();
    pinned.splice(1..2, &[replacement]).await.unwrap();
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
        .build_range_index(TABLE, ColumnType::Int64, &shards)
        .await
        .unwrap();
    assert!(
        st.open_range_index(TABLE, &head, ColumnType::Utf8)
            .await
            .is_err()
    );
    let json = serde_json::to_value(&head).unwrap();
    assert_eq!(json["layout"], "range_index_v1");
    let mut wrong = json.clone();
    wrong["root"] = serde_json::Value::String(head.root.to_string().to_uppercase());
    assert!(serde_json::from_value::<RangeIndexHead>(wrong).is_err());
    let mut wrong = json.clone();
    wrong["layout"] = serde_json::Value::String("range_index_v2".into());
    assert!(serde_json::from_value::<RangeIndexHead>(wrong).is_err());
    let mut wrong = json;
    wrong["shard_count"] = serde_json::json!(4);
    let wrong = serde_json::from_value::<RangeIndexHead>(wrong).unwrap();
    assert_eq!(
        st.open_range_index(TABLE, &wrong, ColumnType::Int64)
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
    for (offset, value) in [(0, 0), (4, 2), (5, 0), (7, u8::MAX), (8, u8::MAX), (12, 1)] {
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
        .build_range_index(TABLE, ColumnType::Int64, &shards)
        .await
        .unwrap();
    let Page::Internal(mut children) = page(&st, &original) else {
        panic!("internal page expected");
    };
    children[1].totals.row_count += 1;
    children[2].totals.row_count -= 1;
    let mut broken = original.clone();
    broken.root = store_page(&st, &Page::Internal(children));
    let index = open(&st, &broken).await;
    let last_valid = MAX_ENTRIES as u64 - 1;
    assert!(index.shard_at(last_valid).await.unwrap().is_some());
    assert_eq!(index.shard_at(last_valid + 1).await, Err(INVALID));
    assert_eq!(index.verify_metadata().await, Err(INVALID));
    let mut cursor = index.cursor_from(&ALL, last_valid).unwrap();
    assert_eq!(cursor.next_page(NonZeroUsize::MAX).await, Err(INVALID));
    assert_eq!(cursor.next().await.unwrap().unwrap().ordinal, last_valid);
}

#[tokio::test]
async fn totals_are_checked_u64s_independent_of_request_limits() {
    let st = storage();
    let mut shards = int_shards(2);
    shards[0].file.row_count = u64::MAX - shards[1].file.row_count;
    shards[0].file.payload_bytes = u64::MAX - shards[1].file.payload_bytes;
    let head = st
        .build_range_index(TABLE, ColumnType::Int64, &shards)
        .await
        .unwrap();
    assert_eq!(head.row_count, u64::MAX);
    assert_eq!(head.payload_bytes, u64::MAX);
    let index = open(&st, &head).await;
    index.verify_metadata().await.unwrap();
    assert_eq!(index.range_totals(&ALL).await.unwrap().row_count, u64::MAX);

    let Page::Leaf(mut corrupted) = page(&st, &head) else {
        panic!("single leaf expected");
    };
    corrupted[0].row_count += 1;
    let mut corrupted_head = head.clone();
    corrupted_head.root = store_page(&st, &Page::Leaf(corrupted));
    assert_eq!(
        st.open_range_index(TABLE, &corrupted_head, head.key_type)
            .await
            .err(),
        Some(INVALID)
    );

    let mut overflow = shards[1].clone();
    overflow.file.payload_bytes += 1;
    assert_eq!(
        index.splice(1..2, &[overflow]).await,
        Err(StorageError::LimitExceeded)
    );
    shards[1].file.row_count += 1;
    assert_eq!(
        st.build_range_index(TABLE, ColumnType::Int64, &shards)
            .await,
        Err(StorageError::LimitExceeded)
    );
}

#[tokio::test]
async fn create_reconciles_matching_bytes_and_rejects_conflicting_bytes() {
    let st = storage();
    st.backend().0.lock().unwrap().ambiguous_create = true;
    let head = st
        .build_range_index(TABLE, ColumnType::Int64, &[])
        .await
        .unwrap();
    let again = st
        .build_range_index(TABLE, ColumnType::Int64, &[])
        .await
        .unwrap();
    assert_eq!(head, again);
    let pinned = open(&st, &head).await;
    assert_eq!(pinned.route(&Key::Int64(0)).await.unwrap(), None);
    let count = MAX_ENTRIES + 1;
    let inserted = pinned.splice(0..0, &int_shards(count)).await.unwrap();
    assert_eq!(inserted.shard_count, count as u64);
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
    assert_eq!(
        st.build_range_index(TABLE, ColumnType::Int64, &[]).await,
        Err(INVALID)
    );
}
