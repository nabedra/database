//! Seeded runs of writes, joins, readers and removals over a bucket that fails.
//!
//! After every step the table has the rows of the last write that was shown, whole; a reader finds all
//! the files it started with; and a day after the last write no file is left that nobody names.
use super::*;
use crate::{
    engine::Engine,
    storage::{
        CatalogFence, Namespace, ReaderPin, Unused,
        sim::{Fault, SimObjectStore},
    },
};
use nabedra_check::rng::SplitMix64;
use serde_json::{Value, json};

const SEEDS: u64 = 40;
const STEPS: u64 = 60;
const HOUR_MS: u64 = 3_600_000;

struct Run {
    engine: Engine<SimObjectStore>,
    bucket: SimObjectStore,
    fence: CatalogFence,
    /// The numbers in the table, in order.
    rows: Vec<i64>,
    next: i64,
    readers: Vec<ReaderPin>,
    unused: Unused,
    /// How far the clock of the removal is ahead.
    ahead: u64,
    joined: u64,
}

impl Run {
    async fn send(&self, operation: &str, payload: Value) -> Option<Value> {
        let body = json!({
            "request_id": nabedra_rt::ids::uuid_v4(), "operation": operation, "payload": payload,
        });
        let body = serde_json::to_vec(&body).unwrap();
        let answer = self
            .engine
            .execute_table_request(&body, self.fence, None)
            .await;
        let answer = answer
            .inspect_err(|error| assert_ne!(error.status_code(), 400, "{error}"))
            .ok()?;
        assert_eq!(
            answer.status,
            200,
            "{}",
            String::from_utf8_lossy(&answer.body)
        );
        Some(serde_json::from_slice::<Value>(&answer.body).unwrap()["data"].take())
    }

    async fn head(&self, id: Uuid) -> LoadedTableHead {
        self.engine.storage().load_table_head(id).await.unwrap()
    }

    /// All rows of the files of a table as one of its heads has them.
    async fn read(&self, snapshot: &crate::storage::TableSnapshot) -> Vec<i64> {
        let (storage, pool) = (self.engine.storage(), self.engine.worker_pool());
        let table = &snapshot.descriptor;
        let mut rows = Vec::new();
        for shard in shards_of(storage, pool, snapshot).await.unwrap().0 {
            let key = ObjectKey::parse_partition(&shard.file.object, table.id).unwrap();
            let object = storage
                .read(&key, 1 << 20)
                .await
                .expect("a file that is named is there");
            shard.verify_bytes(&object.bytes).unwrap();
            let file = ColumnFile::open(table, object.bytes.into(), shard.file.row_count).unwrap();
            if !table.is_keyed() {
                let first = match shard.file.range.lower {
                    Some(crate::protocol::Key::Int64(first)) => first,
                    _ => 0,
                };
                assert_eq!(first, rows.len() as i64, "rows are known by their number");
            }
            let every = 0..file.rows();
            for batch in file
                .batches(table, &[0], std::slice::from_ref(&every))
                .unwrap()
            {
                let batch = batch.unwrap();
                let values = arrow_array::cast::AsArray::as_primitive::<
                    arrow_array::types::Int64Type,
                >(batch.column(0));
                rows.extend(values.values().iter().copied());
            }
        }
        rows
    }

    /// Goes on with the removal for some hours.
    async fn hours(&mut self, hours: u64) {
        for _ in 0..hours {
            self.ahead += HOUR_MS;
            for _ in 0..4 {
                let now = crate::node::queue_runtime::now_ms() + self.ahead;
                // It goes on where it was when the bucket failed.
                let _ = self.unused.step(self.engine.storage(), now).await;
            }
        }
    }

    fn files(&self) -> BTreeSet<String> {
        let files = self.bucket.list("run/tables/").into_iter();
        files.filter(|key| key.ends_with(".parquet")).collect()
    }
}

async fn run(seed: u64, keyed: bool) -> (u64, usize) {
    let (pool, _workers) = WorkerPool::start_with_resources(
        crate::config::WorkerResources::default(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let bucket = SimObjectStore::new();
    let storage = Storage::new(bucket.clone(), Namespace::new("run").unwrap());
    let engine = Engine::new(storage, pool, "1 MiB".parse().unwrap());
    let fence = CatalogFence {
        run_id: nabedra_rt::ids::uuid_v4(),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(fence, false)
        .await
        .unwrap();
    let mut run = Run {
        engine,
        bucket,
        fence,
        rows: Vec::new(),
        next: 0,
        readers: Vec::new(),
        unused: Unused::default(),
        ahead: 0,
        joined: 0,
    };
    let source = json!({"name": "source", "schema": {"n": "int64"}, "key": "n", "format": "parquet",
        "nullable_columns": []});
    let source = run.send("table.create", source).await.unwrap()["id"].clone();
    let one = json!({"table_id": source, "rows": [{"n": 1}]});
    run.send("table.insert_many", one).await.unwrap();
    // One row with this number.
    let plan = |n: i64| {
        json!({"version": 2, "from": {"table": source},
            "steps": [{"do": "select", "columns": [["n", ["int", n.to_string()]]]}]})
    };
    if keyed {
        let table = json!({"name": "t", "schema": {"n": "int64"}, "key": "n", "format": "parquet",
            "nullable_columns": []});
        run.send("table.create", table).await.unwrap();
    } else {
        let table = json!({"plan": plan(0), "name": "t", "mode": "create", "job": null});
        run.send("query.save", table).await.unwrap();
        (run.rows, run.next) = (vec![0], 1);
    }
    let head = run
        .engine
        .storage()
        .resolve_table_name("t", fence)
        .await
        .unwrap();
    let id = head.table_id();
    let mut choose = SplitMix64::new(seed);
    let target: PartitionSize = "1 MiB".parse().unwrap();
    for step in 0..STEPS {
        run.bucket.random_faults(
            choose.next_u64(),
            10,
            vec![Fault::Status(503), Fault::LostResponse],
        );
        let mut new = run.rows.clone();
        match choose.next_u64() % 16 {
            0..=7 => {
                let count = 1 + (choose.next_u64() % 5) as i64;
                let added: Vec<_> = (run.next..run.next + count).collect();
                run.next += count;
                let rows: Vec<_> = added.iter().map(|n| json!({"n": n})).collect();
                new.extend(added);
                run.send("table.insert_many", json!({"table_id": id, "rows": rows}))
                    .await;
            }
            8 | 9 => {
                let append = json!({"plan": plan(run.next), "name": "t", "mode": "append",
                    "job": null});
                new.push(run.next);
                run.next += 1;
                run.send("query.save", append).await;
            }
            10 if step % 3 == 0 => {
                let replace = json!({"plan": plan(run.next), "name": "t", "mode": "replace",
                    "job": null});
                new = vec![run.next];
                run.next += 1;
                run.send("query.save", replace).await;
            }
            11 | 12 => {
                let (storage, pool) = (run.engine.storage(), run.engine.worker_pool());
                if let Ok(true) = join(storage, pool, id, target).await {
                    run.joined += 1;
                }
            }
            13 => {
                let pin = nabedra_rt::ids::uuid_v4();
                if let Ok(pin) = run.engine.storage().pin_table_reader(id, fence, pin).await {
                    run.readers.push(pin);
                }
            }
            14 if !run.readers.is_empty() => {
                let at = choose.next_u64() as usize % run.readers.len();
                let pin = run.readers.swap_remove(at);
                run.bucket.clear_faults();
                run.engine
                    .storage()
                    .release_reader_pin(id, pin.pin_id())
                    .await
                    .unwrap();
            }
            _ => run.hours(choose.next_u64() % 30).await,
        }
        run.bucket.clear_faults();
        run.bucket.apply_delayed();
        let now = run.read(run.head(id).await.snapshot()).await;
        assert!(
            now == run.rows || now == new,
            "seed {seed}, step {step}: {now:?}"
        );
        run.rows = now;
        for reader in &run.readers {
            run.read(reader.snapshot()).await;
        }
    }
    let most = run.files().len();
    for pin in run.head(id).await.reader_pins().collect::<Vec<_>>() {
        run.engine
            .storage()
            .release_reader_pin(id, pin)
            .await
            .unwrap();
    }
    run.hours(26).await;
    let mut named = BTreeSet::new();
    for table in [id, serde_json::from_value(source).unwrap()] {
        let head = run.head(table).await;
        let shards = shards_of(
            run.engine.storage(),
            run.engine.worker_pool(),
            head.snapshot(),
        );
        let shards = shards.await.unwrap().0;
        named.extend(shards.iter().map(|one| format!("run/{}", one.file.object)));
    }
    assert_eq!(run.files(), named, "seed {seed}");
    assert_eq!(run.read(run.head(id).await.snapshot()).await, run.rows);
    (run.joined, most - named.len())
}

#[tokio::test]
async fn files_are_joined_and_removed_when_nobody_names_them() {
    let (mut joined, mut removed) = (0, 0);
    for seed in 0..SEEDS {
        let one = run(seed, seed % 2 == 0).await;
        joined += one.0;
        removed += one.1;
    }
    println!("{SEEDS} seeds: {joined} joins, {removed} files removed at the end");
    assert!(joined > SEEDS / 2 && removed > SEEDS as usize);
}
