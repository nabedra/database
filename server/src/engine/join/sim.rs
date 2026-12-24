//! Seeded runs of writes, joins, readers and removals over a bucket that fails.
//!
//! After every step the table has the rows of the last write that was shown, whole; a reader finds all
//! the files and index pages it started with; and a day after the last write nothing is left in the
//! bucket that nobody names. Removals also run while a write has its files and hasn't shown them yet.
use super::*;
use crate::{
    engine::Engine,
    storage::{
        CatalogFence, Namespace, ReaderPin, Unused,
        sim::{Fault, Rule, SimObjectStore},
    },
};
use nabedra_check::rng::SplitMix64;
use serde_json::{Value, json};
use std::sync::Arc;

const SEEDS: u64 = 60;
const STEPS: u64 = 60;
const HOUR_MS: u64 = 3_600_000;

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    /// Rows without a key, known by their number.
    Rows,
    Keyed,
    /// Keys that don't fit in a page of the index.
    LongKeys,
}

#[derive(Clone, Copy, PartialEq)]
enum Build {
    Real,
    /// The negative control: whoever removes files lets go of what readers have pinned.
    ForgetsReaders,
}

fn long(n: i64) -> String {
    format!("{n:0>300}")
}

struct Run {
    engine: Engine<SimObjectStore>,
    bucket: SimObjectStore,
    fence: CatalogFence,
    /// The numbers in the table, in order.
    rows: Vec<i64>,
    next: i64,
    readers: Vec<ReaderPin>,
    unused: Unused,
    /// How far the clock is ahead.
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
        storage
            .open_range_index(table.id, &snapshot.index, table.key_type())
            .await
            .expect("an index that is named is there")
            .verify_metadata()
            .await
            .expect("a page that is named is there");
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
        remove(
            &self.bucket,
            self.engine.storage(),
            &mut self.unused,
            &mut self.ahead,
            hours,
        )
        .await;
    }

    /// A write that takes hours to show what it wrote, while the removal goes on.
    async fn slowly(&mut self, id: Uuid, operation: &str, payload: Value, hours: u64) {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let head = format!("table-control/heads/{id}");
        self.bucket
            .inject(Rule::put(&head, Fault::Hold(gate.clone())));
        let mut unused = std::mem::take(&mut self.unused);
        let mut ahead = self.ahead;
        let write = self.send(operation, payload);
        let removal = async {
            for _ in 0..2_000 {
                if (self.bucket.fired().iter()).any(|(_, key, _)| key.contains(&head)) {
                    break;
                }
                nabedra_rt::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            remove(
                &self.bucket,
                self.engine.storage(),
                &mut unused,
                &mut ahead,
                hours,
            )
            .await;
            gate.add_permits(1_000);
        };
        let _ = tokio::join!(write, removal);
        (self.unused, self.ahead) = (unused, ahead);
    }

    fn files(&self) -> BTreeSet<String> {
        self.bucket.list("run/tables/").into_iter().collect()
    }
}

async fn remove(
    bucket: &SimObjectStore,
    storage: &Storage<SimObjectStore>,
    unused: &mut Unused,
    ahead: &mut u64,
    hours: u64,
) {
    for _ in 0..hours {
        *ahead += HOUR_MS;
        bucket.set_ahead(*ahead);
        for _ in 0..4 {
            let now = crate::node::queue_runtime::now_ms() + *ahead;
            // It goes on where it was when the bucket failed.
            let _ = unused.step(storage, now).await;
        }
    }
}

async fn run(seed: u64, kind: Kind, build: Build) -> (u64, usize) {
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
    let source =
        json!({"name": "source", "columns": [["n", "int"]], "key": "n", "format": "parquet"});
    let source = run.send("table.create", source).await.unwrap()["id"].clone();
    let one = json!({"table_id": source, "columns": ["n"], "values": [[1]]});
    run.send("table.insert_many", one).await.unwrap();
    // One row with this number.
    let plan = |n: i64| {
        let mut columns = vec![json!(["n", ["int", n.to_string()]])];
        if kind == Kind::LongKeys {
            columns.push(json!(["k", ["text", long(n)]]));
        }
        json!({"version": 2, "from": {"table": source, "columns": ["n"]},
            "steps": [{"do": "select", "columns": columns}]})
    };
    // No row. The index is then as it was when the table was new.
    let nothing = || {
        let mut nothing = plan(0);
        let none = json!({"do": "where", "all": [["lt", ["col", 0], ["int", "0"]]]});
        nothing["steps"].as_array_mut().unwrap().insert(0, none);
        nothing
    };
    if kind != Kind::Rows {
        let (columns, key) = match kind {
            Kind::LongKeys => (json!([["n", "int"], ["k", "text"]]), "k"),
            _ => (json!([["n", "int"]]), "n"),
        };
        let table = json!({"name": "t", "columns": columns, "key": key, "format": "parquet"});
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
        match choose.next_u64() % 20 {
            0..=7 => {
                let count = 1 + (choose.next_u64() % 5) as i64;
                let added: Vec<_> = (run.next..run.next + count).collect();
                run.next += count;
                let rows = if kind == Kind::LongKeys {
                    let keys: Vec<_> = added.iter().map(|n| long(*n)).collect();
                    json!({"table_id": id, "columns": ["n", "k"], "values": [added, keys]})
                } else {
                    json!({"table_id": id, "columns": ["n"], "values": [added]})
                };
                new.extend(added);
                run.send("table.insert_many", rows).await;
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
            // An empty table wants the page again that it had when it was empty before, and that page is
            // old enough to be removed.
            15 if seed % 4 == 1 => {
                run.bucket.clear_faults();
                let empty = json!({"plan": nothing(), "name": "t", "mode": "replace", "job": null});
                run.send("query.save", empty.clone()).await.unwrap();
                run.hours(19).await;
                let append = json!({"plan": plan(run.next), "name": "t", "mode": "append",
                    "job": null});
                run.next += 1;
                run.send("query.save", append).await.unwrap();
                new.clear();
                run.slowly(id, "query.save", empty, 4).await;
            }
            16 if step % 3 == 0 => {
                let empty = json!({"plan": nothing(), "name": "t", "mode": "replace", "job": null});
                new.clear();
                let hours = 1 + choose.next_u64() % 11;
                run.slowly(id, "query.save", empty, hours).await;
            }
            17 | 18 => {
                let append = json!({"plan": plan(run.next), "name": "t", "mode": "append",
                    "job": null});
                new.push(run.next);
                run.next += 1;
                let hours = 1 + choose.next_u64() % 11;
                run.slowly(id, "query.save", append, hours).await;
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
            if build == Build::ForgetsReaders {
                let _ = (run.engine.storage())
                    .release_reader_pin(id, reader.pin_id())
                    .await;
            }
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
        let index = &head.snapshot().index;
        let mut names = std::collections::HashSet::new();
        (run.engine.storage())
            .name_index_objects(table, index, &mut names)
            .await
            .unwrap();
        named.extend(names.iter().map(|one| format!("run/{one}")));
    }
    assert_eq!(run.files(), named, "seed {seed}");
    assert_eq!(run.read(run.head(id).await.snapshot()).await, run.rows);
    (run.joined, most - named.len())
}

fn kind(seed: u64) -> Kind {
    [Kind::Keyed, Kind::Rows, Kind::LongKeys][(seed % 3) as usize]
}

#[tokio::test]
async fn files_are_joined_and_removed_when_nobody_names_them() {
    let (mut joined, mut removed) = (0, 0);
    for seed in 0..SEEDS {
        let one = run(seed, kind(seed), Build::Real).await;
        joined += one.0;
        removed += one.1;
    }
    println!("{SEEDS} seeds: {joined} joins, {removed} objects removed at the end");
    assert!(joined > SEEDS / 2 && removed > SEEDS as usize);
}

/// The check can fail: a build that removes what a reader has pinned is caught.
#[tokio::test]
async fn a_build_that_forgets_its_readers_is_caught() {
    let mut caught = 0;
    for seed in 0..SEEDS / 4 {
        let one = tokio::task::LocalSet::new();
        let one = one.run_until(async {
            tokio::task::spawn_local(run(seed, kind(seed), Build::ForgetsReaders)).await
        });
        caught += u64::from(one.await.is_err());
    }
    println!("{caught} of {} seeds found an object missing", SEEDS / 4);
    assert!(caught > 0);
}
