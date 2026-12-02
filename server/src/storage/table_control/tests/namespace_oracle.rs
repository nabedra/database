use super::*;
use nabedra_check::rng::SplitMix64;
use std::collections::BTreeMap;

const SEEDS: [u64; 2] = [0x6a09_e667_f3bc_c909, 0x510e_527f_ade6_82d1];
const NAMES: usize = 96;
const STEPS: usize = 126;

type Members = BTreeMap<String, Uuid>;

struct Snapshot {
    expected: Vec<(String, Uuid)>,
    offset: usize,
    cursor: Option<Uuid>,
}

impl Snapshot {
    fn new(model: &Members) -> Self {
        Self {
            expected: model
                .iter()
                .map(|(name, &table)| (name.clone(), table))
                .collect(),
            offset: 0,
            cursor: None,
        }
    }

    async fn advance(
        &mut self,
        store: &Storage<SimObjectStore>,
        limit: usize,
        context: &str,
    ) -> bool {
        let root = store.load_table_namespace().await.unwrap();
        let page = store
            .namespace_membership_page(&root, self.cursor, limit)
            .await
            .unwrap_or_else(|error| panic!("{context}: cannot read membership page: {error:?}"));
        let end = self.offset + page.entries.len();
        assert!(
            end <= self.expected.len(),
            "{context}: extra entries after offset {}",
            self.offset
        );
        assert_eq!(
            page.entries,
            self.expected[self.offset..end],
            "{context}: membership mismatch at offset {}",
            self.offset
        );
        if page.next.is_none() {
            assert_eq!(
                end,
                self.expected.len(),
                "{context}: membership ended too soon"
            );
        } else {
            assert_ne!(
                page.next, self.cursor,
                "{context}: membership cursor repeated"
            );
        }
        self.offset = end;
        self.cursor = page.next;
        self.cursor.is_some()
    }

    async fn finish(&mut self, store: &Storage<SimObjectStore>, limit: usize, context: &str) {
        for _ in 0..=NAMES * 2 {
            if !self.advance(store, limit, context).await {
                return;
            }
        }
        panic!("{context}: membership pagination did not terminate");
    }
}

struct Replay {
    binding: TableRequestBinding,
    commit: Uuid,
    status: u16,
}

impl Replay {
    fn create(binding: TableRequestBinding) -> Self {
        Self {
            commit: id(binding.request_id().as_u128() + 500),
            binding,
            status: 200,
        }
    }

    async fn check(&self, store: &Storage<SimObjectStore>, context: &str) -> Decision {
        let record = store
            .load_table_request(self.binding.request_id())
            .await
            .unwrap();
        assert_eq!(
            record, self.binding,
            "{context}: durable request binding changed"
        );
        let replayed = store
            .replay_table_request(&record, budget())
            .await
            .unwrap()
            .expect("acknowledged request has no decision");
        assert_eq!(
            (replayed.id, replayed.response_status),
            (self.commit, self.status),
            "{context}: replay changed the decision"
        );
        if self.status == 200 && record.create_name().is_some() {
            let response: serde_json::Value =
                serde_json::from_str(&replayed.response_body).unwrap();
            assert_eq!(
                response["data"]["id"],
                json!(record.table_id()),
                "{context}"
            );
        }
        replayed
    }
}

fn choose(rng: &mut SplitMix64, limit: usize) -> usize {
    (rng.next_u64() % limit as u64) as usize
}

async fn describe(
    store: &Storage<SimObjectStore>,
    current: CatalogFence,
    name: &str,
    expected: Option<Uuid>,
    context: &str,
) {
    match expected {
        Some(table) => {
            let head = store
                .resolve_table_name(name, current)
                .await
                .unwrap_or_else(|error| panic!("{context}: describe {name}: {error:?}"));
            assert_eq!(
                head.table_id(),
                table,
                "{context}: describe bound the wrong UUID"
            );
            assert_eq!(head.snapshot().descriptor.name, name, "{context}");
            assert_eq!(head.state(), TableHeadState::Live, "{context}");
            assert_eq!(head.fence(), current, "{context}: stale head fence");
        }
        None => assert_eq!(
            store.resolve_table_name(name, current).await,
            Err(StorageError::NotFound),
            "{context}: absent name was described"
        ),
    }
}

async fn create(
    store: &Storage<SimObjectStore>,
    current: CatalogFence,
    name: &str,
    table: Uuid,
    request: u128,
) -> Replay {
    let binding = reserve(store, current, table, name, request).await;
    store
        .finish_table_create(current, table, name)
        .await
        .unwrap();
    Replay::create(binding)
}

async fn retire(
    store: &Storage<SimObjectStore>,
    name: &str,
    current: CatalogFence,
    request: u128,
    release_name: bool,
) -> Replay {
    let head = store.resolve_table_name(name, current).await.unwrap();
    let table = head.table_id();
    let binding = drop_table_with_request(store, head, request).await;
    if release_name {
        store.finish_table_drop(current, table).await.unwrap();
    }
    Replay {
        binding,
        commit: id(request + 450),
        status: 200,
    }
}

async fn check_unstaged_namespace_page(
    store: &Storage<SimObjectStore>,
    backend: &SimObjectStore,
    current: CatalogFence,
    context: &str,
) {
    let name = "tenant_pending_publish";
    let (binding, snapshot, decision) =
        create_candidate(store, current, id(50_000), name, 51_000).await;
    let catalog = key(ObjectKey::table_namespace());
    let before = backend.object(&catalog);
    let faults = backend.fired().len();
    backend.inject(Rule::put(
        "table-control/namespace-pages/",
        Fault::Status(503),
    ));
    let reservation = store
        .reserve_table(current, &binding, name, snapshot.clone(), decision.clone())
        .await;
    assert_eq!(
        backend.fired().len(),
        faults + 1,
        "{context}: page fault missed"
    );
    assert_eq!(
        backend.object(&catalog),
        before,
        "{context}: unstaged namespace page was published"
    );
    assert!(
        matches!(reservation, Err(StorageError::Ambiguous)),
        "{context}: unstaged page returned {reservation:?}"
    );
    describe(store, current, name, None, context).await;
    assert!(matches!(
        store
            .reserve_table(current, &binding, name, snapshot, decision)
            .await
            .unwrap(),
        TableCreateReservation::Reserved(_)
    ));
    describe(store, current, name, None, context).await;
    store
        .finish_table_create(current, binding.table_id(), name)
        .await
        .unwrap();
    let retired = retire(store, name, current, 52_000, true).await;
    retired.check(store, context).await;
}

async fn check_reuse(
    store: &Storage<SimObjectStore>,
    model: &mut Members,
    current: CatalogFence,
    name: &str,
    former: &Replay,
    context: &str,
) {
    let mut snapshot = Snapshot::new(model);
    assert!(snapshot.advance(store, 1, context).await);
    let drop = retire(store, name, current, 55_000, true).await;
    assert_eq!(model.remove(name), Some(former.binding.table_id()));
    let successor = id(56_000);
    create(store, current, name, successor, 57_000).await;
    model.insert(name.to_owned(), successor);
    let original = former.check(store, context).await;
    let rebound = store
        .bind_table_request(
            former.binding.request_id(),
            successor,
            original.request_body.as_bytes(),
            current,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        rebound, former.binding,
        "{context}: duplicate create request ID was rebound to its successor"
    );
    let replayed_drop = drop.check(store, context).await;
    let head = store.resolve_table_name(name, current).await.unwrap();
    let changed_body = json!({
        "request_id": replayed_drop.request_id,
        "operation": "table.drop",
        "payload": {"table_id": successor},
    })
    .to_string();
    assert_eq!(
        store
            .bind_table_request(
                replayed_drop.request_id,
                successor,
                changed_body.as_bytes(),
                current,
                Some(&head),
            )
            .await,
        Err(StorageError::Conflict),
        "{context}: duplicate drop request ID accepted a successor UUID"
    );
    describe(store, current, name, Some(successor), context).await;
    snapshot.finish(store, 9, context).await;
}

async fn interrupted_recovery(
    store: &Storage<SimObjectStore>,
    backend: &SimObjectStore,
    model: &mut Members,
    current: CatalogFence,
    rng: &mut SplitMix64,
    context: &str,
) -> (Storage<SimObjectStore>, CatalogFence) {
    let members = model.keys().cloned().collect::<Vec<_>>();
    let later = members.len() - 12;
    let failing = model[&members[later + choose(rng, 12)]];
    let victim = members[choose(rng, 12)].clone();
    let pending = reserve(store, current, id(60_000), "tenant_reserved", 61_000).await;
    describe(store, current, "tenant_reserved", None, context).await;
    let mut snapshot = Snapshot::new(model);
    assert!(snapshot.advance(store, 1, context).await);
    let dropped = retire(store, &victim, current, 62_000, false).await;
    let next = fence(current.scheduler_term + 1);
    let frozen = store
        .freeze_table_namespace(current, next, FenceTransition::Takeover)
        .await
        .unwrap();
    let fault_count = backend.fired().len();
    backend.inject(Rule::get(
        &key(ObjectKey::table_head(failing)),
        Fault::Status(404),
    ));
    assert_eq!(
        store.recover_table_namespace(next).await,
        Err(StorageError::InvalidCatalog),
        "{context}: recovery skipped a late page or accepted a missing live head"
    );
    assert_eq!(
        backend.fired().len(),
        fault_count + 1,
        "{context}: recovery fault missed"
    );
    assert_eq!(
        store.load_table_namespace().await.unwrap(),
        frozen,
        "{context}: partial thaw"
    );
    assert_eq!(
        store.resolve_table_name(&victim, current).await,
        Err(StorageError::Conflict)
    );
    let restarted = storage(backend.clone());
    let recovered = restarted.recover_table_namespace(next).await.unwrap();
    assert!(!recovered.is_frozen(), "{context}: restart never thawed");
    model.remove(&victim);
    model.insert("tenant_reserved".to_owned(), pending.table_id());
    Replay::create(pending).check(&restarted, context).await;
    dropped.check(&restarted, context).await;
    snapshot.finish(&restarted, 11, context).await;
    Snapshot::new(model).finish(&restarted, 7, context).await;
    for (name, &table) in model.iter() {
        describe(&restarted, next, name, Some(table), context).await;
    }
    describe(&restarted, next, &victim, None, context).await;
    (restarted, next)
}

async fn run(seed: u64) {
    let mut rng = SplitMix64::new(seed);
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    let current = fence(1);
    store
        .initialize_table_namespace(current, None)
        .await
        .unwrap();
    // With 1 KiB pages a leaf holds at most 10 of these 64-byte names and a
    // branch holds at most 5 child ranges. 96 names necessarily split the root.
    let names = (0..NAMES)
        .map(|index| format!("tenant_{index:03}_{}", "x".repeat(53)))
        .collect::<Vec<_>>();
    let mut insertion_order = (0..NAMES).collect::<Vec<_>>();
    for limit in (2..=NAMES).rev() {
        let index = choose(&mut rng, limit);
        insertion_order.swap(limit - 1, index);
    }
    let mut model = Members::new();
    let mut history = Vec::new();
    for index in insertion_order {
        let table = id(1_000 + index as u128);
        history.push(
            create(
                &store,
                current,
                &names[index],
                table,
                10_000 + index as u128,
            )
            .await,
        );
        model.insert(names[index].clone(), table);
    }
    let context = format!("seed={seed:#018x}");
    check_unstaged_namespace_page(&store, &backend, current, &context).await;
    let selected = NAMES - 1;
    let former = history
        .iter()
        .find(|r| r.binding.table_id() == model[&names[selected]])
        .unwrap();
    check_reuse(
        &store,
        &mut model,
        current,
        &names[selected],
        former,
        &context,
    )
    .await;

    let mut snapshot = None;
    let mut coverage = [0; 7];
    for step in 0..STEPS {
        let operation = choose(&mut rng, coverage.len());
        let index = choose(&mut rng, NAMES / 4) + NAMES / 2;
        let name = &names[index];
        let table = id(20_000 + step as u128);
        let request = 1_000_000 + 1_000 * step as u128;
        let context = format!("{context} step={step} op={operation} name={name}");
        coverage[operation] += 1;
        match operation {
            0 if model.contains_key(name) => {
                let (binding, candidate, decision) =
                    create_candidate(&store, current, table, name, request).await;
                let result = store
                    .reserve_table(current, &binding, name, candidate, decision)
                    .await
                    .unwrap();
                let TableCreateReservation::Rejected(rejection) = result else {
                    panic!("{context}: duplicate name accepted");
                };
                assert_eq!(rejection.response_status, 409, "{context}");
                history.push(Replay {
                    binding,
                    commit: id(request + 500),
                    status: 409,
                });
            }
            0 => {
                history.push(create(&store, current, name, table, request).await);
                model.insert(name.clone(), table);
            }
            1 if model.contains_key(name) => {
                history.push(retire(&store, name, current, request, true).await);
                model.remove(name);
            }
            1 | 2 => describe(&store, current, name, model.get(name).copied(), &context).await,
            3 if snapshot.is_none() => {
                let mut opened = Snapshot::new(&model);
                if opened
                    .advance(&store, 1 + choose(&mut rng, 9), &context)
                    .await
                {
                    snapshot = Some(opened);
                }
            }
            3 | 4 => {
                if let Some(mut pending) = snapshot.take()
                    && pending
                        .advance(&store, 1 + choose(&mut rng, 9), &context)
                        .await
                {
                    snapshot = Some(pending);
                }
            }
            5 => {
                let replay = &history[choose(&mut rng, history.len())];
                replay.check(&store, &context).await;
            }
            6 => {
                Snapshot::new(&model)
                    .finish(&store, 5 + choose(&mut rng, 12), &context)
                    .await;
            }
            _ => unreachable!(),
        }
    }
    assert!(
        coverage.iter().all(|&count| count > 0),
        "{context}: uncovered operation {coverage:?}"
    );
    let (restarted, _) =
        interrupted_recovery(&store, &backend, &mut model, current, &mut rng, &context).await;
    if let Some(mut open) = snapshot {
        open.finish(&restarted, 11, &context).await;
    }
    println!(
        "{context} steps={STEPS} coverage={coverage:?} live={}",
        model.len()
    );
}

#[tokio::test]
async fn seeded_namespace_matches_serial_oracle() {
    for seed in SEEDS {
        run(seed).await;
    }
}
