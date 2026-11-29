use super::*;
use crate::{
    oltp::{
        mvcc::{
            CanonicalJson,
            store::{
                ParticipantMachine,
                direct::{DirectCommit, DirectReply, DirectWrite},
                embed::{EMBED_ATTEMPTS, EmbedRecord},
                search::SearchFence,
            },
            vector::SearchColumn,
        },
        pool::{ApplyMeta, OltpPool, POOL_FORMAT_VERSION, PoolIdentity},
    },
    oltp_replication::{
        authority::consensus::{Applied, Consensus, ConsensusFuture, ReadBarrier, owned_applied},
        owned::serialized_digest,
        types::{Authority, Digest},
    },
};
use std::{
    future::Future,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::sync::oneshot;

fn item(attempts: u32) -> EmbedItem {
    let source_version = CommitTs::new(1).unwrap();
    EmbedItem {
        key: MvccKey::Row {
            table_id: Uuid::from_u128(123),
            primary_key: Key::Int64(1),
        },
        column: 1,
        record: EmbedRecord {
            source_version,
            id: source_version,
            generation: 0,
            attempts,
            limit: 10,
            failed: None,
        },
    }
}

#[test]
fn vs13_embedding_lease_expires_after_lost_message_or_crash() {
    let mut leases = Leases::default();
    let now = time::now();
    let expires = now + Duration::from_secs(1);
    let claim = claim(&item(0)).unwrap();
    assert!(leases.available(&claim));
    leases.until.insert(claim, expires);
    leases.refresh(None, now);
    assert!(!leases.available(&claim));
    leases.refresh(None, expires);
    assert!(leases.available(&claim));
    assert_eq!(item(0).record.attempts, 0);
}

#[test]
fn vs13_embedding_a_counted_failure_can_lease_the_next_attempt() {
    let mut leases = Leases::default();
    let now = time::now();
    let old = claim(&item(0)).unwrap();
    let new = claim(&item(1)).unwrap();
    leases.until.insert(old, now + Duration::from_secs(1));
    assert!(!leases.available(&old));
    assert!(leases.available(&new));
}

#[test]
fn vs17_embedding_request_frame_limits() {
    let mut req = SearchPrologue {
        version: SEARCH_VERSION,
        method: MethodName::EmbedSet,
        body_bytes: REQUEST_BYTES,
        vector_bytes: VECTOR_BYTES,
    };
    assert!(bounds(&req).is_ok());
    req.body_bytes += 1;
    assert!(bounds(&req).is_err());
    req.body_bytes = 0;
    assert!(bounds(&req).is_err());
    req.body_bytes = 1;
    for bad in [0, 1, 5, VECTOR_BYTES + 4] {
        req.vector_bytes = bad;
        assert!(bounds(&req).is_err());
    }
    req.method = MethodName::EmbedFail;
    req.vector_bytes = 4;
    assert!(bounds(&req).is_err());
    req.vector_bytes = 0;
    assert!(bounds(&req).is_ok());
}

#[test]
fn vs17_embedding_status_request_frames_are_bounded_before_decode() {
    for method in [
        MethodName::LocateEmbedLeader,
        MethodName::EmbedLeader,
        MethodName::EmbedCounts,
        MethodName::FailedPage,
    ] {
        let max = if method == MethodName::FailedPage {
            REQUEST_BYTES
        } else {
            SMALL_REQUEST_BYTES
        };
        let mut req = SearchPrologue {
            version: SEARCH_VERSION,
            method,
            body_bytes: max,
            vector_bytes: 0,
        };
        assert!(bounds(&req).is_ok());
        req.body_bytes += 1;
        assert!(bounds(&req).is_err());
        req.body_bytes = 1;
        req.vector_bytes = 4;
        assert!(bounds(&req).is_err());
    }
}

#[test]
fn vs12_embedding_row_binding_refuses_another_table() {
    let key = item(0).key;
    let mut group = GroupIdentity {
        kind: GroupKind::Data {
            table_id: Uuid::from_u128(123),
            shard_id: Uuid::from_u128(3),
        },
        cluster_id: Uuid::from_u128(1),
        group_id: Uuid::from_u128(2),
        database: Text::try_from("db").unwrap(),
        group_format_version: 1,
    };
    assert_eq!(
        row(&group, &key).unwrap(),
        (Uuid::from_u128(123), Key::Int64(1))
    );
    group.kind = GroupKind::Data {
        table_id: Uuid::from_u128(124),
        shard_id: Uuid::from_u128(3),
    };
    assert!(row(&group, &key).is_err());
}

#[test]
fn vs13_embedding_post_apply_reply_refusal_preserves_unknown() {
    let error = ProtocolError::new(
        ErrorCode::Overloaded,
        "reply buffer full",
        Outcome::NotApplied,
    );
    for method in [
        MethodName::EmbedSet,
        MethodName::EmbedFail,
        MethodName::Requeue,
    ] {
        assert_eq!(after_reply(method, error.clone()).outcome, Outcome::Unknown);
    }
    for method in [
        MethodName::EmbedLease,
        MethodName::EmbedLeader,
        MethodName::EmbedCounts,
        MethodName::FailedPage,
    ] {
        assert_eq!(
            after_reply(method, error.clone()).outcome,
            Outcome::NotApplied
        );
    }
}

#[test]
fn vs17_embedding_refuses_nonfinite_and_partial_vector_sections() {
    let shared = WorkerSharedResources::new(2, Default::default(), Default::default()).unwrap();
    let finite = 1.0f32.to_le_bytes();
    assert!(dense(&shared, VecRef { offset: 0, len: 4 }, &finite).is_ok());
    for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        assert!(dense(&shared, VecRef { offset: 0, len: 4 }, &value.to_le_bytes()).is_err());
    }
    assert!(dense(&shared, VecRef { offset: 0, len: 4 }, &[0; 8]).is_err());
    assert!(dense(&shared, VecRef { offset: 4, len: 4 }, &[0; 8]).is_err());
    assert!(dense(&shared, VecRef { offset: 0, len: 0 }, &[]).is_err());
}

#[tokio::test]
async fn vs13_embedding_leader_change_discards_the_previous_terms_leases() {
    use crate::oltp::{
        mvcc::store::direct::RangeClock,
        pool::{OltpPool, PoolIdentity},
    };

    let root = std::env::temp_dir().join(format!("embed-clock-{}", nabedra_rt::ids::uuid_v4()));
    let group = GroupIdentity {
        kind: GroupKind::Data {
            table_id: Uuid::from_u128(123),
            shard_id: Uuid::from_u128(3),
        },
        cluster_id: Uuid::from_u128(1),
        group_id: Uuid::from_u128(2),
        database: Text::try_from("db").unwrap(),
        group_format_version: 1,
    };
    let shared = WorkerSharedResources::new(2, Default::default(), Default::default()).unwrap();
    let pool = OltpPool::open_development(
        &root,
        PoolIdentity {
            engine: "oltp".into(),
            pool_format_version: 2,
            cluster_id: group.cluster_id,
            worker_id: nabedra_rt::ids::uuid_v4(),
            pool_id: nabedra_rt::ids::uuid_v4(),
        },
        shared,
    )
    .unwrap();
    let store = pool.group(group).await.unwrap();
    let clock = RangeClock::for_store(&store);
    clock.lead(1);
    clock.observe_applied(AppliedPosition {
        index: 1,
        term: 1,
        node_id: 1,
    });
    let now = time::now();
    let claim = claim(&item(0)).unwrap();
    let mut leases = Leases::default();
    leases.refresh(clock.leader_token(), now);
    leases.until.insert(claim, now + Duration::from_secs(60));
    leases.cursor = Some((item(0).key, 1));
    assert!(!leases.available(&claim));

    clock.step_down();
    clock.lead(2);
    clock.observe_applied(AppliedPosition {
        index: 2,
        term: 2,
        node_id: 1,
    });
    leases.refresh(clock.leader_token(), now);
    assert!(leases.available(&claim));
    assert!(leases.cursor.is_none());
    drop(clock);
    drop(store);
    drop(pool);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn vs17_embedding_lease_memory_has_a_hard_entry_cap() {
    let mut leases = Leases::default();
    let expires = time::now() + Duration::from_secs(60);
    for attempts in 0..MAX_LEASES {
        leases
            .until
            .insert(claim(&item(attempts as u32)).unwrap(), expires);
    }
    let extra = claim(&item(MAX_LEASES as u32)).unwrap();
    assert!(!leases.available(&extra));
}

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// Model the read barrier and log placement, and apply actual participant commands.
struct LocalLog {
    machine: ParticipantMachine,
    index: AtomicU64,
}

impl LocalLog {
    fn position(index: u64) -> AppliedPosition {
        AppliedPosition {
            term: 1,
            node_id: 1,
            index,
        }
    }
}

impl Consensus<ParticipantCommand, ParticipantReply> for LocalLog {
    fn propose(
        &self,
        command: OwnedCommand<ParticipantCommand>,
    ) -> ConsensusFuture<'_, Applied<ParticipantReply>> {
        Box::pin(async move {
            let position = Self::position(self.index.fetch_add(1, Ordering::Relaxed) + 1);
            let meta = ApplyMeta {
                position,
                command_digest: serialized_digest(&command)?,
                membership: None,
            };
            let raw = self.machine.apply(meta, command).await?;
            let reply = serde_json::from_slice(raw.as_slice()).map_err(|_| unavailable())?;
            let resources = self.machine.store().resources();
            let owner = Arc::new(resources.reserve_scratch(ByteClass::Progress, 4096)?);
            Ok(owned_applied(position, reply, owner))
        })
    }

    fn ensure_linearizable(&self) -> ConsensusFuture<'_, ReadBarrier> {
        Box::pin(async {
            Ok(ReadBarrier {
                applied: Self::position(self.index.load(Ordering::Relaxed)),
            })
        })
    }
}

struct Columns;

impl EmbedExecutor for Columns {
    fn columns<'a>(
        &'a self,
        _handle: &'a ParticipantHandle,
        _epochs: &'a ParticipantEpochs,
    ) -> EndpointFuture<'a, Vec<EmbedColumn>> {
        Box::pin(async {
            Ok(vec![EmbedColumn {
                name: "embedding".try_into().unwrap(),
                id: 1,
                source: "body".try_into().unwrap(),
                model: "small".try_into().unwrap(),
            }])
        })
    }

    fn set<'a>(
        &'a self,
        _handle: &'a ParticipantHandle,
        _request: SetRequest,
        _value: VectorValue,
    ) -> EndpointFuture<'a, SearchReply> {
        panic!("this fixture drives the real failure and requeue commands")
    }
}

struct LeaseFixture {
    worker: Worker,
    handle: Arc<ParticipantHandle>,
    table: Uuid,
    authority: Authority,
    _pool: OltpPool,
    _dir: Dir,
}

impl LeaseFixture {
    async fn new() -> Self {
        let table = nabedra_rt::ids::uuid_v4();
        let group = GroupIdentity {
            cluster_id: nabedra_rt::ids::uuid_v4(),
            database: "db".try_into().unwrap(),
            group_id: nabedra_rt::ids::uuid_v4(),
            kind: GroupKind::Data {
                table_id: table,
                shard_id: nabedra_rt::ids::uuid_v4(),
            },
            group_format_version: 1,
        };
        let dir = Dir(std::env::temp_dir().join(format!("embed-rpc-{}", group.group_id)));
        let shared = WorkerSharedResources::new(2, Default::default(), Default::default()).unwrap();
        let pool = OltpPool::open_development(
            &dir.0,
            PoolIdentity {
                engine: "oltp".into(),
                pool_format_version: POOL_FORMAT_VERSION,
                cluster_id: group.cluster_id,
                worker_id: nabedra_rt::ids::uuid_v4(),
                pool_id: nabedra_rt::ids::uuid_v4(),
            },
            shared.clone(),
        )
        .unwrap();
        let machine = ParticipantMachine::new(pool.group(group).await.unwrap()).unwrap();
        let log = Arc::new(LocalLog {
            machine: machine.clone(),
            index: AtomicU64::new(0),
        });
        let handle = Arc::new(ParticipantHandle::new(machine, log));
        let authority = Authority {
            run_id: nabedra_rt::ids::uuid_v4(),
            owner_term: 1,
        };
        let fixture = Self {
            worker: Worker {
                resources: Arc::downgrade(&shared),
                executor: Arc::new(Columns),
                ranges: Mutex::default(),
            },
            handle,
            table,
            authority,
            _pool: pool,
            _dir: dir,
        };
        fixture.handle.direct_clock().unwrap().lead(1);
        fixture
            .handle
            .fence_initial(
                nabedra_rt::ids::uuid_v4(),
                authority,
                nabedra_rt::ids::uuid_v4(),
                1,
                1,
                KeySpan {
                    start: None,
                    end: None,
                },
            )
            .await
            .unwrap();
        fixture.fence_schema(1).await;
        assert!(token(&fixture.handle).is_some());
        fixture
    }

    async fn apply(&self, command: ParticipantCommand) -> ParticipantReply {
        let command =
            OwnedCommand::new_owned(command, self.handle.resources(), ByteClass::Data).unwrap();
        self.handle.propose(command).await.unwrap().reply
    }

    async fn fence_schema(&self, epoch: u64) {
        let reply = self
            .apply(ParticipantCommand::SearchFence(SearchFence {
                authority: self.authority,
                table_id: self.table,
                epoch,
                expected_epoch: Some(epoch - 1),
                lifecycle: Some(self.table),
                columns: vec![SearchColumn {
                    id: 1,
                    kind: VectorKind::Dense,
                    dim: 2,
                    source: Some("body".try_into().unwrap()),
                }],
                serving: Vec::new(),
                text: Vec::new(),
                names: Vec::new(),
            }))
            .await;
        assert!(
            matches!(reply, ParticipantReply::Search(SearchReply::Fenced { epoch: actual, .. }) if actual == epoch),
            "{reply:?}"
        );
    }

    fn key(&self, id: i64) -> MvccKey {
        MvccKey::Row {
            table_id: self.table,
            primary_key: Key::Int64(id),
        }
    }

    async fn write(&self, id: i64, prior: Option<u64>, at: u64, body: &str) {
        self.write_value(id, prior, at, serde_json::json!({"id": id, "body": body}))
            .await;
    }

    async fn write_value(&self, id: i64, prior: Option<u64>, at: u64, value: serde_json::Value) {
        let epochs = self.handle.direct_epochs().await.unwrap();
        let json = |value: serde_json::Value| {
            CanonicalJson::from_serializable(
                self.handle.resources(), &value, crate::protocol::MAX_BODY_BYTES,
            ).unwrap()
        };
        let commit_ts = CommitTs::new(at).unwrap();
        let reply = self
            .apply(ParticipantCommand::Direct(DirectCommit {
                authority: self.authority,
                table_id: self.table,
                schema_epoch: epochs.direct_schema.unwrap().epoch,
                routing_epoch: epochs.routing_epoch,
                request_id: nabedra_rt::ids::uuid_v4(),
                digest: Digest::from_bytes([1; 32]),
                commit_ts,
                writes: vec![DirectWrite {
                    key: self.key(id),
                    expected_version: prior.map(|ts| CommitTs::new(ts).unwrap()),
                    value: Some(json(value)),
                    index: Vec::new(),
                    search: Some(Box::default()),
                }],
                result: json(serde_json::Value::Null),
                applied_unix_ms: at,
            }))
            .await;
        assert_eq!(
            reply,
            ParticipantReply::Direct(DirectReply::Applied { commit_ts })
        );
    }

    fn request(&self, routing_epoch: u64) -> LeaseRequest {
        LeaseRequest {
            group: self.handle.identity().clone(),
            routing_epoch,
            columns: vec![1],
            max_items: 8,
            lease_ms: 60_000,
        }
    }

    async fn dispatch(&self, method: SearchMethod) -> SearchAnswer {
        dispatch(
            self.handle.identity(),
            &self.worker,
            Some(&self.handle),
            method,
            &[],
        )
        .await
        .unwrap()
    }

    async fn lease(&self) -> LeaseReply {
        match self
            .dispatch(SearchMethod::EmbedLease(self.request(1)))
            .await
        {
            SearchAnswer::EmbedLease(reply) => reply,
            other => panic!("unexpected lease reply: {other:?}"),
        }
    }

    async fn record(&self) -> EmbedRecord {
        let mut records = self.handle.embed_records_local(None, 2).await.unwrap();
        assert_eq!(records.len(), 1);
        records.pop().unwrap().record
    }
}

#[tokio::test]
async fn vs13_embedding_status_and_failed_page_read_current_leader_records() {
    let fixture = LeaseFixture::new().await;
    fixture.write(1, None, 10, "pending").await;
    fixture.write(2, None, 20, "failed").await;
    let ts = CommitTs::new(20).unwrap();
    assert_eq!(
        fixture
            .apply(ParticipantCommand::EmbedFailed(EmbedFailed {
                authority: fixture.authority,
                table_id: fixture.table,
                primary_key: Key::Int64(2),
                column: 1,
                source_version: ts,
                id: ts,
                attempt: 0,
                generation: 0,
                terminal: true,
                reason: "provider refused this row".try_into().unwrap(),
            }))
            .await,
        ParticipantReply::Search(SearchReply::EmbedFailed { attempts: 0 }),
    );
    let range = EmbedRangeRequest {
        group: fixture.handle.identity().clone(),
        routing_epoch: 1,
    };
    assert_eq!(
        fixture
            .dispatch(SearchMethod::EmbedLeader(range.clone()))
            .await,
        SearchAnswer::EmbedLeader(true),
    );
    let counts = |columns| {
        SearchMethod::EmbedCounts(EmbedCountsRequest {
            range: range.clone(),
            columns,
        })
    };
    assert_eq!(
        fixture.dispatch(counts(vec![1])).await,
        SearchAnswer::EmbedCounts(BTreeMap::from([(
            1,
            EmbedCounts {
                pending: 1,
                failed: 1
            }
        )])),
    );
    assert_eq!(
        fixture.dispatch(counts(vec![2])).await,
        SearchAnswer::EmbedCounts(BTreeMap::new()),
    );
    let failed = |after| {
        SearchMethod::FailedPage(FailedPageRequest {
            range: range.clone(),
            after,
        })
    };
    let SearchAnswer::FailedPage(page) = fixture.dispatch(failed(Some((fixture.key(1), 1)))).await
    else {
        panic!("failed page reply");
    };
    assert_eq!(
        page.requests,
        vec![RequeueRequest {
            group: range.group.clone(),
            key: fixture.key(2),
            column: 1,
            source_version: ts,
            id: ts,
            generation: 0,
        }]
    );
    let next = page.next.resolve(&page.requests).unwrap();
    assert_eq!(next, Some((fixture.key(2), 1)));
    assert_eq!(
        fixture.dispatch(failed(next)).await,
        SearchAnswer::FailedPage(FailedPageReply {
            requests: Vec::new(),
            next: FailedPageNext::Done,
        }),
    );
}

#[tokio::test]
async fn vs13_embedding_reads_reject_wrong_group_bad_cursor_and_column_count() {
    let fixture = LeaseFixture::new().await;
    let group = fixture.handle.identity();
    let checked = |method| dispatch(group, &fixture.worker, Some(&fixture.handle), method, &[]);
    let range = EmbedRangeRequest {
        group: group.clone(),
        routing_epoch: 1,
    };
    let mut different = range.clone();
    different.group.group_id = nabedra_rt::ids::uuid_v4();
    for method in [
        SearchMethod::EmbedLeader(different.clone()),
        SearchMethod::EmbedCounts(EmbedCountsRequest {
            range: different.clone(),
            columns: vec![1],
        }),
        SearchMethod::FailedPage(FailedPageRequest {
            range: different,
            after: None,
        }),
        SearchMethod::FailedPage(FailedPageRequest {
            range: range.clone(),
            after: Some((item(0).key, 1)),
        }),
        SearchMethod::EmbedCounts(EmbedCountsRequest {
            range: range.clone(),
            columns: Vec::new(),
        }),
        SearchMethod::EmbedCounts(EmbedCountsRequest {
            range,
            columns: vec![1; MAX_SEARCH_COLUMNS + 1],
        }),
    ] {
        assert_eq!(
            checked(method).await.unwrap_err().code,
            ErrorCode::ValidationError
        );
    }
}

#[tokio::test]
async fn vs12_embed_locator_requires_a_serving_replica_of_the_current_route() {
    let fixture = LeaseFixture::new().await;
    let handle = &fixture.handle;
    let request = |routing_epoch| {
        SearchMethod::LocateEmbedLeader(EmbedRangeRequest {
            group: handle.identity().clone(),
            routing_epoch,
        })
    };
    assert_eq!(
        fixture.dispatch(request(1)).await,
        SearchAnswer::LocateEmbedLeader(Some(1)),
    );
    assert_eq!(
        fixture.dispatch(request(2)).await,
        SearchAnswer::LocateEmbedLeader(None),
    );
    handle.direct_clock().unwrap().step_down();
    assert_eq!(
        fixture.dispatch(request(1)).await,
        SearchAnswer::LocateEmbedLeader(None),
    );
}

#[tokio::test]
async fn vs13_embedding_reads_recheck_route_and_leader_across_the_barrier() {
    let fixture = LeaseFixture::new().await;
    let handle = &fixture.handle;
    let mut epochs = handle.direct_epochs().await.unwrap();
    let installed = epochs.routing_epoch;
    let stale = installed + 1;
    let read = std::cell::Cell::new(false);
    assert_eq!(
        read_current(handle, &epochs, stale, async || {
            read.set(true);
            Ok(())
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::SearchUnavailable,
    );
    assert!(!read.get());
    epochs.routing_epoch = stale;
    assert_eq!(
        read_current(handle, &epochs, stale, async || Ok(()))
            .await
            .unwrap_err()
            .code,
        ErrorCode::SearchUnavailable,
    );
    epochs.routing_epoch = installed;
    assert_eq!(
        read_current(handle, &epochs, installed, async || {
            let clock = handle.direct_clock().unwrap();
            clock.step_down();
            clock.lead(2);
            clock.observe_applied(AppliedPosition {
                index: 5,
                term: 2,
                node_id: 1,
            });
            Ok(())
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::SearchUnavailable,
    );
}

#[test]
fn vs17_failed_page_carries_a_bound_and_continues_after_pending_records() {
    let group = GroupIdentity {
        cluster_id: Uuid::from_u128(1),
        group_id: Uuid::from_u128(2),
        database: "db".try_into().unwrap(),
        kind: GroupKind::Data {
            table_id: Uuid::from_u128(123),
            shard_id: Uuid::from_u128(3),
        },
        group_format_version: 1,
    };
    let pending = item(0);
    let page = pack_failed_page(&group, vec![pending.clone()]).unwrap();
    assert!(page.requests.is_empty());
    assert_eq!(
        page.next.resolve(&page.requests).unwrap(),
        Some((pending.key, pending.column))
    );
    assert!(FailedPageNext::LastRequest.resolve(&[]).is_err());

    let large = |prefix, count, failed| {
        let mut record = item(0);
        record.key = MvccKey::Row {
            table_id: Uuid::from_u128(123),
            primary_key: Key::Utf8(format!("{prefix}{}", "\u{1}".repeat(count))),
        };
        if failed {
            record.record.failed = Some("provider refused this row".try_into().unwrap());
        }
        record
    };
    let a = large('a', 150 << 10, true);
    let b = large('b', 150 << 10, true);
    let c = large('c', 140 << 10, true);
    let pending_c = large('c', 140 << 10, false);
    for third in [c, pending_c] {
        let page = pack_failed_page(&group, vec![a.clone(), b.clone(), third]).unwrap();
        assert!(encoded_size(&page).unwrap() <= LEASE_REPLY_BYTES);
        assert_eq!(page.requests.len(), 2);
        assert_eq!(
            page.next.resolve(&page.requests).unwrap(),
            Some((b.key.clone(), b.column))
        );
    }
    // Legacy data can have a key bigger than the frame. Surface the bound
    // instead of signalling that the scan is done.
    assert_eq!(
        pack_failed_page(&group, vec![large('a', 400 << 10, true)])
            .unwrap_err()
            .code,
        ErrorCode::LimitExceeded,
    );
}

type PagePause = (oneshot::Sender<()>, oneshot::Receiver<()>);
static PAGE_PAUSES: Mutex<Option<HashMap<Uuid, PagePause>>> = Mutex::new(None);

pub(super) async fn after_page(group: Uuid) {
    let pause = PAGE_PAUSES
        .lock()
        .unwrap()
        .as_mut()
        .and_then(|pauses| pauses.remove(&group));
    if let Some((reached, resume)) = pause {
        reached.send(()).unwrap();
        resume.await.unwrap();
    }
}

async fn change_after_page(fixture: &LeaseFixture, change: impl Future<Output = ()>) -> LeaseReply {
    let (reached, paused) = oneshot::channel();
    let (resume, release) = oneshot::channel();
    assert!(
        PAGE_PAUSES
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(fixture.handle.identity().group_id, (reached, release))
            .is_none()
    );
    let change = async {
        time::timeout(Duration::from_secs(5), paused)
            .await
            .unwrap()
            .unwrap();
        change.await;
        resume.send(()).unwrap();
    };
    tokio::join!(fixture.lease(), change).0
}

fn items(reply: LeaseReply) -> Vec<LeasedItem> {
    match reply {
        LeaseReply::Items { items, .. } => items,
        other => panic!("unexpected lease reply: {other:?}"),
    }
}

#[tokio::test]
async fn vs13_embedding_lease_rejects_a_record_changed_after_the_page() {
    let fixture = LeaseFixture::new().await;
    fixture.write(1, None, 10, "old text").await;
    let reply = change_after_page(&fixture, fixture.write(1, Some(10), 20, "new text")).await;
    assert!(
        items(reply).is_empty(),
        "the old record must not supply the new text"
    );
    assert!(
        items(fixture.lease().await).is_empty(),
        "finish the cursor's pass"
    );
    let leased = items(fixture.lease().await);
    assert_eq!(leased.len(), 1);
    assert_eq!(leased[0].text, "new text");
    assert_eq!(leased[0].source_version.get(), 20);
}

#[tokio::test]
async fn vs13_embedding_lease_skips_failed_records() {
    let fixture = LeaseFixture::new().await;
    fixture.write(1, None, 10, "failed").await;
    assert_eq!(
        fixture
            .apply(ParticipantCommand::EmbedFailed(EmbedFailed {
                authority: fixture.authority,
                table_id: fixture.table,
                primary_key: Key::Int64(1),
                column: 1,
                source_version: CommitTs::new(10).unwrap(),
                id: CommitTs::new(10).unwrap(),
                attempt: 0,
                generation: 0,
                terminal: true,
                reason: "model unavailable".try_into().unwrap(),
            }))
            .await,
        ParticipantReply::Search(SearchReply::EmbedFailed { attempts: 0 }),
    );
    fixture.write(2, None, 20, "pending").await;
    let leased = items(fixture.lease().await);
    assert_eq!(leased.len(), 1);
    assert_eq!(leased[0].key, fixture.key(2));
}

#[tokio::test]
async fn vs13_embedding_lease_rechecks_leadership_after_the_page() {
    let fixture = LeaseFixture::new().await;
    fixture.write(1, None, 10, "pending").await;
    let reply = change_after_page(&fixture, async {
        let clock = fixture.handle.direct_clock().unwrap();
        let old = clock.leader_token().unwrap();
        clock.step_down();
        clock.lead(2);
        clock.observe_applied(AppliedPosition {
            index: 5,
            term: 2,
            node_id: 1,
        });
        assert_ne!(clock.leader_token().unwrap(), old);
    })
    .await;
    assert!(matches!(reply, LeaseReply::NotLeader { .. }), "{reply:?}");
    assert_eq!(items(fixture.lease().await).len(), 1);
}

#[tokio::test]
async fn vs13_embedding_lease_rechecks_the_captured_routing_epoch() {
    let fixture = LeaseFixture::new().await;
    fixture.write(1, None, 10, "pending").await;
    let mut captured = fixture.handle.direct_epochs().await.unwrap();
    // Emulate a dispatch that captured a formerly installed routing epoch.
    captured.routing_epoch += 1;
    assert_eq!(
        lease(
            &fixture.worker,
            &fixture.handle,
            &captured,
            fixture.request(captured.routing_epoch)
        )
        .await
        .unwrap(),
        LeaseReply::StaleRoute { routing_epoch: 1 }
    );
    assert_eq!(items(fixture.lease().await).len(), 1);
}

#[tokio::test]
async fn vs13_embedding_lease_rechecks_the_schema_epoch_after_the_page() {
    let fixture = LeaseFixture::new().await;
    fixture.write(1, None, 10, "pending").await;
    let reply = change_after_page(&fixture, fixture.fence_schema(2)).await;
    assert_eq!(reply, LeaseReply::Inactive);
    assert_eq!(items(fixture.lease().await).len(), 1);
}

async fn failure_for_lease(fixture: &LeaseFixture) -> FailRequest {
    let mut leased = items(fixture.lease().await);
    assert_eq!(leased.len(), 1);
    let item = leased.pop().unwrap();
    FailRequest {
        group: fixture.handle.identity().clone(),
        routing_epoch: 1,
        key: item.key,
        column: item.column,
        source_version: item.source_version,
        id: item.id,
        attempt: item.attempt,
        generation: item.generation,
        terminal: false,
        reason: "provider refused this row".try_into().unwrap(),
    }
}

#[tokio::test]
async fn vs13_embedding_dispatch_fails_the_matching_record_once() {
    let fixture = LeaseFixture::new().await;
    fixture.write(1, None, 10, "pending").await;
    let failure = failure_for_lease(&fixture).await;
    let mut wrong = failure.clone();
    wrong.id = CommitTs::new(11).unwrap();
    assert_eq!(
        fixture.dispatch(SearchMethod::EmbedFail(wrong)).await,
        SearchAnswer::EmbedFail(FailReply::Unmatched),
    );
    assert_eq!(
        fixture
            .dispatch(SearchMethod::EmbedFail(failure.clone()))
            .await,
        SearchAnswer::EmbedFail(FailReply::Counted { attempts: 1 }),
    );
    assert_eq!(
        fixture
            .dispatch(SearchMethod::EmbedFail(failure.clone()))
            .await,
        SearchAnswer::EmbedFail(FailReply::Unmatched),
    );
    let mut terminal = failure;
    terminal.attempt = 1;
    terminal.terminal = true;
    let reason = terminal.reason.clone();
    assert_eq!(
        fixture.dispatch(SearchMethod::EmbedFail(terminal)).await,
        SearchAnswer::EmbedFail(FailReply::Failed { attempts: 1 }),
    );
    let record = fixture.record().await;
    assert_eq!(record.attempts, 1);
    assert_eq!(record.failed, Some(reason));
}

#[tokio::test]
async fn vs13_embedding_dispatch_requeues_the_matching_record_once() {
    let fixture = LeaseFixture::new().await;
    fixture.write(1, None, 10, "pending").await;
    let mut failure = failure_for_lease(&fixture).await;
    failure.terminal = true;
    assert_eq!(
        fixture
            .apply(ParticipantCommand::EmbedFailed(EmbedFailed {
                authority: fixture.authority,
                table_id: fixture.table,
                primary_key: Key::Int64(1),
                column: failure.column,
                source_version: failure.source_version,
                id: failure.id,
                attempt: failure.attempt,
                generation: failure.generation,
                terminal: true,
                reason: failure.reason.clone(),
            }))
            .await,
        ParticipantReply::Search(SearchReply::EmbedFailed { attempts: 0 }),
    );
    let requeue = RequeueRequest {
        group: failure.group.clone(),
        key: failure.key.clone(),
        column: failure.column,
        source_version: failure.source_version,
        id: failure.id,
        generation: failure.generation,
    };
    assert_eq!(
        fixture
            .dispatch(SearchMethod::Requeue(requeue.clone()))
            .await,
        SearchAnswer::Requeue(RequeueReply::Requeued {
            attempts: 0,
            limit: EMBED_ATTEMPTS
        }),
    );
    assert_eq!(
        fixture.dispatch(SearchMethod::Requeue(requeue)).await,
        SearchAnswer::Requeue(RequeueReply::Unmatched),
    );
    assert_eq!(
        fixture.dispatch(SearchMethod::EmbedFail(failure)).await,
        SearchAnswer::EmbedFail(FailReply::Unmatched),
    );
    let record = fixture.record().await;
    assert_eq!(record.attempts, 0);
    assert!(record.failed.is_none());
}

// rv-eb proof: backfill gives a pending record to a legacy row of any size.
// A pending row whose text exceeds the lease reply makes every lease from the
// column cursor fail, and the cursor never passes it, so later rows of the
// range are never leased.
#[tokio::test]
async fn rv_eb_one_wide_pending_row_does_not_block_later_rows() {
    let fixture = LeaseFixture::new().await;
    let epochs = fixture.handle.direct_epochs().await.unwrap();
    let body = "x".repeat(3 << 20);
    let json = |value: serde_json::Value| {
        CanonicalJson::from_serializable(
            fixture.handle.resources(),
            &value,
            crate::protocol::MAX_BODY_BYTES,
        )
        .unwrap()
    };
    let commit_ts = CommitTs::new(10).unwrap();
    let reply = fixture
        .apply(ParticipantCommand::Direct(DirectCommit {
            authority: fixture.authority,
            table_id: fixture.table,
            schema_epoch: epochs.direct_schema.unwrap().epoch,
            routing_epoch: epochs.routing_epoch,
            request_id: nabedra_rt::ids::uuid_v4(),
            digest: Digest::from_bytes([1; 32]),
            commit_ts,
            writes: vec![DirectWrite {
                key: fixture.key(1),
                expected_version: None,
                value: Some(json(serde_json::json!({"id": 1, "body": body}))),
                index: Vec::new(),
                search: Some(Box::default()),
            }],
            result: json(serde_json::Value::Null),
            applied_unix_ms: 10,
        }))
        .await;
    assert_eq!(
        reply,
        ParticipantReply::Direct(DirectReply::Applied { commit_ts })
    );
    fixture.write(2, None, 20, "small").await;
    for attempt in 0..1 {
        let answer = dispatch(
            fixture.handle.identity(),
            &fixture.worker,
            Some(&fixture.handle),
            SearchMethod::EmbedLease(fixture.request(1)),
            &[],
        )
        .await;
        let leased = match &answer {
            Ok(SearchAnswer::EmbedLease(LeaseReply::Items { items, .. })) => items.clone(),
            _ => Vec::new(),
        };
        assert!(
            leased.iter().any(|item| item.key == fixture.key(2)),
            "attempt {attempt}: row 2 was not leased: {:?}",
            answer.err()
        );
    }
}

#[tokio::test]
async fn vs13_embedding_lease_records_both_size_failures_and_advances() {
    let f = LeaseFixture::new().await;
    f.write_value(1, None, 10, serde_json::json!({
        "id": 1, "body": "small", "padding": "x".repeat(4 << 20),
    })).await;
    f.write(2, None, 11, &"x".repeat(2 << 20)).await;
    f.write(3, None, 12, "embeddable").await;

    let LeaseReply::Items { items, .. } = f.lease().await else {
        panic!("expected lease items");
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].key, f.key(3));
    assert_eq!(items[0].text, "embeddable");
    {
        let leases = f.worker.leases(&f.handle);
        let leases = leases.lock().await;
        assert_eq!(leases.column_cursors.get(&1), Some(&(f.key(3), 1)));
    }
    let records = f.handle.embed_records_local(None, 8).await.unwrap();
    for (entry, reason) in records.iter().zip([
        "row exceeds its read budget",
        "embedding source exceeds the lease reply budget",
    ]) {
        assert_eq!(entry.record.failed.as_deref(), Some(reason));
        assert_eq!(entry.record.attempts, 0);
    }
    assert_eq!(records[2].record.failed, None);
    let leased = &items[0];
    let epochs = f.handle.direct_epochs().await.unwrap();
    let reply = f.apply(ParticipantCommand::SetVector(
        crate::oltp::mvcc::store::embed::SetVector {
            authority: f.authority,
            table_id: f.table,
            schema_epoch: epochs.direct_schema.unwrap().epoch,
            routing_epoch: 1,
            primary_key: Key::Int64(3),
            column: leased.column,
            source_version: leased.source_version,
            expected_version: leased.source_version,
            commit_ts: CommitTs::new(20).unwrap(),
            value: VectorValue::new(f.handle.resources(), VectorKind::Dense, &[0; 8]).unwrap(),
        },
    )).await;
    assert_eq!(reply, ParticipantReply::Search(SearchReply::Set { commit_ts: CommitTs::new(20).unwrap() }));
    let remaining = f.handle.embed_records_local(None, 8).await.unwrap();
    assert_eq!(remaining.len(), 2);
}
