use super::*;
use crate::{
    oltp_replication::{
        search_rpc::FailReply,
        types::{CommitTs, Digest, GroupIdentity, GroupKind, WorkerEnrollment},
    },
    oltp_runtime::search::testkit::{FakeControl, FakeEmbedLeader, FakeProvider},
    protocol::Key,
};

pub(super) fn model(name: &str) -> EmbedModel {
    EmbedModel {
        name: Text::try_from(name).unwrap(),
        endpoint: Text::try_from("https://embed.example.test").unwrap(),
        model: Text::try_from("test").unwrap(),
        dim: 2,
        credential_ref: Text::try_from("local").unwrap(),
        max_batch: 128,
        max_rps: 1,
        allow_hosts: vec![Text::try_from("embed.example.test").unwrap()],
    }
}

pub(super) fn range() -> Range {
    let group = GroupIdentity {
        cluster_id: Uuid::from_u128(1),
        database: Text::try_from("db").unwrap(),
        group_id: Uuid::from_u128(2),
        group_format_version: 1,
        kind: GroupKind::Data {
            table_id: Uuid::from_u128(3),
            shard_id: Uuid::from_u128(4),
        },
    };
    let worker = WorkerEnrollment {
        worker_id: Uuid::from_u128(5),
        incarnation: Uuid::from_u128(7),
        certificate_sha256: Digest::from_bytes([0; 32]),
        endpoint: Text::try_from("127.0.0.1:2345").unwrap(),
        server_name: Text::try_from("test").unwrap(),
        enrollment_revision: 1,
    };
    Range {
        leader: VoterAddr {
            group,
            node_id: 6,
            worker,
        },
        routing_epoch: 9,
        columns: vec![(1, Text::try_from("m").unwrap())],
    }
}

pub(super) fn leased(n: i64) -> LeasedItem {
    LeasedItem {
        key: MvccKey::Row {
            table_id: Uuid::from_u128(3),
            primary_key: Key::Int64(n),
        },
        column: 1,
        model: Text::try_from("m").unwrap(),
        source_version: CommitTs::new(1).unwrap(),
        id: CommitTs::new(2).unwrap(),
        attempt: 3,
        generation: 0,
        text: format!("text {n}"),
    }
}

async fn process_range(
    ports: &Ports,
    scheduler: &Scheduler,
    models: &BTreeMap<&str, &EmbedModel>,
    range: Range,
) {
    for (column, name) in &range.columns {
        process_column(
            ports,
            scheduler,
            &range,
            *column,
            name.as_str(),
            models.get(name.as_str()).copied(),
            1,
        )
        .await;
    }
}

pub(super) struct NoRanges;
impl RangeSource for NoRanges {
    fn ranges(&self) -> SearchFuture<'_, Arc<[Range]>> {
        Box::pin(async { Ok(Arc::from([])) })
    }
}

fn ports(leaders: &Arc<FakeEmbedLeader>, provider: &Arc<FakeProvider>) -> Ports {
    Ports::new(
        Arc::new(NoRanges),
        Arc::new(FakeControl::default()),
        leaders.clone(),
        provider.clone(),
    )
}

#[tokio::test]
async fn vs12_embedding_provider_answers_batch_with_source_fences() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let provider = Arc::new(FakeProvider::default());
    let ports = ports(&leaders, &provider);
    leaders.lease.push(Ok(LeaseReply::Items {
        items: vec![leased(1), leased(2)],
        more: false,
    }));
    leaders.set.push(Ok(SetReply::Set {
        commit_ts: CommitTs::new(5).unwrap(),
    }));
    leaders.set.push(Ok(SetReply::AlreadySet));
    provider
        .embed
        .push(Ok(vec![vec![0.25, 0.5], vec![1.0, 2.0]]));
    let m = model("m");
    process_range(
        &ports,
        &Scheduler::default(),
        &BTreeMap::from([("m", &m)]),
        range(),
    )
    .await;
    assert_eq!(
        provider.embed.calls(),
        [(
            "m".to_owned(),
            vec!["text 1".to_owned(), "text 2".to_owned()]
        )]
    );
    let calls = leaders.set.calls();
    assert_eq!(calls.len(), 2);
    for (index, (_, request, section)) in calls.iter().enumerate() {
        let item = leased(index as i64 + 1);
        assert_eq!(request.key, item.key);
        assert_eq!(request.source_version, item.source_version);
        assert_eq!(request.column, item.column);
        assert_eq!(request.routing_epoch, 9);
        let expected = if index == 0 {
            vec![0.25, 0.5]
        } else {
            vec![1.0, 2.0]
        };
        assert_eq!(request.value.f32s(section).unwrap(), expected);
    }
    assert!(leaders.fail.calls().is_empty());
}

#[tokio::test]
async fn vs13_embedding_failure_is_fenced_and_open_breaker_counts_nothing() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let provider = Arc::new(FakeProvider::default());
    let ports = ports(&leaders, &provider);
    for _ in 0..2 {
        leaders.lease.push(Ok(LeaseReply::Items {
            items: vec![leased(1)],
            more: false,
        }));
    }
    provider.embed.push(Ok(vec![vec![f32::INFINITY, 1.0]]));
    let m = model("m");
    let models = BTreeMap::from([("m", &m)]);
    let pace = Scheduler::default();
    process_range(&ports, &pace, &models, range()).await;
    process_range(&ports, &pace, &models, range()).await;
    assert_eq!(provider.embed.calls().len(), 1);
    assert!(leaders.set.calls().is_empty());
    assert!(leaders.fail.calls().is_empty());
    assert_eq!(
        leaders.lease.calls().len(),
        1,
        "open breaker must stop before leasing"
    );
}

#[tokio::test]
async fn vs13_embedding_lost_reports_are_not_provider_failures() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let provider = Arc::new(FakeProvider::default());
    let ports = ports(&leaders, &provider);
    leaders.lease.push(Ok(LeaseReply::Items {
        items: vec![leased(1)],
        more: false,
    }));
    leaders.set.push(Err(ProtocolError::new(
        ErrorCode::OutcomeUnknown,
        "reply lost",
        Outcome::Unknown,
    )));
    provider.embed.push(Ok(vec![vec![0.0, 0.0]]));
    let m = model("m");
    process_range(
        &ports,
        &Scheduler::default(),
        &BTreeMap::from([("m", &m)]),
        range(),
    )
    .await;
    assert_eq!(leaders.set.calls().len(), 1);
    assert!(leaders.fail.calls().is_empty());
}

struct Failed {
    node: VoterAddr,
    pages: crate::oltp_runtime::search::testkit::Script<Option<(MvccKey, ColumnId)>, FailedPage>,
}

impl FailedEmbeddings for Failed {
    fn ranges(&self, _: Uuid) -> SearchFuture<'_, Vec<VoterAddr>> {
        Box::pin(async { Ok(vec![self.node.clone()]) })
    }

    fn failed<'a>(
        &'a self,
        _: &'a VoterAddr,
        after: Option<(MvccKey, ColumnId)>,
    ) -> SearchFuture<'a, FailedPage> {
        Box::pin(async move { self.pages.answer(after) })
    }
}

#[derive(Default)]
struct Requeue(crate::oltp_runtime::search::testkit::Script<RequeueRequest, RequeueReply>);

impl RequeueClient for Requeue {
    fn requeue<'a>(
        &'a self,
        _: &'a VoterAddr,
        req: RequeueRequest,
    ) -> SearchFuture<'a, RequeueReply> {
        Box::pin(async move { self.0.answer(req) })
    }
}

#[tokio::test]
async fn vs13_embedding_operator_requeue_walks_empty_pages_and_filters_columns() {
    let source = Failed {
        node: range().leader,
        pages: Default::default(),
    };
    let item = leased(1);
    let next = (item.key.clone(), item.column);
    let selected = RequeueRequest {
        group: source.node.group.clone(),
        key: item.key,
        column: 1,
        source_version: item.source_version,
        id: item.id,
        generation: 0,
    };
    let ignored = RequeueRequest {
        column: 2,
        ..selected.clone()
    };
    source.pages.push(Ok(FailedPage {
        requests: vec![],
        next: Some(next.clone()),
    }));
    source.pages.push(Ok(FailedPage {
        requests: vec![selected.clone(), ignored],
        next: None,
    }));
    let client = Requeue::default();
    client.0.push(Ok(RequeueReply::Requeued {
        attempts: 10,
        limit: 20,
    }));
    assert_eq!(
        retry(Uuid::from_u128(3), Some(1), &source, &client)
            .await
            .unwrap(),
        1
    );
    assert_eq!(source.pages.calls(), [None, Some(next)]);
    assert_eq!(client.0.calls(), [selected]);
}

#[tokio::test]
async fn vs13_embedding_operator_requeue_refuses_repeated_cursor() {
    let source = Failed {
        node: range().leader,
        pages: Default::default(),
    };
    let next = (leased(1).key, 1);
    for _ in 0..2 {
        source.pages.push(Ok(FailedPage {
            requests: vec![],
            next: Some(next.clone()),
        }));
    }
    let error = retry(Uuid::from_u128(3), None, &source, &Requeue::default())
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
    assert_eq!(source.pages.calls(), [None, Some(next)]);
}

// rv-k F1: a failed connection says nothing about any individual row.
#[tokio::test]
async fn vs13_provider_outage_counts_no_attempt_for_any_row() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let provider = Arc::new(FakeProvider::default());
    let ports = ports(&leaders, &provider);
    leaders.lease.push(Ok(LeaseReply::Items {
        items: vec![leased(1), leased(2), leased(3)],
        more: false,
    }));
    // A connection failure: transient, says nothing about any one row.
    provider.embed.push(Err(ProtocolError::new(
        ErrorCode::SearchUnavailable,
        "embedding provider connection failed",
        Outcome::NotApplied,
    )));
    let m = model("m");
    process_range(
        &ports,
        &Scheduler::default(),
        &BTreeMap::from([("m", &m)]),
        range(),
    )
    .await;
    assert_eq!(provider.embed.calls().len(), 1);
    assert!(leaders.fail.calls().is_empty());
}

#[tokio::test]
async fn vs13_invalid_set_records_terminal_failure() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let provider = Arc::new(FakeProvider::default());
    let ports = ports(&leaders, &provider);
    leaders.lease.push(Ok(LeaseReply::Items {
        items: vec![leased(1)],
        more: false,
    }));
    leaders.set.push(Ok(SetReply::InvalidBinding {
        reason: Text::try_from("embedding vector does not match the column binding").unwrap(),
    }));
    leaders.fail.push(Ok(FailReply::Failed { attempts: 3 }));
    provider.embed.push(Ok(vec![vec![0.5, 0.5]]));
    let m = model("m");
    process_range(
        &ports,
        &Scheduler::default(),
        &BTreeMap::from([("m", &m)]),
        range(),
    )
    .await;
    assert_eq!(provider.embed.calls().len(), 1);
    assert_eq!(leaders.set.calls().len(), 1);
    let calls = leaders.fail.calls();
    assert_eq!(calls.len(), 1);
    assert!(calls[0].1.terminal);
    assert_eq!(
        calls[0].1.reason.as_str(),
        "embedding vector does not match the column binding"
    );
}

#[tokio::test]
async fn vs13_missing_model_is_reported_without_calling_the_provider() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let provider = Arc::new(FakeProvider::default());
    let control = Arc::new(FakeControl::default());
    control.models.push(Ok(Vec::new()));
    let ports = Ports::new(Arc::new(NoRanges), control, leaders.clone(), provider.clone());
    leaders.lease.push(Ok(LeaseReply::Items {
        items: vec![leased(1)],
        more: false,
    }));
    leaders.fail.push(Ok(FailReply::Failed { attempts: 3 }));
    process_range(&ports, &Scheduler::default(), &BTreeMap::new(), range()).await;
    assert!(provider.embed.calls().is_empty());
    let calls = leaders.fail.calls();
    assert_eq!(calls.len(), 1);
    assert!(calls[0].1.terminal);
    assert_eq!(
        calls[0].1.reason.as_str(),
        "embedding model m is missing from the registry"
    );
}

#[tokio::test(start_paused = true)]
async fn vs13_requeued_rows_see_a_model_registered_during_the_cache_window() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let provider = Arc::new(FakeProvider::default());
    let control = Arc::new(FakeControl::default());
    control.models.push(Ok(Vec::new()));
    let ports = Ports::new(
        Arc::new(NoRanges),
        control.clone(),
        leaders.clone(),
        provider.clone(),
    );
    assert!(ports.models.models().await.unwrap().is_empty());
    control.models.push(Ok(vec![model("m")]));
    leaders.lease.push(Ok(LeaseReply::Items {
        items: vec![leased(1)],
        more: false,
    }));
    provider.embed.push(Ok(vec![vec![1.0, 0.0]]));
    leaders.set.push(Ok(SetReply::AlreadySet));
    process_range(&ports, &ports.scheduler, &BTreeMap::new(), range()).await;
    assert_eq!(leaders.set.calls().len(), 1);
    assert!(leaders.fail.calls().is_empty());
    assert_eq!(control.models.calls().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn vs13_batch_refusal_isolates_the_poison_row() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let provider = Arc::new(FakeProvider::default());
    let ports = ports(&leaders, &provider);
    leaders.lease.push(Ok(LeaseReply::Items {
        items: vec![leased(1), leased(2)],
        more: false,
    }));
    for code in [ErrorCode::LimitExceeded, ErrorCode::ValidationError] {
        provider.embed.push(Err(ProtocolError::new(
            code,
            "provider refused input",
            Outcome::NotApplied,
        )));
    }
    provider.embed.push(Ok(vec![vec![1.0, 2.0]]));
    leaders.fail.push(Ok(FailReply::Counted { attempts: 4 }));
    leaders.set.push(Ok(SetReply::AlreadySet));
    let m = model("m");
    process_range(
        &ports,
        &Scheduler::default(),
        &BTreeMap::from([("m", &m)]),
        range(),
    )
    .await;
    assert_eq!(provider.embed.calls().len(), 3);
    let fails = leaders.fail.calls();
    assert_eq!(fails.len(), 1);
    let report = &fails[0].1;
    let item = leased(1);
    assert_eq!(
        (
            &report.key,
            report.source_version,
            report.id,
            report.attempt
        ),
        (&item.key, item.source_version, item.id, item.attempt)
    );
    assert_eq!(leaders.set.calls()[0].1.key, leased(2).key);
}

#[tokio::test(start_paused = true)]
async fn vs13_a_sent_row_is_not_sent_again_before_lease_expiry() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let provider = Arc::new(FakeProvider::default());
    let ports = ports(&leaders, &provider);
    for _ in 0..3 {
        leaders.lease.push(Ok(LeaseReply::Items {
            items: vec![leased(1)],
            more: false,
        }));
    }
    let m = model("m");
    let models = BTreeMap::from([("m", &m)]);
    let pace = Scheduler::default();
    provider.embed.push(Ok(vec![vec![0.5, 0.5]]));
    leaders.set.push(Ok(SetReply::Retry));
    process_range(&ports, &pace, &models, range()).await;
    time::sleep(Duration::from_secs(1)).await;
    // A newly elected leader can hand out a lease while the old one is live.
    let mut next = range();
    next.leader.node_id += 1;
    process_range(&ports, &pace, &models, next).await;
    assert_eq!(provider.embed.calls().len(), 1);
    time::sleep(LEASE).await;
    provider.embed.push(Ok(vec![vec![0.5, 0.5]]));
    leaders.set.push(Ok(SetReply::AlreadySet));
    process_range(&ports, &pace, &models, range()).await;
    assert_eq!(provider.embed.calls().len(), 2);
}

struct GatedProvider {
    starts: Mutex<Vec<Instant>>,
    started: Notify,
    ready: tokio::sync::Semaphore,
}

impl EmbeddingProvider for GatedProvider {
    fn embed<'a>(
        &'a self,
        _model: &'a EmbedModel,
        texts: &'a [&'a str],
        _call: EmbedCall,
    ) -> SearchFuture<'a, Vec<Vec<f32>>> {
        Box::pin(async move {
            self.starts.lock().unwrap().push(time::now());
            self.started.notify_waiters();
            self.ready.acquire().await.unwrap().forget();
            Ok(vec![vec![1.0, 2.0]; texts.len()])
        })
    }
}

#[tokio::test(start_paused = true)]
async fn vs13_model_calls_overlap_at_the_rate_limit_and_lease_only_available_slots() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let mut ports = ports(&leaders, &Arc::new(FakeProvider::default()));
    let provider = Arc::new(GatedProvider {
        starts: Mutex::default(),
        started: Notify::new(),
        ready: tokio::sync::Semaphore::new(0),
    });
    ports.provider = provider.clone();
    for row in 1..=3 {
        leaders.lease.push(Ok(LeaseReply::Items {
            items: vec![leased(row)],
            more: false,
        }));
        leaders.set.push(Ok(SetReply::AlreadySet));
    }
    let scheduler = Scheduler::default();
    let mut model = model("m");
    model.max_rps = 2;
    model.max_batch = 1;
    let range = range();
    let call = || process_column(&ports, &scheduler, &range, 1, "m", Some(&model), 2);
    let inspect = async {
        for expected in 1..=2 {
            let changed = provider.started.notified();
            if provider.starts.lock().unwrap().len() < expected {
                time::timeout(Duration::from_secs(5), changed)
                    .await
                    .unwrap();
            }
            let calls = leaders.lease.calls();
            assert_eq!(calls.len(), expected);
            assert_eq!(calls[expected - 1].1.max_items, 1);
        }
        time::sleep(Duration::from_secs(2)).await;
        assert_eq!(provider.starts.lock().unwrap().len(), 2);
        assert_eq!(
            leaders.lease.calls().len(),
            2,
            "third slot must not lease while saturated"
        );
        provider.ready.add_permits(3);
    };
    tokio::join!(call(), call(), call(), inspect);
    let starts = provider.starts.lock().unwrap();
    assert_eq!(starts.len(), 3);
    assert!(
        starts
            .windows(2)
            .all(|pair| pair[1] - pair[0] >= Duration::from_millis(500))
    );
    assert_eq!(leaders.set.calls().len(), 3);
}

struct GatedSets {
    leader: Arc<FakeEmbedLeader>,
    barrier: tokio::sync::Barrier,
    finished: Mutex<Vec<MvccKey>>,
}

impl EmbedLeaderClient for GatedSets {
    fn lease<'a>(&'a self, node: &'a VoterAddr, req: LeaseRequest) -> SearchFuture<'a, LeaseReply> {
        self.leader.lease(node, req)
    }

    fn set<'a>(
        &'a self,
        _node: &'a VoterAddr,
        req: SetRequest,
        _vector: Bytes,
    ) -> SearchFuture<'a, SetReply> {
        Box::pin(async move {
            self.barrier.wait().await;
            self.finished.lock().unwrap().push(req.key);
            Ok(SetReply::AlreadySet)
        })
    }

    fn fail<'a>(&'a self, node: &'a VoterAddr, req: FailRequest) -> SearchFuture<'a, FailReply> {
        self.leader.fail(node, req)
    }
}

#[tokio::test(start_paused = true)]
async fn vs13_batch_sets_overlap_and_finish_within_the_lease() {
    let leaders = Arc::new(FakeEmbedLeader::default());
    let provider = Arc::new(FakeProvider::default());
    let client = Arc::new(GatedSets {
        leader: leaders.clone(),
        barrier: tokio::sync::Barrier::new(2),
        finished: Mutex::default(),
    });
    let mut ports = ports(&leaders, &provider);
    ports.leaders = client.clone();
    leaders.lease.push(Ok(LeaseReply::Items {
        items: vec![leased(1), leased(2)],
        more: false,
    }));
    provider.embed.push(Ok(vec![vec![1.0, 2.0]; 2]));
    let model = model("m");
    let range = range();
    let started = time::now();
    process_column(
        &ports,
        &Scheduler::default(),
        &range,
        1,
        "m",
        Some(&model),
        1,
    )
    .await;
    let finished = client.finished.lock().unwrap();
    assert_eq!(finished.len(), 2);
    assert!(finished.contains(&leased(1).key));
    assert!(finished.contains(&leased(2).key));
    assert!(time::now() - started < LEASE);
}

#[tokio::test(start_paused = true)]
async fn vs13_breaker_expands_until_a_new_probe_succeeds() {
    let scheduler = Scheduler::default();
    let deadline = time::now() + Duration::from_secs(60);
    let mut first = scheduler.reserve("m", 2, deadline).await.unwrap();
    let started = first.start(10, deadline).await.unwrap();
    let mut running = scheduler.reserve("m", 2, deadline).await.unwrap();
    let old_probe = running.start(10, deadline).await.unwrap();
    first.record(started, false);
    running.record(old_probe, true);
    drop(first);
    drop(running);

    time::sleep(Duration::from_secs(1)).await;
    assert!(scheduler.reserve("m", 2, deadline).await.is_none());
    time::sleep(Duration::from_secs(1)).await;
    let mut retry = scheduler.reserve("m", 2, deadline).await.unwrap();
    let probe = retry.start(10, deadline).await.unwrap();
    retry.record(probe, false);
    drop(retry);

    time::sleep(Duration::from_secs(2)).await;
    assert!(scheduler.reserve("m", 2, deadline).await.is_none());
    time::sleep(Duration::from_secs(2)).await;
    let mut retry = scheduler.reserve("m", 2, deadline).await.unwrap();
    let probe = retry.start(10, deadline).await.unwrap();
    retry.record(probe, true);
    drop(retry);

    let mut retry = scheduler.reserve("m", 2, deadline).await.unwrap();
    let probe = retry.start(10, deadline).await.unwrap();
    retry.record(probe, false);
    drop(retry);
    time::sleep(Duration::from_secs(2)).await;
    assert!(scheduler.reserve("m", 2, deadline).await.is_some());
}

#[tokio::test(start_paused = true)]
async fn vs12_model_admission_is_fifo_and_cancelled_waiters_leave_the_queue() {
    let scheduler = Scheduler::default();
    let deadline = time::now() + Duration::from_secs(5);
    let holder = scheduler.reserve("m", 1, deadline).await.unwrap();
    let mut cancelled = Box::pin(scheduler.reserve("m", 1, deadline));
    let mut first = Box::pin(scheduler.reserve("m", 1, deadline));
    let mut last = Box::pin(scheduler.reserve("m", 1, deadline));
    assert!(futures_util::poll!(&mut cancelled).is_pending());
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut last).is_pending());
    drop(cancelled);
    drop(holder);
    assert!(futures_util::poll!(&mut last).is_pending());
    let admitted = first.await.unwrap();
    assert!(futures_util::poll!(&mut last).is_pending());
    drop(admitted);
    assert!(last.await.is_some());
}
