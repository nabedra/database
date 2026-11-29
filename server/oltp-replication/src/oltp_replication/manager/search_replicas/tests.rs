use super::*;
use crate::{
    oltp::{
        mvcc::store::{
            KeySpan, ParticipantCommand, ParticipantReply,
            search::{SearchFence, SearchReply},
        },
        pool::{ByteClass, OltpPool, POOL_FORMAT_VERSION, PoolIdentity, SharedResourceConfig},
    },
    oltp_replication::{
        multiplex::{
            AuthenticatedSession, ChargedSections, Endpoint, TransportConfig, WorkerTransport,
        },
        owned::OwnedCommand,
        peer_directory::AppliedPeerDirectory,
        search_rpc::{
            CallId, CallerRole, RoleCheck, SEARCH_VERSION, SearchAnswer, SearchHeader,
            SearchMethod, SearchPrologue, SearchReplyFrame, SearchRpcEndpoint, SnapshotClose,
            SnapshotOpen, SnapshotOpenReply, SnapshotPageReply, SnapshotPageRequest, TailFrom,
            TailReply, TailRequest,
        },
    },
};
use nabedra_resources::config::WorkerResources;
use std::{path::PathBuf, time::Duration};
use uuid::Uuid;

#[path = "../../../../../tests/support/tls.rs"]
mod tls;

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct SearchRole(Text<128>);

impl RoleCheck for SearchRole {
    fn role(&self, _: &WorkerIdentity) -> Option<CallerRole> {
        Some(CallerRole::Search(self.0.clone()))
    }
}

struct Voter {
    manager: Arc<HostedGroupManager>,
    identity: WorkerIdentity,
    pool: OltpPool,
    control: GroupIdentity,
    _dir: Dir,
}

impl Voter {
    async fn new() -> Self {
        let dir =
            Dir(std::env::temp_dir().join(format!("search-voter-{}", nabedra_rt::ids::uuid_v4())));
        std::fs::create_dir_all(&dir.0).unwrap();
        let tls = tls::certificates(&dir.0, 1).pop().unwrap();
        let local = WorkerEnrollment {
            worker_id: nabedra_rt::ids::uuid_v4(),
            incarnation: nabedra_rt::ids::uuid_v4(),
            certificate_sha256: Digest::parse(tls.certificate_sha256()).unwrap(),
            endpoint: Text::try_from("127.0.0.1:1").unwrap(),
            server_name: Text::try_from("localhost").unwrap(),
            enrollment_revision: 1,
        };
        let control = GroupIdentity {
            cluster_id: nabedra_rt::ids::uuid_v4(),
            database: Text::try_from("search").unwrap(),
            group_id: nabedra_rt::ids::uuid_v4(),
            kind: GroupKind::Control,
            group_format_version: 1,
        };
        let shared = WorkerSharedResources::new(
            1,
            WorkerResources::default(),
            SharedResourceConfig::default(),
        )
        .unwrap();
        let pool = OltpPool::open_development(
            dir.0.join("pool"),
            PoolIdentity {
                engine: "oltp".into(),
                pool_format_version: POOL_FORMAT_VERSION,
                cluster_id: control.cluster_id,
                worker_id: local.worker_id,
                pool_id: nabedra_rt::ids::uuid_v4(),
            },
            shared.clone(),
        )
        .unwrap();
        let directory = AppliedPeerDirectory::from_bootstrap(
            control.clone(),
            vec![local.clone()],
            shared.clone(),
        )
        .unwrap();
        let registry = Arc::new(EndpointRegistry::new(shared.clone()));
        let transport = WorkerTransport::new(
            &local,
            &tls,
            shared.clone(),
            directory,
            registry.clone(),
            TransportConfig::default(),
        )
        .unwrap();
        Self {
            manager: HostedGroupManager::new(shared, transport.client(), registry),
            identity: WorkerIdentity::from(&local),
            pool,
            control,
            _dir: dir,
        }
    }

    async fn host(&self) -> (Arc<SearchRpcEndpoint>, ManagedData) {
        let table = nabedra_rt::ids::uuid_v4();
        let group = GroupIdentity {
            group_id: nabedra_rt::ids::uuid_v4(),
            kind: GroupKind::Data {
                table_id: table,
                shard_id: nabedra_rt::ids::uuid_v4(),
            },
            ..self.control.clone()
        };
        let member = ReplicaMember {
            node_id: 1,
            worker_id: self.identity.worker_id,
            pool_id: self.pool.identity().pool_id,
        };
        let members = BTreeMap::from([(member.node_id, member.clone())]);
        let store = self.pool.group(group.clone()).await.unwrap();
        let running = self
            .manager
            .start_data(
                store.clone(),
                member,
                members.clone(),
                openraft::Config::default(),
            )
            .await
            .unwrap();
        running.raft.initialize(members).await.unwrap();
        running
            .raft
            .wait(Some(Duration::from_secs(5)))
            .current_leader(1, "local voter")
            .await
            .unwrap();
        let handle =
            ParticipantHandle::new(ParticipantMachine::new(store).unwrap(), running.clone());
        let authority = Authority {
            run_id: nabedra_rt::ids::uuid_v4(),
            owner_term: 1,
        };
        handle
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
        let fence = OwnedCommand::new_owned(
            ParticipantCommand::SearchFence(SearchFence {
                authority,
                table_id: table,
                epoch: 1,
                expected_epoch: Some(0),
                lifecycle: None,
                columns: Vec::new(),
                serving: Vec::new(),
                text: Vec::new(),
                names: Vec::new(),
            }),
            handle.resources(),
            ByteClass::Progress,
        )
        .unwrap();
        let reply = handle.propose(fence).await.unwrap().reply;
        assert!(
            matches!(
                reply,
                ParticipantReply::Search(SearchReply::Fenced { epoch: 1, .. })
            ),
            "{reply:?}"
        );
        let roles = Arc::new(SearchRole(group.database.clone()));
        (self.manager.search_feed_endpoint(group, roles), running)
    }

    async fn call(
        &self,
        endpoint: &SearchRpcEndpoint,
        worker: Uuid,
        method: SearchMethod,
    ) -> SearchAnswer {
        let body = serde_json::to_vec(&SearchHeader {
            version: SEARCH_VERSION,
            call: CallId {
                process: worker,
                seq: 1,
            },
            deadline_ms: 1_000,
            method: method.clone(),
        })
        .unwrap();
        let prologue = serde_json::to_vec(&SearchPrologue {
            version: SEARCH_VERSION,
            method: method.name(),
            body_bytes: body.len() as u32,
            vector_bytes: 0,
        })
        .unwrap();
        let session = AuthenticatedSession::for_test(
            WorkerIdentity {
                worker_id: worker,
                ..self.identity
            },
            self.identity,
            endpoint.group().clone(),
            Purpose::SearchFeed,
            nabedra_rt::ids::uuid_v4(),
        );
        let shared = self.manager.resources();
        let plan = endpoint.preflight(&session, &prologue).await.unwrap();
        let sections = ChargedSections::for_test(
            shared,
            ByteClass::Data,
            [Some(shared.copy_bytes(&body).unwrap()), None, None],
            plan.decode_budget_bytes.max(4 * body.len()),
        )
        .unwrap();
        let reply = endpoint
            .handle(session, shared.copy_bytes(&prologue).unwrap(), sections)
            .await
            .unwrap();
        let reply: SearchReplyFrame =
            serde_json::from_slice(reply.sections[0].as_ref().unwrap().as_slice()).unwrap();
        reply.answer
    }

    async fn open(&self, endpoint: &SearchRpcEndpoint, worker: Uuid) -> SnapshotOpenReply {
        let request = SnapshotOpen {
            group: endpoint.group().clone(),
            routing_epoch: 1,
            assignment_epoch: 1,
        };
        match self
            .call(endpoint, worker, SearchMethod::SnapshotOpen(request))
            .await
        {
            SearchAnswer::SnapshotOpen(reply) => reply,
            other => panic!("{other:?}"),
        }
    }
}

fn cursor(reply: SnapshotOpenReply) -> Uuid {
    match reply {
        SnapshotOpenReply::Opened { cursor, .. } => cursor,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn vs06_snapshot_cursors_are_capped_across_hosted_groups_and_workers() {
    let voter = Voter::new().await;
    let (a, _) = voter.host().await;
    let (b, _) = voter.host().await;
    let worker_a = nabedra_rt::ids::uuid_v4();
    let worker_b = nabedra_rt::ids::uuid_v4();
    let first = cursor(voter.open(&a, worker_a).await);
    cursor(voter.open(&a, worker_a).await);
    let other = cursor(voter.open(&b, worker_b).await);
    cursor(voter.open(&b, worker_b).await);
    assert_eq!(voter.open(&a, worker_a).await, SnapshotOpenReply::Busy);
    assert_eq!(voter.open(&b, worker_b).await, SnapshotOpenReply::Busy);

    let page = SnapshotPageRequest {
        group: b.group().clone(),
        cursor: other,
        after: None,
        max_items: 8,
        max_bytes: 64 << 10,
    };
    assert_eq!(
        voter
            .call(&a, worker_a, SearchMethod::SnapshotPage(page.clone()))
            .await,
        SearchAnswer::SnapshotPage(SnapshotPageReply::Expired)
    );
    let foreign = SnapshotClose {
        group: b.group().clone(),
        cursor: other,
    };
    voter
        .call(&a, worker_a, SearchMethod::SnapshotClose(foreign))
        .await;
    assert!(matches!(
        voter
            .call(&b, worker_b, SearchMethod::SnapshotPage(page))
            .await,
        SearchAnswer::SnapshotPage(SnapshotPageReply::Rows { .. })
    ));
    let close = SnapshotClose {
        group: a.group().clone(),
        cursor: first,
    };
    voter
        .call(&a, worker_a, SearchMethod::SnapshotClose(close))
        .await;
    cursor(voter.open(&b, worker_b).await);
    assert_eq!(voter.open(&a, worker_a).await, SnapshotOpenReply::Busy);
    voter.manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn vs02_feed_reports_not_hosted_after_the_replica_is_removed() {
    let voter = Voter::new().await;
    let (endpoint, running) = voter.host().await;
    let (other, _) = voter.host().await;
    let worker = nabedra_rt::ids::uuid_v4();
    let group = endpoint.group();
    let after = running.ensure_linearizable().await.unwrap().applied;
    let tail = SearchMethod::Tail(TailRequest {
        group: group.clone(),
        routing_epoch: 1,
        assignment_epoch: 1,
        from: TailFrom::After(after),
        max_entries: 8,
        max_bytes: 64 << 10,
    });
    assert!(matches!(
        voter.call(&endpoint, worker, tail.clone()).await,
        SearchAnswer::Tail(TailReply::Changes { .. })
    ));

    // Use the host supervisor's removal path, which removes this route and
    // joins the real core while the worker and the other group stay up.
    let removed = super::super::supervision::retire(
        &Arc::downgrade(&voter.manager.routes),
        group,
        running.state.resident().node_id(),
        &running,
    )
    .await;
    assert!(removed.is_some());
    assert!(running.is_closed());
    assert_eq!(
        voter.call(&endpoint, worker, tail).await,
        SearchAnswer::Tail(TailReply::NotHosted)
    );
    assert_eq!(
        voter.open(&endpoint, worker).await,
        SnapshotOpenReply::NotHosted
    );
    cursor(voter.open(&other, worker).await);
    voter.manager.shutdown().await.unwrap();
}
