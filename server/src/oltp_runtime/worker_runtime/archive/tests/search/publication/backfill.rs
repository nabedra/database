//! A real Data leader and the real embedder loop, with K's fake provider.
use super::*;
use crate::{
    oltp::mvcc::{
        MvccKey,
        store::{ParticipantHandle, row::SearchRow},
    },
    oltp_replication::{
        multiplex::{PeerDirectory, TransportConfig, WorkerTransport},
        search_rpc::{EmbedModel, LeaseReply, LeaseRequest},
        service_rpc::direct::registered_replicas,
    },
    oltp_runtime::search::{
        embedder::{self, Range, RangeSource},
        ports::{EmbedLeaderClient, SearchFuture, VoterAddr},
        testkit::{FakeControl, FakeProvider},
        worker::SearchClient,
    },
};

struct OneRange(VoterAddr);

impl RangeSource for OneRange {
    fn ranges(&self) -> SearchFuture<'_, Vec<Range>> {
        Box::pin(async {
            Ok(vec![Range {
                leader: self.0.clone(),
                routing_epoch: 1,
                columns: vec![(1, "test-model".try_into().unwrap())],
            }])
        })
    }
}

fn embed_transport(cluster: &Cluster, owner: &WorkerRuntime) -> WorkerTransport {
    let directory = &owner.services.directory;
    let local = cluster.search.transport.client().local_identity();
    let enrollment = directory.resolve(local.worker_id).unwrap();
    let pem = |name| std::fs::read(cluster._root.0.join(name)).unwrap();
    let tls = TlsMaterial::from_pem(&pem("peer3.pem"), &pem("peer3.key"), &pem("ca.pem")).unwrap();
    WorkerTransport::new(
        &enrollment,
        &tls,
        cluster.search.shared.clone(),
        directory.clone(),
        cluster.search.registry.clone(),
        TransportConfig::default(),
    )
    .unwrap()
}

async fn leader(cluster: &Cluster, group: &GroupIdentity) -> (Arc<ParticipantHandle>, VoterAddr) {
    nabedra_rt::time::timeout(LIMIT, async {
        loop {
            for node in &cluster.nodes {
                for handle in registered_replicas(&node.services.shared) {
                    let (leader, local) = handle.direct_leadership();
                    if handle.identity() == group
                        && let Some(id) = local
                        && leader == local
                    {
                        return (
                            handle,
                            VoterAddr {
                                group: group.clone(),
                                node_id: id,
                                worker: node
                                    .services
                                    .directory
                                    .resolve(node.services.local.worker_id)
                                    .unwrap(),
                            },
                        );
                    }
                }
            }
            nabedra_rt::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("no Data leader")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs12_search_backfill_existing_rows_survive_embedder_crash_and_get_vectors() {
    let cluster = Cluster::open_as(SearchRole::Embedder).await;
    let owner = cluster.owner(None).await;
    // The discovery fixture supplies authenticated voter enrollments.
    // The client still authenticates with its separately enrolled embedder certificate.
    let transport = embed_transport(&cluster, owner);
    let search_client = || {
        SearchClient::new(
            transport.client(),
            cluster.search.shared.clone(),
            nabedra_rt::ids::uuid_v4(),
        )
    };
    let model = EmbedModel {
        name: "test-model".try_into().unwrap(),
        endpoint: "https://embed.example.test".try_into().unwrap(),
        model: "fixture".try_into().unwrap(),
        dim: 2,
        credential_ref: "fixture".try_into().unwrap(),
        max_batch: 32,
        max_rps: 16,
        allow_hosts: vec!["embed.example.test".try_into().unwrap()],
    };
    cluster
        .command(owner, SearchCommand::SetModel(model.clone()))
        .await;
    let (table_id, group) =
        create_table(owner, "backfill", json!({"id":"int64","body":"utf8"})).await;
    let (_, inserted) = run(
        owner,
        request(
            "table.insert_many",
            json!({"table_id":table_id,"rows":[{"id":1,"body":"first"},{"id":2,"body":"second"}]}),
        ),
    )
    .await;
    assert_eq!(inserted.result, Some(json!(2)));
    let (_, added) = run(
        owner,
        request(
            "table.add_column",
            json!({
                "table_id":table_id,
                "name":"v",
                "type":{"type":"vector","dim":2},
                "embed":{"source":"body","model":"test-model"}
            }),
        ),
    )
    .await;
    assert!(added.result.is_some(), "{added:?}");
    let (handle, voter) = leader(&cluster, &group).await;
    nabedra_rt::time::timeout(LIMIT, async {
        loop {
            if handle
                .embed_records_local(None, 8)
                .await
                .is_ok_and(|items| items.len() == 2)
            {
                break;
            }
            nabedra_rt::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("range leader did not backfill the pre-existing rows");

    // Take a lease and let the client disappear before sending a result.
    let client = search_client();
    let lease = client
        .lease(
            &voter,
            LeaseRequest {
                group,
                routing_epoch: 1,
                columns: vec![1],
                max_items: 2,
                lease_ms: 1,
            },
        )
        .await
        .unwrap();
    drop(client);
    let LeaseReply::Items { items, .. } = lease else {
        panic!("{lease:?}")
    };
    assert_eq!(
        items
            .iter()
            .map(|item| item.text.as_str())
            .collect::<Vec<_>>(),
        ["first", "second"]
    );
    let durable = handle.embed_records_local(None, 8).await.unwrap();
    assert_eq!(
        durable
            .iter()
            .map(|entry| entry.record.id)
            .collect::<Vec<_>>(),
        items.iter().map(|item| item.id).collect::<Vec<_>>()
    );

    let control = Arc::new(FakeControl::default());
    for _ in 0..20 {
        control.models.push(Ok(vec![model.clone()]));
    }
    let provider = Arc::new(FakeProvider::default());
    provider
        .embed
        .push(Ok(vec![vec![0.25, 0.5], vec![1.0, 2.0]]));
    let mut embedder = std::pin::pin!(embedder::run(
        embedder::Config {
            parallel_calls_per_model: 1,
            ..Default::default()
        },
        embedder::Ports {
            ranges: Arc::new(OneRange(voter)),
            control,
            leaders: search_client(),
            provider: provider.clone(),
        }
    ));
    tokio::select! {
        result = &mut embedder => panic!("embedder stopped: {result:?}"),
        () = async {
            nabedra_rt::time::timeout(LIMIT, async {
                loop {
                    if handle.embed_records_local(None, 8).await.is_ok_and(|items| items.is_empty()) {
                        break;
                    }
                    nabedra_rt::time::sleep(Duration::from_millis(20)).await;
                }
            }).await.expect("the replacement embedder did not set vectors");
        } => {}
    }
    assert_eq!(
        provider.embed.calls(),
        [(
            "test-model".to_owned(),
            vec!["first".to_owned(), "second".to_owned()]
        )]
    );
    for (id, expected) in [(1, [0.25f32, 0.5]), (2, [1.0, 2.0])] {
        let row = handle
            .search_row_local(
                ReadTs::new(u64::MAX).unwrap(),
                MvccKey::Row {
                    table_id,
                    primary_key: protocol::Key::Int64(id),
                },
                64 << 10,
            )
            .await
            .unwrap();
        let SearchRow::Row {
            search: Some(image),
            ..
        } = row.payload().unwrap()
        else {
            panic!("missing backfilled row");
        };
        assert_eq!(
            image.vectors[0].value.to_bytes().unwrap(),
            expected.map(f32::to_le_bytes).concat()
        );
        assert!(image.records.is_empty());
    }
    cluster.close().await;
}
