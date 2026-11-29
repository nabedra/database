//! Publication through the real Catalog, Control, Data and queue authorities.
use super::*;
use crate::{
    oltp::mvcc::catalog::{ColumnLife, RouteRead},
    oltp_replication::{
        TlsMaterial,
        authority::{
            control::{
                ControlReply,
                search::{SearchRequest, SearchStatus},
            },
            timestamp::split::SplitIntent,
        },
        manager::RegisteredConfig,
        search_rpc::{
            ColumnState, RangeReport, SearchCommand, SearchControlReply, SearchMember, SearchMove,
            SearchRead, SearchReport, SearchRole,
        },
    },
    oltp_runtime::search::connection::{Bootstrap, Connection},
};
use std::{net::TcpListener, process::Command, time::Duration};

mod backfill;

const LIMIT: Duration = Duration::from_secs(45);

fn openssl(root: &Path, args: &[&str]) {
    let output = Command::new("openssl")
        .current_dir(root)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn certificate(root: &Path, name: &str, port: std::net::SocketAddr) -> WorkerEnrollment {
    let key = format!("{name}.key");
    let csr = format!("{name}.csr");
    let pem = format!("{name}.pem");
    openssl(
        root,
        &[
            "req",
            "-new",
            "-newkey",
            "ed25519",
            "-nodes",
            "-keyout",
            &key,
            "-out",
            &csr,
            "-subj",
            &format!("/CN={name}"),
        ],
    );
    openssl(
        root,
        &[
            "x509",
            "-req",
            "-in",
            &csr,
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-set_serial",
            &format!("0x{}", nabedra_rt::ids::uuid_v4().simple()),
            "-out",
            &pem,
            "-days",
            "1",
            "-extfile",
            "extensions",
        ],
    );
    let tls = TlsMaterial::from_pem(
        &std::fs::read(root.join(pem)).unwrap(),
        &std::fs::read(root.join(key)).unwrap(),
        &std::fs::read(root.join("ca.pem")).unwrap(),
    )
    .unwrap();
    WorkerEnrollment {
        worker_id: nabedra_rt::ids::uuid_v4(),
        incarnation: nabedra_rt::ids::uuid_v4(),
        enrollment_revision: 1,
        endpoint: Text::new(port.to_string()).unwrap(),
        server_name: "localhost".try_into().unwrap(),
        certificate_sha256: Digest::parse(tls.certificate_sha256()).unwrap(),
    }
}

struct Cluster {
    nodes: Vec<Arc<WorkerRuntime>>,
    search: Connection,
    _root: Cleanup,
}

impl Cluster {
    async fn open() -> Self {
        Self::open_as(SearchRole::Worker).await
    }

    async fn open_as(role: SearchRole) -> Self {
        let root = Cleanup(std::env::temp_dir().join(format!(
            "nabedra-publication-{}",
            nabedra_rt::ids::uuid_v4()
        )));
        std::fs::create_dir(&root.0).unwrap();
        std::fs::write(
            root.0.join("extensions"),
            "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n",
        )
        .unwrap();
        openssl(
            &root.0,
            &[
                "req",
                "-x509",
                "-newkey",
                "ed25519",
                "-nodes",
                "-days",
                "1",
                "-keyout",
                "ca.key",
                "-out",
                "ca.pem",
                "-subj",
                "/CN=Publication Fixture",
            ],
        );
        let sockets: Vec<_> = (0..4)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addresses: Vec<_> = sockets
            .iter()
            .map(|socket| socket.local_addr().unwrap())
            .collect();
        let enrollments: Vec<_> = addresses
            .iter()
            .enumerate()
            .map(|(i, &addr)| certificate(&root.0, &format!("peer{i}"), addr))
            .collect();
        let mut peers = enrollments[..3].to_vec();
        peers.sort_by_key(|peer| peer.worker_id);
        let search = enrollments[3].clone();
        let mut pins: Vec<_> = peers.iter().map(|peer| peer.certificate_sha256).collect();
        pins.sort();
        let cluster_id = nabedra_rt::ids::uuid_v4();
        let bootstrap_id = nabedra_rt::ids::uuid_v4();
        let initial_run = nabedra_rt::ids::uuid_v4();
        let pools: Vec<_> = (0..3).map(|_| nabedra_rt::ids::uuid_v4()).collect();
        let voters: Vec<_> = (0..3)
            .map(|i| {
                json!({
                    "node_id": i + 1, "worker_id": enrollments[i].worker_id, "pool_id": pools[i],
                })
            })
            .collect();
        let placement = |kind| {
            json!({
                "identity": {"cluster_id": cluster_id, "database": "test",
                    "group_id": nabedra_rt::ids::uuid_v4(), "kind": kind, "group_format_version": 1},
                "voters": voters,
            })
        };
        let placements = json!({
            "control": placement(json!("control")), "timestamps": placement(json!("timestamps")),
            "status": placement(json!({"status": {"bucket": 0}})), "catalog": placement(json!("catalog")),
        });
        let configs: Vec<RegisteredConfig> = (0..3).map(|i| serde_json::from_value(json!({
            "format": 1, "directory": root.0.join(format!("node{i}")), "pool_id": pools[i],
            "scheduler_node_id": i + 1, "enrollment": enrollments[i], "bind": addresses[i],
            "certificate": root.0.join(format!("peer{i}.pem")),
            "private_key": root.0.join(format!("peer{i}.key")), "authority_ca": root.0.join("ca.pem"),
            "bootstrap_id": bootstrap_id, "initial_run": initial_run, "required_voters": 3,
            "placements": placements, "control_enrollments": peers, "operator_pins": pins,
        })).unwrap()).collect();
        let connection = Bootstrap {
            enrollment: search.clone(),
            control: serde_json::from_value(placements["control"].clone()).unwrap(),
            control_enrollments: Page::new(peers).unwrap(),
            certificate: "peer3.pem".into(),
            private_key: "peer3.key".into(),
            authority_ca: "ca.pem".into(),
            resources: resources(),
        }
        .connect(&root.0)
        .unwrap();
        drop(sockets);
        let mut tasks = tokio::task::JoinSet::new();
        for config in configs {
            nabedra_rt::task::spawn_in(
                &mut tasks,
                WorkerRuntime::open_registered(
                    config,
                    "publication",
                    execution(),
                    resources(),
                    Default::default(),
                ),
            );
        }
        let mut nodes = Vec::new();
        while let Some(result) = tasks.join_next().await {
            let runtime = result.unwrap().unwrap();
            runtime
                .services
                .manager
                .cluster_features()
                .enable(VECTOR_FEATURE);
            nodes.push(runtime);
        }
        let cluster = Self {
            nodes,
            search: connection,
            _root: root,
        };
        let owner = cluster.owner(None).await;
        cluster
            .command(
                owner,
                SearchCommand::Enroll(SearchMember {
                    database: "test".try_into().unwrap(),
                    role,
                    enrollment: search,
                    zone: "zone".try_into().unwrap(),
                    budget_bytes: 1 << 30,
                }),
            )
            .await;
        for node in &cluster.nodes {
            node.services.refresh_enrollment().await.unwrap();
        }
        cluster
    }

    async fn owner(&self, previous: Option<WorkerIdentity>) -> &Arc<WorkerRuntime> {
        nabedra_rt::time::timeout(LIMIT, async {
            loop {
                for node in &self.nodes {
                    if Some(node.services.local) != previous
                        && node.index_authority(None).await.is_ok()
                    {
                        return node;
                    }
                }
                nabedra_rt::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("queue authority did not become available")
    }

    async fn command(&self, owner: &WorkerRuntime, command: SearchCommand) {
        let reply = owner
            .services
            .control_client
            .search(SearchRequest::Command {
                operation_id: nabedra_rt::ids::uuid_v4(),
                command,
            })
            .await
            .unwrap();
        let reply = reply.decode_section::<ControlReply>(0).unwrap();
        assert!(
            matches!(
                &*reply,
                ControlReply::Search(SearchControlReply::Done { .. })
            ),
            "{:?}",
            &*reply
        );
    }

    async fn report(&self, table: Uuid, group: &GroupIdentity, state: ColumnState, id: u64) {
        let report = SearchReport {
            worker_id: self.search.transport.client().local_identity().worker_id,
            process: table,
            table_id: table,
            assignment_epoch: 1,
            shard: 0,
            report_id: id,
            page: 0,
            pages: 1,
            ranges: vec![RangeReport {
                group_id: group.group_id,
                routing_epoch: 1,
                applied: AppliedPosition {
                    term: 1,
                    node_id: 1,
                    index: 1,
                },
                lag_ms: 0,
                columns: vec![(1, state)],
            }],
            queue: 0,
            memory_used: 0,
        };
        nabedra_rt::time::timeout(LIMIT, async {
            loop {
                match self
                    .search
                    .control
                    .search(SearchRequest::Report(report.clone()))
                    .await
                {
                    Ok(_) => break,
                    Err(error) if error.code == ErrorCode::StorageUnavailable => {
                        nabedra_rt::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(error) => panic!("{error:?}"),
                }
            }
        })
        .await
        .expect("Control did not accept search readiness");
    }

    async fn start_build(&self, owner: &Arc<WorkerRuntime>, table: Uuid) {
        let (_, added) = run(
            owner,
            request(
                "table.add_column",
                json!({
                    "table_id": table, "name": "v", "type": {"type": "vector", "dim": 2},
                }),
            ),
        )
        .await;
        assert!(added.result.is_some());
        self.command(
            owner,
            SearchCommand::BeginMove {
                table_id: table,
                expected_epoch: 0,
                mv: SearchMove {
                    shard: 0,
                    add: self.search.transport.client().local_identity().worker_id,
                    remove: None,
                    epoch: 1,
                },
            },
        )
        .await;
    }

    async fn close(self) {
        for node in &self.nodes {
            node.drain().await.unwrap();
        }
    }
}

async fn table(owner: &Arc<WorkerRuntime>, name: &str) -> (Uuid, GroupIdentity) {
    create_table(owner, name, json!({"id": "int64"})).await
}

async fn create_table(
    owner: &Arc<WorkerRuntime>,
    name: &str,
    schema: Value,
) -> (Uuid, GroupIdentity) {
    let (_, result) = run(
        owner,
        request(
            "table.create",
            json!({
                "name": name, "schema": schema, "key": "id", "format": "parquet",
            }),
        ),
    )
    .await;
    let id = serde_json::from_value(result.result.unwrap()["id"].clone()).unwrap();
    let pin = owner
        .services
        .catalog
        .snapshot(
            ReadTs::new(u64::MAX).unwrap(),
            owner.index_authority(None).await.unwrap(),
        )
        .unwrap();
    let RouteRead::Route { page, index } = owner
        .services
        .catalog
        .route(&pin, id, &protocol::Key::Int64(0))
        .await
        .unwrap()
    else {
        panic!("created table has no route")
    };
    (id, page.shards[index].group.clone())
}

async fn column_life(runtime: &WorkerRuntime, table_id: Uuid) -> Option<ColumnLife> {
    use crate::oltp::mvcc::{
        MvccKey,
        catalog::{CatalogRead, TableRecord},
    };
    match runtime
        .services
        .catalog
        .read_latest::<TableRecord>(MvccKey::CatalogTable { table_id })
        .await
    {
        Ok(CatalogRead::Value {
            record: Some(table),
            ..
        }) => Some(table.search.as_ref().unwrap().columns[0].state.clone()),
        Ok(CatalogRead::Blocked(_)) => None,
        Err(error) if error.code == ErrorCode::StorageUnavailable => None,
        other => panic!("missing table metadata: {:?}", other.err()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs14_catalog_publication_progresses_while_splits_change_the_inventory() {
    use crate::oltp_runtime::worker_runtime::{search_publish, split::SplitResult};
    let cluster = Cluster::open().await;
    let owner = cluster.owner(None).await;
    let (other, mut source) = table(owner, "a_split").await;
    let (target, group) = table(owner, "b_backfill").await;
    cluster.start_build(owner, target).await;
    cluster
        .report(target, &group, ColumnState::Syncing, 1)
        .await;
    let (_, rows) = run(
        owner,
        request(
            "table.insert_many",
            json!({
                "table_id": other, "rows": (0..6).map(|id| json!({"id": id})).collect::<Vec<_>>(),
            }),
        ),
    )
    .await;
    assert_eq!(rows.result, Some(json!(6)));
    let revision = || async {
        owner
            .services
            .control
            .inspect()
            .await
            .unwrap()
            .unwrap()
            .group_inventory_revision
    };
    let mut previous = revision().await;
    let authority = owner.index_authority(None).await.unwrap();
    let mut cursor = None;
    for pivot in [2, 4] {
        let split = owner
            .split_shard(SplitIntent {
                split_id: nabedra_rt::ids::uuid_v4(),
                source,
                boundary: protocol::Key::Int64(pivot),
                page_bytes: 64 << 10,
                automatic: None,
            })
            .await
            .unwrap();
        let SplitResult::Published { children, .. } = split else {
            panic!("small split did not publish")
        };
        source = children[1].clone();
        let current = revision().await;
        assert!(current > previous);
        previous = current;
        assert_eq!(column_life(owner, target).await, Some(ColumnLife::Building));
        if pivot == 2 {
            search_publish::tick(owner, authority, &mut cursor, 1)
                .await
                .unwrap();
            assert_eq!(
                cursor,
                Some(MvccKey::CatalogName {
                    name: "a_split".try_into().unwrap(),
                })
            );
        }
    }
    cluster.report(target, &group, ColumnState::Ready, 2).await;
    search_publish::tick(owner, authority, &mut cursor, 1)
        .await
        .unwrap();
    assert_eq!(
        cursor,
        Some(MvccKey::CatalogName {
            name: "b_backfill".try_into().unwrap()
        })
    );
    assert!(wait_column(owner, target, ColumnLife::Ready).await);
    cluster.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs14_publication_resumes_after_queue_owner_and_control_leader_change() {
    if std::env::var_os("NABEDRA_WIRE_TRACE").is_some() {
        use tracing_subscriber::{filter::Targets, prelude::*};
        let _ = tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_test_writer()
                    .with_filter(
                    Targets::new()
                        .with_default(tracing::Level::WARN)
                        .with_target(
                            "nabedra_database_server::oltp_runtime::worker_runtime::search_publish",
                            tracing::Level::DEBUG,
                        ),
                ),
            )
            .try_init();
    }
    let cluster = Cluster::open().await;
    let owner = cluster.owner(None).await;
    let (target, group) = table(owner, "docs").await;
    cluster.start_build(owner, target).await;
    cluster
        .report(target, &group, ColumnState::Syncing, 1)
        .await;
    assert_eq!(column_life(owner, target).await, Some(ColumnLife::Building));

    let control = owner.services.control.identity().group_id;
    let leader = owner.services.manager.test_group_leader(control).unwrap();
    let retiring = cluster
        .nodes
        .iter()
        .find(|node| node.services.local.worker_id == leader)
        .unwrap();
    let successor = cluster
        .nodes
        .iter()
        .find(|node| !Arc::ptr_eq(node, owner) && !Arc::ptr_eq(node, retiring))
        .unwrap();
    // Fence to a deliberate new owner and keep it running through Control's election.
    let current = owner
        .services
        .control
        .current(&owner.services.scope)
        .await
        .unwrap();
    let reply = owner
        .services
        .control
        .begin_owner_fence_local(
            &owner.services.operator,
            nabedra_rt::ids::uuid_v4(),
            current.ready,
            successor.services.local,
        )
        .await
        .unwrap()
        .reply;
    assert!(!matches!(reply, ControlReply::Rejected(_)), "{reply:?}");
    assert!(Arc::ptr_eq(
        cluster.owner(Some(owner.services.local)).await,
        successor
    ));
    retiring.drain().await.unwrap();
    assert!(Arc::ptr_eq(
        cluster.owner(Some(retiring.services.local)).await,
        successor
    ));
    assert_ne!(
        successor
            .services
            .manager
            .test_group_leader(control)
            .unwrap(),
        leader
    );
    assert!(wait_column(successor, target, ColumnLife::Building).await);
    cluster.report(target, &group, ColumnState::Ready, 1).await;
    if !wait_column(successor, target, ColumnLife::Ready).await {
        let status = successor
            .services
            .control_client
            .search(SearchRequest::Read(SearchRead::Status { table_id: target }))
            .await;
        let status = status
            .as_ref()
            .ok()
            .and_then(|r| r.decode_section::<SearchStatus>(0).ok());
        panic!(
            "Catalog column still building; Control status: {:?}",
            status.as_deref()
        );
    }
    for node in &cluster.nodes {
        if !Arc::ptr_eq(node, retiring) {
            node.drain().await.unwrap();
        }
    }
}

async fn wait_column(runtime: &WorkerRuntime, table: Uuid, state: ColumnLife) -> bool {
    nabedra_rt::time::timeout(LIMIT, async {
        loop {
            if column_life(runtime, table).await.as_ref() == Some(&state) {
                return;
            }
            nabedra_rt::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .is_ok()
}
