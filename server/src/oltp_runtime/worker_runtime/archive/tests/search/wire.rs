use super::*;
use crate::{
    oltp_replication::{
        TlsMaterial,
        authority::control::search::{SearchRequest, SearchStatus},
        multiplex::{PeerDirectory, Purpose, RequestTarget},
        search_rpc::{
            CallId, MethodName, Probe, QueryBudget, QueryClass, QueryRange, QueryReply,
            QueryRequest, ReadMode, RoutesRequest, SEARCH_VERSION, SearchAnswer, SearchCommand,
            SearchHeader, SearchMember, SearchMethod, SearchMove, SearchPrologue, SearchRead,
            SearchReplyFrame, SearchRole, VectorSection, WorkerRanking,
        },
    },
    oltp_runtime::search::{connection::Bootstrap, worker::SearchClient},
    protocol::{Key, RankOp},
};
use std::{process::Command, time::Duration};

const LIMIT: Duration = Duration::from_secs(35);

fn cert(root: &Path, ca: &Path) -> Digest {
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
    openssl(
        root,
        &[
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "search.key",
            "-out",
            "search.csr",
            "-subj",
            "/CN=localhost",
        ],
    );
    openssl(
        root,
        &[
            "x509",
            "-req",
            "-in",
            "search.csr",
            "-CA",
            ca.join("ca.pem").to_str().unwrap(),
            "-CAkey",
            ca.join("ca.key").to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            "search.pem",
            "-days",
            "1",
            "-extfile",
            ca.join("worker.ext").to_str().unwrap(),
        ],
    );
    let tls = TlsMaterial::from_pem(
        &std::fs::read(root.join("search.pem")).unwrap(),
        &std::fs::read(root.join("search.key")).unwrap(),
        &std::fs::read(ca.join("ca.pem")).unwrap(),
    )
    .unwrap();
    Digest::parse(tls.certificate_sha256()).unwrap()
}

const CHILD_ARGS: &str = "NABEDRA_WIRE_SEARCH_CLI";

#[test]
fn search_cli_child() {
    use clap::Parser;
    let Ok(args) = std::env::var(CHILD_ARGS) else {
        return;
    };
    let args = serde_json::from_str::<Vec<String>>(&args).unwrap();
    let args = ["nabedra-db", "search"]
        .into_iter()
        .chain(args.iter().map(String::as_str));
    let crate::cli::Command::Search { command } = crate::cli::Cli::parse_from(args).command else {
        panic!("expected a search CLI command");
    };
    crate::oltp_runtime::standalone_network_runtime()
        .unwrap()
        .block_on(crate::oltp_runtime::search::run(command))
        .unwrap();
}

fn cli_command(args: &[&str]) -> Command {
    if let Some(binary) = std::env::var_os("NABEDRA_WIRE_BINARY") {
        let mut command = Command::new(binary);
        command.arg("search").args(args);
        return command;
    }
    let module = module_path!().split_once("::").unwrap().1;
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .arg("--exact")
        .arg(format!("{module}::search_cli_child"))
        .args(["--nocapture", "--test-threads=4"])
        .env(CHILD_ARGS, serde_json::to_string(args).unwrap());
    command
}

fn cli(args: &[&str]) {
    let result = cli_command(args).output().unwrap();
    assert!(
        result.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}

struct SearchProcess(std::process::Child);

impl SearchProcess {
    async fn stop(&mut self) {
        let stopped = Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status()
            .unwrap();
        assert!(stopped.success());
        let status = nabedra_rt::time::timeout(LIMIT, async {
            let mut tick = nabedra_rt::time::interval(Duration::from_millis(20));
            loop {
                tick.tick().await;
                if let Some(status) = self.0.try_wait().unwrap() {
                    break status;
                }
            }
        })
        .await
        .expect("search worker must stop");
        assert!(status.success(), "{status}");
    }
}

impl Drop for SearchProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn write_protected(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

async fn latest(
    runtime: &WorkerRuntime,
    member: Uuid,
    group: &GroupIdentity,
    table: Uuid,
    column: ColumnId,
) -> Result<Vec<Key>, String> {
    let shared = &runtime.services.shared;
    let mut section = VectorSection::new(8);
    let probe = Probe::Dense(section.push_f32(&[1.0, 0.0]).unwrap());
    let call = CallId {
        process: nabedra_rt::ids::uuid_v4(),
        seq: 1,
    };
    let body = shared
        .encode_in(
            ByteClass::Data,
            &SearchHeader {
                version: SEARCH_VERSION,
                call,
                deadline_ms: 5_000,
                method: SearchMethod::Query(QueryRequest {
                    table_id: table,
                    assignment_epoch: 1,
                    ranges: vec![QueryRange {
                        group: group.clone(),
                        routing_epoch: 1,
                        span: crate::oltp::mvcc::store::KeySpan {
                            start: None,
                            end: None,
                        },
                    }],
                    read: ReadMode::Latest,
                    rankings: vec![WorkerRanking {
                        column,
                        op: RankOp::Dot,
                        probe,
                    }],
                    fused: true,
                    filter: None,
                    limit: 2,
                    candidates: 2,
                    recall: 1.0,
                    exact: true,
                    rerank: None,
                    rerank_candidates: 0,
                    select: vec![],
                    stats: vec![],
                    budget: QueryBudget {
                        cpu_us: 1 << 30,
                        io_bytes: u64::MAX,
                        memory_bytes: u64::MAX,
                        deadline_ms: 2_000,
                    },
                    class: QueryClass::Interactive,
                }),
            },
            16 << 10,
        )
        .unwrap();
    let vectors = shared.copy_bytes(&section.into_bytes()).unwrap();
    let header = shared
        .encode_in(
            ByteClass::Progress,
            &SearchPrologue {
                version: SEARCH_VERSION,
                method: MethodName::Query,
                body_bytes: body.len() as u32,
                vector_bytes: vectors.len() as u32,
            },
            1024,
        )
        .unwrap();
    let reply = runtime
        .services
        .manager
        .client()
        .request_classified(
            runtime.services.control.identity(),
            RequestTarget::WorkerId(member),
            Purpose::SearchQuery,
            header,
            [Some(body), Some(vectors), None],
            64 << 10,
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
    let budget = nabedra_resources::decode_budget::json_decode_budget(
        reply.sections[0].as_ref().unwrap().as_slice(),
    )
    .unwrap();
    let reply = reply.reserve_decode(shared, budget).unwrap();
    let frame = reply.decode_section::<SearchReplyFrame>(0).unwrap();
    assert_eq!(frame.call, call);
    match &frame.answer {
        SearchAnswer::Query(QueryReply::Done { rows, covered, .. }) => {
            assert_eq!(covered.len(), 1);
            Ok(rows.iter().map(|row| row.key.clone()).collect())
        }
        other => Err(format!("{other:?}")),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs14_production_search_publishes_and_answers_after_worker_restart() {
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
                            "nabedra_database_server::oltp_runtime::search",
                            tracing::Level::DEBUG,
                        )
                        .with_target(
                            "nabedra_database_server::oltp_runtime::worker_runtime::search_publish",
                            tracing::Level::DEBUG,
                        ),
                ),
            )
            .try_init();
    }
    let root = std::env::temp_dir().join(format!(
        "nabedra-wired-search-{}",
        nabedra_rt::ids::uuid_v4()
    ));
    std::fs::create_dir(&root).unwrap();
    let _cleanup = Cleanup(root.clone());
    let server = root.join("server");
    let runtime = WorkerRuntime::open(&server, "test", "wired-search", execution(), resources())
        .await
        .unwrap();
    runtime
        .services
        .manager
        .cluster_features()
        .enable(VECTOR_FEATURE);
    let (_, created) = run(
        &runtime,
        request(
            "table.create",
            json!({
                "name":"docs","schema":{"id":"utf8","v":{"type":"vector","dim":2}},
                "key":"id","format":"parquet"
            }),
        ),
    )
    .await;
    let table = created.result.unwrap()["id"]
        .as_str()
        .unwrap()
        .parse::<Uuid>()
        .unwrap();
    let (_, added) = run(
        &runtime,
        request(
            "table.add_column",
            json!({
                "table_id":table,"name":"w","type":{"type":"vector","dim":2}
            }),
        ),
    )
    .await;
    assert!(added.result.is_some(), "{added:?}");
    let (_, inserted) = run(
        &runtime,
        request(
            "table.insert_many",
            json!({
                "table_id":table,"rows":[
                    {"id":"a","v":null,"w":{"f32":"AACAPwAAAEA="}},
                    {"id":"b","v":null,"w":{"f32":"AAAAQAAAgD8="}}
                ]
            }),
        ),
    )
    .await;
    assert_eq!(inserted.result, Some(json!(2)));

    let control = runtime.services.control.identity().clone();
    let catalog = runtime.services.catalog.participant().identity().clone();
    let leader = runtime
        .services
        .directory
        .resolve(runtime.services.local.worker_id)
        .unwrap();
    let catalog_client = SearchClient::new(
        runtime.services.manager.client(),
        runtime.services.shared.clone(),
        nabedra_rt::ids::uuid_v4(),
    );
    let voter = crate::oltp_runtime::search::ports::VoterAddr {
        group: catalog.clone(),
        node_id: 1,
        worker: leader.clone(),
    };
    let routes_request = RoutesRequest {
        table_id: table,
        after: None,
        max: 1,
    };
    let routes = catalog_client
        .routes(&voter, routes_request.clone())
        .await
        .unwrap();
    assert_eq!(
        routes
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["v"]
    );
    let group = routes.shards[0].group.clone();

    // Advance the range fence without committing its Catalog update, as a
    // queue owner that stopped after fencing would leave it (L24).
    let current = schema(&runtime, &group).await;
    let interrupted = current.epoch + 1;
    let handle = runtime.services.resolver.participant(&group).await.unwrap();
    let command = OwnedCommand::new_owned(
        ParticipantCommand::SearchFence(SearchFence {
            authority: handle.epochs().await.unwrap().authority,
            table_id: table,
            epoch: interrupted,
            expected_epoch: Some(current.epoch),
            lifecycle: Some(nabedra_rt::ids::uuid_v4()),
            columns: current.columns,
            serving: current.serving,
            text: current.text,
            names: current.names,
        }),
        handle.resources(),
        ByteClass::Progress,
    )
    .unwrap();
    assert!(fenced(&handle.propose(command).await.unwrap().reply));

    let ca = server
        .join("internal-tls")
        .join(runtime.services.local.incarnation.to_string());
    let certificate = cert(&root, &ca);
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = socket.local_addr().unwrap().to_string();
    drop(socket);
    let member = WorkerEnrollment {
        worker_id: nabedra_rt::ids::uuid_v4(),
        incarnation: nabedra_rt::ids::uuid_v4(),
        enrollment_revision: 1,
        endpoint: Text::new(endpoint).unwrap(),
        server_name: "localhost".try_into().unwrap(),
        certificate_sha256: certificate,
    };
    let controls = runtime
        .services
        .control_client
        .replica_routes(&control)
        .await
        .unwrap();
    let admin_path = root.join("operator.json");
    let mut template = json!({
        "enrollment":leader, "control":{"identity":control,"voters":controls.members},
        "control_enrollments":[leader], "certificate":ca.join("worker.pem"),
        "private_key":ca.join("worker.key"), "authority_ca":ca.join("ca.pem")
    });
    write_protected(&admin_path, &template);
    let enrollment = root.join("enrollment.json");
    std::fs::write(
        &enrollment,
        serde_json::to_vec(&SearchMember {
            database: control.database.clone(),
            role: SearchRole::Worker,
            enrollment: member.clone(),
            zone: "test".try_into().unwrap(),
            budget_bytes: 1 << 30,
        })
        .unwrap(),
    )
    .unwrap();
    let operator = admin_path.to_str().unwrap();
    cli(&[
        "enroll",
        "--bootstrap",
        operator,
        "--member",
        enrollment.to_str().unwrap(),
    ]);
    cli(&[
        "assign",
        "--bootstrap",
        operator,
        "--table",
        &table.to_string(),
        "--shard",
        "0",
        "--add",
        &member.worker_id.to_string(),
    ]);
    runtime
        .services
        .directory
        .refresh(&runtime.services.control_client)
        .await
        .unwrap();

    let bootstrap = root.join("worker.json");
    template["enrollment"] = json!(member);
    template["certificate"] = json!("search.pem");
    template["private_key"] = json!("search.key");
    write_protected(&bootstrap, &template);
    // The same enrolled search certificate can read Control, but cannot
    // issue an operator command outside its role.
    let client = serde_json::from_value::<Bootstrap>(template)
        .unwrap()
        .connect(&root)
        .unwrap();
    let reply = client
        .control
        .search(SearchRequest::Command {
            operation_id: nabedra_rt::ids::uuid_v4(),
            command: SearchCommand::BeginMove {
                table_id: table,
                expected_epoch: 0,
                mv: SearchMove {
                    shard: 0,
                    add: member.worker_id,
                    remove: None,
                    epoch: 1,
                },
            },
        })
        .await;
    assert_eq!(reply.err().unwrap().code, ErrorCode::Unauthorized);
    drop(client);

    let config = root.join("search.toml");
    std::fs::write(&config, format!(
        "bootstrap = \"worker.json\"\ncatalog = \"{}\"\nworker_id = \"{}\"\ndatabase = \"test\"\nzone = \"test\"\ntables = [\"{table}\"]\ndata_dir = {:?}\npoll_ms = 50\n",
        catalog.group_id, member.worker_id, root.join("checkpoint"),
    )).unwrap();

    for attempt in 0..2 {
        let mut worker = SearchProcess(
            cli_command(&["worker", "--config", config.to_str().unwrap()])
                .spawn()
                .unwrap(),
        );
        let mut pending = String::new();
        let verify = async {
            let mut interval = nabedra_rt::time::interval(Duration::from_millis(100));
            loop {
                interval.tick().await;
                assert!(
                    worker.0.try_wait().unwrap().is_none(),
                    "search worker stopped early"
                );
                let routes = match catalog_client.routes(&voter, routes_request.clone()).await {
                    Ok(routes) => routes,
                    Err(error) if error.code == ErrorCode::StorageUnavailable => {
                        pending = error.message;
                        continue;
                    }
                    Err(error) => panic!("Catalog Routes failed: {error:?}"),
                };
                let status = runtime
                    .services
                    .control_client
                    .search(SearchRequest::Read(SearchRead::Status { table_id: table }))
                    .await
                    .unwrap();
                let status = status.decode_section::<SearchStatus>(0).unwrap();
                let Some(column) = routes.columns.iter().find(|c| c.name.as_str() == "w") else {
                    pending = format!("Catalog column unpublished, Control status {:?}", &*status);
                    continue;
                };
                if !status
                    .ranges
                    .iter()
                    .any(|range| range.ready.contains(&column.id))
                {
                    pending = format!(
                        "Control readiness missing for {}, {:?}",
                        column.id, &*status
                    );
                    continue;
                }
                match latest(&runtime, member.worker_id, &group, table, column.id).await {
                    Ok(mut keys) => {
                        keys.sort_by_key(|key| serde_json::to_string(key).unwrap());
                        assert_eq!(keys, [Key::Utf8("a".into()), Key::Utf8("b".into())]);
                        break;
                    }
                    Err(error) => pending = error,
                }
            }
        };
        let result = nabedra_rt::time::timeout(LIMIT, verify).await;
        assert!(
            result.is_ok(),
            "search failed on start {attempt}, last observation: {pending}"
        );
        worker.stop().await;
    }
    assert!(schema(&runtime, &group).await.epoch > interrupted);
    runtime.drain().await.unwrap();
}
