use super::*;
use crate::{
    oltp_replication::{
        TlsMaterial,
        authority::control::{
            ApiEnrollment,
            search::{SearchRequest, SearchStatus},
        },
        multiplex::PeerDirectory,
        search_rpc::{
            RoutesRequest, SearchCommand, SearchMember, SearchMethod, SearchMove, SearchRead,
            SearchRole,
        },
    },
    oltp_runtime::{
        http_runtime::HttpRuntime,
        remote_api::{PrivateTls, RemoteConfig, RemoteRuntime},
        search::{
            connection::Bootstrap,
            embedder::provider::tests::FakeProvider,
            ports::VoterAddr,
            worker::{SearchClient, SearchQueryClient},
        },
    },
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode, client::conn::http1};
use hyper_util::rt::TokioIo;
use std::{
    io::Read,
    net::{SocketAddr, TcpListener},
    process::{Command, ExitStatus, Stdio},
    time::Duration,
};

const LIMIT: Duration = Duration::from_secs(35);
const TOKEN: &str = "wired-search";
const ADMIN: &str = "wired-search-admin";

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
    fn start(name: &str, config: &Path) -> Self {
        Self(
            cli_command(&[name, "--config", config.to_str().unwrap()])
                .spawn()
                .unwrap(),
        )
    }

    fn assert_running(&mut self) {
        assert_eq!(
            self.0.try_wait().unwrap(),
            None,
            "search process stopped early"
        );
    }

    async fn stop(&mut self) {
        let stopped = Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status()
            .unwrap();
        assert!(stopped.success());
        let status = self.wait(LIMIT).await;
        assert!(status.success(), "{status}");
    }

    async fn wait(&mut self, limit: Duration) -> ExitStatus {
        nabedra_rt::time::timeout(limit, async {
            let mut tick = nabedra_rt::time::interval(Duration::from_millis(20));
            loop {
                tick.tick().await;
                if let Some(status) = self.0.try_wait().unwrap() {
                    break status;
                }
            }
        })
        .await
        .expect("search process must stop")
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

async fn operation(
    api: SocketAddr,
    token: &str,
    name: &str,
    payload: Value,
) -> Result<Value, Value> {
    post(api, "/v1/operations", token, name, payload).await
}

async fn post(
    api: SocketAddr,
    path: &str,
    token: &str,
    name: &str,
    payload: Value,
) -> Result<Value, Value> {
    let body = serde_json::to_vec(&request(name, payload)).unwrap();
    let request = Request::post(path)
        .header("host", api.to_string())
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("content-length", body.len())
        .header("connection", "close")
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    let socket = tokio::net::TcpStream::connect(api).await.unwrap();
    let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
    let connection = nabedra_rt::task::spawn(connection);
    let response = sender.send_request(request).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    connection.await.unwrap().unwrap();
    let mut value: Value = serde_json::from_slice(&body).unwrap();
    if status.is_success() {
        assert!(value.get("data").is_some(), "{name}: {value}");
        Ok(value["data"].take())
    } else {
        Err(value)
    }
}

async fn search_status(api: SocketAddr, table: Uuid) -> Value {
    operation(
        api,
        TOKEN,
        "table.search_status",
        json!({"table_id": table}),
    )
    .await
    .unwrap()
}

async fn wait_for_embeddings(
    api: SocketAddr,
    table: Uuid,
    embedder: &mut SearchProcess,
    failed: u64,
) {
    let mut last = Value::Null;
    let result = nabedra_rt::time::timeout(LIMIT, async {
        let mut interval = nabedra_rt::time::interval(Duration::from_millis(100));
        loop {
            interval.tick().await;
            embedder.assert_running();
            last = search_status(api, table).await;
            let column = &last["columns"]["e"];
            if column["pending_embeddings"] == 0 && column["failed_embeddings"] == failed {
                break;
            }
        }
    })
    .await;
    assert!(result.is_ok(), "embedding count failed to settle: {last}");
}

fn provider_reply(request: &Value) -> (StatusCode, String) {
    assert_eq!(request["model"], "example");
    let inputs = request["input"].as_array().unwrap();
    let mut data = Vec::with_capacity(inputs.len());
    for (index, input) in inputs.iter().enumerate() {
        let embedding = match input.as_str().unwrap() {
            "atlas red" => [1.0, 0.0],
            "atlas blue" | "query blue initial" | "query blue restarted" => [0.0, 1.0],
            "atlas blue revised" => [0.0, 2.0],
            other => panic!("unexpected embedding input {other:?}"),
        };
        data.push(json!({"object": "embedding", "embedding": embedding, "index": index}));
    }
    data.reverse();
    (
        StatusCode::OK,
        json!({"object": "list", "data": data}).to_string(),
    )
}

fn enroll_process(
    root: &Path,
    ca: &Path,
    operator: &Path,
    template: &Value,
    database: &Text<128>,
    role: SearchRole,
) -> (WorkerEnrollment, PathBuf, TcpListener) {
    let (enrollment, socket) = new_enrollment(root, ca);
    let member = root.join("enrollment.json");
    std::fs::write(
        &member,
        serde_json::to_vec(&SearchMember {
            database: database.clone(),
            role,
            enrollment: enrollment.clone(),
            zone: "test".try_into().unwrap(),
            budget_bytes: 1 << 30,
        })
        .unwrap(),
    )
    .unwrap();
    cli(&[
        "enroll",
        "--bootstrap",
        operator.to_str().unwrap(),
        "--member",
        member.to_str().unwrap(),
    ]);
    let mut bootstrap = template.clone();
    bootstrap["enrollment"] = json!(enrollment);
    bootstrap["certificate"] = json!("search.pem");
    bootstrap["private_key"] = json!("search.key");
    let path = root.join("bootstrap.json");
    write_protected(&path, &bootstrap);
    (enrollment, path, socket)
}

fn new_enrollment(root: &Path, ca: &Path) -> (WorkerEnrollment, TcpListener) {
    std::fs::create_dir(root).unwrap();
    let certificate_sha256 = cert(root, ca);
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = Text::new(socket.local_addr().unwrap().to_string()).unwrap();
    let enrollment = WorkerEnrollment {
        worker_id: nabedra_rt::ids::uuid_v4(),
        incarnation: nabedra_rt::ids::uuid_v4(),
        enrollment_revision: 1,
        endpoint,
        server_name: "localhost".try_into().unwrap(),
        certificate_sha256,
    };
    (enrollment, socket)
}

fn ranking(column: &str, op: &str, value: Value) -> Value {
    json!({"column": column, "op": op, "value": value})
}

fn rank_query(table: Uuid, mut rank: Value) -> Value {
    rank["candidates"] = json!(2);
    rank["exact"] = json!(true);
    json!({
        "table_id": table,
        "query": {"select": ["id", "body", "e"], "filter": null, "limit": 2},
        "rank": rank
    })
}

fn assert_rows(rows: &Value, expected: [&str; 2], blue_body: &str, blue_vector: &str) {
    let rows = rows
        .as_array()
        .unwrap_or_else(|| panic!("expected rank rows: {rows}"));
    assert_eq!(rows.len(), 2, "{rows:?}");
    for (row, id) in rows.iter().zip(expected) {
        assert_eq!(row["id"], id, "{rows:?}");
        assert!(row["_score"].is_number(), "{row}");
        let (body, vector) = if id == "a" {
            ("atlas red", "AACAPwAAAAA=")
        } else {
            (blue_body, blue_vector)
        };
        assert_eq!(row["body"], body, "{row}");
        assert_eq!(row["e"], json!({"f32": vector}), "{row}");
    }
}

async fn verify_rankings(api: SocketAddr, table: Uuid, attempt: usize) {
    let (blue_body, blue_vector, query) = if attempt == 0 {
        ("atlas blue", "AAAAAAAAgD8=", "query blue initial")
    } else {
        ("atlas blue revised", "AAAAAAAAAEA=", "query blue restarted")
    };
    let dense = ranking("v", "dot", json!({"f32": "AACAPwAAAAA="}));
    let text = ranking("e", "dot", json!(query));
    let lexical = ranking("body", "match", json!("blue"));
    for (rank, expected) in [
        (json!({"rankings": [text]}), ["b", "a"]),
        (
            json!({"rankings": [ranking("body", "match", json!("atlas"))]}),
            ["a", "b"],
        ),
        (json!({"rankings": [dense]}), ["a", "b"]),
        (
            json!({"rankings": [dense, text], "fusion": [0.25, 0.75]}),
            ["b", "a"],
        ),
        (
            json!({"rankings": [dense], "rerank": {"ranking": lexical, "candidates": 2}}),
            ["b", "a"],
        ),
    ] {
        let payload = rank_query(table, rank);
        let rows = operation(api, TOKEN, "query.rank", payload.clone())
            .await
            .unwrap_or_else(|error| panic!("{payload}: {error}"));
        assert_rows(&rows, expected, blue_body, blue_vector);
    }
    let mut payload = rank_query(table, json!({"rankings": []}));
    payload["batch"] = json!([dense, text]);
    let results = operation(api, TOKEN, "query.rank_many", payload)
        .await
        .unwrap();
    let lists = results.as_array().unwrap();
    assert_eq!(lists.len(), 2, "{results}");
    assert_rows(&lists[0], ["a", "b"], blue_body, blue_vector);
    assert_rows(&lists[1], ["b", "a"], blue_body, blue_vector);
}

async fn refuse_wrong_http_role(api: SocketAddr, table: Uuid) {
    let mut batch = rank_query(table, json!({"rankings": []}));
    batch["batch"] = json!([ranking("e", "dot", json!("query blue wrong role"))]);
    for (name, payload) in [
        ("table.search_status", json!({"table_id": table})),
        ("query.rank_many", batch),
        (
            "query.rank",
            rank_query(
                table,
                json!({"rankings": [ranking("body", "match", json!("blue"))]}),
            ),
        ),
    ] {
        let error = operation(api, ADMIN, name, payload).await.unwrap_err();
        assert_eq!(error["error"]["code"], "unauthorized", "{name}: {error}");
    }
}

async fn verify_remote_gateway(
    local_api: SocketAddr,
    root: &Path,
    ca: &Path,
    control: &GroupIdentity,
    control_peer: &WorkerEnrollment,
    table: Uuid,
) {
    let (enrollment, socket) = new_enrollment(root, ca);
    let api_enrollment = ApiEnrollment {
        database: control.database.clone(),
        enrollment,
    };
    let enroll = json!({"expected": null, "next": api_enrollment});
    let refused = post(
        local_api,
        "/v1/cluster/operations",
        TOKEN,
        "api.enroll",
        enroll.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(refused["error"]["code"], "unauthorized", "{refused}");
    let applied = post(local_api, "/v1/cluster/operations", ADMIN, "api.enroll", enroll)
        .await
        .unwrap();
    assert_eq!(applied["service_role"], "api_ingress", "{applied}");

    drop(socket);
    let remote = RemoteRuntime::open(
        RemoteConfig {
            cluster_id: control.cluster_id,
            control_group_id: control.group_id,
            enrollment: api_enrollment,
            worker_tls: PrivateTls {
                cert_file: "search.pem".into(),
                key_file: "search.key".into(),
                ca_file: ca.join("ca.pem"),
            },
            control_peers: vec![control_peer.clone()],
            scoped_oltp: false,
            direct_oltp: true,
        },
        root,
        control.database.as_str(),
        TOKEN.into(),
        resources(),
    )
    .await
    .unwrap();
    let gateway = remote.direct_gateway().unwrap();
    nabedra_rt::time::timeout(LIMIT, async {
        let mut tick = nabedra_rt::time::interval(Duration::from_millis(50));
        while !gateway.vector() {
            tick.tick().await;
        }
    })
    .await
    .expect("remote gateway must observe vector activation in Control");

    let app = remote
        .application(TOKEN.into(), control.database.as_str().into(), ADMIN.into())
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_http, stopped) = tokio::sync::oneshot::channel::<()>();
    let http = nabedra_rt::task::spawn(crate::network::serve_router_keep_alive(
        listener,
        app,
        None,
        async {
            let _ = stopped.await;
        },
    ));
    let probe = rank_query(
        table,
        json!({"rankings": [ranking("e", "dot", json!("query blue initial"))]}),
    );
    let mut unavailable = Value::Null;
    let ready = nabedra_rt::time::timeout(LIMIT, async {
        let mut tick = nabedra_rt::time::interval(Duration::from_millis(100));
        loop {
            tick.tick().await;
            match operation(address, TOKEN, "query.rank", probe.clone()).await {
                Ok(rows) => {
                    assert_rows(&rows, ["b", "a"], "atlas blue", "AAAAAAAAgD8=");
                    return;
                }
                Err(error) if error["error"]["code"] == "search_unavailable" => {
                    unavailable = error;
                }
                Err(error) => panic!("remote gateway refused rank: {error}"),
            }
        }
    })
    .await;
    assert!(
        ready.is_ok(),
        "search peers must observe the gateway enrollment: {unavailable}"
    );
    verify_rankings(address, table, 0).await;
    refuse_wrong_http_role(address, table).await;
    stop_http.send(()).unwrap();
    http.await.unwrap().unwrap();
    remote.drain().await.unwrap();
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
    let runtime = WorkerRuntime::open(&server, "test", TOKEN, execution(), resources())
        .await
        .unwrap();
    runtime
        .services
        .manager
        .cluster_features()
        .enable(VECTOR_FEATURE);
    let control = runtime.services.control.identity().clone();
    let catalog = runtime.services.catalog.participant().identity().clone();
    let leader = runtime
        .services
        .directory
        .resolve(runtime.services.local.worker_id)
        .unwrap();
    let controls = runtime
        .services
        .control_client
        .replica_routes(&control)
        .await
        .unwrap();
    let ca = server
        .join("internal-tls")
        .join(runtime.services.local.incarnation.to_string());
    let operator = root.join("operator.json");
    let template = json!({
        "enrollment":leader, "control":{"identity":control,"voters":controls.members},
        "control_enrollments":[leader], "certificate":ca.join("worker.pem"),
        "private_key":ca.join("worker.key"), "authority_ca":ca.join("ca.pem")
    });
    write_protected(&operator, &template);

    let provider = FakeProvider::serve(provider_reply, Some(Duration::ZERO)).await;
    let model = provider.model();
    let model_config = root.join("model.toml");
    std::fs::write(
        &model_config,
        format!(
            "name = {:?}\nendpoint = {:?}\nmodel = {:?}\ndim = {}\ncredential_ref = {:?}\nmax_batch = {}\nmax_rps = {}\nallow_hosts = [\"127.0.0.1\"]\n",
            model.name.as_str(), model.endpoint.as_str(), model.model.as_str(),
            model.dim, model.credential_ref.as_str(), model.max_batch, model.max_rps,
        ),
    )
    .unwrap();

    // The CLI's HTTP listener and the runtime it serves, with the lone
    // runtime's services retained for the interrupted-fence proof below.
    let app = runtime.application_with_admin(TOKEN.into(), ADMIN.into()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api = listener.local_addr().unwrap();
    let (stop_http, stopped) = tokio::sync::oneshot::channel::<()>();
    let http = nabedra_rt::task::spawn(crate::network::serve_router_keep_alive(
        listener,
        app,
        None,
        async {
            let _ = stopped.await;
        },
    ));
    nabedra_rt::time::timeout(LIMIT, async {
        let mut interval = nabedra_rt::time::interval(Duration::from_millis(50));
        loop {
            interval.tick().await;
            let gateway = runtime.direct_gateway_handle().unwrap();
            if gateway.mode() != crate::oltp_runtime::application::direct::DirectMode::Off
                && gateway.vector()
            {
                break;
            }
        }
    })
    .await
    .expect("standalone direct vector gateway must activate");

    let created = operation(
        api,
        TOKEN,
        "table.create",
        json!({
            "name": "docs",
            "schema": {"id": "utf8", "body": "utf8", "v": {"type": "vector", "dim": 2}},
            "key": "id",
            "format": "parquet",
            "full_text": {"body": "english"}
        }),
    )
    .await
    .unwrap();
    let table = created["id"].as_str().unwrap().parse::<Uuid>().unwrap();
    operation(
        api,
        TOKEN,
        "table.add_column",
        json!({
            "table_id": table,
            "name": "e",
            "type": {"type": "vector", "dim": 2},
            "embed": {"source": "body", "model": model.name}
        }),
    )
    .await
    .unwrap();
    let accepted = operation(
        api,
        TOKEN,
        "table.insert_many",
        json!({
            "table_id": table,
            "rows": [
                {"id": "a", "body": "atlas red", "v": {"f32": "AAAAQAAAgD8="}},
                {"id": "b", "body": "atlas blue", "v": {"f32": "AACAPwAAAEA="}}
            ]
        }),
    )
    .await
    .unwrap();
    assert_eq!(accepted, 2);
    let status = search_status(api, table).await;
    assert_eq!(status["columns"]["e"]["state"], "building", "{status}");
    assert_eq!(status["columns"]["e"]["pending_embeddings"], 2, "{status}");

    let catalog_client = SearchClient::new(
        runtime.services.manager.client(),
        runtime.services.shared.clone(),
        nabedra_rt::ids::uuid_v4(),
    );
    let voter = VoterAddr {
        group: catalog.clone(),
        node_id: 1,
        worker: leader,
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
        ["v", "body"]
    );
    let group = routes.shards[0].group.clone();

    let worker_root = root.join("worker");
    let (member, worker_bootstrap, worker_socket) = enroll_process(
        &worker_root,
        &ca,
        &operator,
        &template,
        &control.database,
        SearchRole::Worker,
    );
    let embed_root = root.join("embedder");
    let (_, embedder_bootstrap, embedder_socket) = enroll_process(
        &embed_root,
        &ca,
        &operator,
        &template,
        &control.database,
        SearchRole::Embedder,
    );
    cli(&[
        "assign",
        "--bootstrap",
        operator.to_str().unwrap(),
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

    // An enrolled search worker can read Control, but cannot issue an
    // operator command.
    let worker_bootstrap_data = std::fs::read(&worker_bootstrap).unwrap();
    let client = serde_json::from_slice::<Bootstrap>(&worker_bootstrap_data)
        .unwrap()
        .connect(&worker_root)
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

    let worker_config = worker_root.join("search.toml");
    std::fs::write(
        &worker_config,
        format!(
            "bootstrap = \"bootstrap.json\"\ncatalog = \"{}\"\nworker_id = \"{}\"\ndatabase = \"test\"\nzone = \"test\"\ntables = [\"{table}\"]\ndata_dir = {:?}\npoll_ms = 50\n",
            catalog.group_id, member.worker_id, root.join("checkpoint"),
        ),
    )
    .unwrap();
    let embed_config = embed_root.join("embed.toml");
    std::fs::write(
        &embed_config,
        format!(
            "bootstrap = \"bootstrap.json\"\ncatalog = \"{}\"\ntables = [\"{table}\"]\npoll_ms = 50\nprivate_ips = [\"127.0.0.1\"]\n[credentials.test]\nsource = {{file = {:?}}}\nallow_hosts = [\"127.0.0.1\"]\n",
            catalog.group_id, provider.credential,
        ),
    )
    .unwrap();

    let wrong_role_config = embed_root.join("wrong-role.toml");
    let wrong_role = std::fs::read_to_string(&embed_config).unwrap().replacen(
        "bootstrap.json",
        "../worker/bootstrap.json",
        1,
    );
    std::fs::write(&wrong_role_config, wrong_role).unwrap();
    let mut wrong_role_embedder = SearchProcess(
        cli_command(&["embedder", "--config", wrong_role_config.to_str().unwrap()])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let denied = wrong_role_embedder.wait(Duration::from_secs(5)).await;
    let mut stderr = String::new();
    wrong_role_embedder
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        !denied.success() && stderr.contains("Unauthorized"),
        "expected embedder startup to refuse the SearchWorker role: {stderr}"
    );

    drop(embedder_socket);
    let mut embedder = SearchProcess::start("embedder", &embed_config);
    // K records a missing model as a terminal row failure. Registering
    // the provider and requeuing then exercises the successful Set path.
    wait_for_embeddings(api, table, &mut embedder, 2).await;
    let data = VoterAddr {
        group: group.clone(),
        ..voter.clone()
    };
    let routing_epoch = routes.shards[0].routing_epoch;
    let failed = catalog_client
        .failed_page(&data, routing_epoch, None)
        .await
        .unwrap();
    assert_eq!(failed.requests.len(), 2);
    let denied = {
        let bootstrap = std::fs::read(&embedder_bootstrap).unwrap();
        let role_client = serde_json::from_slice::<Bootstrap>(&bootstrap)
            .unwrap()
            .connect(&embed_root)
            .unwrap();
        role_client.directory.refresh(&role_client.control).await.unwrap();
        let embed_client = SearchClient::new(
            role_client.transport.client(),
            role_client.shared,
            nabedra_rt::ids::uuid_v4(),
        );
        assert!(embed_client.embed_leader(&data, routing_epoch).await.unwrap());
        embed_client.requeue(&data, failed.requests[0].clone()).await.unwrap_err()
    };
    assert_eq!(denied.code, ErrorCode::Unauthorized);
    assert_eq!(denied.message, "search caller or lane not authorized");
    assert_eq!(search_status(api, table).await["columns"]["e"]["failed_embeddings"], 2);

    let retry_args = |bootstrap| {
        [
            "retry-embeddings",
            "--bootstrap",
            bootstrap,
            "--table",
            "docs",
            "--column",
            "e",
        ]
    };
    let refused = cli_command(&retry_args(embedder_bootstrap.to_str().unwrap()))
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        !refused.status.success() && stderr.contains("Unauthorized"),
        "{stderr}"
    );
    cli(&[
        "model",
        "--bootstrap",
        operator.to_str().unwrap(),
        "--set",
        model_config.to_str().unwrap(),
    ]);
    cli(&retry_args(operator.to_str().unwrap()));
    wait_for_embeddings(api, table, &mut embedder, 0).await;
    let status = search_status(api, table).await;
    assert_eq!(status["columns"]["e"]["state"], "building", "{status}");

    // Advance the range fence without its Catalog update, as a queue owner
    // that stopped after fencing would leave it (L24).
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

    drop(worker_socket);
    for attempt in 0..2 {
        let expected_blue_body = if attempt == 0 {
            "atlas blue"
        } else {
            "atlas blue revised"
        };
        if attempt != 0 {
            operation(
                api,
                TOKEN,
                "table.update",
                json!({"table_id": table, "key": "b", "values": {"body": expected_blue_body}}),
            )
            .await
            .unwrap();
            let status = search_status(api, table).await;
            assert_eq!(status["columns"]["e"]["pending_embeddings"], 1, "{status}");
            embedder = SearchProcess::start("embedder", &embed_config);
            wait_for_embeddings(api, table, &mut embedder, 0).await;
        }
        let mut worker = SearchProcess::start("worker", &worker_config);
        let mut pending = String::new();
        let verify = async {
            let probe = rank_query(
                table,
                json!({
                    "rankings": [ranking("v", "dot", json!({"f32": "AACAPwAAAAA="}))]
                }),
            );
            let mut interval = nabedra_rt::time::interval(Duration::from_millis(100));
            loop {
                interval.tick().await;
                worker.assert_running();
                embedder.assert_running();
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
                let Some(column) = routes.columns.iter().find(|c| c.name.as_str() == "e") else {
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
                match operation(api, TOKEN, "query.rank", probe.clone()).await {
                    Ok(rows)
                        if rows[1]["body"] == expected_blue_body && rows[1]["e"].is_object() =>
                    {
                        break;
                    }
                    Ok(rows) => pending = rows.to_string(),
                    Err(error) if error["error"]["code"] == "search_unavailable" => {
                        pending = error.to_string();
                    }
                    Err(error) => panic!("HTTP rank failed: {error}"),
                }
            }
        };
        let result = nabedra_rt::time::timeout(LIMIT, verify).await;
        assert!(
            result.is_ok(),
            "search failed on start {attempt}, last observation: {pending}"
        );
        if attempt == 0 {
            let query = SearchQueryClient::new(catalog_client.clone(), control.clone());
            let refusal = query
                .request(
                    WorkerIdentity::from(&member),
                    SearchMethod::Ping,
                    Bytes::new(),
                    1,
                )
                .await
                .unwrap_err();
            assert_eq!(refusal.code, ErrorCode::LimitExceeded);
        }
        verify_rankings(api, table, attempt).await;
        if attempt == 0 {
            refuse_wrong_http_role(api, table).await;
            verify_remote_gateway(api, &root.join("api"), &ca, &control, &voter.worker, table)
                .await;
        }
        let status = search_status(api, table).await;
        for column in ["body", "v", "e"] {
            assert_eq!(status["columns"][column]["state"], "ready", "{status}");
        }
        embedder.stop().await;
        worker.stop().await;
    }
    for operation_name in ["table.search_status", "query.rank", "query.rank_many"] {
        let error = operation(api, "no-role", operation_name, json!({}))
            .await
            .unwrap_err();
        assert_eq!(error["error"]["code"], "unauthorized", "{error}");
    }
    assert!(schema(&runtime, &group).await.epoch > interrupted);
    let _ = stop_http.send(());
    http.await.unwrap().unwrap();
    runtime.drain().await.unwrap();
}
