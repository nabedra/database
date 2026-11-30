use super::*;
use crate::cluster::{
    configuration::Timing, startup_material::composition::prepare_api, state::Control,
};
use crate::storage::{Namespace, Storage};
use crate::test_storage as support;
use nabedra_rt::{ids, time};
use serde_json::{Value, json};
use std::{fs, path::PathBuf, time::Duration};
use support::Fake;
const KEY: &str = "test/cluster/control.json";
pub(in crate::cluster) struct Fixture(pub(in crate::cluster) PathBuf);
impl Fixture {
    pub(in crate::cluster) fn new() -> Self {
        let f = Self(std::env::temp_dir().join(format!("nabedra-attach-{}", ids::uuid_v4())));
        fs::create_dir(&f.0).unwrap();
        f.write("auth", serde_json::to_vec(&json!({"admin_token":"A".repeat(43),"data_token":"D".repeat(43),"enrollment_token":"E".repeat(43)})).unwrap());
        f.write("token", b"owned-token\n");
        f
    }
    fn write(&self, name: &str, bytes: impl AsRef<[u8]>) {
        let path = self.0.join(name);
        fs::write(&path, bytes).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        }
    }
    pub(in crate::cluster) fn input(&self) -> Value {
        json!({"version":1,"cluster_id":"12345678-1234-4234-8234-123456789abc","bind":"127.0.0.1:8000","advertise_url":"http://api.invalid:8000","api_urls":["http://api.invalid:8000"],"auth_file":"auth","tls":null,"storage":{"driver":"http","options":{"base_url":"http://store.invalid/objects/","namespace":"owned/","token_file":"token","ca_file":null}},"worker":{"listen":"worker:0","operation_slots":4,"partition_slots":4,"queue_size":64,"partition_size":"64 MiB"}})
    }
    pub(in crate::cluster) fn ready(&self, value: &Value) -> ApiReady {
        self.write("api.json", serde_json::to_vec(value).unwrap());
        prepare_api(
            &self.0.join("api.json"),
            time::now_std() + Duration::from_secs(30),
        )
        .unwrap()
        .connect()
        .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
pub(in crate::cluster) fn deadline() -> tokio::time::Instant {
    time::now() + Duration::from_secs(5)
}
pub(in crate::cluster) fn candidate(local: &ApiReady, managed: bool) -> Control {
    let template = &local.prepared.input.value.template;
    Control::decode(&serde_json::to_vec(&json!({"version":1,"cluster_id":local.prepared.input.value.cluster_id,"name":"Fleet_1","config":{"generation":2,"storage_fingerprint":local.backend.storage.as_str(),"auth_fingerprint":local.authentication.as_str(),"template_fingerprint":template.fingerprint().unwrap(),"lifecycle_fingerprint":local.lifecycle.as_str(),"worker_semantic_fingerprint":local.backend.worker.as_str(),"adapter_contract":if managed {Some("meshdb.callbacks.v1")} else {None}},"provisioning":if managed {"managed"} else {"external"},"template":template,"timing":Timing::default(),"revision":1,"change_id":ids::uuid_v4(),"policy":{"revision":1,"mode":"fixed","desired":0,"min_nodes":0,"max_nodes":0},"controller":{"owner_id":null,"epoch":0,"lease_state":"released","lease_until_ms":null},"scheduler":{"cooldown_until_ms":0,"backoff_until_ms":0,"failures":0,"low_since_ms":null},"admin_seq":0,"admin_head":null,"nodes":[],"intents":[]})).unwrap()).unwrap()
}
pub(in crate::cluster) fn store(root: Option<&Control>) -> Storage<Fake> {
    let f = Fake::default();
    if let Some(root) = root {
        f.state
            .lock()
            .unwrap()
            .objects
            .insert(KEY.into(), (root.encode().unwrap(), "private-token".into()));
    }
    Storage::new(f, Namespace::new("test").unwrap())
}
#[tokio::test]
async fn preserves_loaded_noninitial_root_with_relocated_material() {
    let a = Fixture::new();
    let b = Fixture::new();
    let local = a.ready(&a.input());
    let mut root = candidate(&local, true);
    root.revision = 8;
    root.policy.revision = 4;
    root.policy.desired = 2;
    root.policy.min_nodes = 2;
    root.policy.max_nodes = 2;
    root.admin_seq = 2;
    root.admin_head = Some(ids::uuid_v4());
    root.scheduler.failures = 7;
    root.scheduler.backoff_until_ms = 800;
    root.controller.owner_id = Some(ids::uuid_v4());
    root.controller.epoch = 3;
    root.controller.lease_state = crate::cluster::state::LeaseState::Held;
    root.controller.lease_until_ms = Some(900);
    let mut value = serde_json::to_value(&root).unwrap();
    let node_id = uuid::Uuid::from_u128(100);
    let launch_id = uuid::Uuid::from_u128(101);
    value["nodes"] = json!([{"node_id":node_id,"launch_id":launch_id,"resource_id":"resource/one","ownership":"managed","state":"starting","incarnation":null,"retired_incarnations":[],"endpoint":null,"operation_slots":4,"partition_slots":4,"queue_size":64,"registration":"unregistered","session":null,"drain":null}]);
    value["intents"] = json!([{"request_id":launch_id,"node_id":node_id,"launch_id":launch_id,"incarnation_id":null,"resource_id":"resource/one","action":"start","state":"completed","attempts":1,"created_at_ms":0,"deadline_ms":0,"retry_at_ms":0,"error_code":null,"template_fingerprint":root.config.template_fingerprint,"delivery":null,"outcome":"resource_known"}]);
    let root = Control::decode(&serde_json::to_vec(&value).unwrap()).unwrap();
    let s = store(Some(&root));
    let loaded = s.load_control(deadline()).await.unwrap();
    let mut input = b.input();
    input["bind"] = "localhost:9000".into();
    input["advertise_url"] = "http://other.invalid:9000".into();
    input["storage"]["options"]["namespace"] = "owned".into();
    input["storage"]["options"]["base_url"] = "http://store.invalid/objects".into();
    let other = b.ready(&input);
    a.write("auth", b"replaced");
    fs::remove_file(a.0.join("token")).unwrap();
    let attached = check_attach(loaded.clone(), other, "Fleet_1", Provisioning::Managed).unwrap();
    assert_eq!(attached.loaded, loaded);
    assert_eq!(attached.loaded.root(), &root);
    assert_eq!(
        attached.local.backend.worker.as_str(),
        local.backend.worker.as_str()
    );
    assert_eq!(s.backend().state.lock().unwrap().puts, 0);
}

#[tokio::test]
async fn incompatible_create_winner_is_never_reset_or_recreated() {
    let f = Fixture::new();
    let local = f.ready(&f.input());
    let initial = candidate(&local, true);
    let mut winner = initial.clone();
    winner.name = "Other".into();
    winner.change_id = ids::uuid_v4();
    let bytes = winner.encode().unwrap();
    let s = store(None);
    s.backend().state.lock().unwrap().race = Some(bytes.clone());
    let loaded = control_result(s.initialize_control(&initial, deadline()).await).unwrap();
    let captured = loaded.clone();
    assert_eq!(
        check_attach(loaded, local, "Fleet_1", Provisioning::Managed)
            .unwrap_err()
            .to_string(),
        "incompatible_cluster"
    );
    assert_eq!(s.load_control(deadline()).await.unwrap(), captured);
    let state = s.backend().state.lock().unwrap();
    assert_eq!(state.puts, 1);
    assert_eq!(state.objects[KEY], (bytes, "opaque-race".into()));
}
#[tokio::test]
async fn real_initialization_existing_and_race_use_one_comparison() {
    let f = Fixture::new();
    for race in [false, true] {
        let local = f.ready(&f.input());
        let initial = candidate(&local, true);
        let s = store(None);
        let mut winner = initial.clone();
        winner.change_id = ids::uuid_v4();
        winner.policy.desired = 3;
        winner.policy.min_nodes = 3;
        winner.policy.max_nodes = 3;
        if race {
            s.backend().state.lock().unwrap().race = Some(winner.encode().unwrap());
        }
        let loaded = control_result(s.initialize_control(&initial, deadline()).await).unwrap();
        let attached =
            check_attach(loaded.clone(), local, "Fleet_1", Provisioning::Managed).unwrap();
        assert_eq!(attached.loaded, loaded);
        assert_eq!(
            attached.loaded.root(),
            if race { &winner } else { &initial }
        );
        let mut new_initial = initial.clone();
        new_initial.policy.desired = 9;
        new_initial.policy.min_nodes = 9;
        new_initial.policy.max_nodes = 9;
        let existing =
            control_result(s.initialize_control(&new_initial, deadline()).await).unwrap();
        let reattached = check_attach(
            existing.clone(),
            f.ready(&f.input()),
            "Fleet_1",
            Provisioning::Managed,
        )
        .unwrap();
        assert_eq!(reattached.loaded, attached.loaded);
        assert_eq!(
            check_attach(
                existing,
                f.ready(&f.input()),
                "Fleet_1",
                Provisioning::External
            )
            .unwrap_err()
            .to_string(),
            "incompatible_cluster"
        );
        let state = s.backend().state.lock().unwrap();
        assert_eq!(state.puts, 1);
        assert_eq!(
            state.objects[KEY].0,
            attached.loaded.root().encode().unwrap()
        );
    }
    let local = f.ready(&f.input());
    let external = candidate(&local, false);
    let s = store(None);
    let loaded = control_result(s.initialize_control(&external, deadline()).await).unwrap();
    let attached = check_attach(loaded, local, "Fleet_1", Provisioning::External).unwrap();
    assert_eq!(attached.loaded.root(), &external);
}
#[tokio::test]
async fn real_decode_failures_and_storage_failures_have_fixed_categories() {
    let f = Fixture::new();
    let initial = candidate(&f.ready(&f.input()), true);
    for missing in [false, true] {
        let mut value = serde_json::to_value(&initial).unwrap();
        value["config"]["generation"] = 1.into();
        if missing {
            value["config"]
                .as_object_mut()
                .unwrap()
                .remove("worker_semantic_fingerprint");
        }
        let s = store(None);
        s.backend().state.lock().unwrap().objects.insert(
            KEY.into(),
            (serde_json::to_vec(&value).unwrap(), "old-token".into()),
        );
        for result in [
            s.load_control(deadline()).await,
            s.initialize_control(&initial, deadline()).await,
        ] {
            let error = control_result(result).unwrap_err();
            assert_eq!(error.to_string(), "incompatible_cluster");
            assert!(std::error::Error::source(&error).is_none());
        }
        assert_eq!(s.backend().state.lock().unwrap().puts, 0);
    }
    let s = store(Some(&initial));
    s.backend().state.lock().unwrap().read_failure = true;
    assert_eq!(
        control_result(s.load_control(deadline()).await)
            .unwrap_err()
            .to_string(),
        "storage_unavailable"
    );
    assert_eq!(
        control_result(s.initialize_control(&initial, time::now()).await)
            .unwrap_err()
            .to_string(),
        "storage_unavailable"
    );
}
#[tokio::test]
async fn independently_rejects_local_and_stored_semantic_changes() {
    let f = Fixture::new();
    let root = candidate(&f.ready(&f.input()), true);
    let s = store(Some(&root));
    let loaded = s.load_control(deadline()).await.unwrap();
    for (pointer, value) in [
        ("/cluster_id", json!(ids::uuid_v4())),
        ("/api_urls", json!(["http://different.invalid:8000"])),
        ("/worker/listen", json!("worker:8002")),
        ("/worker/operation_slots", json!(5)),
        ("/worker/partition_slots", json!(5)),
        ("/worker/queue_size", json!(65)),
        ("/worker/partition_size", json!("32 MiB")),
        ("/storage/options/namespace", json!("different")),
        ("/storage/options/base_url", json!("http://else.invalid/")),
    ] {
        let mut input = f.input();
        *input.pointer_mut(pointer).unwrap() = value;
        assert_eq!(
            check_attach(
                loaded.clone(),
                f.ready(&input),
                "Fleet_1",
                Provisioning::Managed
            )
            .unwrap_err()
            .to_string(),
            "incompatible_cluster",
            "{pointer}"
        );
    }
    let mut input = f.input();
    let timing = serde_json::to_value(Timing::default()).unwrap();
    let key = timing.as_object().unwrap().keys().next().unwrap();
    input["lifecycle"] = json!({key:timing[key].as_u64().unwrap()+1});
    assert!(
        check_attach(
            loaded.clone(),
            f.ready(&input),
            "Fleet_1",
            Provisioning::Managed
        )
        .is_err()
    );
    f.write("token", b"different-token");
    assert!(
        check_attach(
            loaded.clone(),
            f.ready(&f.input()),
            "Fleet_1",
            Provisioning::Managed
        )
        .is_err()
    );
    f.write("token", b"owned-token");
    f.write("auth",serde_json::to_vec(&json!({"admin_token":"B".repeat(43),"data_token":"D".repeat(43),"enrollment_token":"E".repeat(43)})).unwrap());
    assert!(
        check_attach(
            loaded.clone(),
            f.ready(&f.input()),
            "Fleet_1",
            Provisioning::Managed
        )
        .is_err()
    );
    assert_eq!(s.backend().state.lock().unwrap().puts, 0);
    for kind in 0..8 {
        let clean = Fixture::new();
        let mut changed = candidate(&clean.ready(&clean.input()), true);
        match kind {
            0 => changed.config.lifecycle_fingerprint = "0".repeat(64),
            1 => changed.config.worker_semantic_fingerprint = "0".repeat(64),
            2 => {
                changed.template.queue_size += 1;
                changed.config.template_fingerprint = changed.template.fingerprint().unwrap();
            }
            3 => changed.timing.lease_ms += 1,
            4 => changed.config.template_fingerprint = "0".repeat(64),
            5 | 6 => {
                let crate::cluster::configuration::Storage::Http(options) =
                    &mut changed.template.storage
                else {
                    unreachable!()
                };
                if kind == 5 {
                    options.namespace = "other".into();
                } else {
                    options.base_url = "http://other.invalid/".into();
                }
                changed.config.template_fingerprint = changed.template.fingerprint().unwrap();
            }
            _ => {
                changed.template.tls = Some(crate::cluster::configuration::Tls {
                    cert_file: "/foreign/cert".into(),
                    key_file: "/foreign/key".into(),
                    ca_file: "/foreign/ca".into(),
                });
                changed.config.template_fingerprint = changed.template.fingerprint().unwrap();
            }
        }
        if kind != 4 {
            changed.validate().unwrap();
        }
        let s = store(None);
        // Deliberate exact-hash corruption must be encoded as raw bytes because
        // the real codec itself already refuses it.
        s.backend().state.lock().unwrap().objects.insert(
            KEY.into(),
            (serde_json::to_vec(&changed).unwrap(), "captured".into()),
        );
        let result = control_result(s.load_control(deadline()).await).and_then(|base| {
            check_attach(
                base,
                clean.ready(&clean.input()),
                "Fleet_1",
                Provisioning::Managed,
            )
        });
        assert_eq!(
            result.unwrap_err().to_string(),
            "incompatible_cluster",
            "kind {kind}"
        );
        assert_eq!(s.backend().state.lock().unwrap().puts, 0);
    }
}
#[tokio::test]
async fn foreign_hints_never_read_and_tls_uses_retained_material() {
    use crate::cluster::startup_material::files::{observe_reads, tests::create_tls_fixture};
    let f = Fixture::new();
    create_tls_fixture(&f.0);
    let g = Fixture::new();
    fs::create_dir(g.0.join("tls")).unwrap();
    for name in ["server.crt", "server.key", "ca.crt"] {
        fs::copy(f.0.join("tls").join(name), g.0.join("tls").join(name)).unwrap();
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(
            g.0.join("tls/server.key"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
    let mut input = f.input();
    input["tls"] =
        json!({"cert_file":"tls/server.crt","key_file":"tls/server.key","ca_file":"tls/ca.crt"});
    input["api_urls"] = json!(["https://api.invalid:8000"]);
    input["advertise_url"] = "https://api.invalid:8000".into();
    input["storage"]["options"]["ca_file"] = "tls/ca.crt".into();
    let local = f.ready(&input);
    let mut root = candidate(&local, true);
    let foreign = f.0.join("never-exists-foreign");
    if let crate::cluster::configuration::Storage::Http(options) = &mut root.template.storage {
        options.token_file = foreign.join("token").to_str().unwrap().into();
        options.ca_file = Some(foreign.join("ca").to_str().unwrap().into());
    }
    let tls = root.template.tls.as_mut().unwrap();
    tls.cert_file = foreign.join("cert").to_str().unwrap().into();
    tls.key_file = foreign.join("key").to_str().unwrap().into();
    tls.ca_file = foreign.join("ca").to_str().unwrap().into();
    root.config.template_fingerprint = root.template.fingerprint().unwrap();
    let s = store(Some(&root));
    let loaded = s.load_control(deadline()).await.unwrap();
    // PEM whitespace changes exact bytes but retains certificate/root identities.
    let pem = fs::read(g.0.join("tls/ca.crt")).unwrap();
    let mut padded = b"\n".to_vec();
    padded.extend_from_slice(&pem);
    padded.extend_from_slice(&pem);
    g.write("tls/ca.crt", padded);
    let other = g.ready(&input);
    let changed = Fixture::new();
    create_tls_fixture(&changed.0);
    // Each preparation still has valid matching key/leaf material. Change only
    // one independently bound identity, with all other inputs held fixed.
    for kind in 0..3 {
        let mut altered = input.clone();
        let ca = changed.0.join("tls/ca.crt").to_str().unwrap().to_owned();
        match kind {
            0 => altered["storage"]["options"]["ca_file"] = ca.into(),
            1 => altered["tls"]["ca_file"] = ca.into(),
            _ => {
                altered["tls"]["cert_file"] =
                    changed.0.join("tls/server.crt").to_str().unwrap().into();
                altered["tls"]["key_file"] =
                    changed.0.join("tls/server.key").to_str().unwrap().into();
            }
        }
        let result = check_attach(
            loaded.clone(),
            g.ready(&altered),
            "Fleet_1",
            Provisioning::Managed,
        );
        assert_eq!(
            result.unwrap_err().to_string(),
            "incompatible_cluster",
            "TLS case {kind}"
        );
    }
    for name in [
        "tls/server.crt",
        "tls/server.key",
        "tls/ca.crt",
        "token",
        "auth",
    ] {
        fs::remove_file(f.0.join(name)).unwrap();
        fs::remove_file(g.0.join(name)).unwrap();
    }
    let (attached, attempts) =
        observe_reads(|| check_attach(loaded.clone(), other, "Fleet_1", Provisioning::Managed));
    let attached = attached.unwrap();
    assert!(attempts.is_empty());
    assert_eq!(attached.loaded, loaded);
    assert_eq!(attached.loaded.root().template, root.template);
    // Prove the observation seam sees a real failed read attempt too.
    let (_, attempts) = observe_reads(|| {
        prepare_api(
            &foreign.join("api.json"),
            time::now_std() + Duration::from_secs(5),
        )
    });
    assert_eq!(attempts, vec![foreign.join("api.json")]);
    assert_eq!(s.backend().state.lock().unwrap().puts, 0);
}

#[tokio::test]
async fn callback_enrollment_retains_material_and_checks_immutable_root() {
    let f = Fixture::new();
    let local = f.ready(&f.input());
    let root = candidate(&local, true);
    let s = store(Some(&root));
    let attached = check_attach(
        s.load_control(deadline()).await.unwrap(),
        local,
        "Fleet_1",
        Provisioning::Managed,
    )
    .unwrap();
    fs::remove_file(f.0.join("auth")).unwrap();
    assert!(attached.callback_enrollment(&root).is_ok());
    let mut progress = root.clone();
    progress.revision += 1;
    progress.scheduler.failures += 1;
    progress.policy.revision += 1;
    progress.policy.desired = 1;
    progress.policy.min_nodes = 1;
    progress.policy.max_nodes = 1;
    progress.controller.owner_id = Some(uuid::Uuid::from_u128(77));
    progress.controller.epoch = 2;
    progress.controller.lease_state = crate::cluster::state::LeaseState::Held;
    progress.controller.lease_until_ms = Some(1000);
    assert!(attached.callback_enrollment(&progress).is_ok());
    for kind in 0..7 {
        let mut changed = root.clone();
        match kind {
            0 => changed.cluster_id = ids::uuid_v4(),
            1 => changed.name = "Other".into(),
            2 => changed.config.auth_fingerprint = "0".repeat(64),
            3 => changed.template.listen = "other:1".into(),
            4 => changed.timing.lease_ms += 1,
            5 => changed.provisioning = Provisioning::External,
            _ => changed.revision = 0,
        }
        assert_eq!(
            attached.callback_enrollment(&changed).unwrap_err(),
            StartupError::IncompatibleCluster
        );
    }
}

fn fence() -> crate::storage::CatalogFence {
    crate::storage::CatalogFence {
        run_id: ids::uuid_v4(),
        scheduler_term: 1,
    }
}
fn objects(s: &Storage<Fake>) -> std::collections::BTreeMap<String, (Vec<u8>, String)> {
    s.backend().state.lock().unwrap().objects.clone()
}
async fn attach(
    s: &Storage<Fake>,
    f: &Fixture,
    input: &Value,
    proposed: crate::storage::CatalogFence,
) -> Result<(AttachedConfig, bool), StartupError> {
    let local = f.ready(input);
    let initial = candidate(&local, false);
    attach_storage(
        s,
        &initial,
        proposed,
        deadline(),
        local,
        "Fleet_1",
        Provisioning::External,
    )
    .await
}

#[tokio::test]
async fn startup_creates_the_bootstrap_record_catalog_and_control_only_in_an_empty_prefix() {
    let f = Fixture::new();
    let s = store(None);
    let proposed = fence();
    let (attached, new) = attach(&s, &f, &f.input(), proposed).await.unwrap();
    assert!(new);
    assert_eq!(attached.root().name, "Fleet_1");
    assert_eq!(
        s.load_cluster_catalog().await.unwrap().catalog().fence,
        Some(proposed)
    );
    assert_eq!(
        s.backend().state.lock().unwrap().put_keys,
        [BOOTSTRAP, "test/catalog.json", KEY]
    );
    // The same identity attaches again without any write.
    let before = objects(&s);
    let (_, new) = attach(&s, &f, &f.input(), fence()).await.unwrap();
    assert!(!new);
    assert_eq!(objects(&s), before);
    assert_eq!(s.backend().state.lock().unwrap().puts, 3);
}
const BOOTSTRAP: &str = "test/cluster/bootstrap.json";

#[tokio::test]
async fn every_interrupted_first_setup_is_refused_and_only_the_last_cut_starts() {
    use crate::storage::StorageError::{Ambiguous, Unavailable};
    // The six cuts: before and after each of the three conditional Creates.
    // "Before" fails the Create; "after" applies it and loses the reply, and
    // the process stops there. In-process lost replies (Ambiguous) settle by a
    // read and finish the setup in the same start.
    for key in [BOOTSTRAP, "test/catalog.json", KEY] {
        for (error, applied) in [(Unavailable, false), (Unavailable, true), (Ambiguous, true)] {
            let state = format!("{key} {error:?} applied={applied}");
            let f = Fixture::new();
            let s = store(None);
            s.backend()
                .state
                .lock()
                .unwrap()
                .put_faults
                .insert(key.into(), (error, applied));
            let first = attach(&s, &f, &f.input(), fence()).await;
            assert_eq!(first.is_ok(), error == Ambiguous, "{state}");
            let after = objects(&s);
            let complete = after.contains_key(KEY);
            let other = Fixture::new();
            let mut foreign = other.input();
            foreign["cluster_id"] = ids::uuid_v4().to_string().into();
            let credentials = Fixture::new();
            credentials.write("auth", serde_json::to_vec(&json!({"admin_token":"B".repeat(43),"data_token":"D".repeat(43),"enrollment_token":"E".repeat(43)})).unwrap());
            if after.is_empty() {
                // Cut before the first write: the prefix is still empty.
                attach(&s, &f, &f.input(), fence()).await.unwrap();
                continue;
            }
            // A different identity, or the same UUID with changed credentials,
            // is refused with no write in every state.
            for (fixture, input) in [(&other, &foreign), (&credentials, &credentials.input())] {
                assert_eq!(
                    attach(&s, fixture, input, fence()).await.unwrap_err(),
                    StartupError::IncompatibleCluster,
                    "{state}"
                );
                assert_eq!(objects(&s), after, "{state}");
            }
            if complete {
                // Cut after the last write: an established cluster starts.
                let (_, created) = attach(&s, &f, &f.input(), fence()).await.unwrap();
                assert!(!created, "{state}");
            } else {
                // An interrupted setup is never completed: refused, no write.
                assert_eq!(
                    attach(&s, &f, &f.input(), fence()).await.unwrap_err(),
                    StartupError::IncompatibleCluster,
                    "{state}"
                );
                assert!(after.contains_key(BOOTSTRAP), "{state}");
            }
            assert_eq!(objects(&s), after, "{state}");
        }
    }
}

#[test]
fn refusal_messages_never_advise_deleting_or_removing_anything() {
    for message in [INCOMPLETE_SETUP, UNVERIFIED] {
        let lower = message.to_lowercase();
        for word in ["delete", "remove", "rm ", "erase", "wipe", "clear"] {
            assert!(!lower.contains(word), "{word}: {message}");
        }
        assert!(lower.contains("nothing was changed"), "{message}");
    }
    assert!(INCOMPLETE_SETUP.contains("new, empty prefix"));
    assert!(INCOMPLETE_SETUP.contains("saved configuration"));
}

type Objects = std::collections::BTreeMap<String, (Vec<u8>, String)>;
/// Startup A reads the catalog and the control root as absent; setup B then
/// completes on the same prefix before A reads the bootstrap record.
struct Interleave {
    fake: Fake,
    completed_by_b: std::sync::Mutex<Option<Objects>>,
}
impl crate::storage::ObjectStore for Interleave {
    async fn get(
        &self,
        key: &str,
    ) -> Result<crate::storage::Download, crate::storage::StorageError> {
        if key.ends_with("cluster/bootstrap.json")
            && let Some(objects) = self.completed_by_b.lock().unwrap().take()
        {
            self.fake.state.lock().unwrap().objects.extend(objects);
        }
        self.fake.get(key).await
    }
    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: crate::storage::WriteCondition<'_>,
    ) -> Result<String, crate::storage::StorageError> {
        self.fake.put(key, bytes, condition).await
    }
}

#[tokio::test]
async fn a_setup_completed_during_another_start_gets_a_non_destructive_refusal() {
    let b = Fixture::new();
    let completed = store(None);
    attach(&completed, &b, &b.input(), fence()).await.unwrap();
    let objects_of_b = objects(&completed);
    for a_input in [b.input(), {
        let mut other = b.input();
        other["cluster_id"] = ids::uuid_v4().to_string().into();
        other
    }] {
        let s = Storage::new(
            Interleave {
                fake: Fake::default(),
                completed_by_b: std::sync::Mutex::new(Some(objects_of_b.clone())),
            },
            Namespace::new("test").unwrap(),
        );
        let local = b.ready(&a_input);
        let initial = candidate(&local, false);
        let refusal = attach_storage(
            &s,
            &initial,
            fence(),
            deadline(),
            local,
            "Fleet_1",
            Provisioning::External,
        )
        .await
        .unwrap_err();
        // Refused with the non-destructive message and the same code; A wrote nothing.
        assert_eq!(refusal, StartupError::IncompatibleCluster);
        assert_eq!(s.backend().fake.state.lock().unwrap().puts, 0);
        assert_eq!(s.backend().fake.state.lock().unwrap().objects, objects_of_b);
        // B's cluster is untouched and keeps attaching.
        let local = b.ready(&b.input());
        let initial = candidate(&local, false);
        let (_, created) = attach_storage(
            &s,
            &initial,
            fence(),
            deadline(),
            local,
            "Fleet_1",
            Provisioning::External,
        )
        .await
        .unwrap();
        assert!(!created);
    }
}

#[tokio::test]
async fn unreadable_storage_never_yields_a_verdict_or_deletion_advice() {
    let f = Fixture::new();
    // Established cluster, then storage reads fail: retry, then
    // storage_unavailable within the deadline, with no write.
    let s = store(None);
    attach(&s, &f, &f.input(), fence()).await.unwrap();
    let before = objects(&s);
    let puts = s.backend().state.lock().unwrap().puts;
    s.backend().state.lock().unwrap().read_failure = true;
    let local = f.ready(&f.input());
    let initial = candidate(&local, false);
    let began = time::now();
    let result = attach_storage(
        &s,
        &initial,
        fence(),
        time::now() + Duration::from_millis(900),
        local,
        "Fleet_1",
        Provisioning::External,
    )
    .await;
    assert_eq!(result.unwrap_err(), StartupError::StorageUnavailable);
    assert!(time::now() - began < Duration::from_secs(3));
    assert!(
        s.backend().state.lock().unwrap().gets > 2,
        "reads were retried"
    );
    assert_eq!(objects(&s), before);
    assert_eq!(s.backend().state.lock().unwrap().puts, puts);
    // Native serve reports the failure as an error, never as a verdict.
    assert!(supervised_prefix(&s).await.is_err());
}

#[tokio::test]
async fn an_unreadable_marker_never_blocks_an_established_cluster() {
    let f = Fixture::new();
    let s = store(None);
    attach(&s, &f, &f.input(), fence()).await.unwrap();
    s.backend()
        .state
        .lock()
        .unwrap()
        .objects
        .insert(BOOTSTRAP.into(), (b"{not json".to_vec(), "\"x\"".into()));
    let (_, created) = attach(&s, &f, &f.input(), fence()).await.unwrap();
    assert!(!created);
    // In a partial state the same unreadable record is refused, without advice to delete.
    s.backend().state.lock().unwrap().objects.remove(KEY);
    let before = objects(&s);
    assert_eq!(
        attach(&s, &f, &f.input(), fence()).await.unwrap_err(),
        StartupError::IncompatibleCluster
    );
    assert_eq!(objects(&s), before);
}

#[tokio::test]
async fn a_lost_catalog_race_is_refused_without_writes() {
    let f = Fixture::new();
    let s = store(None);
    // Our catalog Create conflicts: refused, nothing written after the record.
    s.backend().state.lock().unwrap().put_faults.insert(
        "test/catalog.json".into(),
        (crate::storage::StorageError::Conflict, false),
    );
    let local = f.ready(&f.input());
    let initial = candidate(&local, false);
    let result = attach_storage(
        &s,
        &initial,
        fence(),
        time::now() + Duration::from_millis(900),
        local,
        "Fleet_1",
        Provisioning::External,
    )
    .await;
    assert_eq!(result.unwrap_err(), StartupError::IncompatibleCluster);
    assert_eq!(
        s.load_control(deadline()).await.unwrap_err(),
        crate::storage::StorageError::NotFound
    );
}

#[tokio::test]
async fn a_catalog_created_by_another_server_during_first_setup_is_never_adopted() {
    let f = Fixture::new();
    let s = store(None);
    let local = f.ready(&f.input());
    let record =
        json!({"version":1,"cluster_id":local.prepared.input.value.cluster_id,"fence":fence()});
    let native = crate::storage::ClusterCatalog::empty(fence(), None)
        .unwrap()
        .encode()
        .unwrap();
    {
        let mut state = s.backend().state.lock().unwrap();
        state.objects.insert(
            BOOTSTRAP.into(),
            (serde_json::to_vec(&record).unwrap(), "\"b\"".into()),
        );
        state
            .objects
            .insert("test/catalog.json".into(), (native, "\"n\"".into()));
    }
    let before = objects(&s);
    for _ in 0..2 {
        assert_eq!(
            attach(&s, &f, &f.input(), fence()).await.unwrap_err(),
            StartupError::IncompatibleCluster
        );
        assert_eq!(objects(&s), before);
    }
    assert_eq!(s.backend().state.lock().unwrap().puts, 0);
}

#[tokio::test]
async fn native_serve_refuses_supervised_and_interrupted_prefixes() {
    let f = Fixture::new();
    // Empty and native-only prefixes stay open to native serve.
    let s = store(None);
    assert_eq!(supervised_prefix(&s).await.unwrap(), None);
    s.initialize_fenced_cluster_catalog(fence(), false)
        .await
        .unwrap();
    assert_eq!(supervised_prefix(&s).await.unwrap(), None);
    // Interrupted first setup: the bootstrap record alone, or with its catalog.
    for cut in [BOOTSTRAP, "test/catalog.json", KEY] {
        let s = store(None);
        s.backend().state.lock().unwrap().put_faults.insert(
            cut.into(),
            (crate::storage::StorageError::Unavailable, true),
        );
        let _ = attach(&s, &f, &f.input(), fence()).await;
        let message = supervised_prefix(&s).await.unwrap().unwrap();
        if cut == KEY {
            assert!(message.contains("supervised cluster"), "{message}");
        } else {
            assert_eq!(message, INCOMPLETE_SETUP);
        }
    }
}

#[tokio::test]
async fn control_root_without_catalog_is_not_reinitialized() {
    let f = Fixture::new();
    let local = f.ready(&f.input());
    let root = candidate(&local, false);
    let s = store(Some(&root));
    let before = objects(&s);
    assert_eq!(
        attach(&s, &f, &f.input(), fence()).await.unwrap_err(),
        StartupError::IncompatibleCluster
    );
    assert_eq!(objects(&s), before);
    assert_eq!(s.backend().state.lock().unwrap().puts, 0);
}

#[tokio::test]
async fn wrong_identity_startup_leaves_an_existing_cluster_byte_for_byte_unchanged() {
    let f = Fixture::new();
    let s = store(None);
    attach(&s, &f, &f.input(), fence()).await.unwrap();
    let before = objects(&s);
    let puts = s.backend().state.lock().unwrap().puts;
    let other = Fixture::new();
    for change in 0..2 {
        let mut input = other.input();
        if change == 0 {
            input["cluster_id"] = ids::uuid_v4().to_string().into();
        } else {
            other.write("auth", serde_json::to_vec(&json!({"admin_token":"B".repeat(43),"data_token":"D".repeat(43),"enrollment_token":"E".repeat(43)})).unwrap());
        }
        assert_eq!(
            attach(&s, &other, &input, fence()).await.unwrap_err(),
            StartupError::IncompatibleCluster
        );
        assert_eq!(objects(&s), before);
        assert_eq!(s.backend().state.lock().unwrap().puts, puts);
    }
}

#[tokio::test]
async fn standalone_catalog_without_control_root_is_never_adopted() {
    let f = Fixture::new();
    let s = store(None);
    // A native standalone database: a fenced catalog and no control root.
    s.initialize_fenced_cluster_catalog(fence(), false)
        .await
        .unwrap();
    let before = objects(&s);
    let puts = s.backend().state.lock().unwrap().puts;
    assert_eq!(
        attach(&s, &f, &f.input(), fence()).await.unwrap_err(),
        StartupError::IncompatibleCluster
    );
    assert_eq!(objects(&s), before);
    assert_eq!(s.backend().state.lock().unwrap().puts, puts);
    assert_eq!(
        s.load_control(deadline()).await.unwrap_err(),
        crate::storage::StorageError::NotFound
    );
}

#[tokio::test]
async fn startup_storage_steps_share_one_deadline() {
    let f = Fixture::new();
    let s = store(None);
    let gate = std::sync::Arc::new(crate::test_storage::ReadGate::default());
    s.backend().state.lock().unwrap().read_gate = Some(gate.clone());
    let local = f.ready(&f.input());
    let initial = candidate(&local, false);
    let began = time::now();
    let result = attach_storage(
        &s,
        &initial,
        fence(),
        time::now() + Duration::from_millis(300),
        local,
        "Fleet_1",
        Provisioning::External,
    )
    .await;
    assert_eq!(result.unwrap_err(), StartupError::StorageUnavailable);
    assert!(time::now() - began < Duration::from_secs(2));
    assert_eq!(s.backend().state.lock().unwrap().puts, 0);
    gate.release.add_permits(1);
}

#[tokio::test]
async fn native_cold_start_never_fences_a_cluster_set_up_while_it_paused() {
    let f = Fixture::new();
    for check_after_setup in [true, false] {
        let s = store(None);
        // The native start observes an empty prefix, then pauses. A supervised
        // setup completes before (or right after) its supervised-prefix check.
        let result = s
            .initialize_fenced_cluster_catalog_guarded(fence(), true, || async {
                if check_after_setup {
                    attach(&s, &f, &f.input(), fence()).await.unwrap();
                }
                let verdict = supervised_prefix(&s).await?;
                if !check_after_setup {
                    attach(&s, &f, &f.input(), fence()).await.unwrap();
                }
                match verdict {
                    None => Ok(()),
                    Some(_) => Err(crate::storage::StorageError::Conflict),
                }
            })
            .await;
        assert!(result.is_err(), "check_after_setup={check_after_setup}");
        // The supervised cluster's catalog keeps its fence and still attaches.
        let before = objects(&s);
        let (_, created) = attach(&s, &f, &f.input(), fence()).await.unwrap();
        assert!(!created);
        assert_eq!(objects(&s), before);
    }
}

/// Supervisor A reads the catalog and control root as absent; a native server
/// then creates its catalog (with a table) before A writes its record.
struct NativeDuringSetup {
    fake: Fake,
    native: std::sync::Mutex<Option<Vec<u8>>>,
}
impl crate::storage::ObjectStore for NativeDuringSetup {
    async fn get(
        &self,
        key: &str,
    ) -> Result<crate::storage::Download, crate::storage::StorageError> {
        if key.ends_with("cluster/bootstrap.json")
            && let Some(catalog) = self.native.lock().unwrap().take()
        {
            self.fake
                .state
                .lock()
                .unwrap()
                .objects
                .insert("test/catalog.json".into(), (catalog, "\"native\"".into()));
        }
        self.fake.get(key).await
    }
    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: crate::storage::WriteCondition<'_>,
    ) -> Result<String, crate::storage::StorageError> {
        self.fake.put(key, bytes, condition).await
    }
}

#[tokio::test]
async fn a_refused_setup_takes_back_its_record_so_a_native_cold_start_still_works() {
    let f = Fixture::new();
    let native = crate::storage::ClusterCatalog::empty(fence(), None).unwrap();
    let native_bytes = native.encode().unwrap();
    let s = Storage::new(
        NativeDuringSetup {
            fake: Fake::default(),
            native: std::sync::Mutex::new(Some(native_bytes.clone())),
        },
        Namespace::new("test").unwrap(),
    );
    let local = f.ready(&f.input());
    let initial = candidate(&local, false);
    let refusal = attach_storage(
        &s,
        &initial,
        fence(),
        deadline(),
        local,
        "Fleet_1",
        Provisioning::External,
    )
    .await
    .unwrap_err();
    assert_eq!(refusal, StartupError::IncompatibleCluster);
    {
        let state = s.backend().fake.state.lock().unwrap();
        assert_eq!(state.objects["test/catalog.json"].0, native_bytes);
        assert!(!state.objects.contains_key(KEY));
        // The record this setup wrote was taken back.
        let (record, _) = &state.objects[BOOTSTRAP];
        assert!(is_withdrawn(record), "{}", String::from_utf8_lossy(record));
    }
    // The native server's next start, plain or cold, is not blocked.
    assert_eq!(supervised_prefix(&s).await.unwrap(), None);
    let fenced = s
        .initialize_fenced_cluster_catalog_guarded(fence(), true, || async {
            match supervised_prefix(&s).await? {
                None => Ok(()),
                Some(_) => Err(crate::storage::StorageError::Conflict),
            }
        })
        .await
        .unwrap();
    assert_ne!(fenced.catalog().fence, native.fence);
    // A later supervised start sees a standalone database, never an interrupted setup.
    let local = f.ready(&f.input());
    let initial = candidate(&local, false);
    assert_eq!(
        attach_storage(
            &s,
            &initial,
            fence(),
            deadline(),
            local,
            "Fleet_1",
            Provisioning::External,
        )
        .await
        .unwrap_err(),
        StartupError::IncompatibleCluster
    );
}

#[tokio::test]
async fn a_withdrawn_record_on_an_empty_prefix_is_replaced_by_a_new_setup() {
    let f = Fixture::new();
    let s = store(None);
    s.backend()
        .state
        .lock()
        .unwrap()
        .objects
        .insert(BOOTSTRAP.into(), (WITHDRAWN.to_vec(), "\"w\"".into()));
    let (_, created) = attach(&s, &f, &f.input(), fence()).await.unwrap();
    assert!(created);
    assert!(s.load_control(deadline()).await.is_ok());
}
