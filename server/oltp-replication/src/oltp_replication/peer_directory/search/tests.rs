//! contract-w2 2.1 at the peer directory: the lanes a search worker and an
//! embedder may open, their roles never change kind, and `RoleCheck` answers
//! only for the enrolled identity.
use super::*;
use crate::oltp::pool::SharedResourceConfig;
use nabedra_resources::config::WorkerResources;

const PURPOSES: [Purpose; 22] = [
    Purpose::Raft,
    Purpose::Snapshot,
    Purpose::Authority,
    Purpose::QueueControl,
    Purpose::QueueData,
    Purpose::Storage,
    Purpose::ApiIngress,
    Purpose::ApiObservation,
    Purpose::Settlement,
    Purpose::ServiceMutation,
    Purpose::GroupLifecycle,
    Purpose::ControlDelegation,
    Purpose::ShardSplit,
    Purpose::ShardSplitProof,
    Purpose::ShardSplitImage,
    Purpose::ReplicaPlacement,
    Purpose::RaftProgress,
    Purpose::GroupDamage,
    Purpose::SystemRecovery,
    Purpose::SearchFeed,
    Purpose::SearchQuery,
    Purpose::SearchEmbed,
];
fn text<const N: usize>(value: &str) -> Text<N> {
    Text::try_from(value).unwrap()
}
fn group(database: &str, kind: GroupKind) -> GroupIdentity {
    GroupIdentity {
        cluster_id: Uuid::from_u128(1),
        database: text(database),
        group_id: nabedra_rt::ids::uuid_v4(),
        kind,
        group_format_version: 1,
    }
}
fn kinds() -> [GroupKind; 5] {
    [
        GroupKind::Control,
        GroupKind::Catalog,
        GroupKind::Data {
            table_id: nabedra_rt::ids::uuid_v4(),
            shard_id: nabedra_rt::ids::uuid_v4(),
        },
        GroupKind::Status { bucket: 0 },
        GroupKind::Timestamps,
    ]
}
fn enrollment(revision: u64) -> WorkerEnrollment {
    WorkerEnrollment {
        worker_id: Uuid::from_u128(7),
        incarnation: Uuid::from_u128(revision as u128),
        certificate_sha256: Digest::from_bytes([3; 32]),
        endpoint: text("127.0.0.1:1234"),
        server_name: text("localhost"),
        enrollment_revision: revision,
    }
}

/// VS11 (2.1 matrix, lanes): a search worker opens only SearchFeed to the
/// Data and Catalog groups of its database and Authority to Control; an
/// embedder uses SearchEmbed to Data, SearchFeed to Catalog and Authority to
/// Control. A gateway uses SearchQuery under Control and SearchFeed to Catalog.
/// No search role reaches Raft, queues, storage, application lanes or another database.
#[test]
fn vs11_search_roles_open_only_their_lanes() {
    for kind in kinds() {
        for purpose in PURPOSES {
            for database in ["db", "other"] {
                let group = group(database, kind.clone());
                let own = database == "db";
                let search = verify(&Role::Search(text("db")), &group, purpose);
                let embed = verify(&Role::Embed(text("db")), &group, purpose);
                let api = verify(&Role::Api(text("db")), &group, purpose);
                let want_search = own
                    && matches!(
                        (&kind, purpose),
                        (GroupKind::Control, Purpose::Authority)
                            | (GroupKind::Data { .. } | GroupKind::Catalog, Purpose::SearchFeed)
                    );
                let want_embed = own
                    && matches!(
                        (&kind, purpose),
                        (GroupKind::Control, Purpose::Authority)
                            | (GroupKind::Data { .. }, Purpose::SearchEmbed)
                            | (GroupKind::Catalog, Purpose::SearchFeed)
                    );
                assert_eq!(search, Some(want_search), "search {kind:?} {purpose:?} {database}");
                assert_eq!(embed, Some(want_embed), "embed {kind:?} {purpose:?} {database}");
                // A gateway's search lane is the only one this hook answers;
                // every other lane of an API keeps the existing rules.
                let want_api = (own
                    && matches!(
                        (&kind, purpose),
                        (GroupKind::Control, Purpose::SearchQuery)
                            | (GroupKind::Catalog, Purpose::SearchFeed)
                    ))
                .then_some(true);
                assert_eq!(api, want_api, "api {kind:?} {purpose:?} {database}");
            }
        }
    }
    assert_eq!(verify(&Role::Worker, &group("db", GroupKind::Catalog), Purpose::SearchFeed), None);
}

/// An enrollment keeps its kind: a search worker never becomes an embedder,
/// a data worker or an API, and none of those becomes a search member.
#[test]
fn vs11_a_search_enrollment_never_changes_kind() {
    let roles = [
        Role::Worker,
        Role::Api(text("db")),
        Role::Search(text("db")),
        Role::Embed(text("db")),
    ];
    for (a, old) in roles.iter().enumerate() {
        for (b, new) in roles.iter().enumerate() {
            let search = |role: &Role| matches!(role, Role::Search(_) | Role::Embed(_));
            if search(old) || search(new) {
                assert_eq!(relabels(old, new), a != b, "role {a} -> role {b}");
            }
        }
    }
    // The existing rules hold.
    assert!(relabels(&Role::Worker, &Role::Api(text("db"))));
    assert!(!relabels(&Role::Worker, &Role::Worker));
}

/// `RoleCheck`: the role of the enrolled identity, none for another
/// certificate or incarnation, a revoked identity, or a bootstrap peer.
#[test]
fn vs11_role_check_answers_only_for_the_enrolled_identity() {
    let shared = WorkerSharedResources::new(1, WorkerResources::default(), SharedResourceConfig::default()).unwrap();
    let control = group("db", GroupKind::Control);
    let mut peer = enrollment(1);
    peer.worker_id = Uuid::from_u128(99);
    let directory = AppliedPeerDirectory::from_bootstrap(control, vec![peer.clone()], shared).unwrap();
    assert_eq!(directory.role(&WorkerIdentity::from(&peer)), None, "a bootstrap peer");
    let member = enrollment(1);
    directory.install(member.clone(), Role::Search(text("db")), 1).unwrap();
    let identity = WorkerIdentity::from(&member);
    assert_eq!(directory.role(&identity), Some(CallerRole::Search(text("db"))));
    let mut forged = identity;
    forged.certificate_sha256 = Digest::from_bytes([4; 32]);
    assert_eq!(directory.role(&forged), None, "another certificate");
    // The same id may not come back as an embedder, even newer.
    assert!(directory.install(enrollment(2), Role::Embed(text("db")), 1).is_err());
    assert_eq!(directory.role(&identity), Some(CallerRole::Search(text("db"))));
    directory.install_revocations(vec![identity]);
    assert_eq!(directory.role(&identity), None, "revoked");
}


#[test]
fn vs11_search_query_receiver_requires_a_live_search_enrollment_for_its_control() {
    let shared = WorkerSharedResources::new(
        1, WorkerResources::default(), SharedResourceConfig::default()
    ).unwrap();
    let control = group("db", GroupKind::Control);
    let mut bootstrap = enrollment(1);
    bootstrap.worker_id = Uuid::from_u128(99);
    let directory = AppliedPeerDirectory::from_bootstrap(control.clone(), vec![bootstrap.clone()], shared).unwrap();
    let member = enrollment(1);
    directory.install(member.clone(), Role::Search(text("db")), 1).unwrap();
    let from = WorkerIdentity::from(&member);
    let lane = Purpose::SearchQuery;
    assert!(directory.verify_target(from, &control, lane).is_ok());
    assert_eq!(directory.verify(from, &control, lane).unwrap_err().code, ErrorCode::Unauthorized);
    let mut foreign = control.clone();
    foreign.database = text("other");
    assert!(directory.verify_target(from, &foreign, lane).is_err());
    assert!(directory.verify_target(WorkerIdentity::from(&bootstrap), &control, lane).is_err());
    let embedder = WorkerEnrollment {
        worker_id: Uuid::from_u128(50),
        ..enrollment(1)
    };
    directory.install(embedder.clone(), Role::Embed(text("db")), 1).unwrap();
    let embedder = WorkerIdentity::from(&embedder);
    assert!(directory.verify_target(embedder, &control, lane).is_ok());
    assert!(directory.verify_target(embedder, &foreign, lane).is_err());
    assert!(directory.verify(embedder, &control, lane).is_err());
    let api = WorkerEnrollment {
        worker_id: Uuid::from_u128(51),
        certificate_sha256: Digest::from_bytes([51; 32]),
        ..enrollment(1)
    };
    directory.install(api.clone(), Role::Api(text("db")), 1).unwrap();
    let api = WorkerIdentity::from(&api);
    assert!(directory.verify(api, &control, lane).is_ok());
    assert_eq!(
        directory.verify_target(api, &control, lane).unwrap_err().code,
        ErrorCode::Unauthorized,
    );
    directory.install_revocations(vec![from, embedder]);
    assert!(directory.verify_target(from, &control, lane).is_err());
    assert!(directory.verify_target(embedder, &control, lane).is_err());
}

#[test]
fn vs11_feed_and_embed_receivers_require_a_live_worker_enrollment() {
    let shared = WorkerSharedResources::new(
        1,
        WorkerResources::default(),
        SharedResourceConfig::default(),
    )
    .unwrap();
    let control = group("db", GroupKind::Control);
    let bootstrap = enrollment(1);
    let directory =
        AppliedPeerDirectory::from_bootstrap(control.clone(), vec![bootstrap.clone()], shared)
            .unwrap();
    let enroll = |id, role| {
        let member = WorkerEnrollment {
            worker_id: Uuid::from_u128(u128::from(id)),
            certificate_sha256: Digest::from_bytes([id; 32]),
            ..enrollment(1)
        };
        let identity = WorkerIdentity::from(&member);
        directory.install(member, role, 1).unwrap();
        identity
    };
    let worker = enroll(8, Role::Worker);
    let search = enroll(9, Role::Search(text("db")));
    let embed = enroll(10, Role::Embed(text("db")));
    let api = enroll(11, Role::Api(text("db")));
    let catalog = group("db", GroupKind::Catalog);
    let data = group(
        "db",
        GroupKind::Data {
            table_id: nabedra_rt::ids::uuid_v4(),
            shard_id: nabedra_rt::ids::uuid_v4(),
        },
    );

    for (group, lane, caller) in [
        (&data, Purpose::SearchFeed, search),
        (&catalog, Purpose::SearchFeed, search),
        (&catalog, Purpose::SearchFeed, embed),
        (&catalog, Purpose::SearchFeed, api),
        (&data, Purpose::SearchEmbed, embed),
    ] {
        assert_eq!(
            directory.verify(caller, group, lane),
            Ok(TransportTrust::AppliedEnrollment)
        );
        assert_eq!(
            directory.verify_target(worker, group, lane),
            Ok(TransportTrust::AppliedEnrollment)
        );
        for other in [search, embed, api, WorkerIdentity::from(&bootstrap)] {
            assert_eq!(directory.verify_target(other, group, lane), Err(invalid()));
        }
        let mut forged = worker;
        forged.certificate_sha256 = Digest::from_bytes([12; 32]);
        assert_eq!(directory.verify_target(forged, group, lane), Err(invalid()));
        let mut foreign = group.clone();
        foreign.cluster_id = Uuid::from_u128(2);
        assert_eq!(directory.verify_target(worker, &foreign, lane), Err(invalid()));
        foreign.cluster_id = group.cluster_id;
        foreign.database = text("other");
        assert_eq!(directory.verify_target(worker, &foreign, lane), Err(invalid()));
    }
    for (group, lane) in [
        (&catalog, Purpose::SearchEmbed),
        (&control, Purpose::SearchFeed),
        (&control, Purpose::SearchEmbed),
    ] {
        assert_eq!(directory.verify_target(worker, group, lane), Err(invalid()));
    }
    directory.install_revocations(vec![worker]);
    assert_eq!(
        directory.verify_target(worker, &data, Purpose::SearchFeed),
        Err(invalid())
    );
    assert_eq!(
        directory.verify_target(worker, &data, Purpose::SearchEmbed),
        Err(invalid())
    );
}
