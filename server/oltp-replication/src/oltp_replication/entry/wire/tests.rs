use super::*;
use crate::oltp::{
    mvcc::{
        CanonicalJson, MvccKey,
        store::{
            ParticipantCommand,
            direct::{DirectBatch, DirectCommit, DirectWrite},
        },
        vector::{
            MAX_SEARCH_COLUMNS, MAX_VECTOR_BYTES, RowSearch, VectorChange, VectorKind, VectorValue,
        },
    },
    pool::SharedResourceConfig,
};
use crate::protocol::Key;
use nabedra_oltp_types::{
    owned::serialized_digest,
    types::{Authority, CommitTs, Digest},
};
use nabedra_resources::config::WorkerResources;
use uuid::Uuid;

fn shared() -> Arc<WorkerSharedResources> {
    WorkerSharedResources::new(
        1,
        WorkerResources::default(),
        SharedResourceConfig::default(),
    )
    .unwrap()
}

fn commit(
    shared: &WorkerSharedResources,
    key: i64,
    search: Option<Box<RowSearch>>,
) -> DirectCommit {
    let table_id = Uuid::from_u128(2);
    DirectCommit {
        authority: Authority {
            run_id: Uuid::from_u128(1),
            owner_term: 3,
        },
        table_id,
        schema_epoch: 1,
        routing_epoch: 1,
        request_id: Uuid::from_u128(3 + key as u128),
        digest: Digest::from_bytes([5; 32]),
        commit_ts: CommitTs::new(10 + key as u64).unwrap(),
        writes: vec![DirectWrite {
            key: MvccKey::Row {
                table_id,
                primary_key: Key::Int64(key),
            },
            expected_version: None,
            value: Some(
                CanonicalJson::from_serializable(shared, &serde_json::json!({"id": key}), 128)
                    .unwrap(),
            ),
            index: Vec::new(),
            search,
        }],
        result: CanonicalJson::from_serializable(shared, &true, 16).unwrap(),
        applied_unix_ms: 100,
    }
}

fn entry(
    shared: &WorkerSharedResources,
    command: ParticipantCommand,
) -> OwnedRaftEntry<ParticipantCommand> {
    let command = OwnedCommand::new_owned(command, shared, ByteClass::Data).unwrap();
    OwnedRaftEntry::new(
        LogId::new(CommittedLeaderId::new(3, 7), 4),
        Payload::Normal(command),
    )
}

fn search(shared: &WorkerSharedResources, bytes: &[u8]) -> Box<RowSearch> {
    Box::new(RowSearch {
        vectors: vec![
            VectorChange {
                column: 1,
                value: None,
            },
            VectorChange {
                column: 2,
                value: Some(VectorValue::new(shared, VectorKind::Multi, bytes).unwrap()),
            },
        ],
        backfill: vec![3],
    })
}

#[test]
fn vs17_direct_entry_writes_raw_vectors_and_round_trips_members() {
    let shared = shared();
    for len in [0, 4, 768, 772, MAX_VECTOR_BYTES] {
        let bytes: Vec<_> = (0..len).map(|i| ((i * 31) ^ (i / 89)) as u8).collect();
        let commits = vec![
            commit(&shared, 1, Some(search(&shared, &bytes))),
            commit(&shared, 2, None),
        ];
        for command in [
            ParticipantCommand::Direct(commits[0].clone()),
            ParticipantCommand::DirectBatch(DirectBatch { members: commits }),
        ] {
            let original = entry(&shared, command);
            let wire = original.encode_wire(&shared, ByteClass::Data).unwrap();
            assert_eq!(wire.len(), original.wire_len().unwrap());
            let want = match original.payload() {
                Payload::Normal(command) => serialized_digest(command).unwrap(),
                _ => panic!("expected normal command"),
            };
            let json = shared.encode(&original, MAX_FIXED_COMMAND_BYTES).unwrap();
            assert!(
                OwnedRaftEntry::<ParticipantCommand>::decode(
                    &json,
                    &shared,
                    ByteClass::Data,
                    usize::MAX
                )
                .is_err()
            );
            if len != 0 {
                let (_, body) = binary_body(wire.as_slice()).unwrap().unwrap();
                let header_len = u32::from_le_bytes(*body.first_chunk().unwrap()) as usize;
                let vector_at = 4 + header_len + 3 + 3 + 3 + 4;
                assert_eq!(&body[vector_at..vector_at + len], &bytes);
            }
            let required =
                OwnedRaftEntry::<ParticipantCommand>::wire_decode_budget(wire.as_slice()).unwrap();
            let owner = Arc::new(shared.reserve_scratch(ByteClass::Data, required).unwrap());
            let decoded = OwnedRaftEntry::<ParticipantCommand>::from_owned(
                OwnedRaftEntry::<ParticipantCommand>::decode_reserved(&wire, owner).unwrap(),
            )
            .unwrap();
            assert_eq!(decoded.log_id, original.log_id);
            let Payload::Normal(decoded) = decoded.payload() else {
                panic!("expected normal command")
            };
            assert_eq!(serialized_digest(decoded).unwrap(), want);
        }
    }
}

#[test]
fn vs17_direct_entry_rejects_unbounded_or_incomplete_binary_sections() {
    let shared = shared();
    let command = ParticipantCommand::Direct(commit(&shared, 1, Some(search(&shared, &[1; 8]))));
    let original = entry(&shared, command);
    let wire = original.encode_wire(&shared, ByteClass::Data).unwrap();
    let good = wire.as_slice();
    let header_len = u32::from_le_bytes(*good[PREFIX..].first_chunk().unwrap()) as usize;
    let section = PREFIX + 4 + header_len;
    let data_len = section + 3 + 3 + 3;
    let reject = |bytes: &[u8]| {
        let input = shared.copy_bytes(bytes).unwrap();
        assert!(
            OwnedRaftEntry::<ParticipantCommand>::decode(
                &input,
                &shared,
                ByteClass::Data,
                usize::MAX
            )
            .is_err()
        );
    };
    for cut in 0..good.len() {
        reject(&good[..cut]);
    }
    let mut extra = good.to_vec();
    extra.push(0);
    reject(&extra);
    for (offset, replacement) in [
        (PREFIX, u32::MAX.to_le_bytes().to_vec()),
        (section + 1, vec![MAX_SEARCH_COLUMNS as u8 + 1]),
        (section + 2, vec![MAX_SEARCH_COLUMNS as u8 + 1]),
        (
            data_len,
            (MAX_VECTOR_BYTES as u32 + 4).to_le_bytes().to_vec(),
        ),
        (data_len, 7u32.to_le_bytes().to_vec()),
    ] {
        let mut bytes = good.to_vec();
        bytes[offset..offset + replacement.len()].copy_from_slice(&replacement);
        reject(&bytes);
    }
    assert!(
        OwnedRaftEntry::<ParticipantCommand>::decode(&wire, &shared, ByteClass::Data, 1).is_err()
    );
}
