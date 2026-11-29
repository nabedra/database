//! The direct Raft command's JSON header and binary row search section.
//! Row search data follows the header's member and write order. Each write
//! has a presence byte, then (when present) bounded vector and backfill
//! counts. A vector is column id, kind (0 for null), then length and bytes
//! for a non-null value. All integers in the section are little endian.
use super::{
    ParticipantCommand,
    direct::{
        DirectBatch, DirectCommit, DirectWrite, IndexChange, MAX_DIRECT_BATCH_MEMBERS,
        MAX_DIRECT_INDEX_CHANGES, MAX_DIRECT_WRITES,
    },
    encoded_length, invalid,
};
use crate::oltp::{
    mvcc::{
        MAX_FIXED_COMMAND_BYTES, json_decode_budget, matches_json_encoding,
        vector::{
            MAX_SEARCH_COLUMNS, MAX_VECTOR_BYTES, RowSearch, VectorChange, VectorKind, VectorValue,
        },
    },
    pool::ScratchLease,
};
use crate::protocol::ProtocolError;
use nabedra_oltp_types::owned::OwnedCommand;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de, ser::SerializeSeq};
use std::{io::Write, sync::Arc};

const HEADER_LENGTH_BYTES: usize = 4;

#[derive(Serialize)]
enum Header<'a> {
    Direct(CommitRef<'a>),
    DirectBatch { members: Members<'a> },
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "DirectCommit", deny_unknown_fields)]
struct CommitHeader {
    authority: nabedra_oltp_types::types::Authority,
    table_id: uuid::Uuid,
    schema_epoch: u64,
    routing_epoch: u64,
    request_id: uuid::Uuid,
    digest: nabedra_oltp_types::types::Digest,
    commit_ts: nabedra_oltp_types::types::CommitTs,
    #[serde(serialize_with = "write_headers", deserialize_with = "read_headers")]
    writes: Vec<DirectWrite>,
    result: super::super::CanonicalJson,
    applied_unix_ms: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "DirectWrite", deny_unknown_fields)]
struct WriteHeader {
    key: super::super::MvccKey,
    expected_version: Option<nabedra_oltp_types::types::CommitTs>,
    value: Option<super::super::CanonicalJson>,
    #[serde(deserialize_with = "read_indexes")]
    index: Vec<IndexChange>,
    #[serde(skip)]
    search: Option<Box<RowSearch>>,
}

#[derive(Serialize)]
struct WriteRef<'a>(#[serde(with = "WriteHeader")] &'a DirectWrite);
#[derive(Deserialize)]
struct WriteInput(#[serde(with = "WriteHeader")] DirectWrite);

fn write_headers<S: Serializer>(writes: &[DirectWrite], serializer: S) -> Result<S::Ok, S::Error> {
    let mut seq = serializer.serialize_seq(Some(writes.len()))?;
    for write in writes {
        seq.serialize_element(&WriteRef(write))?;
    }
    seq.end()
}

fn read_headers<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<DirectWrite>, D::Error> {
    let writes = Bounded::<WriteInput, MAX_DIRECT_WRITES>::deserialize(deserializer)?;
    Ok(writes.0.into_iter().map(|write| write.0).collect())
}

fn read_indexes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<IndexChange>, D::Error> {
    Ok(Bounded::<IndexChange, MAX_DIRECT_INDEX_CHANGES>::deserialize(deserializer)?.0)
}

struct Bounded<T, const MAX: usize>(Vec<T>);
impl<'de, T: Deserialize<'de>, const MAX: usize> Deserialize<'de> for Bounded<T, MAX> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor<T, const MAX: usize>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>, const MAX: usize> de::Visitor<'de> for Visitor<T, MAX> {
            type Value = Bounded<T, MAX>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "at most {MAX} items")
            }
            fn visit_seq<S: de::SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
                let mut items = Vec::new();
                while items.len() < MAX {
                    let Some(item) = seq.next_element()? else {
                        return Ok(Bounded(items));
                    };
                    items.push(item);
                }
                if seq.next_element::<de::IgnoredAny>()?.is_some() {
                    return Err(de::Error::custom("direct entry has too many items"));
                }
                Ok(Bounded(items))
            }
        }
        deserializer.deserialize_seq(Visitor::<T, MAX>(std::marker::PhantomData))
    }
}

struct Members<'a>(&'a [DirectCommit]);
impl Serialize for Members<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for member in self.0 {
            seq.serialize_element(&CommitRef(member))?;
        }
        seq.end()
    }
}

#[derive(Serialize)]
struct CommitRef<'a>(#[serde(with = "CommitHeader")] &'a DirectCommit);

fn header(members: &[DirectCommit], batch: bool) -> Header<'_> {
    if batch {
        Header::DirectBatch {
            members: Members(members),
        }
    } else {
        Header::Direct(CommitRef(&members[0]))
    }
}

fn members(command: &ParticipantCommand) -> Option<(&[DirectCommit], bool)> {
    match command {
        ParticipantCommand::Direct(commit) => Some((std::slice::from_ref(commit), false)),
        ParticipantCommand::DirectBatch(batch) => Some((&batch.members, true)),
        _ => None,
    }
}

fn has_search(members: &[DirectCommit]) -> bool {
    members
        .iter()
        .flat_map(|member| &member.writes)
        .any(|write| write.search.is_some())
}

pub(super) fn required(command: &ParticipantCommand) -> bool {
    members(command).is_some_and(|(commits, _)| has_search(commits))
}

impl DirectCommit {
    /// Number of bytes of this command, including its binary search fields.
    /// The caller adds the Raft entry's small identity envelope as needed.
    pub fn entry_bytes(&self, limit: usize) -> Result<usize, ProtocolError> {
        let members = std::slice::from_ref(self);
        if has_search(members) {
            length(members, false, limit)
        } else {
            encoded_length(self, limit)
        }
    }
}

pub(super) fn command_len(command: &ParticipantCommand) -> Result<usize, ProtocolError> {
    let (members, batch) = members(command).ok_or_else(invalid)?;
    length(members, batch, MAX_FIXED_COMMAND_BYTES)
}

fn length(members: &[DirectCommit], batch: bool, limit: usize) -> Result<usize, ProtocolError> {
    check_members(members)?;
    let metadata = encoded_length(&header(members, batch), limit)?;
    let mut size = metadata
        .checked_add(HEADER_LENGTH_BYTES)
        .ok_or_else(invalid)?;
    for write in members.iter().flat_map(|member| &member.writes) {
        size = size.checked_add(1).ok_or_else(invalid)?;
        if let Some(search) = &write.search {
            check_counts(search.vectors.len(), search.backfill.len())?;
            size = size
                .checked_add(2 + 2 * search.backfill.len() + 3 * search.vectors.len())
                .ok_or_else(invalid)?;
            for value in search.values() {
                let len = value.byte_len().ok_or_else(invalid)?;
                size = size.checked_add(4 + len).ok_or_else(invalid)?;
            }
        }
    }
    if size > limit {
        return Err(invalid());
    }
    Ok(size)
}

pub(super) fn encode(command: &ParticipantCommand, out: &mut [u8]) -> Result<(), ProtocolError> {
    let (members, batch) = members(command).ok_or_else(invalid)?;
    check_members(members)?;
    let (prefix, body) = out
        .split_at_mut_checked(HEADER_LENGTH_BYTES)
        .ok_or_else(invalid)?;
    let capacity = body.len();
    let mut body = body;
    serde_json::to_writer(&mut body, &header(members, batch)).map_err(|_| invalid())?;
    let metadata = u32::try_from(capacity - body.len()).map_err(|_| invalid())?;
    prefix.copy_from_slice(&metadata.to_le_bytes());
    for write in members.iter().flat_map(|member| &member.writes) {
        encode_search(write.search.as_deref(), &mut body)?;
    }
    if !body.is_empty() {
        return Err(invalid());
    }
    Ok(())
}

fn encode_search(search: Option<&RowSearch>, out: &mut &mut [u8]) -> Result<(), ProtocolError> {
    let put = |out: &mut &mut [u8], bytes: &[u8]| out.write_all(bytes).map_err(|_| invalid());
    let Some(search) = search else {
        return put(out, &[0]);
    };
    check_counts(search.vectors.len(), search.backfill.len())?;
    put(
        out,
        &[1, search.vectors.len() as u8, search.backfill.len() as u8],
    )?;
    for change in &search.vectors {
        put(out, &change.column.to_le_bytes())?;
        match &change.value {
            None => put(out, &[0])?,
            Some(value) => {
                let len = value.byte_len().ok_or_else(invalid)?;
                put(out, &[value.kind.code()])?;
                let length = u32::try_from(len).map_err(|_| invalid())?;
                put(out, &length.to_le_bytes())?;
                let target = out.split_off_mut(..len).ok_or_else(invalid)?;
                value.decode_into(target).ok_or_else(invalid)?;
            }
        }
    }
    for column in &search.backfill {
        put(out, &column.to_le_bytes())?;
    }
    Ok(())
}

fn split(input: &[u8]) -> Result<(&[u8], &[u8]), ProtocolError> {
    if input.len() > MAX_FIXED_COMMAND_BYTES {
        return Err(invalid());
    }
    let (length, body) = input
        .split_first_chunk::<HEADER_LENGTH_BYTES>()
        .ok_or_else(invalid)?;
    body.split_at_checked(u32::from_le_bytes(*length) as usize)
        .ok_or_else(invalid)
}

pub(super) fn decode_budget(input: &[u8]) -> Result<usize, ProtocolError> {
    let (metadata, section) = split(input)?;
    // The lexical budget and fixed overhead cover metadata. The decode lease
    // keeps one owned copy of the vector bytes.
    json_decode_budget(metadata)?
        .checked_add(section.len())
        .and_then(|n| n.checked_add(4096))
        .ok_or_else(invalid)
}

#[derive(Deserialize)]
struct CommitInput(#[serde(with = "CommitHeader")] DirectCommit);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
enum Input {
    Direct(CommitInput),
    DirectBatch {
        members: Bounded<CommitInput, MAX_DIRECT_BATCH_MEMBERS>,
    },
}

pub(super) fn decode(
    input: &[u8],
    owner: Arc<ScratchLease>,
) -> Result<OwnedCommand<ParticipantCommand>, ProtocolError> {
    let (metadata, mut section) = split(input)?;
    let mut command = match serde_json::from_slice::<Input>(metadata).map_err(|_| invalid())? {
        Input::Direct(commit) => ParticipantCommand::Direct(commit.0),
        Input::DirectBatch { members } => ParticipantCommand::DirectBatch(DirectBatch {
            members: members.0.into_iter().map(|member| member.0).collect(),
        }),
    };
    let commits = match &mut command {
        ParticipantCommand::Direct(commit) => std::slice::from_mut(commit),
        ParticipantCommand::DirectBatch(batch) => &mut batch.members,
        _ => return Err(invalid()),
    };
    check_members(commits)?;
    for write in commits.iter_mut().flat_map(|member| &mut member.writes) {
        write.search = decode_search(&mut section, &owner)?.map(Box::new);
    }
    if !section.is_empty() || !has_search(commits) {
        return Err(invalid());
    }
    // Attach and validate the canonical row and result JSON before serializing
    // the header for comparison. The vector section is already canonical.
    let command = OwnedCommand::new_with_owner(command, owner)?;
    let (commits, batch) = members(command.payload()?).ok_or_else(invalid)?;
    if !matches_json_encoding(&header(commits, batch), metadata) {
        return Err(invalid());
    }
    Ok(command)
}

fn decode_search(
    input: &mut &[u8],
    owner: &Arc<ScratchLease>,
) -> Result<Option<RowSearch>, ProtocolError> {
    let [present] = take(input)?;
    match present {
        0 => return Ok(None),
        1 => {}
        _ => return Err(invalid()),
    }
    let [vectors, backfill] = take(input)?;
    check_counts(usize::from(vectors), usize::from(backfill))?;
    let mut search = RowSearch {
        vectors: Vec::with_capacity(vectors.into()),
        backfill: Vec::with_capacity(backfill.into()),
    };
    for _ in 0..vectors {
        let column = u16::from_le_bytes(take(input)?);
        let [kind] = take(input)?;
        let value = if kind == 0 {
            None
        } else {
            let kind = VectorKind::from_code(kind).ok_or_else(invalid)?;
            let len = u32::from_le_bytes(take(input)?) as usize;
            if len > MAX_VECTOR_BYTES || !len.is_multiple_of(4) {
                return Err(invalid());
            }
            let bytes = input.split_off(..len).ok_or_else(invalid)?;
            Some(VectorValue::from_binary(kind, bytes, owner.clone())?)
        };
        search.vectors.push(VectorChange { column, value });
    }
    for _ in 0..backfill {
        search.backfill.push(u16::from_le_bytes(take(input)?));
    }
    Ok(Some(search))
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], ProtocolError> {
    let (value, rest) = input.split_first_chunk().ok_or_else(invalid)?;
    *input = rest;
    Ok(*value)
}

fn check_members(commits: &[DirectCommit]) -> Result<(), ProtocolError> {
    if commits.is_empty()
        || commits.len() > MAX_DIRECT_BATCH_MEMBERS
        || commits
            .iter()
            .any(|commit| commit.writes.is_empty() || commit.writes.len() > MAX_DIRECT_WRITES)
    {
        return Err(invalid());
    }
    Ok(())
}

fn check_counts(vectors: usize, backfill: usize) -> Result<(), ProtocolError> {
    if vectors
        .checked_add(backfill)
        .is_none_or(|count| count > MAX_SEARCH_COLUMNS)
    {
        return Err(invalid());
    }
    Ok(())
}
