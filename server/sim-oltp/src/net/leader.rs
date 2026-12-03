//! The leader of a Raft group as the other voters see it: a leader's AppendEntries carries its
//! committed vote, the term and node a quorum elected. Nothing a worker reports about itself
//! is used.

use std::collections::BTreeSet;

use serde_json::Value;
use uuid::Uuid;

/// The frame head, then the request prologue: magic, cluster, group, group digest, purpose.
const PROLOGUE: usize = 13;
const GROUP: usize = PROLOGUE + 24;
const PURPOSE: usize = PROLOGUE + 72;
/// `Purpose::Raft` and `Purpose::RaftProgress`.
const RAFT: [u8; 2] = [1, 17];
/// The length of the Raft header ends the prologue, and the header follows it.
const LENGTH: usize = PROLOGUE + 169;
const HEADER: usize = PROLOGUE + 173;

/// A leader that a quorum elected, first seen on the wire at `at` (virtual ms).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Election {
    pub at: u64,
    pub group: Uuid,
    pub term: u64,
    /// The worker that sent the append.
    pub node: u64,
}

#[derive(Default)]
pub(super) struct Watch {
    groups: BTreeSet<Uuid>,
    elections: Vec<Election>,
}

impl Watch {
    pub(super) fn add(&mut self, group: Uuid) {
        self.groups.insert(group);
    }

    pub(super) fn elections(&self) -> &[Election] {
        &self.elections
    }

    /// Reads one request frame that `from` sent.
    pub(super) fn request(&mut self, at: u64, from: Option<u64>, message: &[u8]) {
        let Some(node) = from else { return };
        let Some((group, term)) = append(message) else {
            return;
        };
        if !self.groups.contains(&group) {
            return;
        }
        let newer = self
            .elections
            .iter()
            .all(|seen| seen.group != group || seen.term < term);
        if newer {
            self.elections.push(Election {
                at,
                group,
                term,
                node,
            });
        }
    }
}

/// The group and the committed vote's term of an AppendEntries request.
fn append(message: &[u8]) -> Option<(Uuid, u64)> {
    let purpose = *message.get(PURPOSE)?;
    if !RAFT.contains(&purpose) {
        return None;
    }
    let group = Uuid::from_slice(message.get(GROUP..GROUP + 16)?).ok()?;
    let length = message.get(LENGTH..HEADER)?.try_into().ok()?;
    let length = u32::from_be_bytes(length) as usize;
    let header: Value = serde_json::from_slice(message.get(HEADER..HEADER + length)?).ok()?;
    if header["method"] != "append" || header["vote"]["committed"] != true {
        return None;
    }
    Some((group, header["vote"]["leader_id"]["term"].as_u64()?))
}
