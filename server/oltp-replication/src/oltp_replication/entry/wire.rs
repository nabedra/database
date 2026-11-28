//! Raft log and append encoding for a normal command with a binary section.
//! The marker distinguishes it from the ordinary JSON entry encoding.
use super::*;
use crate::oltp::mvcc::{MAX_FIXED_COMMAND_BYTES, json_decode_budget, store::encoded_length};

const MAGIC: &[u8; 4] = b"\0NDE";
const PREFIX: usize = MAGIC.len() + 3 * size_of::<u64>();

impl<D: CommandData> OwnedRaftEntry<D> {
    pub(in crate::oltp_replication) fn binary_payload(&self) -> Result<Option<&D>, ProtocolError> {
        let Payload::Normal(command) = self.payload() else {
            return Ok(None);
        };
        let payload = command.payload()?;
        Ok(payload.has_binary_section().then_some(payload))
    }

    pub(in crate::oltp_replication) fn wire_len(&self) -> Result<usize, ProtocolError> {
        if let Some(command) = self.binary_payload()? {
            return command
                .binary_len()?
                .checked_add(PREFIX)
                .filter(|len| *len <= MAX_FIXED_COMMAND_BYTES)
                .ok_or_else(|| invalid("oversized Raft entry"));
        }
        encoded_length(self, MAX_FIXED_COMMAND_BYTES)
    }

    pub(in crate::oltp_replication) fn encode_wire(
        &self,
        shared: &WorkerSharedResources,
        class: ByteClass,
    ) -> Result<ChargedBytes, ProtocolError> {
        let Some(command) = self.binary_payload()? else {
            return shared.encode_in(class, self, MAX_FIXED_COMMAND_BYTES);
        };
        let mut output = shared.allocate_bytes(class, self.wire_len()?)?;
        self.encode_binary_payload(command, output.as_mut_slice())?;
        Ok(output.freeze())
    }

    pub(in crate::oltp_replication) fn encode_binary_payload(
        &self,
        command: &D,
        out: &mut [u8],
    ) -> Result<(), ProtocolError> {
        let (header, body) = out
            .split_at_mut_checked(PREFIX)
            .ok_or_else(|| invalid("short Raft entry buffer"))?;
        header[..MAGIC.len()].copy_from_slice(MAGIC);
        for (bytes, value) in header[MAGIC.len()..].chunks_exact_mut(8).zip([
            self.log_id.leader_id.term,
            self.log_id.leader_id.node_id,
            self.log_id.index,
        ]) {
            bytes.copy_from_slice(&value.to_le_bytes());
        }
        command.encode_binary(body)
    }

    pub(in crate::oltp_replication) fn wire_decode_budget(
        input: &[u8],
    ) -> Result<usize, ProtocolError> {
        let bytes = match binary_body(input)? {
            Some((_, body)) => D::binary_decode_budget(body)?,
            None => json_decode_budget(input)?,
        };
        bytes
            .checked_add(4096)
            .ok_or_else(|| invalid("Raft entry decode overflow"))
    }

    pub(in crate::oltp_replication) fn decode_reserved(
        input: &ChargedBytes,
        owner: Arc<ScratchLease>,
    ) -> Result<OwnedCommand<Self>, ProtocolError> {
        let Some((id, body)) = binary_body(input.as_slice())? else {
            let decoded =
                OwnedCommand::<Self>::decode_with_owner(input, owner.clone(), owner.bytes())?;
            decoded.payload()?.reject_json_binary()?;
            return Ok(decoded);
        };
        if owner.bytes() < Self::wire_decode_budget(input.as_slice())? {
            return Err(invalid("Raft entry does not fit its decode budget"));
        }
        let command = D::decode_binary(body, &owner)?;
        let command = OwnedCommand::new_with_owner(command, owner.clone())?;
        let entry = Self::new(id, Payload::Normal(command));
        OwnedCommand::new_with_owner(entry, owner)
    }

    pub(super) fn reject_json_binary(&self) -> Result<(), ProtocolError> {
        if self.binary_payload()?.is_some() {
            return Err(invalid("direct search entry must use its binary encoding"));
        }
        Ok(())
    }
}

pub(super) fn binary_body(input: &[u8]) -> Result<Option<(LogId, &[u8])>, ProtocolError> {
    let Some(bytes) = input.strip_prefix(MAGIC) else {
        return Ok(None);
    };
    if input.len() > MAX_FIXED_COMMAND_BYTES {
        return Err(invalid("oversized binary Raft entry"));
    }
    let (identity, body) = bytes
        .split_at_checked(PREFIX - MAGIC.len())
        .ok_or_else(|| invalid("truncated binary Raft entry identity"))?;
    let mut parts = identity
        .as_chunks::<8>()
        .0
        .iter()
        .copied()
        .map(u64::from_le_bytes);
    let mut next = || {
        parts
            .next()
            .ok_or_else(|| invalid("truncated binary Raft entry identity"))
    };
    let id = LogId::new(CommittedLeaderId::new(next()?, next()?), next()?);
    Ok(Some((id, body)))
}

#[cfg(test)]
mod tests;
