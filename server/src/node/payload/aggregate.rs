//! Spool the partial group table as one framed payload. Decode under a compute
//! reservation and check the count and retained memory declared in CONTROL.
use crate::{
    engine::aggregate::Groups,
    node::{
        job::{JobEnvelope, JobError, JobResult, ResultEnvelope},
        spool::{SpoolOperation, SpoolPayload},
    },
    protocol::ErrorCode,
};
use std::io::{BufReader, BufWriter};

pub(crate) const IO_BUFFER_BYTES: u64 = 64 * 1024;

pub(crate) fn decode_budget(memory_bytes: u64) -> Option<u64> {
    // Include the streaming decoder's scratch for its largest scalar.
    memory_bytes.checked_mul(2)?.checked_add(IO_BUFFER_BYTES)
}

pub(crate) fn spool_limit(memory_bytes: u64) -> u64 {
    // Six bytes per control character is the worst JSON escape expansion.
    // The per-group fixed memory includes the numeric tokens and delimiters.
    memory_bytes.saturating_mul(6).saturating_add(2)
}

pub(crate) fn encode(
    operation: &SpoolOperation,
    groups: &Groups,
) -> Result<SpoolPayload, JobError> {
    let mut sink = BufWriter::with_capacity(
        IO_BUFFER_BYTES as usize,
        super::rows::Sink(
            operation
                .writer(spool_limit(groups.memory_bytes()))
                .map_err(|_| invalid())?,
        ),
    );
    groups.encode(&mut sink).map_err(|_| invalid())?;
    sink.into_inner()
        .map_err(|_| invalid())?
        .0
        .finish()
        .map_err(|_| invalid())
}

pub(crate) fn decode(
    payload: &SpoolPayload,
    result: &ResultEnvelope,
    job: &JobEnvelope,
) -> Result<Groups, JobError> {
    let JobResult::Aggregate {
        source_rows,
        groups,
        memory_bytes,
        ..
    } = result.result
    else {
        return Err(invalid());
    };
    let query = job.task.aggregate_query().ok_or_else(invalid)?;
    let input = BufReader::with_capacity(
        IO_BUFFER_BYTES as usize,
        payload.open().map_err(|_| invalid())?,
    );
    let decoded = Groups::decode(
        input,
        &job.table,
        query,
        source_rows,
        groups as usize,
        memory_bytes,
    )
    .map_err(|_| invalid())?;
    if decoded.memory_bytes() != memory_bytes {
        return Err(invalid());
    }
    Ok(decoded)
}

fn invalid() -> JobError {
    JobError {
        code: ErrorCode::ValidationError,
        message: "invalid aggregate payload".into(),
    }
}
