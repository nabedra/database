//! What a scan of one file gives: an Arrow stream, spooled as one framed payload. It is read under a
//! compute reservation of the size that CONTROL says.
use crate::{
    engine::plan::read_piece,
    node::{
        job::{JobError, JobResult, ResultEnvelope},
        spool::{SpoolOperation, SpoolPayload},
    },
    protocol::ErrorCode,
};
use arrow_array::RecordBatch;
use std::io::{Read, Write};

pub(crate) const IO_BUFFER_BYTES: u64 = 64 * 1024;

/// The stream and, when its buffers aren't aligned, a copy of them.
pub(crate) fn decode_budget(memory_bytes: u64) -> Option<u64> {
    memory_bytes.checked_mul(2)?.checked_add(IO_BUFFER_BYTES)
}

pub(crate) fn encode(operation: &SpoolOperation, bytes: &[u8]) -> Result<SpoolPayload, JobError> {
    let writer = operation
        .writer(bytes.len() as u64)
        .map_err(|_| invalid())?;
    let mut sink = super::rows::Sink(writer);
    sink.write_all(bytes).map_err(|_| invalid())?;
    sink.0.finish().map_err(|_| invalid())
}

pub(crate) fn decode(
    payload: &SpoolPayload,
    result: &ResultEnvelope,
) -> Result<Vec<RecordBatch>, JobError> {
    let JobResult::Scanned {
        rows, memory_bytes, ..
    } = &result.result
    else {
        return Err(invalid());
    };
    if payload.len() != *memory_bytes {
        return Err(invalid());
    }
    let mut bytes = Vec::with_capacity(*memory_bytes as usize);
    payload
        .open()
        .map_err(|_| invalid())?
        .read_to_end(&mut bytes)
        .map_err(|_| invalid())?;
    read_piece(bytes, rows.iter().sum()).map_err(|_| invalid())
}

fn invalid() -> JobError {
    JobError {
        code: ErrorCode::ValidationError,
        message: "invalid scan payload".into(),
    }
}
