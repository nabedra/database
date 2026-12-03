//! Ephemeral external sort/merge over projected OLAP rows. The caller retains
//! both snapshot holds and scheduler grants through all scratch I/O.
//!
//! The caller supplies an admitted spool operation, never a request path. Call
//! these blocking methods on a bounded executor. These private run frames and
//! positions have no recovery or cross-process wire contract.
use crate::{
    engine::equijoin::JoinError,
    node::spool::SpoolError,
    protocol::{ErrorCode, Outcome, ProtocolError},
};

mod codec;
mod cursor;
mod grouped;
mod pinned;
mod sort;

#[cfg(test)]
mod tests;

#[allow(unused_imports)] // Internal API for the separately admitted runner.
pub(crate) use {
    cursor::{PageBounds, SpillCursor, SpillPage, SpilledJoin},
    grouped::{GroupSpillCursor, GroupSpillPage, GroupedSpill, SpillAggregate, SpillGroupColumn},
    pinned::{SpillReadBudget, spill_pins},
    sort::{RunBuilder, SortLimits, SortedRun},
};

fn limit(message: &'static str) -> JoinError {
    ProtocolError::new(ErrorCode::LimitExceeded, message, Outcome::NotApplied).into()
}

fn corrupt() -> JoinError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "invalid or unreadable local join run",
        Outcome::NotApplied,
    )
    .into()
}

fn scratch(error: SpoolError) -> JoinError {
    match error {
        SpoolError::Capacity => limit("local join scratch quota exhausted"),
        _ => corrupt(),
    }
}

fn allocate<T>(items: usize) -> Result<Vec<T>, JoinError> {
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(items)
        .map_err(|_| limit("join workspace allocation failed"))?;
    Ok(buffer)
}
