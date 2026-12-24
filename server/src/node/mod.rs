//! Pure, captured-snapshot job contracts. Execution and framing are separate.
mod admission;
pub(crate) mod auth;
pub mod frame;
pub mod job;
pub mod payload;
pub mod spool;
// Remove this module-only allowance when payload stream callers are integrated.
#[allow(dead_code)]
mod payload_owner;
// Remove when receive transport is wired into the runtime.
#[allow(dead_code)]
mod payload_stream;

pub(crate) use payload_owner::LocalOutput;

mod initialization;

mod coordinator;
pub(crate) use coordinator::interrupted;
pub(crate) mod http;
pub(crate) mod reading;
pub mod runtime;

pub(crate) mod data_dir;
pub(crate) mod queue_runtime;
pub(crate) mod queue_transport;
pub(crate) mod stream;

fn count_failure(
    request_id: uuid::Uuid,
    job_id: Option<uuid::Uuid>,
    phase: &'static str,
    error: impl std::fmt::Debug,
) {
    tracing::warn!(target: "nabedra::olap_count", %request_id, ?job_id, phase, ?error);
}
