//! Unauthenticated health routes, independent of operation admission.
use crate::{engine::Engine, storage::ObjectStore};
use axum::{Router, extract::State, http::StatusCode, routing::get};
use std::time::Duration;

/// Returns a Router<()> with its own supplied state, ready to merge with the
/// operations router. Pass a clone of the same initialized Engine used there.
/// Construction performs no I/O or initialization and creates no coordinator.
/// Readiness gives one fresh, byte-bounded, validated namespace load five seconds
/// to complete, including any retries already performed by the storage adapter.
/// Both routes return empty bodies and emit no diagnostics or configuration.
pub fn router<B: ObjectStore + 'static>(engine: Engine<B>) -> Router {
    Router::new()
        .route("/health/live", get(|| async { StatusCode::OK }))
        .route("/health/ready", get(ready::<B>))
        .with_state(engine)
}

async fn ready<B: ObjectStore + 'static>(State(engine): State<Engine<B>>) -> StatusCode {
    match nabedra_rt::time::timeout(Duration::from_secs(5), async {
        let namespace = engine.storage().load_table_namespace().await?;
        if namespace.is_frozen() || namespace.owner_cluster().is_some() {
            return Err(crate::storage::StorageError::Conflict);
        }
        Ok(())
    })
    .await
    {
        Ok(Ok(_)) => StatusCode::OK,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    }
}
