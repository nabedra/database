use crate::{
    config::WorkerResources,
    oltp::pool::{SharedResourceConfig, WorkerSharedResources},
    oltp_replication::{
        AppliedPeerDirectory, TlsMaterial,
        authority::control::{ControlClient, PublishedControlRoutes},
        manager::GroupPlacement,
        multiplex::{EndpointRegistry, TransportConfig, WorkerTransport},
        types::{GroupKind, Page, WorkerEnrollment, validate_voters},
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use serde::Deserialize;
use std::{
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::oltp_runtime) struct Bootstrap {
    pub enrollment: WorkerEnrollment,
    pub control: GroupPlacement,
    pub control_enrollments: Page<WorkerEnrollment>,
    pub certificate: PathBuf,
    pub private_key: PathBuf,
    pub authority_ca: PathBuf,
    #[serde(default)]
    pub resources: WorkerResources,
}

pub(in crate::oltp_runtime) struct Connection {
    pub shared: Arc<WorkerSharedResources>,
    pub directory: Arc<AppliedPeerDirectory>,
    pub registry: Arc<EndpointRegistry>,
    pub transport: Arc<WorkerTransport>,
    pub control: Arc<ControlClient>,
}

pub(super) fn invalid(message: &'static str) -> ProtocolError {
    ProtocolError::new(ErrorCode::ValidationError, message, Outcome::NotApplied)
}

pub(super) fn unavailable(message: &'static str) -> ProtocolError {
    ProtocolError::new(ErrorCode::StorageUnavailable, message, Outcome::NotApplied)
}

impl Bootstrap {
    pub(in crate::oltp_runtime) fn connect(
        self,
        parent: &Path,
    ) -> Result<Connection, ProtocolError> {
        validate_voters(&self.control.voters)
            .map_err(|_| invalid("invalid search Control voters"))?;
        let group = self.control.identity;
        if group.kind != GroupKind::Control
            || !matches!(self.control.voters.len(), 1 | 3 | 5)
            || self.control.voters.len() != self.control_enrollments.len()
            || self.control.voters.iter().any(|voter| {
                !self
                    .control_enrollments
                    .iter()
                    .any(|peer| peer.worker_id == voter.worker_id)
            })
        {
            return Err(invalid("invalid search Control bootstrap"));
        }
        let pem = |path: &Path, secret| {
            let path = parent.join(path);
            let mut bytes = Vec::new();
            super::super::api_process::regular(&path, secret)?
                .take(65537)
                .read_to_end(&mut bytes)
                .map_err(|_| invalid("search TLS material unreadable"))?;
            if bytes.len() > 65536 {
                return Err(invalid("search TLS material exceeds its bound"));
            }
            Ok(bytes)
        };
        let tls = TlsMaterial::from_pem(
            &pem(&self.certificate, false)?,
            &pem(&self.private_key, true)?,
            &pem(&self.authority_ca, false)?,
        )
        .map_err(|_| invalid("invalid search TLS material"))?;
        let node = (self.enrollment.worker_id.as_u128() as u64 & (u64::MAX >> 1)).max(1);
        let shared = WorkerSharedResources::new(
            node,
            self.resources,
            SharedResourceConfig {
                query_threads: self.resources.max_threads as usize,
                ..Default::default()
            },
        )?;
        let directory = AppliedPeerDirectory::from_bootstrap(
            group.clone(),
            self.control_enrollments.into_inner(),
            shared.clone(),
        )?;
        let registry = Arc::new(EndpointRegistry::new(shared.clone()));
        let transport = Arc::new(WorkerTransport::new(
            &self.enrollment,
            &tls,
            shared.clone(),
            directory.clone(),
            registry.clone(),
            TransportConfig::default(),
        )?);
        let routes = PublishedControlRoutes::new(
            self.control
                .voters
                .iter()
                .map(|voter| voter.worker_id)
                .collect(),
        )?;
        let control = ControlClient::new(transport.client(), shared.clone(), group, routes)?;
        Ok(Connection {
            shared,
            directory,
            registry,
            transport,
            control,
        })
    }
}
