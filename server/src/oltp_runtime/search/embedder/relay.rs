//! The gateway's single-vector provider call terminates in the Embedder.
use super::{ModelRegistry, Scheduler, unavailable, valid_vectors};
use crate::{
    oltp::pool::{ByteClass, ChargedBytes, WorkerSharedResources},
    oltp_replication::{
        multiplex::{
            AuthenticatedSession, ChargedReply, ChargedSections, EndpointFuture, Purpose,
            ReceivePlan, TrafficClass,
        },
        search_rpc::{
            MAX_PROLOGUE_BYTES, MethodName, QueryEmbedRequest, RoleCheck, SEARCH_VERSION,
            SearchAnswer, SearchHeader, SearchMethod, SearchPrologue, SearchReplyFrame, VecRef,
        },
        types::GroupIdentity,
    },
    oltp_runtime::search::ports::{EmbedCall, EmbeddingProvider},
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use nabedra_rt::time::{self, Duration};
use std::sync::Arc;

pub(in crate::oltp_runtime::search) const MAX_REPLY_BYTES: usize = 32 << 10;
const MAX_BODY_BYTES: u32 = 1 << 20;
#[cfg(test)]
const MAX_WAIT: Duration = Duration::from_secs(10);

fn invalid() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::ValidationError,
        "invalid query embedding request",
        Outcome::NotApplied,
    )
}

fn unauthorized() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::Unauthorized,
        "query embedding requires a gateway role",
        Outcome::NotApplied,
    )
}

pub(super) struct Endpoint {
    group: GroupIdentity,
    roles: Arc<dyn RoleCheck>,
    models: Arc<ModelRegistry>,
    provider: Arc<dyn EmbeddingProvider>,
    shared: Arc<WorkerSharedResources>,
    scheduler: Arc<Scheduler>,
}

impl Endpoint {
    pub(super) fn new(
        group: GroupIdentity,
        roles: Arc<dyn RoleCheck>,
        models: Arc<ModelRegistry>,
        provider: Arc<dyn EmbeddingProvider>,
        shared: Arc<WorkerSharedResources>,
        scheduler: Arc<Scheduler>,
    ) -> Self {
        Self {
            group,
            roles,
            models,
            provider,
            shared,
            scheduler,
        }
    }

    fn admit(
        &self,
        session: &AuthenticatedSession,
        bytes: &[u8],
    ) -> Result<SearchPrologue, ProtocolError> {
        if session.recovery_only()
            || session.group() != &self.group
            || session.purpose() != Purpose::SearchQuery
        {
            return Err(unauthorized());
        }
        let role = self
            .roles
            .role(&session.remote())
            .ok_or_else(unauthorized)?;
        if !role.permits(&self.group, Purpose::SearchQuery, MethodName::QueryEmbed) {
            return Err(unauthorized());
        }
        crate::protocol::json_input(bytes, MAX_PROLOGUE_BYTES).map_err(|_| invalid())?;
        let header: SearchPrologue = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        if header.method != MethodName::QueryEmbed
            || header.version != SEARCH_VERSION
            || header.vector_bytes != 0
            || !(1..=MAX_BODY_BYTES).contains(&header.body_bytes)
        {
            return Err(invalid());
        }
        Ok(header)
    }

    async fn embed(
        &self,
        query: QueryEmbedRequest,
        deadline: time::Instant,
    ) -> Result<Vec<f32>, ProtocolError> {
        let models = self.models.models().await?;
        let model = models
            .iter()
            .find(|model| model.name == query.model)
            .ok_or_else(invalid)?;
        let name = model.name.as_str();
        if model.max_rps == 0 || !(1..=4096).contains(&model.dim) {
            return Err(invalid());
        }
        let mut slot = self
            .scheduler
            .reserve_query(name, deadline)
            .await
            .ok_or_else(unavailable)?;
        let started = slot
            .start(model.max_rps, deadline)
            .await
            .ok_or_else(unavailable)?;
        match self
            .provider
            .embed(model, &[&query.text], EmbedCall::Query { deadline })
            .await
        {
            Ok(mut vectors) if valid_vectors(model, 1, &vectors) => {
                slot.record(started, true);
                vectors.pop().ok_or_else(unavailable)
            }
            Err(mut error)
                if matches!(error.code, ErrorCode::ValidationError | ErrorCode::LimitExceeded) =>
            {
                error.code = ErrorCode::ValidationError;
                Err(error)
            }
            _ => {
                if time::now() < deadline {
                    slot.record(started, false);
                }
                Err(unavailable())
            }
        }
    }
}

impl nabedra_transport::Endpoint for Endpoint {
    fn preflight<'a>(
        &'a self,
        session: &'a AuthenticatedSession,
        bytes: &'a [u8],
    ) -> EndpointFuture<'a, ReceivePlan> {
        Box::pin(async move {
            let header = self.admit(session, bytes)?;
            Ok(ReceivePlan {
                class: TrafficClass::SearchQuery,
                section_lengths: [header.body_bytes.into(), 0, 0],
                decode_budget_bytes: header.body_bytes as usize * 4,
            })
        })
    }

    fn handle<'a>(
        &'a self,
        session: AuthenticatedSession,
        header: ChargedBytes,
        sections: ChargedSections,
    ) -> EndpointFuture<'a, ChargedReply> {
        Box::pin(async move {
            let prologue = self.admit(&session, header.as_slice())?;
            let body = sections.section(0).ok_or_else(invalid)?;
            let request = SearchHeader::decode(&prologue, body.as_slice())?;
            let SearchMethod::QueryEmbed(query) = request.method else {
                return Err(invalid());
            };
            if sections.section(1).is_some() || sections.section(2).is_some() {
                return Err(invalid());
            }
            if request.deadline_ms == 0 {
                return Err(unavailable());
            }
            let deadline =
                time::now() + Duration::from_millis(u64::from(request.deadline_ms.min(60_000)));
            // A slot enforces the model's rate and concurrency across both
            // query requests and the asynchronous row embedding sweep.
            let values = time::timeout_at(deadline, self.embed(query, deadline))
                .await
                .map_err(|_| unavailable())??;
            drop(sections);
            let bytes: Vec<_> = values.into_iter().flat_map(f32::to_le_bytes).collect();
            let len = u32::try_from(bytes.len()).map_err(|_| invalid())?;
            let body = self.shared.encode_in(
                ByteClass::Data,
                &SearchReplyFrame {
                    call: request.call,
                    answer: SearchAnswer::QueryEmbed(VecRef { offset: 0, len }),
                },
                MAX_REPLY_BYTES - bytes.len(),
            )?;
            let header = self.shared.encode_in(
                ByteClass::Progress,
                &SearchPrologue {
                    version: SEARCH_VERSION,
                    method: MethodName::QueryEmbed,
                    body_bytes: u32::try_from(body.len()).map_err(|_| invalid())?,
                    vector_bytes: len,
                },
                MAX_PROLOGUE_BYTES,
            )?;
            let vectors = self.shared.copy_bytes_in(ByteClass::Data, &bytes)?;
            Ok(ChargedReply {
                header,
                sections: [Some(body), Some(vectors), None],
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::WorkerResources,
        oltp::pool::SharedResourceConfig,
        oltp_replication::{
            multiplex::Endpoint as _,
            search_rpc::CallerRole,
            types::{Digest, GroupKind, Text, WorkerIdentity},
        },
        oltp_runtime::search::testkit::{FakeControl, FakeProvider},
    };
    use uuid::Uuid;

    struct FixedRole(Option<CallerRole>);

    impl RoleCheck for FixedRole {
        fn role(&self, _: &WorkerIdentity) -> Option<CallerRole> {
            self.0.clone()
        }
    }

    #[tokio::test]
    async fn vs11_query_embedding_checks_role_and_bounds_before_payload() {
        let db = Text::try_from("db").unwrap();
        let other = Text::try_from("other").unwrap();
        let group = GroupIdentity {
            cluster_id: Uuid::from_u128(1),
            database: db.clone(),
            group_id: Uuid::from_u128(2),
            kind: GroupKind::Control,
            group_format_version: 1,
        };
        let identity = WorkerIdentity {
            worker_id: Uuid::from_u128(3),
            incarnation: Uuid::from_u128(4),
            certificate_sha256: Digest::from_bytes([4; 32]),
            enrollment_revision: 1,
        };
        let session = |group: &GroupIdentity, purpose| {
            AuthenticatedSession::for_test(identity, identity, group.clone(), purpose, Uuid::nil())
        };
        let shared = WorkerSharedResources::new(
            1,
            WorkerResources::default(),
            SharedResourceConfig::default(),
        )
        .unwrap();
        let prologue = SearchPrologue {
            version: SEARCH_VERSION,
            method: MethodName::QueryEmbed,
            body_bytes: MAX_BODY_BYTES,
            vector_bytes: 0,
        };
        let ask = |role, handshake: AuthenticatedSession, header: SearchPrologue| {
            let endpoint = Endpoint::new(
                group.clone(),
                Arc::new(FixedRole(role)),
                Arc::new(ModelRegistry::new(Arc::new(FakeControl::default()))),
                Arc::new(FakeProvider::default()),
                shared.clone(),
                Arc::new(Scheduler::default()),
            );
            async move {
                let bytes = serde_json::to_vec(&header).unwrap();
                endpoint
                    .preflight(&handshake, &bytes)
                    .await
                    .map(|plan| plan.section_lengths)
                    .map_err(|error| error.code)
            }
        };
        for role in [Some(CallerRole::Worker), Some(CallerRole::Api(db.clone()))] {
            assert_eq!(
                ask(role, session(&group, Purpose::SearchQuery), prologue).await,
                Ok([u64::from(MAX_BODY_BYTES), 0, 0])
            );
        }
        for role in [
            None,
            Some(CallerRole::Api(other.clone())),
            Some(CallerRole::Search(db.clone())),
            Some(CallerRole::Embed(db)),
        ] {
            assert_eq!(
                ask(role, session(&group, Purpose::SearchQuery), prologue).await,
                Err(ErrorCode::Unauthorized)
            );
        }
        let foreign = GroupIdentity {
            database: other,
            ..group.clone()
        };
        for handshake in [
            session(&foreign, Purpose::SearchQuery),
            session(&group, Purpose::Authority),
        ] {
            assert_eq!(
                ask(Some(CallerRole::Worker), handshake, prologue).await,
                Err(ErrorCode::Unauthorized)
            );
        }
        for bad in [
            SearchPrologue {
                body_bytes: 0,
                ..prologue
            },
            SearchPrologue {
                body_bytes: MAX_BODY_BYTES + 1,
                ..prologue
            },
            SearchPrologue {
                vector_bytes: 4,
                ..prologue
            },
            SearchPrologue {
                version: SEARCH_VERSION + 1,
                ..prologue
            },
            SearchPrologue {
                method: MethodName::Query,
                ..prologue
            },
        ] {
            assert_eq!(
                ask(
                    Some(CallerRole::Worker),
                    session(&group, Purpose::SearchQuery),
                    bad
                )
                .await,
                Err(ErrorCode::ValidationError)
            );
        }
    }

    /// rv-kw: the provider refusing one query text (a 400 or 413 that is not
    /// classified as an input refusal) must not open the model breaker that
    /// the row sweep shares. L31: only outages, 429s, timeouts and missing
    /// keys open it.
    #[tokio::test(start_paused = true)]
    async fn rv_kw_a_refused_query_text_does_not_open_the_shared_breaker() {
        let group = GroupIdentity {
            cluster_id: Uuid::from_u128(1),
            database: Text::try_from("db").unwrap(),
            group_id: Uuid::from_u128(2),
            kind: GroupKind::Control,
            group_format_version: 1,
        };
        let shared = WorkerSharedResources::new(
            1,
            WorkerResources::default(),
            SharedResourceConfig::default(),
        )
        .unwrap();
        let control = Arc::new(FakeControl::default());
        let provider = Arc::new(FakeProvider::default());
        let scheduler = Arc::new(Scheduler::default());
        let endpoint = Endpoint::new(
            group,
            Arc::new(FixedRole(Some(CallerRole::Api(Text::try_from("db").unwrap())))),
            Arc::new(ModelRegistry::new(control.clone())),
            provider.clone(),
            shared,
            scheduler.clone(),
        );
        let model = super::super::tests::model("m");
        let name = model.name.clone();
        control.models.push(Ok(vec![model]));
        provider.embed.push(Err(ProtocolError::new(
            ErrorCode::LimitExceeded,
            "embedding provider refused the request",
            Outcome::NotApplied,
        )));
        let deadline = time::now() + MAX_WAIT;
        let query = QueryEmbedRequest {
            model: name,
            text: "x".repeat(1 << 20),
        };
        assert_eq!(
            endpoint.embed(query, deadline).await.unwrap_err().code,
            ErrorCode::ValidationError
        );
        assert!(
            scheduler.reserve("m", 1, deadline).await.is_some(),
            "one caller's refused query text stopped the row sweep for this model"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn vs12_query_embedding_uses_the_registry_and_shares_model_admission() {
        let group = GroupIdentity {
            cluster_id: Uuid::from_u128(1),
            database: Text::try_from("db").unwrap(),
            group_id: Uuid::from_u128(2),
            kind: GroupKind::Control,
            group_format_version: 1,
        };
        let shared = WorkerSharedResources::new(
            1,
            WorkerResources::default(),
            SharedResourceConfig::default(),
        )
        .unwrap();
        let control = Arc::new(FakeControl::default());
        let provider = Arc::new(FakeProvider::default());
        let scheduler = Arc::new(Scheduler::default());
        let endpoint = Endpoint::new(
            group,
            Arc::new(FixedRole(Some(CallerRole::Worker))),
            Arc::new(ModelRegistry::new(control.clone())),
            provider.clone(),
            shared,
            scheduler.clone(),
        );
        let model = super::super::tests::model("m");
        let query = QueryEmbedRequest {
            model: model.name.clone(),
            text: "question".into(),
        };
        let deadline = time::now() + MAX_WAIT;
        control.models.push(Ok(vec![]));
        assert_eq!(
            endpoint
                .embed(query.clone(), deadline)
                .await
                .unwrap_err()
                .code,
            ErrorCode::ValidationError,
        );
        assert!(provider.embed.calls().is_empty());

        control.models.push(Ok(vec![model]));
        time::sleep(Duration::from_secs(5)).await;
        let deadline = time::now() + MAX_WAIT;
        provider.embed.push(Ok(vec![vec![1.0, 0.0]]));
        let admitted_query = scheduler.reserve_query("m", deadline).await.unwrap();
        let waiting = endpoint.embed(query, deadline);
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        assert!(
            provider.embed.calls().is_empty(),
            "the first query occupies the model's dedicated query slot"
        );
        drop(admitted_query);
        assert_eq!(waiting.await.unwrap(), vec![1.0, 0.0]);
        assert_eq!(
            provider.embed.calls(),
            vec![("m".to_owned(), vec!["question".to_owned()])]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn vs12_query_finishes_during_a_rate_limited_backfill() {
        use super::super::{Ports, process_column, tests::{NoRanges, leased, range}};
        use crate::{
            oltp_replication::search_rpc::{EmbedModel, LeaseReply},
            oltp_runtime::search::{ports::SearchFuture, testkit::FakeEmbedLeader},
        };
        use std::sync::atomic::{AtomicBool, Ordering};

        #[derive(Default)]
        struct BackfillProvider(AtomicBool);
        impl EmbeddingProvider for BackfillProvider {
            fn embed<'a>(
                &'a self,
                _: &'a EmbedModel,
                _: &'a [&'a str],
                call: EmbedCall,
            ) -> SearchFuture<'a, Vec<Vec<f32>>> {
                match call {
                    EmbedCall::Rows => Box::pin(async {
                        self.0.store(true, Ordering::Relaxed);
                        std::future::pending().await
                    }),
                    EmbedCall::Query { .. } => Box::pin(async { Ok(vec![vec![1.0, 0.0]]) }),
                }
            }
        }

        let control = Arc::new(FakeControl::default());
        let mut model = super::super::tests::model("m");
        model.max_rps = 1;
        control.models.push(Ok(vec![model.clone()]));
        let provider = Arc::new(BackfillProvider::default());
        let leaders = Arc::new(FakeEmbedLeader::default());
        leaders.lease.push(Ok(LeaseReply::Items {
            items: vec![leased(1)],
            more: false,
        }));
        let ports = Ports::new(Arc::new(NoRanges), control, leaders.clone(), provider.clone());
        let scheduler = ports.scheduler.clone();
        let endpoint = Endpoint::new(
            GroupIdentity {
                cluster_id: Uuid::from_u128(1),
                database: Text::try_from("db").unwrap(),
                group_id: Uuid::from_u128(2),
                kind: GroupKind::Control,
                group_format_version: 1,
            },
            Arc::new(FixedRole(Some(CallerRole::Worker))),
            ports.models.clone(),
            provider.clone(),
            WorkerSharedResources::new(
                1,
                WorkerResources::default(),
                SharedResourceConfig::default(),
            )
            .unwrap(),
            scheduler.clone(),
        );
        let now = time::now();
        let row_deadline = now + MAX_WAIT;
        let range = range();
        let mut row = Box::pin(process_column(&ports, &scheduler, &range, 1, "m", Some(&model), 1));
        assert!(futures_util::poll!(&mut row).is_pending());
        assert!(provider.0.load(Ordering::Relaxed));
        assert_eq!(leaders.lease.calls().len(), 1);
        let mut queued = Box::pin(scheduler.reserve("m", 1, row_deadline));
        assert!(futures_util::poll!(&mut queued).is_pending());

        let deadline = now + Duration::from_millis(1500);
        let query = QueryEmbedRequest { model: model.name.clone(), text: "question".into() };
        assert_eq!(
            time::timeout_at(deadline, endpoint.embed(query, deadline)).await.unwrap().unwrap(),
            [1.0, 0.0]
        );
        assert_eq!(time::now() - now, Duration::from_secs(1));
        assert!(futures_util::poll!(&mut queued).is_pending());
        drop(row);
        assert!(queued.await.is_some());
    }
}
