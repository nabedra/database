use super::*;
use crate::oltp_replication::types::Digest;
use std::{
    future::ready,
    sync::atomic::{AtomicUsize, Ordering},
};
use tracing_subscriber::{Layer, layer::Context, prelude::*};

#[tokio::test(start_paused = true)]
async fn vs11_startup_retries_control_until_it_recovers_with_capped_backoff() {
    let mut attempts = Vec::new();
    let got = retry_control("test", || {
        attempts.push(nabedra_rt::time::now());
        ready(if attempts.len() == 9 {
            Ok(42)
        } else {
            Err(unavailable("Control is down"))
        })
    })
    .await;
    assert_eq!(got.unwrap(), 42);
    let delays: Vec<_> = attempts.windows(2).map(|pair| pair[1] - pair[0]).collect();
    assert_eq!(
        delays,
        [100, 200, 400, 800, 1600, 3200, 5000, 5000].map(Duration::from_millis)
    );
}

#[tokio::test]
async fn vs11_startup_refuses_a_zone_or_budget_that_differs_from_enrollment() {
    let enrolled = SearchMember {
        database: Text::try_from("db").unwrap(),
        role: SearchRole::Worker,
        enrollment: WorkerEnrollment {
            worker_id: Uuid::from_u128(1),
            incarnation: Uuid::from_u128(2),
            certificate_sha256: Digest::from_bytes([3; 32]),
            endpoint: Text::try_from("127.0.0.1:9000").unwrap(),
            server_name: Text::try_from("localhost").unwrap(),
            enrollment_revision: 1,
        },
        zone: Text::try_from("zone-a").unwrap(),
        budget_bytes: 1 << 30,
    };
    check_enrollment(&enrolled, Some(&enrolled)).unwrap();
    let warnings = Arc::new(AtomicUsize::new(0));
    let _tracing = tracing::subscriber::set_default(
        tracing_subscriber::registry().with(CountWarnings(warnings.clone())),
    );
    for (zone, budget_bytes, field) in [
        ("zone-b", 1 << 30, "zone"),
        ("zone-a", 1 << 29, "budget_bytes"),
    ] {
        let directory = Provisioned {
            enrolled: &enrolled,
            attempts: AtomicUsize::new(0),
        };
        let config = Config::parse(&format!(
            "worker_id = \"{}\"\ndatabase = \"db\"\nzone = \"{zone}\"\nbudget_bytes = {budget_bytes}",
            enrolled.enrollment.worker_id
        ))
        .unwrap();
        let error = config.enroll(&directory).await.unwrap_err();
        assert_eq!(directory.attempts.load(Ordering::Relaxed), 1);
        assert_eq!(error.code, ErrorCode::ValidationError);
        assert!(error.message.contains("TOML"), "{error}");
        assert!(error.message.contains(field), "{error}");
    }
    assert_eq!(warnings.load(Ordering::Relaxed), 2);
}

struct Provisioned<'a> {
    enrolled: &'a SearchMember,
    attempts: AtomicUsize,
}

impl Directory for Provisioned<'_> {
    fn enroll(&self, member: Enrollment) -> SearchFuture<'_, ()> {
        let configured = SearchMember {
            zone: Text::new(member.zone).unwrap(),
            budget_bytes: member.budget_bytes,
            ..self.enrolled.clone()
        };
        let first = self.attempts.fetch_add(1, Ordering::Relaxed) == 0;
        Box::pin(ready(if first {
            check_enrollment(&configured, Some(self.enrolled))
        } else {
            Ok(())
        }))
    }

    fn voters<'a>(&'a self, _: &'a GroupIdentity) -> SearchFuture<'a, Vec<Voter>> {
        unreachable!("startup refusal must happen before polling routes")
    }

    fn descriptor(&self, _: Uuid) -> SearchFuture<'_, TableDescriptor> {
        unreachable!("startup refusal must happen before opening tables")
    }
}

struct CountWarnings(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> Layer<S> for CountWarnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if *event.metadata().level() == tracing::Level::WARN {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}
